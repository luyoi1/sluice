#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/net IoOpNode 5-state lifecycle,
EVFILT_USER Dekker wakeup protocol, C slc_cq_t lost-wakeup prevention, kqueue
changelist backward coalescing, with_timeout/cancel races, Lifetime C teardown,
io_uring MultishotRecv + PBUF_RING interactive state machine (RB-1..RB-5), and
IORING_OP_SEND_ZC dual-CQE (F_MORE + F_NOTIF) user-buffer safety barrier.

Verifies 8 core invariants plus io_uring MultishotRecv+PBUF_RING (7 invariants)
and IORING_OP_SEND_ZC dual-CQE (5 invariants):
  1. SingleResume                  - Every armed op resumes its caller at most once.
  2. NoUafAfterRetire              - No cancel/timer callback touches op or reactor after retire/close.
  3. NoLostCancel                  - If cancel won CAS, op eventually drains and retires (no stuck op).
  4. NoLeakedAcceptFd              - Accepted fd (TCP or UDS) is closed if cancel won CAS before completion.
  5. NoWakeFnDeadlock              - Dekker wake protocol guarantees queued work never sleeps forever.
  6. LifetimeCTeardown             - kq_fd never closes before cq_destroyed and inflight_ext_refs == 0.
  7. NoCqLostWakeup                - clear_wake_pending_seq_cst() runs before draining opaque C slc_cq_t.
  8. ChangelistFinalEnablePreserved- Backward changelist coalescing preserves final enable/disable & avoids ENOENT.
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Optional

# IoOpState values
IDLE = 0
ARMED = 1
COMPLETED = 2
CANCELLED = 3
RETIRED = 4

# Reactor poll states
POLL_OUT = 0
POLL_CLEARED_WAKE = 1  # Executed wake_pending.store(false, seq_cst)
POLL_DRAINED_CQ = 2    # Drained C slc_cq_t (clears cq_pending)
POLL_CHECKED_NONE = 3  # Saw no pending work; about to block in kevent
POLL_SLEEPING = 4      # Blocked inside kevent()

# Changelist action tokens
ADD_EN_DISP = 1
EN_DISP = 2
DISABLE = 3


@dataclass(frozen=True)
class ModelState:
    op_state: int = IDLE
    op_kind: str = "accept"          # "accept" | "accept_uds" | "recv_from"
    cancel_requested: bool = False
    cancel_in_cb: bool = False       # on_cancel_cb currently executing (holds running_node_)
    cancel_cb_done: bool = False     # on_cancel_cb returned from notify_wake()
    cancel_queued: bool = False      # op pushed onto cancel_head_
    cancel_unreg_done: bool = False  # cancel_reg.unregister() completed
    accept_fd_live: bool = False     # syscall returned valid cfd awaiting adopt or close
    local_ready: bool = False        # reactor queued op in local_ready_
    resume_count: int = 0
    bytes_transferred: bool = False
    # Dekker EVFILT_USER wakeup model
    wake_pending: bool = False
    evfilt_latched: bool = False
    ext_work_queued: bool = False
    # Opaque C slc_cq_t wakeup model (Finding 1)
    cq_pending: bool = False
    cq_produced: bool = False
    cq_producer_in_wake: bool = False
    poll_state: int = POLL_OUT
    # Lifetime C teardown model
    cq_destroyed: bool = False
    inflight_ext_refs: int = 0
    kq_closed: bool = False
    op_freed: bool = False


@dataclass(frozen=True)
class ChangelistState:
    kq_registered: bool = False
    kq_enabled: bool = False
    desired_registered: bool = False
    desired_enabled: bool = False
    changelist: tuple[int, ...] = ()
    ops_done: int = 0
    flush_error: bool = False


def run_bfs(mutation: str = "none", op_kind: str = "accept") -> tuple[bool, Optional[str], int, int]:
    """Explore all reachable interleavings for a given mutation mode and op kind.

    Returns (ok, failed_invariant_tag, visited_states, transitions).
    """
    init = ModelState(
        op_state=ARMED,
        op_kind=op_kind,
        inflight_ext_refs=1,
    )
    q: collections.deque[ModelState] = collections.deque([init])
    visited: set[ModelState] = {init}
    transitions = 0

    def check_invariants(s: ModelState) -> Optional[str]:
        if s.resume_count > 1:
            return "SingleResume"
        if s.op_freed and s.cancel_in_cb:
            return "NoUafAfterRetire"
        if s.kq_closed and (not s.cq_destroyed or s.inflight_ext_refs > 0):
            return "LifetimeCTeardown"
        if s.accept_fd_live and s.op_state == RETIRED and s.op_freed and s.cancel_requested and not s.local_ready and s.resume_count == 1:
            return "NoLeakedAcceptFd"
        if s.poll_state == POLL_SLEEPING and s.ext_work_queued and not s.evfilt_latched and not s.cancel_in_cb:
            return "NoWakeFnDeadlock"
        if s.poll_state == POLL_SLEEPING and s.cq_pending and not s.evfilt_latched and not s.cq_producer_in_wake:
            return "NoCqLostWakeup"
        if s.op_state == CANCELLED and s.cancel_cb_done and not s.cancel_queued and not s.local_ready and s.resume_count == 0:
            return "NoLostCancel"
        return None

    while q:
        s = q.popleft()
        err = check_invariants(s)
        if err is not None:
            return False, err, len(visited), transitions

        next_states: list[ModelState] = []

        # --- Transition 1: External thread / slc-timer fires on_cancel_cb ---
        if not s.cancel_requested and not s.kq_closed:
            if s.op_state == ARMED:
                if mutation == "skip_cancel_enqueue":
                    ns = ModelState(**{
                        **s.__dict__,
                        "op_state": CANCELLED,
                        "cancel_requested": True,
                        "cancel_in_cb": False,
                        "cancel_cb_done": True,
                        "cancel_queued": False,
                    })
                else:
                    ns = ModelState(**{
                        **s.__dict__,
                        "op_state": CANCELLED,
                        "cancel_requested": True,
                        "cancel_in_cb": True,
                        "cancel_queued": True,
                        "ext_work_queued": True,
                    })
                next_states.append(ns)
            elif s.op_state in (COMPLETED, RETIRED) and not s.cancel_unreg_done:
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "cancel_requested": True,
                    "cancel_in_cb": True,
                }))

        # --- Transition 2: on_cancel_cb triggers EVFILT_USER notify_wake() and finishes ---
        if s.cancel_in_cb:
            if mutation == "skip_dekker_wake":
                new_wake = s.wake_pending
                new_latch = s.evfilt_latched
            else:
                if s.wake_pending:
                    new_wake = True
                    new_latch = s.evfilt_latched
                else:
                    new_wake = True
                    new_latch = True
            next_states.append(ModelState(**{
                **s.__dict__,
                "cancel_in_cb": False,
                "cancel_cb_done": True,
                "wake_pending": new_wake,
                "evfilt_latched": new_latch,
                "inflight_ext_refs": max(0, s.inflight_ext_refs - 1) if s.cancel_queued else s.inflight_ext_refs,
            }))

        # --- Transition 2b: External producer posts to opaque C slc_cq_t (bounded to 1 post) ---
        if not s.cq_produced and not s.kq_closed and s.op_state != RETIRED:
            next_states.append(ModelState(**{
                **s.__dict__,
                "cq_produced": True,
                "cq_pending": True,
                "cq_producer_in_wake": True,
            }))

        # --- Transition 2c: C slc_cq_t producer runs notify_wake() and returns ---
        if s.cq_producer_in_wake:
            if s.wake_pending:
                new_wake = True
                new_latch = s.evfilt_latched
            else:
                new_wake = True
                new_latch = True
            next_states.append(ModelState(**{
                **s.__dict__,
                "cq_producer_in_wake": False,
                "wake_pending": new_wake,
                "evfilt_latched": new_latch,
            }))

        # --- Transition 3: Reactor kevent() runs accept / accept_uds / recv_from syscall ---
        if s.op_state == ARMED and not s.accept_fd_live and not s.kq_closed:
            next_states.append(ModelState(**{
                **s.__dict__,
                "op_state": COMPLETED,
                "accept_fd_live": False,
                "local_ready": True,
            }))
        elif s.op_state == CANCELLED and not s.accept_fd_live and not s.bytes_transferred and not s.kq_closed:
            if s.op_kind in ("accept", "accept_uds"):
                if mutation == "leak_accept_fd":
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "accept_fd_live": True,
                    }))
                else:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "accept_fd_live": False,
                        "bytes_transferred": True,
                    }))
            else:
                # recv_from (including 0-byte UDP datagram): preserve transferred outcome
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "bytes_transferred": True,
                }))

        # --- Transition 4: Reactor completes op (COMPLETED -> RETIRED) ---
        if s.op_state == COMPLETED and s.local_ready and s.resume_count == 0:
            can_unreg = (not s.cancel_in_cb) or (mutation == "skip_unreg_barrier")
            if can_unreg:
                new_rc = s.resume_count + (2 if mutation == "double_resume" else 1)
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "op_state": RETIRED,
                    "local_ready": False,
                    "cancel_unreg_done": True if not s.cancel_in_cb else False,
                    "resume_count": new_rc,
                    "op_freed": True,
                }))

        # --- Transition 5: Reactor drain_cancel_queue() (CANCELLED -> RETIRED) ---
        if s.op_state == CANCELLED and s.cancel_queued and s.resume_count == 0:
            can_unreg = (not s.cancel_in_cb) or (mutation == "skip_unreg_barrier")
            if can_unreg:
                new_rc = s.resume_count + (2 if mutation == "double_resume" else 1)
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "op_state": RETIRED,
                    "cancel_queued": False,
                    "ext_work_queued": False,
                    "cancel_unreg_done": True if not s.cancel_in_cb else False,
                    "resume_count": new_rc,
                    "op_freed": True,
                }))

        # --- Transition 6: Dekker poll_once() state machine ---
        if not s.kq_closed and s.op_state != RETIRED:
            if mutation == "clear_wake_after_cq_drain":
                # Broken order: drain C slc_cq_t BEFORE clear_wake_pending_seq_cst()
                if s.poll_state == POLL_OUT:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "cq_pending": False,
                        "poll_state": POLL_DRAINED_CQ,
                    }))
                elif s.poll_state == POLL_DRAINED_CQ:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "wake_pending": False,
                        "poll_state": POLL_CLEARED_WAKE,
                    }))
                elif s.poll_state == POLL_CLEARED_WAKE:
                    if s.ext_work_queued or s.wake_pending:
                        next_states.append(ModelState(**{
                            **s.__dict__,
                            "poll_state": POLL_OUT,
                        }))
                    else:
                        next_states.append(ModelState(**{
                            **s.__dict__,
                            "poll_state": POLL_CHECKED_NONE,
                        }))
            else:
                # Fixed order: clear_wake_pending_seq_cst() (Step 0.5) -> drain C slc_cq_t -> Dekker check
                if s.poll_state == POLL_OUT:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "wake_pending": False,
                        "poll_state": POLL_CLEARED_WAKE,
                    }))
                elif s.poll_state == POLL_CLEARED_WAKE:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "cq_pending": False,
                        "poll_state": POLL_DRAINED_CQ,
                    }))
                elif s.poll_state == POLL_DRAINED_CQ:
                    # Intentionally does NOT inspect cq_pending (opaque C slc_cq_t ring head).
                    if s.ext_work_queued or s.wake_pending:
                        next_states.append(ModelState(**{
                            **s.__dict__,
                            "poll_state": POLL_OUT,
                        }))
                    else:
                        next_states.append(ModelState(**{
                            **s.__dict__,
                            "poll_state": POLL_CHECKED_NONE,
                        }))

            if s.poll_state == POLL_CHECKED_NONE:
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "poll_state": POLL_SLEEPING,
                }))
            elif s.poll_state == POLL_SLEEPING and s.evfilt_latched:
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "evfilt_latched": False,
                    "poll_state": POLL_OUT,
                }))

        # --- Transition 7: External timer ref finishes (when op didn't go through cancel path) ---
        if s.inflight_ext_refs > 0 and not s.cancel_in_cb and s.op_state == RETIRED:
            next_states.append(ModelState(**{
                **s.__dict__,
                "inflight_ext_refs": s.inflight_ext_refs - 1,
            }))

        # --- Transition 8: Lifetime C teardown (cq_destroy then close(kq_fd)) ---
        if s.op_state == RETIRED and not s.cq_destroyed:
            next_states.append(ModelState(**{
                **s.__dict__,
                "cq_destroyed": True,
            }))
        if s.op_state == RETIRED and not s.kq_closed:
            if mutation == "close_kq_early":
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "kq_closed": True,
                }))
            elif s.cq_destroyed and s.inflight_ext_refs == 0:
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "kq_closed": True,
                }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


def push_changelist(cl: tuple[int, ...], action: int, mutation: str) -> tuple[int, ...]:
    items = list(cl)
    if mutation == "changelist_forward_scan_coalesce":
        # Bug: forward scan hits ADD_EN_DISP first and early-returns, dropping trailing EN_DISP
        for i in range(len(items)):
            if items[i] == ADD_EN_DISP and action == EN_DISP:
                return tuple(items)
            if items[i] != ADD_EN_DISP:
                items[i] = action
                return tuple(items)
        items.append(action)
        return tuple(items)

    if mutation == "changelist_overwrite_add_with_disable":
        # Bug: omits (items[i] != ADD_EN_DISP) guard, letting DISABLE clobber ADD_EN_DISP
        for i in range(len(items) - 1, -1, -1):
            if items[i] == ADD_EN_DISP and action == EN_DISP:
                return tuple(items)
            items[i] = action
            return tuple(items)
        items.append(action)
        return tuple(items)

    # Fixed backward coalescing matching KqueueReactor::push_change()
    for i in range(len(items) - 1, -1, -1):
        if items[i] == ADD_EN_DISP and action == EN_DISP:
            return tuple(items)
        if items[i] != ADD_EN_DISP:
            items[i] = action
            return tuple(items)
        break
    items.append(action)
    return tuple(items)


def run_changelist_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for KqueueReactor::push_change() coalescing."""
    init = ChangelistState()
    q: collections.deque[ChangelistState] = collections.deque([init])
    visited: set[ChangelistState] = {init}
    transitions = 0

    while q:
        s = q.popleft()
        if s.changelist == ():
            if s.flush_error or s.kq_registered != s.desired_registered or s.kq_enabled != s.desired_enabled:
                return False, "ChangelistFinalEnablePreserved", len(visited), transitions

        next_states: list[ChangelistState] = []
        if s.ops_done < 4:
            # arm_op
            act = ADD_EN_DISP if not s.desired_registered else EN_DISP
            next_states.append(ChangelistState(
                kq_registered=s.kq_registered,
                kq_enabled=s.kq_enabled,
                desired_registered=True,
                desired_enabled=True,
                changelist=push_changelist(s.changelist, act, mutation),
                ops_done=s.ops_done + 1,
                flush_error=s.flush_error,
            ))
            # suspend_read
            if s.desired_registered:
                next_states.append(ChangelistState(
                    kq_registered=s.kq_registered,
                    kq_enabled=s.kq_enabled,
                    desired_registered=s.desired_registered,
                    desired_enabled=False,
                    changelist=push_changelist(s.changelist, DISABLE, mutation),
                    ops_done=s.ops_done + 1,
                    flush_error=s.flush_error,
                ))
            # resume_read
            if s.desired_registered and not s.desired_enabled:
                next_states.append(ChangelistState(
                    kq_registered=s.kq_registered,
                    kq_enabled=s.kq_enabled,
                    desired_registered=s.desired_registered,
                    desired_enabled=True,
                    changelist=push_changelist(s.changelist, EN_DISP, mutation),
                    ops_done=s.ops_done + 1,
                    flush_error=s.flush_error,
                ))

        # flush_changelist
        if s.changelist:
            reg = s.kq_registered
            en = s.kq_enabled
            ferr = s.flush_error
            for act in s.changelist:
                if act == ADD_EN_DISP:
                    reg = True
                    en = True
                elif act == EN_DISP:
                    if not reg:
                        ferr = True
                    en = True
                elif act == DISABLE:
                    if not reg:
                        ferr = True
                    en = False
            next_states.append(ChangelistState(
                kq_registered=reg,
                kq_enabled=en,
                desired_registered=s.desired_registered,
                desired_enabled=s.desired_enabled,
                changelist=(),
                ops_done=s.ops_done,
                flush_error=ferr,
            ))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


@dataclass(frozen=True)
class IocpState:
    op_state: int = ARMED
    kernel_inflight: bool = True
    cancel_queued: bool = False
    cancel_dequeued: bool = False
    cancel_issued: bool = False
    kernel_done: bool = False
    slot_closing: bool = False
    slot_recycled: bool = False
    accept_sock_live: bool = True
    op_freed: bool = False
    resumes: int = 0


def run_iocp_proactor_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for IOCP 2-phase CancelIoEx + completion-packet join barrier."""
    init = IocpState()
    q: collections.deque[IocpState] = collections.deque([init])
    visited: set[IocpState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant 1: IocpNoOverlappedUafOnCancel
        if s.op_freed and (s.kernel_inflight or (s.cancel_queued and not s.cancel_dequeued)):
            return False, "IocpNoOverlappedUafOnCancel", len(visited), transitions

        # Invariant 2: IocpNoSlotReuseBeforeKernelPacket
        if s.slot_recycled and (s.kernel_inflight or (s.op_state != RETIRED)):
            return False, "IocpNoSlotReuseBeforeKernelPacket", len(visited), transitions

        # Invariant 3: IocpSingleResume
        if s.resumes > 1:
            return False, "IocpSingleResume", len(visited), transitions

        # Invariant 4: IocpNoLeakedAcceptSock
        if s.op_state == RETIRED and s.accept_sock_live:
            return False, "IocpNoLeakedAcceptSock", len(visited), transitions

        next_states: list[IocpState] = []

        # Transition 1: Cross-thread cancel CAS(armed -> cancelled) + push cancel_head_
        if s.op_state == ARMED:
            next_states.append(IocpState(**{
                **s.__dict__,
                "op_state": CANCELLED,
                "cancel_queued": True,
            }))

        # Transition 2: close_fd() on T_reactor while op is active
        if not s.slot_closing and not s.slot_recycled and s.op_state in (ARMED, CANCELLED):
            if mutation == "iocp_recycle_slot_early_on_close":
                next_states.append(IocpState(**{
                    **s.__dict__,
                    "slot_closing": True,
                    "slot_recycled": True,
                    "cancel_issued": True,
                }))
            else:
                next_states.append(IocpState(**{
                    **s.__dict__,
                    "slot_closing": True,
                    "cancel_issued": True,
                }))

        # Transition 3: drain_cancel_list() pops op from cancel_head_
        if s.cancel_queued and not s.cancel_dequeued:
            if s.kernel_inflight:
                if mutation == "iocp_retire_before_kernel_packet":
                    next_states.append(IocpState(**{
                        **s.__dict__,
                        "cancel_dequeued": True,
                        "op_state": RETIRED,
                        "op_freed": True,
                        "resumes": s.resumes + 1,
                        "accept_sock_live": False,
                    }))
                else:
                    next_states.append(IocpState(**{
                        **s.__dict__,
                        "cancel_dequeued": True,
                        "cancel_issued": True,
                    }))
            elif s.kernel_done:
                # Path 3 completion: GQCSEx arrived before drain_cancel_list()
                next_states.append(IocpState(**{
                    **s.__dict__,
                    "cancel_dequeued": True,
                    "kernel_done": False,
                    "op_state": RETIRED,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                    "accept_sock_live": False if mutation != "iocp_leak_accept_sock" else s.accept_sock_live,
                    "slot_recycled": s.slot_closing,
                }))

        # Transition 4: GQCSEx delivers completion packet
        if s.kernel_inflight:
            if s.op_state == ARMED:
                # Path 1 or Path 4 (close_fd without concurrent cancel)
                next_states.append(IocpState(**{
                    **s.__dict__,
                    "kernel_inflight": False,
                    "op_state": RETIRED,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                    "accept_sock_live": False if mutation != "iocp_leak_accept_sock" else s.accept_sock_live,
                    "slot_recycled": s.slot_closing,
                }))
            elif s.op_state == CANCELLED:
                if s.cancel_dequeued:
                    # Path 2: drain_cancel_list() already ran -> retire now
                    next_states.append(IocpState(**{
                        **s.__dict__,
                        "kernel_inflight": False,
                        "op_state": RETIRED,
                        "op_freed": True,
                        "resumes": s.resumes + 1,
                        "accept_sock_live": False if mutation != "iocp_leak_accept_sock" else s.accept_sock_live,
                        "slot_recycled": s.slot_closing,
                    }))
                else:
                    # Path 3: cache result & close accept_sock immediately; wait for drain_cancel_list()
                    next_states.append(IocpState(**{
                        **s.__dict__,
                        "kernel_inflight": False,
                        "kernel_done": True,
                        "accept_sock_live": False if mutation != "iocp_leak_accept_sock" else s.accept_sock_live,
                    }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


@dataclass(frozen=True)
class UringModernWakeState:
    ring_enabled: bool = False
    msg_ring_active: bool = False
    efd_drained_after_enable: bool = False
    wake_pending: bool = False
    efd_latched: bool = False
    msg_ring_cqe_queued: bool = False
    pre_enable_wake_seen: bool = False
    waker_step: int = 0  # 0=idle, 1=read_flag_false, 2=wrote_efd, 3=done
    work_queued: bool = False
    poll_sleeping: bool = False


def run_uring_modern_wake_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for io_uring SINGLE_ISSUER|DEFER_TASKRUN|R_DISABLED
    deferred enable + IORING_REGISTER_SEND_MSG_RING Dekker wake handoff."""
    init = UringModernWakeState()
    q: collections.deque[UringModernWakeState] = collections.deque([init])
    visited: set[UringModernWakeState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant: UringNoLostWakeOnDeferEnable
        if s.poll_sleeping and s.work_queued and not s.msg_ring_cqe_queued and s.waker_step == 3:
            return False, "UringNoLostWakeOnDeferEnable", len(visited), transitions

        next_states: list[UringModernWakeState] = []

        # Transition 1: External thread queues work and calls notify_wake()
        if s.waker_step == 0:
            if s.msg_ring_active:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "wake_pending": True,
                    "work_queued": True,
                    "msg_ring_cqe_queued": True,
                    "waker_step": 3,
                }))
            else:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "wake_pending": True,
                    "work_queued": True,
                    "waker_step": 1,
                }))

        # Transition 2: External thread in legacy/pre-enable branch writes eventfd
        if s.waker_step == 1:
            next_states.append(UringModernWakeState(**{
                **s.__dict__,
                "efd_latched": True,
                "waker_step": 2,
            }))

        # Transition 3: External thread performs Dekker seq_cst recheck of atomic_msg_ring_wake
        if s.waker_step == 2:
            if s.msg_ring_active and mutation != "uring_skip_msg_ring_dekker_recheck":
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "msg_ring_cqe_queued": True,
                    "waker_step": 3,
                }))
            else:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "waker_step": 3,
                }))

        # Transition 4: T_reactor executes IORING_REGISTER_ENABLE_RINGS + probes msg_ring + publishes atomic_msg_ring_wake
        if not s.ring_enabled:
            seen_pre = s.pre_enable_wake_seen or (
                s.wake_pending and mutation != "uring_drop_pre_enable_wake"
            )
            next_states.append(UringModernWakeState(**{
                **s.__dict__,
                "ring_enabled": True,
                "msg_ring_active": True,
                "pre_enable_wake_seen": seen_pre,
            }))

        # Transition 5: T_reactor drains wake_efd after publishing atomic_msg_ring_wake (seq_cst)
        if s.ring_enabled and s.msg_ring_active and not s.efd_drained_after_enable:
            seen_pre = s.pre_enable_wake_seen or (
                s.efd_latched and mutation != "uring_drop_pre_enable_wake"
            )
            next_states.append(UringModernWakeState(**{
                **s.__dict__,
                "efd_drained_after_enable": True,
                "efd_latched": False,
                "pre_enable_wake_seen": seen_pre,
            }))

        # Transition 6: T_reactor clears wake_pending_ (NetLoop::poll_once Step 0.5) before wait_and_dispatch
        if s.wake_pending and not s.poll_sleeping and not s.ring_enabled:
            next_states.append(UringModernWakeState(**{
                **s.__dict__,
                "wake_pending": False,
            }))

        # Transition 7: T_reactor enters wait_and_dispatch(-1)
        if s.ring_enabled and s.efd_drained_after_enable and not s.poll_sleeping:
            if s.pre_enable_wake_seen:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "pre_enable_wake_seen": False,
                    "work_queued": False,
                }))
            elif s.msg_ring_cqe_queued:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "msg_ring_cqe_queued": False,
                    "work_queued": False,
                }))
            else:
                next_states.append(UringModernWakeState(**{
                    **s.__dict__,
                    "poll_sleeping": True,
                }))

        # Transition 8: Sleeping T_reactor wakes on msg_ring CQE
        if s.poll_sleeping and s.msg_ring_cqe_queued:
            next_states.append(UringModernWakeState(**{
                **s.__dict__,
                "poll_sleeping": False,
                "msg_ring_cqe_queued": False,
                "work_queued": False,
            }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


@dataclass(frozen=True)
class UringFixedFileState:
    slot_owner_fd: int = 0          # 0=free, 1=fd1, 2=fd2
    slot_fixed_flag: bool = False   # FdSlot::reserved[0] & kSlotAuxFixedRegistered
    kernel_fixed_table_fd: int = 0  # 0=-1 (empty), 1=fd1, 2=fd2
    sqe_inflight_fd: int = 0        # 0=none, 1=fd1, 2=fd2
    closing_phase: int = 0          # 0=idle, 1=reaping_sqe, 2=clearing_fixed, 3=closing_os_fd
    fd1_done: bool = False
    fd2_done: bool = False
    cross_slot_bug: bool = False


def run_uring_fixed_file_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for IORING_REGISTER_FILES 1:1 slot update/clear lifecycle."""
    init = UringFixedFileState()
    q: collections.deque[UringFixedFileState] = collections.deque([init])
    visited: set[UringFixedFileState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant: UringFixedFileNoCrossSlot
        if s.cross_slot_bug:
            return False, "UringFixedFileNoCrossSlot", len(visited), transitions
        if s.slot_owner_fd == 0 and s.closing_phase == 0 and s.kernel_fixed_table_fd != 0:
            return False, "UringFixedFileNoCrossSlot", len(visited), transitions

        next_states: list[UringFixedFileState] = []

        # Transition 1: register_fd(fd1) or register_fd(fd2) on free slot
        if s.slot_owner_fd == 0 and s.closing_phase == 0:
            target_fd = 1 if not s.fd1_done else (2 if not s.fd2_done else 0)
            if target_fd != 0:
                # Case A: fixed file update succeeds
                next_states.append(UringFixedFileState(**{
                    **s.__dict__,
                    "slot_owner_fd": target_fd,
                    "slot_fixed_flag": True,
                    "kernel_fixed_table_fd": target_fd,
                }))
                # Case B: fixed file update fails (e.g. EMFILE fallback to raw fd)
                next_states.append(UringFixedFileState(**{
                    **s.__dict__,
                    "slot_owner_fd": target_fd,
                    "slot_fixed_flag": False,
                }))

        # Transition 2: arm_op submits SQE (uses IOSQE_FIXED_FILE iff slot_fixed_flag)
        if s.slot_owner_fd != 0 and s.closing_phase == 0 and s.sqe_inflight_fd == 0:
            bad = s.slot_fixed_flag and (s.kernel_fixed_table_fd != s.slot_owner_fd)
            next_states.append(UringFixedFileState(**{
                **s.__dict__,
                "sqe_inflight_fd": s.slot_owner_fd,
                "cross_slot_bug": s.cross_slot_bug or bad,
            }))

        # Transition 3: in-flight SQE completes normally
        if s.sqe_inflight_fd != 0 and s.closing_phase == 0:
            next_states.append(UringFixedFileState(**{
                **s.__dict__,
                "sqe_inflight_fd": 0,
            }))

        # Transition 4: close_fd starts -> cancel & reap in-flight SQE
        if s.slot_owner_fd != 0 and s.closing_phase == 0:
            next_states.append(UringFixedFileState(**{
                **s.__dict__,
                "closing_phase": 1,
            }))

        # Transition 5: cancel_and_reap completes -> move to fixed-slot clear
        if s.closing_phase == 1:
            next_states.append(UringFixedFileState(**{
                **s.__dict__,
                "sqe_inflight_fd": 0,
                "closing_phase": 2,
            }))

        # Transition 6: synchronous IORING_REGISTER_FILES_UPDATE(-1) before close_raw
        if s.closing_phase == 2:
            if mutation == "uring_skip_fixed_file_clear_on_close":
                next_states.append(UringFixedFileState(**{
                    **s.__dict__,
                    "slot_fixed_flag": False,
                    "closing_phase": 3,
                }))
            else:
                next_states.append(UringFixedFileState(**{
                    **s.__dict__,
                    "slot_fixed_flag": False,
                    "kernel_fixed_table_fd": 0 if s.slot_fixed_flag else s.kernel_fixed_table_fd,
                    "closing_phase": 3,
                }))

        # Transition 7: close_raw(fd) + recycle slot_idx to free_head_
        if s.closing_phase == 3:
            next_states.append(UringFixedFileState(**{
                **s.__dict__,
                "fd1_done": s.fd1_done or (s.slot_owner_fd == 1),
                "fd2_done": s.fd2_done or (s.slot_owner_fd == 2),
                "slot_owner_fd": 0,
                "closing_phase": 0,
            }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


@dataclass(frozen=True)
class UringMultishotState:
    sqe_active: bool = True         # Multishot SQE in-flight (F_MORE active)
    req_freed: bool = False         # InFlightReq freed back to pool
    closing: bool = False           # FdSlot close_fd() started
    cancel_sent: bool = False       # IORING_OP_ASYNC_CANCEL submitted
    fd_closed: bool = False         # SocketApi::close_raw() executed
    pbuf_available: bool = True     # PBUF_RING has free buffers
    need_enobufs_rearm: bool = False
    op_failed_on_enobufs: bool = False
    cqe_count: int = 0              # Bounded normal CQE count (<= 2)
    rearmed_once: bool = False


def run_uring_multishot_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for io_uring IORING_ACCEPT_MULTISHOT / IORING_RECV_MULTISHOT:
    F_MORE termination, -ENOBUFS auto-rearm on replenish_pbuf, and ASYNC_CANCEL close quiesce."""
    init = UringMultishotState()
    q: collections.deque[UringMultishotState] = collections.deque([init])
    visited: set[UringMultishotState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        if s.req_freed and s.sqe_active:
            return False, "UringMultishotNoFreeWhileMore", len(visited), transitions
        if s.fd_closed and s.sqe_active:
            return False, "UringMultishotCloseQuiesce", len(visited), transitions
        if s.op_failed_on_enobufs:
            return False, "UringMultishotNoFailOnEnobufs", len(visited), transitions

        next_states: list[UringMultishotState] = []

        # Transition 1: Multishot CQE arrives WITH IORING_CQE_F_MORE (more CQEs coming)
        if s.sqe_active and not s.req_freed and s.cqe_count < 2 and s.pbuf_available:
            next_states.append(UringMultishotState(**{
                **s.__dict__,
                "cqe_count": s.cqe_count + 1,
                "req_freed": True if mutation == "uring_mshot_free_req_while_more" else s.req_freed,
            }))

        # Transition 2: -ENOBUFS CQE arrives WITHOUT F_MORE (PBUF_RING exhausted)
        if s.sqe_active and not s.closing and not s.rearmed_once:
            if mutation == "uring_mshot_fail_op_on_enobufs":
                next_states.append(UringMultishotState(**{
                    **s.__dict__,
                    "sqe_active": False,
                    "req_freed": True,
                    "pbuf_available": False,
                    "op_failed_on_enobufs": True,
                }))
            else:
                next_states.append(UringMultishotState(**{
                    **s.__dict__,
                    "sqe_active": False,
                    "req_freed": True,
                    "pbuf_available": False,
                    "need_enobufs_rearm": True,
                }))

        # Transition 3: Upper layer calls replenish_pbuf() -> auto-rearms multishot SQE
        if s.need_enobufs_rearm and not s.closing and not s.sqe_active:
            next_states.append(UringMultishotState(**{
                **s.__dict__,
                "pbuf_available": True,
                "need_enobufs_rearm": False,
                "sqe_active": True,
                "req_freed": False,
                "rearmed_once": True,
            }))

        # Transition 4: close_fd() starts on T_reactor -> sets closing + submits ASYNC_CANCEL
        if not s.closing and not s.fd_closed:
            next_states.append(UringMultishotState(**{
                **s.__dict__,
                "closing": True,
                "cancel_sent": s.sqe_active,
            }))

        # Transition 5: Terminal CQE arrives WITHOUT IORING_CQE_F_MORE (after cancel or EOF)
        if s.sqe_active and (s.cancel_sent or s.cqe_count >= 1):
            next_states.append(UringMultishotState(**{
                **s.__dict__,
                "sqe_active": False,
                "cancel_sent": False,
                "req_freed": True,
            }))

        # Transition 6: close_fd() closes raw OS fd
        if s.closing and not s.fd_closed:
            if mutation == "uring_mshot_close_before_terminal_cqe":
                next_states.append(UringMultishotState(**{
                    **s.__dict__,
                    "fd_closed": True,
                }))
            elif not s.sqe_active:
                next_states.append(UringMultishotState(**{
                    **s.__dict__,
                    "fd_closed": True,
                }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# --- Model A: MultishotRecv + PBUF_RING full interactive state machine (RB-1..RB-5) ---
MSHOT_OP_NONE = 0
MSHOT_OP_MSHOT = 1       # slot.read_op with req_idx == kInvalidReq (multishot-owned)
MSHOT_OP_SINGLESHOT = 2  # slot.read_op with req_idx != kInvalidReq (single-shot-owned)

CQE_NONE = 0
CQE_DATA_MORE = 1
CQE_ENOBUFS = 2
CQE_ECANCELED_NOMORE = 3

MSHOT_Q_CAP = 2


@dataclass(frozen=True)
class UringMultishotPbufState:
    sqe_active: bool = True
    cancel_submitted: bool = False
    read_suspended: bool = False
    read_op: int = MSHOT_OP_NONE
    q_count: int = 0
    overflow_err: bool = False
    need_enobufs_rearm: bool = False
    pbuf_tail: int = 0
    enobufs_seen_tail: int = 0
    ring_registered: bool = True
    non_pbuf_op_active: bool = True  # Unrelated single-shot op with used_pbuf_ring=False, bgid=0
    pending_cqe: int = CQE_NONE
    # Bounded one-shot action budgets to keep exhaustive BFS finite & fast
    data_events: int = 0
    did_suspend: bool = False
    did_enobufs: bool = False
    did_singleshot: bool = False
    # Invariant violation latches
    stole_singleshot_op: bool = False
    silent_drop_gap: bool = False
    control_cqe_stalled: bool = False
    self_cancel_poisoned: bool = False
    enobufs_spin_rearm: bool = False
    unreg_orphaned_op: bool = False
    unreg_clobbered_non_pbuf: bool = False


def run_uring_multishot_pbuf_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for io_uring MultishotRecv + PBUF_RING interactions:
    RB-1 (slot.read_op req_idx == kInvalidReq guard), RB-2 (bounded ms.queue +
    should_defer_mshot_cqe + overflow_err fail-closed), RB-3 (was_self_cancelled
    suspend/resume re-arm), RB-4 (-ENOBUFS enobufs_seen_tail anti-spin), and
    RB-5 (unregister_pbuf_ring retiring armed ops & isolating bgid==0 non-pbuf ops)."""
    init = UringMultishotPbufState()
    q: collections.deque[UringMultishotPbufState] = collections.deque([init])
    visited: set[UringMultishotPbufState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        if s.stole_singleshot_op:
            return False, "MshotNoStealSingleShotOp", len(visited), transitions
        if s.silent_drop_gap:
            return False, "MshotFailClosedNoSilentGap", len(visited), transitions
        if s.control_cqe_stalled:
            return False, "MshotControlCqeNotStalled", len(visited), transitions
        if s.self_cancel_poisoned:
            return False, "MshotSelfCancelSwallowedAndRearmed", len(visited), transitions
        if s.enobufs_spin_rearm:
            return False, "MshotNoEnobufsSpinLivelock", len(visited), transitions
        if s.unreg_orphaned_op or (not s.ring_registered and (s.sqe_active or s.read_op == MSHOT_OP_MSHOT)):
            return False, "MshotUnregisterRetiresArmedOp", len(visited), transitions
        if s.unreg_clobbered_non_pbuf:
            return False, "MshotUnregisterPreservesNonPbufBgid0", len(visited), transitions

        next_states: list[UringMultishotPbufState] = []

        # Transition 1: Caller arms multishot-owned read_op (req_idx == kInvalidReq)
        if s.ring_registered and s.read_op == MSHOT_OP_NONE and not s.read_suspended:
            if s.q_count > 0:
                # Immediate drain from ms.queue
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "q_count": s.q_count - 1,
                }))
            elif s.overflow_err:
                # Fail-closed Error::overloaded returned immediately
                pass
            else:
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "read_op": MSHOT_OP_MSHOT,
                }))

        # Transition 2: Caller arms single-shot-owned read_op (req_idx != kInvalidReq) while mshot active
        if s.ring_registered and s.read_op == MSHOT_OP_NONE and not s.did_singleshot and not s.read_suspended:
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "read_op": MSHOT_OP_SINGLESHOT,
                "did_singleshot": True,
            }))

        # Transition 3: Single-shot read_op completes on its own CQE
        if s.read_op == MSHOT_OP_SINGLESHOT:
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "read_op": MSHOT_OP_NONE,
            }))

        # Transition 4: suspend_read() sets kSlotReadSuspended and submits ASYNC_CANCEL on active mshot SQE
        if s.ring_registered and not s.read_suspended and not s.did_suspend and s.sqe_active:
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "read_suspended": True,
                "cancel_submitted": True,
                "did_suspend": True,
            }))

        # Transition 5: resume_read() clears kSlotReadSuspended; re-arms if SQE already inactive
        if s.ring_registered and s.read_suspended:
            new_sqe = s.sqe_active
            new_q = s.q_count
            new_op = s.read_op
            if s.read_op == MSHOT_OP_MSHOT:
                if s.q_count > 0:
                    new_q = s.q_count - 1
                    new_op = MSHOT_OP_NONE
                elif not s.sqe_active and not s.need_enobufs_rearm and not s.overflow_err:
                    new_sqe = True
            elif not s.sqe_active and not s.need_enobufs_rearm and not s.overflow_err and s.q_count < (MSHOT_Q_CAP // 2):
                new_sqe = True
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "read_suspended": False,
                "sqe_active": new_sqe,
                "q_count": new_q,
                "read_op": new_op,
            }))

        # Transition 6: Kernel produces a CQE into CQ ring (when no pending CQE at head)
        if s.ring_registered and s.sqe_active and s.pending_cqe == CQE_NONE:
            # 6a: Normal data CQE with F_MORE (bounded to 3 data arrivals)
            if s.data_events < 3:
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "pending_cqe": CQE_DATA_MORE,
                    "data_events": s.data_events + 1,
                }))
            # 6b: -ENOBUFS CQE without F_MORE (bounded to once)
            if not s.did_enobufs:
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "pending_cqe": CQE_ENOBUFS,
                    "did_enobufs": True,
                }))
            # 6c: -ECANCELED CQE without F_MORE (when cancel_submitted is True)
            if s.cancel_submitted:
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "pending_cqe": CQE_ECANCELED_NOMORE,
                }))

        # Transition 7: poll_once() inspects CQ head with should_defer_mshot_cqe() and processes CQE
        if s.pending_cqe != CQE_NONE:
            cqe = s.pending_cqe
            is_control = cqe in (CQE_ENOBUFS, CQE_ECANCELED_NOMORE)
            # Check should_defer_mshot_cqe()
            if s.q_count >= MSHOT_Q_CAP and not s.overflow_err:
                if mutation == "uring_mshot_rb2_defer_blocks_control_cqe":
                    # Bug: omits control-CQE exemption, stalling -ENOBUFS / self-cancel -ECANCELED
                    if is_control:
                        next_states.append(UringMultishotPbufState(**{
                            **s.__dict__,
                            "control_cqe_stalled": True,
                        }))
                        for ns in next_states:
                            transitions += 1
                            if ns not in visited:
                                visited.add(ns)
                                q.append(ns)
                        continue
                elif not is_control and s.read_op == MSHOT_OP_NONE and not s.read_suspended:
                    # First-pass deferral: allow coroutine to drain ms.queue before consuming CQE
                    next_states.append(UringMultishotPbufState(**{
                        **s.__dict__,
                        "q_count": s.q_count - 1,
                    }))

            # Process CQE
            if cqe == CQE_ENOBUFS:
                # RB-4: -ENOBUFS (!has_more) snapshots pbuf_tail into enobufs_seen_tail
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "pending_cqe": CQE_NONE,
                    "sqe_active": False,
                    "cancel_submitted": False,
                    "need_enobufs_rearm": True,
                    "enobufs_seen_tail": s.pbuf_tail,
                }))
            elif cqe == CQE_ECANCELED_NOMORE:
                # RB-3: capture was_self_cancelled BEFORE clearing cancel_submitted
                was_self_cancelled = (
                    False if mutation == "uring_mshot_rb3_lose_was_self_cancelled" else s.cancel_submitted
                )
                if was_self_cancelled:
                    new_sqe = False
                    new_q = s.q_count
                    new_op = s.read_op
                    if not s.read_suspended and s.read_op == MSHOT_OP_MSHOT:
                        if s.q_count > 0:
                            new_q = s.q_count - 1
                            new_op = MSHOT_OP_NONE
                        elif not s.need_enobufs_rearm and not s.overflow_err:
                            new_sqe = True
                    next_states.append(UringMultishotPbufState(**{
                        **s.__dict__,
                        "pending_cqe": CQE_NONE,
                        "sqe_active": new_sqe,
                        "cancel_submitted": False,
                        "q_count": new_q,
                        "read_op": new_op,
                    }))
                else:
                    # Bug path when was_self_cancelled was lost: poisons healthy read_op / queue
                    next_states.append(UringMultishotPbufState(**{
                        **s.__dict__,
                        "pending_cqe": CQE_NONE,
                        "sqe_active": False,
                        "cancel_submitted": False,
                        "self_cancel_poisoned": True,
                    }))
            elif cqe == CQE_DATA_MORE:
                if s.overflow_err:
                    # Fail-closed: discard subsequent CQEs while overflow_err is latched
                    next_states.append(UringMultishotPbufState(**{
                        **s.__dict__,
                        "pending_cqe": CQE_NONE,
                    }))
                else:
                    # RB-1: fast delivery ONLY to multishot-owned read_op (req_idx == kInvalidReq)
                    can_fast_deliver = (
                        not s.read_suspended
                        and s.q_count == 0
                        and (
                            s.read_op == MSHOT_OP_MSHOT
                            or (mutation == "uring_mshot_rb1_steal_singleshot_op" and s.read_op == MSHOT_OP_SINGLESHOT)
                        )
                    )
                    if can_fast_deliver:
                        stole = (s.read_op == MSHOT_OP_SINGLESHOT)
                        next_states.append(UringMultishotPbufState(**{
                            **s.__dict__,
                            "pending_cqe": CQE_NONE,
                            "read_op": MSHOT_OP_NONE,
                            "stole_singleshot_op": s.stole_singleshot_op or stole,
                        }))
                    elif s.q_count < MSHOT_Q_CAP:
                        new_q = s.q_count + 1
                        new_cancel = s.cancel_submitted or (new_q >= (MSHOT_Q_CAP // 2))
                        next_states.append(UringMultishotPbufState(**{
                            **s.__dict__,
                            "pending_cqe": CQE_NONE,
                            "q_count": new_q,
                            "cancel_submitted": new_cancel,
                        }))
                    else:
                        # Queue full: RB-2 fail-closed latches overflow_err
                        if mutation == "uring_mshot_rb2_silent_drop_on_overflow":
                            next_states.append(UringMultishotPbufState(**{
                                **s.__dict__,
                                "pending_cqe": CQE_NONE,
                                "silent_drop_gap": True,
                            }))
                        else:
                            next_states.append(UringMultishotPbufState(**{
                                **s.__dict__,
                                "pending_cqe": CQE_NONE,
                                "overflow_err": True,
                                "cancel_submitted": True,
                            }))

        # Transition 8: replenish_pbuf() advances pbuf_tail
        if s.ring_registered and s.need_enobufs_rearm and s.pbuf_tail == s.enobufs_seen_tail:
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "pbuf_tail": s.pbuf_tail + 1,
            }))

        # Transition 9: rearm_enobufs() on poll_once()
        if s.ring_registered and s.need_enobufs_rearm and not s.sqe_active and not s.overflow_err and not s.read_suspended:
            if mutation == "uring_mshot_rb4_rearm_without_tail_advance":
                # Bug: omits (ps->tail == ms.enobufs_seen_tail) guard -> 100% CPU spin livelock
                spin = (s.pbuf_tail == s.enobufs_seen_tail)
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "need_enobufs_rearm": False,
                    "sqe_active": True,
                    "enobufs_spin_rearm": s.enobufs_spin_rearm or spin,
                }))
            elif s.pbuf_tail != s.enobufs_seen_tail:
                next_states.append(UringMultishotPbufState(**{
                    **s.__dict__,
                    "need_enobufs_rearm": False,
                    "sqe_active": True,
                }))

        # Transition 10: unregister_pbuf_ring(bgid == 0)
        if s.ring_registered and s.pending_cqe == CQE_NONE:
            retire_mshot_op = (mutation != "uring_mshot_rb5_orphan_op_on_unregister")
            clobber_non_pbuf = (mutation == "uring_mshot_rb5_clobber_bgid0_non_pbuf_op")
            new_op = MSHOT_OP_NONE if (retire_mshot_op and s.read_op == MSHOT_OP_MSHOT) else s.read_op
            next_states.append(UringMultishotPbufState(**{
                **s.__dict__,
                "ring_registered": False,
                "sqe_active": False,
                "cancel_submitted": False,
                "q_count": 0,
                "read_op": new_op,
                "non_pbuf_op_active": False if clobber_non_pbuf else s.non_pbuf_op_active,
                "unreg_orphaned_op": (not retire_mshot_op) and (s.read_op == MSHOT_OP_MSHOT),
                "unreg_clobbered_non_pbuf": clobber_non_pbuf and s.non_pbuf_op_active,
            }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# --- Model B: IORING_OP_SEND_ZC dual-CQE (F_MORE + F_NOTIF) lifecycle state machine ---
@dataclass(frozen=True)
class UringSendZcState:
    op_state: int = ARMED
    expect_notif: bool = True       # True if kernel will emit secondary IORING_CQE_F_NOTIF
    primary_done: bool = False      # Primary CQE delivered
    notif_done: bool = False        # Secondary IORING_CQE_F_NOTIF delivered
    cqe_done: bool = False          # Terminal kernel CQE reached (safe to release user buffer)
    kernel_dma_active: bool = True  # NIC/kernel still holds zero-copy reference to user buffer
    cancel_queued: bool = False     # Cross-thread cancel CAS(armed->cancelled) pushed to cancel_head_
    cancel_unlinked: bool = False   # drain_cancel_queue() unlinked op from cancel_head_
    close_started: bool = False     # close_fd() started on T_reactor
    closed_by_fd: bool = False      # close_fd() won CAS(armed->completed)
    fd_closed: bool = False         # SocketApi::close_raw() executed
    req_freed: bool = False         # InFlightReq freed back to pool
    user_buf_freed: bool = False    # Coroutine resumed & user TX buffer released
    resumes: int = 0


def run_uring_send_zc_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for IORING_OP_SEND_ZC dual-CQE lifecycle:
    primary CQE (IORING_CQE_F_MORE) + secondary IORING_CQE_F_NOTIF (including out-of-order
    early NOTIF), concurrent cancel dual-end rendezvous, close_fd synchronous reap, and
    user-buffer DMA safety barrier."""
    inits = [
        UringSendZcState(expect_notif=True),
        UringSendZcState(expect_notif=False),
    ]
    q: collections.deque[UringSendZcState] = collections.deque(inits)
    visited: set[UringSendZcState] = set(inits)
    transitions = 0

    def retire_terminal(s: UringSendZcState) -> UringSendZcState:
        """Models retire_terminal_req() in io_uring_reactor.cc."""
        if s.closed_by_fd:
            return UringSendZcState(**{
                **s.__dict__,
                "cqe_done": True,
                "op_state": RETIRED,
                "req_freed": True,
                "user_buf_freed": True,
                "resumes": s.resumes + 1,
            })
        if s.op_state == ARMED:
            return UringSendZcState(**{
                **s.__dict__,
                "cqe_done": True,
                "op_state": RETIRED,
                "req_freed": True,
                "user_buf_freed": True,
                "resumes": s.resumes + 1,
            })
        if s.op_state == CANCELLED:
            if s.cancel_unlinked or mutation == "uring_send_zc_retire_before_cancel_unlink":
                return UringSendZcState(**{
                    **s.__dict__,
                    "cqe_done": True,
                    "op_state": RETIRED,
                    "req_freed": True,
                    "user_buf_freed": True,
                    "resumes": s.resumes + 1,
                })
            # Dual-end rendezvous: park with cqe_done=True until drain_cancel_queue() unlinks op
            return UringSendZcState(**{
                **s.__dict__,
                "cqe_done": True,
            })
        # Already retired (only reachable under double-retire mutation)
        return UringSendZcState(**{
            **s.__dict__,
            "cqe_done": True,
            "req_freed": True,
            "user_buf_freed": True,
            "resumes": s.resumes + 1,
        })

    while q:
        s = q.popleft()

        # Invariant 1: SendZcSingleResumeAndNoDoubleFree
        if s.resumes > 1 or (s.req_freed and not s.primary_done):
            return False, "SendZcSingleResumeAndNoDoubleFree", len(visited), transitions

        # Invariant 2: SendZcDualEndCancelRendezvous
        if s.user_buf_freed and s.cancel_queued and not s.cancel_unlinked:
            return False, "SendZcDualEndCancelRendezvous", len(visited), transitions

        # Invariant 3: SendZcCancelWaitsForNotif
        if s.user_buf_freed and s.cancel_unlinked and s.kernel_dma_active:
            return False, "SendZcCancelWaitsForNotif", len(visited), transitions

        # Invariant 4: SendZcCloseFdWaitsForNotif
        if s.fd_closed and (s.kernel_dma_active or not s.cqe_done):
            return False, "SendZcCloseFdWaitsForNotif", len(visited), transitions

        # Invariant 5: SendZcNoUserBufUafBeforeNotif
        if s.user_buf_freed and s.kernel_dma_active:
            return False, "SendZcNoUserBufUafBeforeNotif", len(visited), transitions

        next_states: list[UringSendZcState] = []

        # Transition 1: Cross-thread cancel CAS(ARMED -> CANCELLED) + push onto cancel_head_
        if s.op_state == ARMED and not s.closed_by_fd and not s.fd_closed:
            next_states.append(UringSendZcState(**{
                **s.__dict__,
                "op_state": CANCELLED,
                "cancel_queued": True,
            }))

        # Transition 2: drain_cancel_queue() unlinks op from cancel_head_
        if s.cancel_queued and not s.cancel_unlinked:
            if s.cqe_done:
                # Terminal CQE (including NOTIF if expected) already arrived -> safe to retire now
                next_states.append(UringSendZcState(**{
                    **s.__dict__,
                    "cancel_unlinked": True,
                    "op_state": RETIRED,
                    "req_freed": True,
                    "user_buf_freed": True,
                    "resumes": s.resumes + 1,
                }))
            elif mutation == "uring_send_zc_cancel_retire_before_notif" and s.primary_done and s.expect_notif and not s.notif_done:
                # Bug: retires op on cancel after primary CQE while NOTIF/DMA is still active
                next_states.append(UringSendZcState(**{
                    **s.__dict__,
                    "cancel_unlinked": True,
                    "op_state": RETIRED,
                    "req_freed": True,
                    "user_buf_freed": True,
                    "resumes": s.resumes + 1,
                }))
            else:
                # Kernel SQE / NOTIF still in flight: unlink and wait for terminal CQE
                next_states.append(UringSendZcState(**{
                    **s.__dict__,
                    "cancel_unlinked": True,
                }))

        # Transition 3: close_fd() starts on T_reactor (wins CAS if op still ARMED)
        if not s.close_started and not s.fd_closed:
            won_cas = (s.op_state == ARMED)
            next_states.append(UringSendZcState(**{
                **s.__dict__,
                "close_started": True,
                "closed_by_fd": won_cas,
                "op_state": COMPLETED if won_cas else s.op_state,
            }))

        # Transition 4: close_fd() finishes reap and closes raw OS fd
        if s.close_started and not s.fd_closed:
            if mutation == "uring_send_zc_close_fd_before_notif" and s.primary_done and s.expect_notif and not s.notif_done:
                # Bug: stops reaping after primary CQE without waiting for IORING_CQE_F_NOTIF
                next_states.append(UringSendZcState(**{
                    **s.__dict__,
                    "fd_closed": True,
                }))
            elif s.cqe_done:
                next_states.append(UringSendZcState(**{
                    **s.__dict__,
                    "fd_closed": True,
                }))

        # Transition 5: Primary SEND_ZC CQE arrives
        if not s.primary_done:
            dma_still_active = s.expect_notif and not s.notif_done
            s1 = UringSendZcState(**{
                **s.__dict__,
                "primary_done": True,
                "kernel_dma_active": dma_still_active,
            })
            if s.expect_notif and not s.notif_done:
                # Kernel set IORING_CQE_F_MORE -> MUST defer retirement until IORING_CQE_F_NOTIF
                if mutation == "uring_send_zc_retire_on_primary_with_more":
                    next_states.append(retire_terminal(s1))
                else:
                    next_states.append(s1)
            else:
                # No F_MORE (or early NOTIF already arrived) -> terminal now
                next_states.append(retire_terminal(s1))

        # Transition 6: Secondary IORING_CQE_F_NOTIF CQE arrives (may arrive before OR after primary)
        if s.expect_notif and not s.notif_done:
            s2 = UringSendZcState(**{
                **s.__dict__,
                "notif_done": True,
                "kernel_dma_active": False,
            })
            if s.primary_done:
                next_states.append(retire_terminal(s2))
            elif mutation == "uring_send_zc_double_retire_on_early_notif":
                # Bug: omits `if (req.primary_done)` guard on early NOTIF CQE
                next_states.append(retire_terminal(s2))
            else:
                next_states.append(s2)

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


LIFECYCLE_MUTATIONS = [
    ("double_resume", "SingleResume"),
    ("skip_unreg_barrier", "NoUafAfterRetire"),
    ("skip_cancel_enqueue", "NoLostCancel"),
    ("leak_accept_fd", "NoLeakedAcceptFd"),
    ("skip_dekker_wake", "NoWakeFnDeadlock"),
    ("close_kq_early", "LifetimeCTeardown"),
    ("clear_wake_after_cq_drain", "NoCqLostWakeup"),
]

CHANGELIST_MUTATIONS = [
    ("changelist_forward_scan_coalesce", "ChangelistFinalEnablePreserved"),
    ("changelist_overwrite_add_with_disable", "ChangelistFinalEnablePreserved"),
]

IOCP_MUTATIONS = [
    ("iocp_retire_before_kernel_packet", "IocpNoOverlappedUafOnCancel"),
    ("iocp_recycle_slot_early_on_close", "IocpNoSlotReuseBeforeKernelPacket"),
    ("iocp_leak_accept_sock", "IocpNoLeakedAcceptSock"),
]

URING_WAKE_MUTATIONS = [
    ("uring_drop_pre_enable_wake", "UringNoLostWakeOnDeferEnable"),
    ("uring_skip_msg_ring_dekker_recheck", "UringNoLostWakeOnDeferEnable"),
]

URING_FIXED_FILE_MUTATIONS = [
    ("uring_skip_fixed_file_clear_on_close", "UringFixedFileNoCrossSlot"),
]

URING_MULTISHOT_MUTATIONS = [
    ("uring_mshot_free_req_while_more", "UringMultishotNoFreeWhileMore"),
    ("uring_mshot_close_before_terminal_cqe", "UringMultishotCloseQuiesce"),
    ("uring_mshot_fail_op_on_enobufs", "UringMultishotNoFailOnEnobufs"),
]

URING_MULTISHOT_PBUF_MUTATIONS = [
    ("uring_mshot_rb1_steal_singleshot_op", "MshotNoStealSingleShotOp"),
    ("uring_mshot_rb2_silent_drop_on_overflow", "MshotFailClosedNoSilentGap"),
    ("uring_mshot_rb2_defer_blocks_control_cqe", "MshotControlCqeNotStalled"),
    ("uring_mshot_rb3_lose_was_self_cancelled", "MshotSelfCancelSwallowedAndRearmed"),
    ("uring_mshot_rb4_rearm_without_tail_advance", "MshotNoEnobufsSpinLivelock"),
    ("uring_mshot_rb5_orphan_op_on_unregister", "MshotUnregisterRetiresArmedOp"),
    ("uring_mshot_rb5_clobber_bgid0_non_pbuf_op", "MshotUnregisterPreservesNonPbufBgid0"),
]

URING_SEND_ZC_MUTATIONS = [
    ("uring_send_zc_retire_on_primary_with_more", "SendZcNoUserBufUafBeforeNotif"),
    ("uring_send_zc_close_fd_before_notif", "SendZcCloseFdWaitsForNotif"),
    ("uring_send_zc_cancel_retire_before_notif", "SendZcCancelWaitsForNotif"),
    ("uring_send_zc_retire_before_cancel_unlink", "SendZcDualEndCancelRendezvous"),
    ("uring_send_zc_double_retire_on_early_notif", "SendZcSingleResumeAndNoDoubleFree"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS verifier for modules/net lifecycle")
    parser.add_argument("--self-test", action="store_true", help="Run baseline + 30 mutation tests")
    args = parser.parse_args()

    total_states = 0
    total_trans = 0
    t0 = time.monotonic()

    for kind in ("accept", "accept_uds", "recv_from"):
        ok, tag, states, trans = run_bfs("none", op_kind=kind)
        total_states += states
        total_trans += trans
        if not ok:
            print(f"FAIL: baseline[{kind}] violated {tag} (states={states}, transitions={trans})", file=sys.stderr)
            return 1

    cok, ctag, cstates, ctrans = run_changelist_bfs("none")
    total_states += cstates
    total_trans += ctrans
    if not cok:
        print(f"FAIL: changelist baseline violated {ctag} (states={cstates}, transitions={ctrans})", file=sys.stderr)
        return 1

    iok, itag, istates, itrans = run_iocp_proactor_bfs("none")
    total_states += istates
    total_trans += itrans
    if not iok:
        print(f"FAIL: iocp baseline violated {itag} (states={istates}, transitions={itrans})", file=sys.stderr)
        return 1

    uwok, uwtag, uwstates, uwtrans = run_uring_modern_wake_bfs("none")
    total_states += uwstates
    total_trans += uwtrans
    if not uwok:
        print(f"FAIL: uring_modern_wake baseline violated {uwtag} (states={uwstates}, transitions={uwtrans})", file=sys.stderr)
        return 1

    ufok, uftag, ufstates, uftrans = run_uring_fixed_file_bfs("none")
    total_states += ufstates
    total_trans += uftrans
    if not ufok:
        print(f"FAIL: uring_fixed_file baseline violated {uftag} (states={ufstates}, transitions={uftrans})", file=sys.stderr)
        return 1

    umok, umtag, umstates, umtrans = run_uring_multishot_bfs("none")
    total_states += umstates
    total_trans += umtrans
    if not umok:
        print(f"FAIL: uring_multishot baseline violated {umtag} (states={umstates}, transitions={umtrans})", file=sys.stderr)
        return 1

    mpok, mptag, mpstates, mptrans = run_uring_multishot_pbuf_bfs("none")
    total_states += mpstates
    total_trans += mptrans
    if not mpok:
        print(f"FAIL: uring_multishot_pbuf baseline violated {mptag} (states={mpstates}, transitions={mptrans})", file=sys.stderr)
        return 1

    zcok, zctag, zcstates, zctrans = run_uring_send_zc_bfs("none")
    total_states += zcstates
    total_trans += zctrans
    dt = time.monotonic() - t0
    if not zcok:
        print(f"FAIL: uring_send_zc baseline violated {zctag} (states={zcstates}, transitions={zctrans})", file=sys.stderr)
        return 1

    print(
        f"PASS: baseline verified (accept+accept_uds+recv_from+changelist+iocp+uring_wake+uring_fixed_file+"
        f"uring_multishot+uring_multishot_pbuf+uring_send_zc: "
        f"{total_states} states, {total_trans} transitions, {dt:.3f}s)"
    )

    if args.self_test:
        for mut, expected_tag in LIFECYCLE_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_bfs(mut, op_kind="accept")
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in CHANGELIST_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_changelist_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in IOCP_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_iocp_proactor_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_WAKE_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_modern_wake_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_FIXED_FILE_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_fixed_file_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_MULTISHOT_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_multishot_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_MULTISHOT_PBUF_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_multishot_pbuf_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_SEND_ZC_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_send_zc_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
