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
from dataclasses import dataclass, replace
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


# --- Model C: Epoll Persistent EPOLLET | EPOLLRDHUP edge-cache state machine (v1.4.0) ---
@dataclass(frozen=True)
class EpollPersistentEtState:
    kernel_buf: int = 0             # Unread bytes chunks in kernel socket rx buffer (0, 1, 2)
    peer_eof: bool = False          # Peer closed write half (EPOLLRDHUP edge)
    edge_latched_in: bool = False   # Kernel EPOLLET EPOLLIN edge pending delivery via epoll_wait
    edge_latched_rdhup: bool = False
    cached_read_ready: bool = False # FdSlot::reserved[1] & kEdgeReadReady
    cached_rdhup: bool = False      # FdSlot::reserved[1] & kEdgeRdhup
    read_suspended: bool = False    # FdSlot::flags & kSlotReadSuspended
    op_armed: bool = False          # slot.read_op != nullptr waiting for data/EOF
    poll_sleeping: bool = False     # Blocked in epoll_wait(-1)
    ctl_mods: int = 0               # Steady-state epoll_ctl(MOD) calls (must remain 0!)
    # Bounded one-shot budgets
    arrivals: int = 0
    did_suspend: bool = False
    did_eof: bool = False
    # Violation latches
    lost_partial_read: bool = False
    lost_arm_cached_edge: bool = False
    lost_suspend_edge: bool = False
    lost_resume_edge: bool = False
    lost_rdhup_eof: bool = False


def run_epoll_persistent_et_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for persistent EPOLLET | EPOLLRDHUP with FdSlot::reserved[1]
    edge-readiness caching: partial-read non-clearing, suspend/resume edge preservation,
    EPOLLRDHUP EOF wake, and zero steady-state epoll_ctl(MOD)."""
    init = EpollPersistentEtState()
    q: collections.deque[EpollPersistentEtState] = collections.deque([init])
    visited: set[EpollPersistentEtState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        if s.lost_partial_read:
            return False, "EpollEtNoLostReadOnPartialDrain", len(visited), transitions
        if s.lost_arm_cached_edge:
            return False, "EpollEtArmUsesCachedEdge", len(visited), transitions
        if s.lost_suspend_edge:
            return False, "EpollEtNoLostEdgeDuringSuspend", len(visited), transitions
        if s.lost_resume_edge:
            return False, "EpollEtResumeChecksCachedEdge", len(visited), transitions
        if s.lost_rdhup_eof:
            return False, "EpollEtRdhupWakesReader", len(visited), transitions
        if s.ctl_mods > 0:
            return False, "EpollEtSteadyStateZeroCtlMod", len(visited), transitions

        next_states: list[EpollPersistentEtState] = []

        # Transition 1: Kernel receives data chunk (EPOLLET fires ONLY on 0 -> >0 transition!)
        if s.arrivals < 2 and s.kernel_buf < 2 and not s.peer_eof:
            edge_fire = (s.kernel_buf == 0)
            next_states.append(EpollPersistentEtState(**{
                **s.__dict__,
                "kernel_buf": s.kernel_buf + 1,
                "edge_latched_in": s.edge_latched_in or edge_fire,
                "arrivals": s.arrivals + 1,
            }))

        # Transition 2: Peer closes write half -> kernel latches EPOLLRDHUP edge once
        if not s.peer_eof and not s.did_eof:
            next_states.append(EpollPersistentEtState(**{
                **s.__dict__,
                "peer_eof": True,
                "did_eof": True,
                "edge_latched_rdhup": True,
            }))

        # Transition 3: epoll_wait delivers latched edges into FdSlot::reserved[1] cache
        if s.edge_latched_in or s.edge_latched_rdhup:
            in_ev = s.edge_latched_in
            rdhup_ev = s.edge_latched_rdhup
            new_cached_in = s.cached_read_ready
            new_cached_rdhup = s.cached_rdhup
            lost_susp = False
            lost_rdhup = False

            if in_ev:
                if s.read_suspended and mutation == "epoll_et_drop_edge_during_suspend":
                    # Bug: drops EPOLLIN edge while suspended instead of caching kEdgeReadReady
                    lost_susp = True
                else:
                    new_cached_in = True

            if rdhup_ev:
                if mutation == "epoll_et_ignore_rdhup_eof":
                    # Bug: ignores EPOLLRDHUP edge flag
                    lost_rdhup = True
                else:
                    new_cached_rdhup = True

            # If op_armed and !read_suspended, reactor immediately dispatches recv_nonblock()
            if s.op_armed and not s.read_suspended and (new_cached_in or new_cached_rdhup):
                if s.kernel_buf > 0:
                    # Partial read consumes 1 chunk; if kernel_buf still > 0, did NOT see EAGAIN!
                    rem = s.kernel_buf - 1
                    if rem > 0 and mutation == "epoll_et_clear_edge_on_partial_read":
                        # Bug: clears kEdgeReadReady on partial read without EAGAIN
                        next_states.append(EpollPersistentEtState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "edge_latched_in": False,
                            "edge_latched_rdhup": False,
                            "cached_read_ready": False,
                            "cached_rdhup": new_cached_rdhup,
                            "op_armed": False,
                            "poll_sleeping": False,
                            "lost_partial_read": True,
                        }))
                    else:
                        next_states.append(EpollPersistentEtState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "edge_latched_in": False,
                            "edge_latched_rdhup": False,
                            "cached_read_ready": True if rem > 0 else False,
                            "cached_rdhup": new_cached_rdhup,
                            "op_armed": False,
                            "poll_sleeping": False,
                            "lost_suspend_edge": s.lost_suspend_edge or lost_susp,
                            "lost_rdhup_eof": s.lost_rdhup_eof or lost_rdhup,
                        }))
                elif new_cached_rdhup:
                    # EOF observed cleanly
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "edge_latched_in": False,
                        "edge_latched_rdhup": False,
                        "cached_read_ready": False,
                        "cached_rdhup": True,
                        "op_armed": False,
                        "poll_sleeping": False,
                    }))
                else:
                    # Spurious wake: recv_nonblock returned EAGAIN -> clear kEdgeReadReady
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "edge_latched_in": False,
                        "edge_latched_rdhup": False,
                        "cached_read_ready": False,
                        "cached_rdhup": new_cached_rdhup,
                        "poll_sleeping": False,
                    }))
            else:
                next_states.append(EpollPersistentEtState(**{
                    **s.__dict__,
                    "edge_latched_in": False,
                    "edge_latched_rdhup": False,
                    "cached_read_ready": new_cached_in,
                    "cached_rdhup": new_cached_rdhup,
                    "poll_sleeping": False,
                    "lost_suspend_edge": s.lost_suspend_edge or lost_susp,
                    "lost_rdhup_eof": s.lost_rdhup_eof or lost_rdhup,
                }))

        # Transition 4: Caller arms read_op via arm_op()
        if not s.op_armed and not s.poll_sleeping:
            extra_mod = 1 if mutation == "epoll_et_mod_every_arm" else 0
            if not s.read_suspended and (s.cached_read_ready or s.cached_rdhup):
                if mutation == "epoll_et_skip_edge_cache_on_arm":
                    # Bug: ignores cached kEdgeReadReady and parks in epoll_wait
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "op_armed": True,
                        "ctl_mods": s.ctl_mods + extra_mod,
                        "lost_arm_cached_edge": True,
                    }))
                elif s.kernel_buf > 0:
                    rem = s.kernel_buf - 1
                    if rem > 0 and mutation == "epoll_et_clear_edge_on_partial_read":
                        next_states.append(EpollPersistentEtState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "cached_read_ready": False,
                            "ctl_mods": s.ctl_mods + extra_mod,
                            "lost_partial_read": True,
                        }))
                    else:
                        next_states.append(EpollPersistentEtState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "cached_read_ready": True if rem > 0 else False,
                            "ctl_mods": s.ctl_mods + extra_mod,
                        }))
                elif s.cached_rdhup:
                    # Immediate EOF delivery
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "ctl_mods": s.ctl_mods + extra_mod,
                    }))
                else:
                    # EAGAIN clears cached edge bit and arms op
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "cached_read_ready": False,
                        "op_armed": True,
                        "ctl_mods": s.ctl_mods + extra_mod,
                    }))
            else:
                next_states.append(EpollPersistentEtState(**{
                    **s.__dict__,
                    "op_armed": True,
                    "ctl_mods": s.ctl_mods + extra_mod,
                }))

        # Transition 5: suspend_read() sets kSlotReadSuspended (no epoll_ctl needed in persistent ET!)
        if not s.read_suspended and not s.did_suspend and not s.poll_sleeping:
            next_states.append(EpollPersistentEtState(**{
                **s.__dict__,
                "read_suspended": True,
                "did_suspend": True,
            }))

        # Transition 6: resume_read() clears kSlotReadSuspended and checks cached edge bits
        if s.read_suspended and not s.poll_sleeping:
            if s.op_armed and (s.cached_read_ready or s.cached_rdhup):
                if mutation == "epoll_et_no_dispatch_on_resume":
                    # Bug: clears suspended flag without dispatching cached edge
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "lost_resume_edge": True,
                    }))
                elif s.kernel_buf > 0:
                    rem = s.kernel_buf - 1
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "kernel_buf": rem,
                        "cached_read_ready": True if rem > 0 else False,
                        "op_armed": False,
                    }))
                else:
                    next_states.append(EpollPersistentEtState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "op_armed": False,
                    }))
            else:
                next_states.append(EpollPersistentEtState(**{
                    **s.__dict__,
                    "read_suspended": False,
                }))

        # Transition 7: Reactor sleeps in epoll_wait(-1) when op_armed and no cached/latched edge
        if s.op_armed and not s.poll_sleeping and not s.edge_latched_in and not s.edge_latched_rdhup:
            if not s.read_suspended and not s.cached_read_ready and not s.cached_rdhup:
                next_states.append(EpollPersistentEtState(**{
                    **s.__dict__,
                    "poll_sleeping": True,
                }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# --- Model D: Linux 6.7+ IORING_OP_FUTEX_WAIT cross-process Net+IPC wake (v1.4.0 Contract A) ---
FUTEX_IDLE = 0
FUTEX_WAIT_ARMED = 1      # Consumer set waiter bit in wake_seq (odd)
FUTEX_RECHECKED = 2       # Consumer re-checked is_ready() == False
FUTEX_SQE_SUBMITTED = 3   # IORING_OP_FUTEX_WAIT SQE submitted to kernel
FUTEX_KERNEL_SLEEPING = 4 # Kernel verified *addr == expected_val and parked in futex bucket
FUTEX_CQE_EAGAIN = 5      # Kernel saw *addr != expected_val -> returned -EAGAIN CQE
FUTEX_CQE_WOKEN = 6       # Producer FUTEX_WAKE woke the SQE -> CQE res=0
FUTEX_CQE_CANCELED = 7    # ASYNC_CANCEL terminated SQE -> CQE res=-ECANCELED
FUTEX_DONE = 8


@dataclass(frozen=True)
class UringFutexWaitState:
    phase: int = FUTEX_IDLE
    wake_seq: int = 0               # Shared ShmRingHeader::producer_wake_seq (even=no waiter, odd=waiter)
    expected_val: int = 0           # Value passed to IORING_OP_FUTEX_WAIT SQE
    data_ready: bool = False        # Producer committed frame into ShmRing
    producer_done: bool = False     # Producer completed commit + wake check
    used_private_flag: bool = False # Bug: FUTEX2_PRIVATE set on cross-process shared futex
    cancel_requested: bool = False  # Cross-thread / close cancel requested
    cancel_submitted: bool = False  # IORING_OP_ASYNC_CANCEL submitted
    op_freed: bool = False
    resumes: int = 0
    eagain_retries: int = 0
    # Violation latches
    failed_on_eagain: bool = False
    eagain_spin_livelock: bool = False


def run_uring_futex_wait_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for Linux 6.7+ IORING_OP_FUTEX_WAIT (opcode 51, FUTEX2_SIZE_U32,
    non-private) unified Net+IPC wakeup with Dekker waiter-bit handshake, -EAGAIN re-check,
    and concurrent ASYNC_CANCEL."""
    init = UringFutexWaitState()
    q: collections.deque[UringFutexWaitState] = collections.deque([init])
    visited: set[UringFutexWaitState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant 1: UringFutexSingleResume
        if s.resumes > 1:
            return False, "UringFutexSingleResume", len(visited), transitions
        # Invariant 2: UringFutexNoUafBeforeCancelCqe
        if s.op_freed and s.phase in (FUTEX_SQE_SUBMITTED, FUTEX_KERNEL_SLEEPING):
            return False, "UringFutexNoUafBeforeCancelCqe", len(visited), transitions
        # Invariant 3: UringFutexCrossProcessNonPrivate
        if s.phase == FUTEX_KERNEL_SLEEPING and s.producer_done and s.data_ready and s.used_private_flag:
            return False, "UringFutexCrossProcessNonPrivate", len(visited), transitions
        # Invariant 4: UringFutexDekkerNoLostWake
        if s.phase == FUTEX_KERNEL_SLEEPING and s.producer_done and s.data_ready and not s.cancel_requested:
            return False, "UringFutexDekkerNoLostWake", len(visited), transitions
        # Invariant 5: UringFutexEagainRechecksNotFails
        if s.failed_on_eagain:
            return False, "UringFutexEagainRechecksNotFails", len(visited), transitions
        # Invariant 6: UringFutexUsesPostArmExpectedVal
        if s.eagain_spin_livelock:
            return False, "UringFutexUsesPostArmExpectedVal", len(visited), transitions

        next_states: list[UringFutexWaitState] = []

        # Transition 1: Producer commits frame to ShmRing + seq_cst fence + checks (wake_seq & 1)
        if not s.producer_done:
            if (s.wake_seq & 1) != 0:
                # Waiter bit is set: increment wake_seq (clears bit 0, advances epoch) + FUTEX_WAKE (shared)
                new_seq = s.wake_seq + 1
                wakes_kernel = (s.phase == FUTEX_KERNEL_SLEEPING) and (not s.used_private_flag)
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "data_ready": True,
                    "producer_done": True,
                    "wake_seq": new_seq,
                    "phase": FUTEX_CQE_WOKEN if wakes_kernel else s.phase,
                }))
            else:
                # No waiter bit observed -> skip FUTEX_WAKE syscall (fast path)
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "data_ready": True,
                    "producer_done": True,
                }))

        # Transition 2: Consumer arms waiter bit via CAS(even -> odd) + trailing seq_cst
        if s.phase == FUTEX_IDLE and not s.cancel_requested:
            post_val = (s.wake_seq | 1)
            exp_val = (s.wake_seq & ~1) if mutation == "uring_futex_stale_expected_val" else post_val
            next_states.append(UringFutexWaitState(**{
                **s.__dict__,
                "phase": FUTEX_WAIT_ARMED,
                "wake_seq": post_val,
                "expected_val": exp_val,
            }))

        # Transition 3: Consumer Dekker re-check is_ready() BEFORE submitting IORING_OP_FUTEX_WAIT
        if s.phase == FUTEX_WAIT_ARMED:
            if s.data_ready and mutation != "uring_futex_skip_is_ready_after_arm_bit":
                # Data already visible -> clear waiter bit and complete immediately without SQE!
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_DONE,
                    "wake_seq": s.wake_seq & ~1,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                }))
            else:
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_RECHECKED,
                }))

        # Transition 4: Consumer submits IORING_OP_FUTEX_WAIT(addr=&wake_seq, val=expected_val, flags)
        if s.phase == FUTEX_RECHECKED:
            use_priv = (mutation == "uring_futex_use_private_flag")
            next_states.append(UringFutexWaitState(**{
                **s.__dict__,
                "phase": FUTEX_SQE_SUBMITTED,
                "used_private_flag": use_priv,
            }))

        # Transition 5: Kernel evaluates *addr == expected_val atomically in futex hash bucket
        if s.phase == FUTEX_SQE_SUBMITTED:
            if s.wake_seq == s.expected_val:
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_KERNEL_SLEEPING,
                }))
            else:
                # Race: wake_seq changed before kernel parked -> kernel returns -EAGAIN CQE
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_CQE_EAGAIN,
                }))

        # Transition 6: Reactor handles -EAGAIN CQE (re-check is_ready() or re-arm, NEVER fail!)
        if s.phase == FUTEX_CQE_EAGAIN:
            if mutation == "uring_futex_fail_op_on_eagain":
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_DONE,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                    "failed_on_eagain": True,
                }))
            elif s.data_ready or s.cancel_requested:
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_DONE,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                }))
            elif s.eagain_retries >= 1:
                # Still spinning on -EAGAIN with no data change (e.g. stale expected_val bug)
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "eagain_spin_livelock": True,
                }))
            else:
                # Retry cleanly from FUTEX_IDLE
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "phase": FUTEX_IDLE,
                    "eagain_retries": s.eagain_retries + 1,
                }))

        # Transition 7: Cross-thread cancel requested while SQE in flight
        if not s.cancel_requested and s.phase in (FUTEX_SQE_SUBMITTED, FUTEX_KERNEL_SLEEPING):
            if mutation == "uring_futex_retire_before_cancel_cqe":
                # Bug: frees IoOpNode immediately before kernel -ECANCELED CQE arrives
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "cancel_requested": True,
                    "op_freed": True,
                    "resumes": s.resumes + 1,
                }))
            else:
                next_states.append(UringFutexWaitState(**{
                    **s.__dict__,
                    "cancel_requested": True,
                    "cancel_submitted": True,
                }))

        # Transition 8: Kernel delivers -ECANCELED CQE for cancelled futex_wait SQE
        if s.cancel_submitted and s.phase in (FUTEX_SQE_SUBMITTED, FUTEX_KERNEL_SLEEPING):
            next_states.append(UringFutexWaitState(**{
                **s.__dict__,
                "phase": FUTEX_CQE_CANCELED,
                "cancel_submitted": False,
            }))

        # Transition 9: Reactor retires terminal CQE (FUTEX_CQE_WOKEN or FUTEX_CQE_CANCELED)
        if s.phase in (FUTEX_CQE_WOKEN, FUTEX_CQE_CANCELED):
            extra = 1 if (
                mutation == "uring_futex_double_resume_on_wake_cancel_race"
                and s.phase == FUTEX_CQE_WOKEN
                and s.cancel_requested
            ) else 0
            next_states.append(UringFutexWaitState(**{
                **s.__dict__,
                "phase": FUTEX_DONE,
                "op_freed": True,
                "resumes": s.resumes + 1 + extra,
            }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# --- Model E1: macOS/BSD kqueue Persistent EV_CLEAR + EV_EOF drain + suspend/resume ---
@dataclass(frozen=True)
class KqueuePersistentEvClearState:
    kq_registered: bool = False        # Lazy EV_ADD | EV_ENABLE | EV_CLEAR registered
    kq_deleted: bool = False           # EV_DELETE emitted on close_fd
    fd_closed: bool = False
    kernel_buf: int = 0                # Unread chunks in socket receive buffer (0..2)
    peer_eof: bool = False             # Peer sent FIN (EV_EOF)
    edge_latched_read: bool = False    # Pending EVFILT_READ edge in kqueue
    edge_latched_eof: bool = False     # Pending EV_EOF flag on EVFILT_READ
    cached_read_ready: bool = False    # FdSlot::reserved[0] & kKqEdgeReadReady
    cached_read_eof: bool = False      # FdSlot::reserved[0] & kKqEdgeReadEof
    op_armed: bool = False
    read_suspended: bool = False
    did_suspend: bool = False
    peer_sent: bool = False
    poll_sleeping: bool = False
    changelist_ops: int = 0            # Total kevent changelist ops emitted (steady-state must stay <= 1 before close)
    # Violation latches
    lost_partial_read: bool = False
    lost_arm_cached_edge: bool = False
    lost_suspend_edge: bool = False
    lost_resume_edge: bool = False
    dropped_data_on_eof: bool = False


def run_kqueue_persistent_ev_clear_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for macOS/BSD kqueue lazy persistent EV_ADD|EV_ENABLE|EV_CLEAR,
    FdSlot::reserved[0] edge caching, EV_EOF drain-before-EOF, suspend_read/resume_read,
    close_fd EV_DELETE, and steady-state zero-changelist invariant."""
    init = KqueuePersistentEvClearState()
    q: collections.deque[KqueuePersistentEvClearState] = collections.deque([init])
    visited: set[KqueuePersistentEvClearState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant 1: KqueueEvClearNoLostReadOnPartialDrain
        if s.lost_partial_read or (
            s.poll_sleeping and s.op_armed and not s.read_suspended and s.kernel_buf > 0 and not s.edge_latched_read
        ):
            return False, "KqueueEvClearNoLostReadOnPartialDrain", len(visited), transitions
        # Invariant 2: KqueueEvClearArmUsesCachedEdge
        if s.lost_arm_cached_edge:
            return False, "KqueueEvClearArmUsesCachedEdge", len(visited), transitions
        # Invariant 3: KqueueEvClearNoLostEdgeDuringSuspend
        if s.lost_suspend_edge:
            return False, "KqueueEvClearNoLostEdgeDuringSuspend", len(visited), transitions
        # Invariant 4: KqueueEvClearResumeChecksCachedEdge
        if s.lost_resume_edge:
            return False, "KqueueEvClearResumeChecksCachedEdge", len(visited), transitions
        # Invariant 5: KqueueEvClearDrainBeforeEof
        if s.dropped_data_on_eof:
            return False, "KqueueEvClearDrainBeforeEof", len(visited), transitions
        # Invariant 6: KqueueEvClearDeleteOnClose
        if s.fd_closed and s.kq_registered and not s.kq_deleted:
            return False, "KqueueEvClearDeleteOnClose", len(visited), transitions
        # Invariant 7: KqueueEvClearSteadyStateZeroChangelist
        if not s.fd_closed and s.changelist_ops > 1:
            return False, "KqueueEvClearSteadyStateZeroChangelist", len(visited), transitions

        next_states: list[KqueuePersistentEvClearState] = []

        # Transition 1: Peer sends 2 chunks of data (sets EVFILT_READ edge if registered)
        if not s.fd_closed and not s.peer_sent and not s.peer_eof:
            next_states.append(KqueuePersistentEvClearState(**{
                **s.__dict__,
                "kernel_buf": 2,
                "peer_sent": True,
                "edge_latched_read": s.kq_registered,
            }))

        # Transition 2: Peer closes write side (FIN -> EV_EOF with remaining kernel_buf as ev.data)
        if not s.fd_closed and not s.peer_eof:
            next_states.append(KqueuePersistentEvClearState(**{
                **s.__dict__,
                "peer_eof": True,
                "edge_latched_read": s.edge_latched_read or (s.kq_registered and s.kernel_buf > 0),
                "edge_latched_eof": s.kq_registered,
            }))

        # Transition 3: kevent() delivers EV_CLEAR event (resets kernel edge latch)
        if not s.fd_closed and s.kq_registered and (s.edge_latched_read or s.edge_latched_eof):
            ev_read = s.edge_latched_read
            ev_eof = s.edge_latched_eof
            ev_data = s.kernel_buf

            new_cached_read = s.cached_read_ready
            new_cached_eof = s.cached_read_eof
            lost_susp = False

            if ev_eof:
                new_cached_eof = True
                if ev_data > 0:
                    if s.read_suspended and mutation == "kqueue_ev_clear_drop_edge_during_suspend":
                        lost_susp = True
                    else:
                        new_cached_read = True
            elif ev_read:
                if s.read_suspended and mutation == "kqueue_ev_clear_drop_edge_during_suspend":
                    lost_susp = True
                else:
                    new_cached_read = True

            if s.op_armed and not s.read_suspended and (new_cached_read or new_cached_eof):
                if ev_eof and s.kernel_buf > 0 and mutation == "kqueue_ev_clear_eof_drops_buffered_data":
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "edge_latched_read": False,
                        "edge_latched_eof": False,
                        "cached_read_ready": False,
                        "cached_read_eof": True,
                        "op_armed": False,
                        "poll_sleeping": False,
                        "dropped_data_on_eof": True,
                    }))
                elif s.kernel_buf > 0:
                    rem = s.kernel_buf - 1
                    if rem > 0 and mutation == "kqueue_ev_clear_clear_edge_on_partial_read":
                        next_states.append(KqueuePersistentEvClearState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "edge_latched_read": False,
                            "edge_latched_eof": False,
                            "cached_read_ready": False,
                            "cached_read_eof": new_cached_eof,
                            "op_armed": False,
                            "poll_sleeping": False,
                            "lost_partial_read": True,
                        }))
                    else:
                        next_states.append(KqueuePersistentEvClearState(**{
                            **s.__dict__,
                            "kernel_buf": rem,
                            "edge_latched_read": False,
                            "edge_latched_eof": False,
                            "cached_read_ready": True if rem > 0 else False,
                            "cached_read_eof": new_cached_eof,
                            "op_armed": False,
                            "poll_sleeping": False,
                            "lost_suspend_edge": s.lost_suspend_edge or lost_susp,
                        }))
                elif new_cached_eof:
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "edge_latched_read": False,
                        "edge_latched_eof": False,
                        "cached_read_ready": False,
                        "cached_read_eof": True,
                        "op_armed": False,
                        "poll_sleeping": False,
                    }))
                else:
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "edge_latched_read": False,
                        "edge_latched_eof": False,
                        "cached_read_ready": False,
                        "cached_read_eof": new_cached_eof,
                        "poll_sleeping": False,
                    }))
            else:
                next_states.append(KqueuePersistentEvClearState(**{
                    **s.__dict__,
                    "edge_latched_read": False,
                    "edge_latched_eof": False,
                    "cached_read_ready": new_cached_read,
                    "cached_read_eof": new_cached_eof,
                    "poll_sleeping": False,
                    "lost_suspend_edge": s.lost_suspend_edge or lost_susp,
                }))

        # Transition 4: arm_op() (lazy EV_ADD|EV_ENABLE|EV_CLEAR on first arm; 0 changelist ops thereafter)
        if not s.fd_closed and not s.op_armed and not s.poll_sleeping:
            if not s.kq_registered:
                next_states.append(KqueuePersistentEvClearState(**{
                    **s.__dict__,
                    "kq_registered": True,
                    "op_armed": True,
                    "read_suspended": False,
                    "edge_latched_read": s.kernel_buf > 0,
                    "edge_latched_eof": s.peer_eof,
                    "changelist_ops": s.changelist_ops + 1,
                }))
            else:
                extra_cl = 1 if mutation == "kqueue_ev_clear_rearm_every_io" else 0
                if s.cached_read_ready or s.cached_read_eof:
                    if mutation == "kqueue_ev_clear_skip_edge_cache_on_arm":
                        next_states.append(KqueuePersistentEvClearState(**{
                            **s.__dict__,
                            "op_armed": True,
                            "read_suspended": False,
                            "changelist_ops": s.changelist_ops + extra_cl,
                            "lost_arm_cached_edge": True,
                        }))
                    elif s.kernel_buf > 0:
                        rem = s.kernel_buf - 1
                        if rem > 0 and mutation == "kqueue_ev_clear_clear_edge_on_partial_read":
                            next_states.append(KqueuePersistentEvClearState(**{
                                **s.__dict__,
                                "kernel_buf": rem,
                                "cached_read_ready": False,
                                "read_suspended": False,
                                "changelist_ops": s.changelist_ops + extra_cl,
                                "lost_partial_read": True,
                            }))
                        else:
                            next_states.append(KqueuePersistentEvClearState(**{
                                **s.__dict__,
                                "kernel_buf": rem,
                                "cached_read_ready": True if rem > 0 else False,
                                "read_suspended": False,
                                "changelist_ops": s.changelist_ops + extra_cl,
                            }))
                    elif s.cached_read_eof:
                        next_states.append(KqueuePersistentEvClearState(**{
                            **s.__dict__,
                            "read_suspended": False,
                            "changelist_ops": s.changelist_ops + extra_cl,
                        }))
                    else:
                        next_states.append(KqueuePersistentEvClearState(**{
                            **s.__dict__,
                            "cached_read_ready": False,
                            "op_armed": True,
                            "read_suspended": False,
                            "changelist_ops": s.changelist_ops + extra_cl,
                        }))
                else:
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "op_armed": True,
                        "read_suspended": False,
                        "changelist_ops": s.changelist_ops + extra_cl,
                    }))

        # Transition 5: suspend_read() (0 changelist ops; keeps EV_CLEAR registered)
        if not s.fd_closed and not s.read_suspended and not s.did_suspend and not s.poll_sleeping:
            next_states.append(KqueuePersistentEvClearState(**{
                **s.__dict__,
                "read_suspended": True,
                "did_suspend": True,
            }))

        # Transition 6: resume_read() checks cached edge bits
        if not s.fd_closed and s.read_suspended and not s.poll_sleeping:
            if s.op_armed and (s.cached_read_ready or s.cached_read_eof):
                if mutation == "kqueue_ev_clear_no_dispatch_on_resume":
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "lost_resume_edge": True,
                    }))
                elif s.kernel_buf > 0:
                    rem = s.kernel_buf - 1
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "kernel_buf": rem,
                        "cached_read_ready": True if rem > 0 else False,
                        "op_armed": False,
                    }))
                else:
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "read_suspended": False,
                        "op_armed": False,
                    }))
            else:
                next_states.append(KqueuePersistentEvClearState(**{
                    **s.__dict__,
                    "read_suspended": False,
                }))

        # Transition 7: Reactor sleeps in kevent() when armed and no cached/latched edge
        if not s.fd_closed and s.kq_registered and s.op_armed and not s.poll_sleeping:
            if not s.edge_latched_read and not s.edge_latched_eof:
                if not s.read_suspended and not s.cached_read_ready and not s.cached_read_eof:
                    next_states.append(KqueuePersistentEvClearState(**{
                        **s.__dict__,
                        "poll_sleeping": True,
                    }))

        # Transition 8: close_fd() emits EV_DELETE for registered filters and clears edge cache
        if not s.fd_closed and not s.poll_sleeping and s.kq_registered:
            do_del = (mutation != "kqueue_ev_clear_skip_delete_on_close")
            next_states.append(KqueuePersistentEvClearState(**{
                **s.__dict__,
                "fd_closed": True,
                "kq_deleted": do_del,
                "op_armed": False,
                "cached_read_ready": False,
                "cached_read_eof": False,
                "edge_latched_read": False,
                "edge_latched_eof": False,
                "changelist_ops": s.changelist_ops + (1 if do_del else 0),
            }))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# --- Model E2: Win32 IOCP Preallocated Dense Swap-Remove wait_writable Active Table ---
INVALID_POS = -1


@dataclass(frozen=True)
class IocpDenseTableState:
    active: tuple[int, ...] = ()               # Dense active array of slot indices (subset of {0, 1, 2})
    pos: tuple[int, int, int] = (INVALID_POS, INVALID_POS, INVALID_POS)
    armed: tuple[bool, bool, bool] = (False, False, False)
    ops_done: int = 0


def run_iocp_dense_wait_writable_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS verifier for Win32 IOCP O(wait_writable_count) dense swap-remove table
    across arbitrary arm / complete / cancel / close interleavings."""
    init = IocpDenseTableState()
    q: collections.deque[IocpDenseTableState] = collections.deque([init])
    visited: set[IocpDenseTableState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant: exact bijection between active[], pos[], and armed[]
        if len(s.active) != sum(1 for a in s.armed if a):
            return False, "IocpDenseTableBijection", len(visited), transitions
        if len(set(s.active)) != len(s.active):
            return False, "IocpDenseTableBijection", len(visited), transitions
        for idx, sidx in enumerate(s.active):
            if not s.armed[sidx] or s.pos[sidx] != idx:
                return False, "IocpDenseTableBijection", len(visited), transitions
        for sidx in range(3):
            if not s.armed[sidx] and s.pos[sidx] != INVALID_POS:
                return False, "IocpDenseTableBijection", len(visited), transitions

        if s.ops_done >= 5:
            continue

        next_states: list[IocpDenseTableState] = []

        # Arm wait_writable on any unarmed slot
        for sidx in range(3):
            if not s.armed[sidx]:
                new_active = s.active + (sidx,)
                new_pos = list(s.pos)
                new_pos[sidx] = len(s.active)
                new_armed = list(s.armed)
                new_armed[sidx] = True
                next_states.append(IocpDenseTableState(
                    active=new_active,
                    pos=(new_pos[0], new_pos[1], new_pos[2]),
                    armed=(new_armed[0], new_armed[1], new_armed[2]),
                    ops_done=s.ops_done + 1,
                ))

        # Remove wait_writable (complete / cancel / close) on any armed slot via swap-with-last
        for sidx in range(3):
            if s.armed[sidx]:
                p = s.pos[sidx]
                act = list(s.active)
                new_pos = list(s.pos)
                new_armed = list(s.armed)
                new_armed[sidx] = False
                new_pos[sidx] = INVALID_POS
                last_idx = len(act) - 1
                if p != last_idx:
                    moved = act[last_idx]
                    act[p] = moved
                    if mutation != "iocp_dense_swap_missing_pos_update":
                        new_pos[moved] = p
                act.pop()
                next_states.append(IocpDenseTableState(
                    active=tuple(act),
                    pos=(new_pos[0], new_pos[1], new_pos[2]),
                    armed=(new_armed[0], new_armed[1], new_armed[2]),
                    ops_done=s.ops_done + 1,
                ))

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

EPOLL_ET_MUTATIONS = [
    ("epoll_et_clear_edge_on_partial_read", "EpollEtNoLostReadOnPartialDrain"),
    ("epoll_et_skip_edge_cache_on_arm", "EpollEtArmUsesCachedEdge"),
    ("epoll_et_drop_edge_during_suspend", "EpollEtNoLostEdgeDuringSuspend"),
    ("epoll_et_no_dispatch_on_resume", "EpollEtResumeChecksCachedEdge"),
    ("epoll_et_ignore_rdhup_eof", "EpollEtRdhupWakesReader"),
    ("epoll_et_mod_every_arm", "EpollEtSteadyStateZeroCtlMod"),
]

URING_FUTEX_WAIT_MUTATIONS = [
    ("uring_futex_use_private_flag", "UringFutexCrossProcessNonPrivate"),
    ("uring_futex_skip_is_ready_after_arm_bit", "UringFutexDekkerNoLostWake"),
    ("uring_futex_fail_op_on_eagain", "UringFutexEagainRechecksNotFails"),
    ("uring_futex_retire_before_cancel_cqe", "UringFutexNoUafBeforeCancelCqe"),
    ("uring_futex_stale_expected_val", "UringFutexUsesPostArmExpectedVal"),
    ("uring_futex_double_resume_on_wake_cancel_race", "UringFutexSingleResume"),
]

KQUEUE_EV_CLEAR_MUTATIONS = [
    ("kqueue_ev_clear_clear_edge_on_partial_read", "KqueueEvClearNoLostReadOnPartialDrain"),
    ("kqueue_ev_clear_skip_edge_cache_on_arm", "KqueueEvClearArmUsesCachedEdge"),
    ("kqueue_ev_clear_drop_edge_during_suspend", "KqueueEvClearNoLostEdgeDuringSuspend"),
    ("kqueue_ev_clear_no_dispatch_on_resume", "KqueueEvClearResumeChecksCachedEdge"),
    ("kqueue_ev_clear_eof_drops_buffered_data", "KqueueEvClearDrainBeforeEof"),
    ("kqueue_ev_clear_skip_delete_on_close", "KqueueEvClearDeleteOnClose"),
    ("kqueue_ev_clear_rearm_every_io", "KqueueEvClearSteadyStateZeroChangelist"),
]

IOCP_DENSE_TABLE_MUTATIONS = [
    ("iocp_dense_swap_missing_pos_update", "IocpDenseTableBijection"),
]


@dataclass(frozen=True)
class UringUdpMshotState:
    mshot_active: bool = True
    mshot_slot_freed: bool = False
    closing: bool = False
    op_armed: bool = True
    enobufs_pending_in_cq: bool = False
    need_enobufs_rearm: bool = False
    tail_advanced: bool = False
    pbuf_in_kernel: int = 2
    pbuf_queued: int = 0
    pbuf_user: int = 0
    fallback_singleshot: bool = False
    eopnotsupp_retries: int = 0
    oob_read_occurred: bool = False
    trunc_swallowed: bool = False


def run_uring_udp_mshot_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Exhaustive BFS for UDP IORING_OP_RECVMSG + IORING_RECV_MULTISHOT + PBUF_RING (MshotRecvmsgUdp)."""
    TOTAL_PBUFS = 2
    QUEUE_CAP = 1

    init = UringUdpMshotState()
    q = collections.deque([init])
    visited = {init}
    transitions = 0

    def can_rearm_enobufs(s: UringUdpMshotState) -> bool:
        if not (
            s.need_enobufs_rearm
            and not s.mshot_active
            and not s.closing
            and not s.mshot_slot_freed
            and not s.fallback_singleshot
        ):
            return False
        if mutation == "uring_udp_mshot_delayed_enobufs_deadlock":
            # Old buggy guard: only checks ps->tail != enobufs_seen_tail (tail_advanced),
            # deadlocking when delayed -ENOBUFS is reaped after all pbufs were already returned.
            return s.tail_advanced and s.pbuf_in_kernel > 0
        # Fixed guard: ps->tail != enobufs_seen_tail || (ps->tail - ps->consumed) > 0
        return (s.tail_advanced or s.pbuf_in_kernel > 0) and s.pbuf_in_kernel > 0

    def check_invariants(s: UringUdpMshotState) -> Optional[str]:
        if s.pbuf_in_kernel + s.pbuf_queued + s.pbuf_user != TOTAL_PBUFS:
            return "MshotUdpPbufConservation"
        if s.need_enobufs_rearm and s.mshot_active:
            return "MshotUdpEnobufsClearsActive"
        if s.trunc_swallowed:
            return "MshotUdpTruncFlagPreserved"
        if s.oob_read_occurred:
            return "MshotUdpOverflowSafeHdrBounds"
        if s.eopnotsupp_retries >= 2:
            return "MshotUdpEopnotsuppFallbacksSingleShot"
        if s.mshot_slot_freed and s.mshot_active:
            return "MshotUdpCloseQuiescesBeforeFree"
        # Delayed -ENOBUFS liveness invariant: if all pbufs are back in kernel (user=0, queued=0)
        # while need_enobufs_rearm is latched, rearm MUST be enabled (otherwise permanent deadlock).
        if (
            s.need_enobufs_rearm
            and not s.mshot_active
            and not s.closing
            and not s.mshot_slot_freed
            and not s.fallback_singleshot
            and s.pbuf_user == 0
            and s.pbuf_queued == 0
            and s.pbuf_in_kernel == TOTAL_PBUFS
            and not can_rearm_enobufs(s)
        ):
            return "MshotUdpNoDelayedEnobufsDeadlock"
        return None

    while q:
        s = q.popleft()
        viol = check_invariants(s)
        if viol is not None:
            return False, viol, len(visited), transitions

        nexts: list[UringUdpMshotState] = []

        # 1. CQE(F_MORE + F_BUFFER) -> NORMAL datagram
        if s.mshot_active and not s.enobufs_pending_in_cq and not s.mshot_slot_freed and s.pbuf_in_kernel > 0:
            if s.closing:
                # Closing slot discards CQE and must replenish bid (0 pbuf leak).
                if mutation == "uring_udp_mshot_leak_oob_or_cancel_bid":
                    nexts.append(replace(s, pbuf_in_kernel=s.pbuf_in_kernel - 1))
                else:
                    nexts.append(s)
            elif s.op_armed and s.pbuf_queued == 0:
                nexts.append(
                    replace(
                        s,
                        op_armed=False,
                        pbuf_in_kernel=s.pbuf_in_kernel - 1,
                        pbuf_user=s.pbuf_user + 1,
                    )
                )
            elif s.pbuf_queued < QUEUE_CAP:
                nexts.append(
                    replace(
                        s,
                        pbuf_in_kernel=s.pbuf_in_kernel - 1,
                        pbuf_queued=s.pbuf_queued + 1,
                    )
                )
            else:
                # Queue full: UDP drops datagram and immediately replenishes bid.
                if mutation == "uring_udp_mshot_leak_oob_or_cancel_bid":
                    nexts.append(replace(s, pbuf_in_kernel=s.pbuf_in_kernel - 1))
                else:
                    nexts.append(s)

        # 2. CQE(F_MORE + F_BUFFER) -> TRUNCATED datagram (MSG_TRUNC or payloadlen > avail)
        if s.mshot_active and not s.enobufs_pending_in_cq and not s.mshot_slot_freed and not s.closing and s.pbuf_in_kernel > 0:
            if mutation == "uring_udp_mshot_swallow_truncation":
                nexts.append(replace(s, trunc_swallowed=True))
            elif s.op_armed and s.pbuf_queued == 0:
                nexts.append(
                    replace(
                        s,
                        op_armed=False,
                        pbuf_in_kernel=s.pbuf_in_kernel - 1,
                        pbuf_user=s.pbuf_user + 1,
                    )
                )

        # 3. CQE(F_MORE + F_BUFFER) -> OOB_HDR_DROP (malformed namelen/controllen overflow)
        if s.mshot_active and not s.enobufs_pending_in_cq and not s.mshot_slot_freed and s.pbuf_in_kernel > 0:
            if mutation == "uring_udp_mshot_unchecked_hdr_offset":
                nexts.append(replace(s, oob_read_occurred=True))
            elif mutation == "uring_udp_mshot_leak_oob_or_cancel_bid":
                nexts.append(replace(s, pbuf_in_kernel=s.pbuf_in_kernel - 1))
            else:
                # Safely rejected and bid replenished immediately.
                nexts.append(s)

        # 4a. Kernel posts -ENOBUFS (F_MORE=0) into CQ ring when pbuf_in_kernel == 0.
        #     It may sit in the CQ ring while an earlier reap batch returns pbufs to the kernel!
        if s.mshot_active and not s.enobufs_pending_in_cq and not s.mshot_slot_freed and not s.closing and s.pbuf_in_kernel == 0:
            nexts.append(replace(s, enobufs_pending_in_cq=True))

        # 4b. Reactor reaps pending -ENOBUFS CQE from CQ ring (possibly AFTER user returned pbufs).
        if s.enobufs_pending_in_cq and not s.mshot_slot_freed and not s.closing:
            if mutation == "uring_udp_mshot_enobufs_keeps_active":
                nexts.append(
                    replace(
                        s,
                        enobufs_pending_in_cq=False,
                        need_enobufs_rearm=True,
                        tail_advanced=False,
                    )
                )
            else:
                nexts.append(
                    replace(
                        s,
                        mshot_active=False,
                        enobufs_pending_in_cq=False,
                        need_enobufs_rearm=True,
                        tail_advanced=False,
                    )
                )

        # 5. User releases pbuf back to PBUF_RING (replenish_pbuf)
        if s.pbuf_user > 0:
            nexts.append(
                replace(
                    s,
                    pbuf_user=s.pbuf_user - 1,
                    pbuf_in_kernel=s.pbuf_in_kernel + 1,
                    tail_advanced=True if s.need_enobufs_rearm else s.tail_advanced,
                )
            )

        # 6. Lazy rearm after -ENOBUFS
        if can_rearm_enobufs(s):
            nexts.append(
                replace(
                    s,
                    mshot_active=True,
                    need_enobufs_rearm=False,
                    tail_advanced=False,
                )
            )

        # 7. User arms next async_recv_udp_pbuf (pops queued event or arms)
        if not s.op_armed and not s.closing and not s.mshot_slot_freed:
            if s.pbuf_queued > 0:
                nexts.append(
                    replace(
                        s,
                        pbuf_queued=s.pbuf_queued - 1,
                        pbuf_user=s.pbuf_user + 1,
                    )
                )
            else:
                nexts.append(replace(s, op_armed=True))

        # 8. CQE(-EOPNOTSUPP, F_MORE=0) -> downgrade to single-shot
        if s.mshot_active and not s.enobufs_pending_in_cq and not s.mshot_slot_freed and not s.closing and not s.fallback_singleshot:
            if mutation == "uring_udp_mshot_eopnotsupp_no_fallback":
                nexts.append(
                    replace(
                        s,
                        mshot_active=True,
                        eopnotsupp_retries=min(2, s.eopnotsupp_retries + 1),
                    )
                )
            else:
                nexts.append(
                    replace(
                        s,
                        mshot_active=False,
                        fallback_singleshot=True,
                        eopnotsupp_retries=min(2, s.eopnotsupp_retries + 1),
                    )
                )

        # 9. Concurrent cancel of armed user op (keeps multishot SQE healthy)
        if s.op_armed and not s.closing:
            nexts.append(replace(s, op_armed=False))

        # 10. Concurrent close_fd: drain queued pbufs, quiesce !F_MORE before freeing slot
        if not s.closing and not s.mshot_slot_freed:
            returned_q = s.pbuf_queued
            if mutation == "uring_udp_mshot_close_uaf_while_more":
                nexts.append(
                    replace(
                        s,
                        closing=True,
                        op_armed=False,
                        mshot_slot_freed=True,
                        pbuf_queued=0,
                        pbuf_in_kernel=s.pbuf_in_kernel + returned_q,
                    )
                )
            else:
                nexts.append(
                    replace(
                        s,
                        closing=True,
                        op_armed=False,
                        mshot_slot_freed=(not s.mshot_active),
                        pbuf_queued=0,
                        pbuf_in_kernel=s.pbuf_in_kernel + returned_q,
                    )
                )

        # 11. Terminal !F_MORE CQE arrives for closing slot -> safe to free slot
        if s.closing and s.mshot_active and not s.mshot_slot_freed:
            nexts.append(replace(s, mshot_active=False, enobufs_pending_in_cq=False, mshot_slot_freed=True))

        for nxt in nexts:
            transitions += 1
            if nxt not in visited:
                visited.add(nxt)
                q.append(nxt)

    return True, None, len(visited), transitions


URING_UDP_MSHOT_MUTATIONS = [
    ("uring_udp_mshot_leak_oob_or_cancel_bid", "MshotUdpPbufConservation"),
    ("uring_udp_mshot_enobufs_keeps_active", "MshotUdpEnobufsClearsActive"),
    ("uring_udp_mshot_swallow_truncation", "MshotUdpTruncFlagPreserved"),
    ("uring_udp_mshot_unchecked_hdr_offset", "MshotUdpOverflowSafeHdrBounds"),
    ("uring_udp_mshot_eopnotsupp_no_fallback", "MshotUdpEopnotsuppFallbacksSingleShot"),
    ("uring_udp_mshot_close_uaf_while_more", "MshotUdpCloseQuiescesBeforeFree"),
    ("uring_udp_mshot_delayed_enobufs_deadlock", "MshotUdpNoDelayedEnobufsDeadlock"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS verifier for modules/net lifecycle")
    parser.add_argument("--self-test", action="store_true", help="Run baseline + 57 mutation tests")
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
    if not zcok:
        print(f"FAIL: uring_send_zc baseline violated {zctag} (states={zcstates}, transitions={zctrans})", file=sys.stderr)
        return 1

    etok, ettag, etstates, ettrans = run_epoll_persistent_et_bfs("none")
    total_states += etstates
    total_trans += ettrans
    if not etok:
        print(f"FAIL: epoll_persistent_et baseline violated {ettag} (states={etstates}, transitions={ettrans})", file=sys.stderr)
        return 1

    fwok, fwtag, fwstates, fwtrans = run_uring_futex_wait_bfs("none")
    total_states += fwstates
    total_trans += fwtrans
    if not fwok:
        print(f"FAIL: uring_futex_wait baseline violated {fwtag} (states={fwstates}, transitions={fwtrans})", file=sys.stderr)
        return 1

    kqok, kqtag, kqstates, kqtrans = run_kqueue_persistent_ev_clear_bfs("none")
    total_states += kqstates
    total_trans += kqtrans
    if not kqok:
        print(f"FAIL: kqueue_persistent_ev_clear baseline violated {kqtag} (states={kqstates}, transitions={kqtrans})", file=sys.stderr)
        return 1

    idok, idtag, idstates, idtrans = run_iocp_dense_wait_writable_bfs("none")
    total_states += idstates
    total_trans += idtrans
    if not idok:
        print(f"FAIL: iocp_dense_wait_writable baseline violated {idtag} (states={idstates}, transitions={idtrans})", file=sys.stderr)
        return 1

    udok, udtag, udstates, udtrans = run_uring_udp_mshot_bfs("none")
    total_states += udstates
    total_trans += udtrans
    dt = time.monotonic() - t0
    if not udok:
        print(f"FAIL: uring_udp_mshot baseline violated {udtag} (states={udstates}, transitions={udtrans})", file=sys.stderr)
        return 1

    print(
        f"PASS: baseline verified (accept+accept_uds+recv_from+changelist+iocp+uring_wake+uring_fixed_file+"
        f"uring_multishot+uring_multishot_pbuf+uring_send_zc+epoll_persistent_et+uring_futex_wait+"
        f"kqueue_persistent_ev_clear+iocp_dense_wait_writable+uring_udp_mshot: "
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

        for mut, expected_tag in EPOLL_ET_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_epoll_persistent_et_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_FUTEX_WAIT_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_futex_wait_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in KQUEUE_EV_CLEAR_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_kqueue_persistent_ev_clear_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in IOCP_DENSE_TABLE_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_iocp_dense_wait_writable_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected_tag:
                print(
                    f"FAIL: mutation '{mut}' expected {expected_tag}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

        for mut, expected_tag in URING_UDP_MSHOT_MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_uring_udp_mshot_bfs(mut)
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
