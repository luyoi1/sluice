#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/net IoOpNode 5-state lifecycle,
EVFILT_USER Dekker wakeup protocol, C slc_cq_t lost-wakeup prevention, kqueue
changelist backward coalescing, with_timeout/cancel races, and Lifetime C teardown.

Verifies 8 invariants:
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


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS verifier for modules/net lifecycle")
    parser.add_argument("--self-test", action="store_true", help="Run baseline + 12 mutation tests")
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
    dt = time.monotonic() - t0
    if not iok:
        print(f"FAIL: iocp baseline violated {itag} (states={istates}, transitions={itrans})", file=sys.stderr)
        return 1

    print(
        f"PASS: baseline verified (accept+accept_uds+recv_from+changelist+iocp: "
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

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
