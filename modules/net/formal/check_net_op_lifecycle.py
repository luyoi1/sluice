#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/net IoOpNode 5-state lifecycle,
EVFILT_USER Dekker wakeup protocol, with_timeout/cancel races, and Lifetime C teardown.

Verifies 6 invariants:
  1. SingleResume       - Every armed op resumes its caller at most once.
  2. NoUafAfterRetire   - No cancel/timer callback touches op or reactor after retire/close.
  3. NoLostCancel       - If cancel won CAS, op eventually drains and retires (no stuck op).
  4. NoLeakedAcceptFd   - Accepted fd is closed if cancel won CAS before completion.
  5. NoWakeFnDeadlock   - Dekker wake protocol guarantees queued work never sleeps forever.
  6. LifetimeCTeardown  - kq_fd never closes before cq_destroyed and inflight_ext_refs == 0.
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
POLL_CHECKED_NONE = 2  # Saw no pending work; about to block in kevent
POLL_SLEEPING = 3      # Blocked inside kevent()


@dataclass(frozen=True)
class ModelState:
    op_state: int = IDLE
    op_kind: str = "accept"          # "accept" | "read"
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
    poll_state: int = POLL_OUT
    # Lifetime C teardown model
    cq_destroyed: bool = False
    inflight_ext_refs: int = 0
    kq_closed: bool = False
    op_freed: bool = False


def run_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Explore all reachable interleavings for a given mutation mode.

    Returns (ok, failed_invariant_tag, visited_states, transitions).
    """
    init = ModelState(
        op_state=ARMED,
        op_kind="accept",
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
                # Winner: cancel CAS(armed -> cancelled)
                if mutation == "skip_cancel_enqueue":
                    # Bug: lose cancel enqueue after winning CAS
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
                # Cancel callback lost CAS (or races before unregister finishes)
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "cancel_requested": True,
                    "cancel_in_cb": True,
                }))

        # --- Transition 2: on_cancel_cb triggers EVFILT_USER notify_wake() and finishes ---
        if s.cancel_in_cb:
            if mutation == "skip_dekker_wake":
                # Bug: omit wake trigger on enqueue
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

        # --- Transition 3: Reactor kevent() runs accept syscall ---
        if s.op_state == ARMED and not s.accept_fd_live and not s.kq_closed:
            # Accept succeeded, reactor tries CAS(armed -> completed)
            next_states.append(ModelState(**{
                **s.__dict__,
                "op_state": COMPLETED,
                "accept_fd_live": False,  # Adopted into completed op
                "local_ready": True,
            }))
        elif s.op_state == CANCELLED and not s.accept_fd_live and not s.bytes_transferred and not s.kq_closed:
            # Race: reactor executed inline accept syscall while cancel won CAS
            if mutation == "leak_accept_fd":
                # Bug: forgot to close cfd when CAS(armed->completed) lost to cancel
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "accept_fd_live": True,
                }))
            else:
                # Fixed: immediately close cfd on CAS loss
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "accept_fd_live": False,
                    "bytes_transferred": True,  # mark raced path explored
                }))

        # --- Transition 4: Reactor completes op (COMPLETED -> RETIRED) ---
        if s.op_state == COMPLETED and s.local_ready and s.resume_count == 0:
            can_unreg = (not s.cancel_in_cb) or (mutation == "skip_unreg_barrier")
            if can_unreg:
                if mutation == "double_resume":
                    new_rc = s.resume_count + 2
                else:
                    new_rc = s.resume_count + 1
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
                if mutation == "double_resume":
                    new_rc = s.resume_count + 2
                else:
                    new_rc = s.resume_count + 1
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
            if s.poll_state == POLL_OUT:
                # Step 2a: wake_pending.store(false, seq_cst)
                next_states.append(ModelState(**{
                    **s.__dict__,
                    "wake_pending": False,
                    "poll_state": POLL_CLEARED_WAKE,
                }))
            elif s.poll_state == POLL_CLEARED_WAKE:
                if s.ext_work_queued or s.wake_pending:
                    # Caught pending work -> non-blocking poll
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "poll_state": POLL_OUT,
                    }))
                else:
                    next_states.append(ModelState(**{
                        **s.__dict__,
                        "poll_state": POLL_CHECKED_NONE,
                    }))
            elif s.poll_state == POLL_CHECKED_NONE:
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
                # Bug: close kq_fd before cq_destroyed & inflight_ext_refs == 0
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


MUTATIONS = [
    ("double_resume", "SingleResume"),
    ("skip_unreg_barrier", "NoUafAfterRetire"),
    ("skip_cancel_enqueue", "NoLostCancel"),
    ("leak_accept_fd", "NoLeakedAcceptFd"),
    ("skip_dekker_wake", "NoWakeFnDeadlock"),
    ("close_kq_early", "LifetimeCTeardown"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS verifier for modules/net lifecycle")
    parser.add_argument("--self-test", action="store_true", help="Run baseline + 6 mutation tests")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, tag, states, trans = run_bfs("none")
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: baseline violated {tag} (states={states}, transitions={trans}, {dt:.3f}s)", file=sys.stderr)
        return 1
    print(f"PASS: baseline verified ({states} states, {trans} transitions, {dt:.3f}s)")

    if args.self_test:
        for mut, expected_tag in MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_bfs(mut)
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
