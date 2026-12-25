#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/coro_ext v1.3.0 combinators:

  S1: TimeoutAwaiter / WhenAny2Awaiter dual-branch quiesce barrier
  S2: buffered_ordered<MaxInflight> fixed-slot pool (in-order delivery + cancel drain)
  S3: batch_with_timeout partial-batch flush + timer quiesce
  S4: retry_with_backoff attempt bound + permit/timer zero-leak under cancel

Verifies safety and zero-leak invariants across all reachable interleavings,
plus 8 deliberate mutations (--self-test) that must each be caught.
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Callable, Optional


# ============================================================================
# S1: TimeoutAwaiter / WhenAny2Awaiter dual-branch quiesce barrier
# ============================================================================

S1_NONE = 0
S1_FIRST = 1
S1_SECOND = 2
S1_CANCEL = 3

# Branch A (child task) states
A_IDLE = 0
A_LAUNCHED = 1
A_IN_CB = 2
A_DONE = 3

# Branch B (timer or second task) states
B_IDLE = 0
B_ARMED = 1
B_IN_CB = 2
B_CANCELLED = 3
B_DONE = 4


@dataclass(frozen=True)
class QuiesceState:
    init_step: int = 0  # 0=arm_b, 1=launch_a, 2=drop_init, 3=done
    winner: int = S1_NONE
    a_state: int = A_IDLE
    b_state: int = B_IDLE
    timer_claimed: bool = False
    remaining: int = 1
    resume_count: int = 0
    awaiter_freed: bool = False
    ambient_fired: bool = False
    ambient_in_cb: bool = False
    reentrant_cancel: bool = False


def run_s1_quiesce(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    init = QuiesceState(remaining=0 if mutation == "mut_timeout_skip_initiator_unit" else 1)
    q: collections.deque[QuiesceState] = collections.deque([init])
    visited: set[QuiesceState] = {init}
    transitions = 0

    def is_terminal(s: QuiesceState) -> bool:
        return (
            s.init_step == 3
            and s.a_state in (A_IDLE, A_DONE)
            and s.b_state in (B_IDLE, B_CANCELLED, B_DONE)
            and not s.ambient_in_cb
            and s.awaiter_freed
        )

    def check(s: QuiesceState) -> Optional[str]:
        if s.reentrant_cancel:
            return "NoReentrantTimerCancel"
        if s.resume_count > 1 or s.remaining < 0:
            return "SingleResume"
        if s.awaiter_freed:
            if (
                s.init_step < 3
                or s.a_state in (A_LAUNCHED, A_IN_CB)
                or s.b_state in (B_ARMED, B_IN_CB)
                or s.ambient_in_cb
            ):
                return "NoUafAfterFree"
        if is_terminal(s):
            if s.remaining != 0:
                return "ZeroUnitLeak"
            if s.resume_count != 1:
                return "SingleResume"
        return None

    def drop_unit(rem: int, res: int) -> tuple[int, int]:
        nrem = rem - 1
        nres = res + (1 if nrem == 0 else 0)
        return nrem, nres

    def cancel_b(s: QuiesceState) -> QuiesceState:
        if s.b_state == B_IDLE or s.b_state in (B_CANCELLED, B_DONE):
            return s
        if mutation == "mut_timeout_reentrant_timer_cancel":
            if s.b_state == B_IN_CB:
                return QuiesceState(**{**s.__dict__, "reentrant_cancel": True})
            if s.b_state == B_ARMED:
                rem, res = drop_unit(s.remaining, s.resume_count)
                return QuiesceState(**{**s.__dict__, "b_state": B_CANCELLED, "remaining": rem, "resume_count": res})
            return s
        if s.timer_claimed:
            return s
        if s.b_state == B_IN_CB:
            return QuiesceState(**{**s.__dict__, "reentrant_cancel": True})
        if s.b_state == B_ARMED:
            rem, res = drop_unit(s.remaining, s.resume_count)
            return QuiesceState(
                **{
                    **s.__dict__,
                    "b_state": B_CANCELLED,
                    "timer_claimed": True,
                    "remaining": rem,
                    "resume_count": res,
                }
            )
        return s

    while q:
        s = q.popleft()
        err = check(s)
        if err is not None:
            return False, err, len(visited), transitions

        nxt: list[QuiesceState] = []

        # Initiator steps
        if s.init_step == 0:
            # Arm B (timer)
            nxt.append(
                QuiesceState(
                    **{
                        **s.__dict__,
                        "init_step": 1,
                        "b_state": B_ARMED,
                        "remaining": s.remaining + 1,
                    }
                )
            )
        elif s.init_step == 1:
            # Launch A if no winner yet; else skip launch
            if s.winner == S1_NONE:
                nxt.append(
                    QuiesceState(
                        **{
                            **s.__dict__,
                            "init_step": 2,
                            "a_state": A_LAUNCHED,
                            "remaining": s.remaining + 1,
                        }
                    )
                )
            else:
                nxt.append(QuiesceState(**{**s.__dict__, "init_step": 2}))
        elif s.init_step == 2:
            if mutation == "mut_timeout_skip_initiator_unit":
                # Initiator had no unit; mark done without decrementing
                nxt.append(QuiesceState(**{**s.__dict__, "init_step": 3}))
            else:
                rem, res = drop_unit(s.remaining, s.resume_count)
                nxt.append(
                    QuiesceState(
                        **{
                            **s.__dict__,
                            "init_step": 3,
                            "remaining": rem,
                            "resume_count": res,
                        }
                    )
                )

        # Ambient cancel fires (once, while link is still registered before resume/unregister)
        if not s.ambient_fired and s.resume_count == 0 and not s.awaiter_freed and s.init_step >= 1:
            nxt.append(
                QuiesceState(
                    **{
                        **s.__dict__,
                        "ambient_fired": True,
                        "ambient_in_cb": True,
                    }
                )
            )
        if s.ambient_in_cb:
            ns = s
            if ns.winner == S1_NONE:
                ns = QuiesceState(**{**ns.__dict__, "winner": S1_CANCEL})
            ns = cancel_b(ns)
            nxt.append(
                QuiesceState(
                    **{
                        **ns.__dict__,
                        "ambient_in_cb": False,
                    }
                )
            )

        # Branch A transitions
        if s.a_state == A_LAUNCHED:
            nxt.append(QuiesceState(**{**s.__dict__, "a_state": A_IN_CB}))
        elif s.a_state == A_IN_CB:
            ns = s
            if ns.winner == S1_NONE:
                ns = QuiesceState(**{**ns.__dict__, "winner": S1_FIRST})
            ns = cancel_b(ns)
            rem, res = drop_unit(ns.remaining, ns.resume_count)
            nxt.append(
                QuiesceState(
                    **{
                        **ns.__dict__,
                        "a_state": A_DONE,
                        "remaining": rem,
                        "resume_count": res,
                    }
                )
            )

        # Branch B (timer) transitions
        if s.b_state == B_ARMED:
            # Timer callback claims timer_claimed before entering callback (unless mutated)
            claimed = True if mutation != "mut_timeout_reentrant_timer_cancel" else False
            nxt.append(
                QuiesceState(
                    **{
                        **s.__dict__,
                        "b_state": B_IN_CB,
                        "timer_claimed": claimed,
                    }
                )
            )
        elif s.b_state == B_IN_CB:
            ns = s
            if ns.winner == S1_NONE:
                ns = QuiesceState(**{**ns.__dict__, "winner": S1_SECOND})
            rem, res = drop_unit(ns.remaining, ns.resume_count)
            nxt.append(
                QuiesceState(
                    **{
                        **ns.__dict__,
                        "b_state": B_DONE,
                        "remaining": rem,
                        "resume_count": res,
                    }
                )
            )

        # Caller resumes, unregisters ambient link (waits for ambient_in_cb==False), and frees awaiter
        if s.resume_count >= 1 and not s.ambient_in_cb and not s.awaiter_freed:
            nxt.append(QuiesceState(**{**s.__dict__, "awaiter_freed": True}))

        for ns in nxt:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# ============================================================================
# S2: buffered_ordered<MaxInflight=2> fixed-slot pool
# ============================================================================

SLOT_EMPTY = 0
SLOT_INFLIGHT = 1
SLOT_READY = 2


@dataclass(frozen=True)
class BufferedState:
    next_submit: int = 0     # 0..3 (total 3 items)
    next_deliver: int = 0    # 0..3
    s0_state: int = SLOT_EMPTY
    s0_seq: int = -1
    s1_state: int = SLOT_EMPTY
    s1_seq: int = -1
    parent_cancelled: bool = False
    pool_cancelled: bool = False
    pool_freed: bool = False
    out_of_order: bool = False
    double_complete: bool = False
    cancel_livelock: bool = False


def run_s2_buffered_ordered(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    total_items = 3
    init = BufferedState()
    q: collections.deque[BufferedState] = collections.deque([init])
    visited: set[BufferedState] = {init}
    transitions = 0

    def active_count(s: BufferedState) -> int:
        return (1 if s.s0_state == SLOT_INFLIGHT else 0) + (1 if s.s1_state == SLOT_INFLIGHT else 0)

    def is_terminal(s: BufferedState) -> bool:
        return s.pool_freed and s.s0_state != SLOT_INFLIGHT and s.s1_state != SLOT_INFLIGHT

    def check(s: BufferedState) -> Optional[str]:
        if s.out_of_order:
            return "InOrderDelivery"
        if s.double_complete:
            return "NoDoubleCompletion"
        if s.cancel_livelock:
            return "NoCancelLivelock"
        if s.pool_freed and active_count(s) > 0:
            return "NoUafOnCancel"
        if is_terminal(s):
            if active_count(s) != 0:
                return "ZeroSlotLeak"
        return None

    while q:
        s = q.popleft()
        err = check(s)
        if err is not None:
            return False, err, len(visited), transitions

        if s.pool_freed:
            continue

        nxt: list[BufferedState] = []

        # Submit into empty slot (if not cancelled and items remain)
        if not s.pool_cancelled and s.next_submit < total_items:
            if s.s0_state == SLOT_EMPTY:
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "next_submit": s.next_submit + 1,
                            "s0_state": SLOT_INFLIGHT,
                            "s0_seq": s.next_submit,
                        }
                    )
                )
            elif s.s1_state == SLOT_EMPTY:
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "next_submit": s.next_submit + 1,
                            "s1_state": SLOT_INFLIGHT,
                            "s1_seq": s.next_submit,
                        }
                    )
                )

        # Out-of-order completion of slot 0 or slot 1
        if s.s0_state == SLOT_INFLIGHT:
            nxt.append(BufferedState(**{**s.__dict__, "s0_state": SLOT_READY}))
        if s.s1_state == SLOT_INFLIGHT:
            nxt.append(BufferedState(**{**s.__dict__, "s1_state": SLOT_READY}))

        # In-order delivery (only deliver slot whose seq == next_deliver)
        if not s.pool_cancelled:
            if s.s0_state == SLOT_READY and (
                s.s0_seq == s.next_deliver or mutation == "mut_buffered_deliver_out_of_order"
            ):
                ooo = s.s0_seq != s.next_deliver
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "s0_state": SLOT_EMPTY,
                            "s0_seq": -1,
                            "next_deliver": s.next_deliver + 1,
                            "out_of_order": s.out_of_order or ooo,
                        }
                    )
                )
            if s.s1_state == SLOT_READY and (
                s.s1_seq == s.next_deliver or mutation == "mut_buffered_deliver_out_of_order"
            ):
                ooo = s.s1_seq != s.next_deliver
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "s1_state": SLOT_EMPTY,
                            "s1_seq": -1,
                            "next_deliver": s.next_deliver + 1,
                            "out_of_order": s.out_of_order or ooo,
                        }
                    )
                )

        # External parent_env_->cancel arrives at any time and bridges to pool_cancel_
        if not s.parent_cancelled:
            if mutation == "mut_buffered_swallow_cancel_livelock":
                # Bug: parent_cancel arrives without bridging to pool_cancel_ while slots inflight
                livelock = active_count(s) > 0
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "parent_cancelled": True,
                            "cancel_livelock": s.cancel_livelock or livelock,
                        }
                    )
                )
            else:
                nxt.append(
                    BufferedState(
                        **{
                            **s.__dict__,
                            "parent_cancelled": True,
                            "pool_cancelled": True,
                        }
                    )
                )

        # On cancel: discard READY slots; free pool only when all INFLIGHT drained
        if s.pool_cancelled:
            if s.s0_state == SLOT_READY:
                nxt.append(BufferedState(**{**s.__dict__, "s0_state": SLOT_EMPTY, "s0_seq": -1}))
            if s.s1_state == SLOT_READY:
                nxt.append(BufferedState(**{**s.__dict__, "s1_state": SLOT_EMPTY, "s1_seq": -1}))
            if mutation == "mut_buffered_destroy_before_drain":
                nxt.append(BufferedState(**{**s.__dict__, "pool_freed": True}))
            elif active_count(s) == 0 and s.s0_state == SLOT_EMPTY and s.s1_state == SLOT_EMPTY:
                nxt.append(BufferedState(**{**s.__dict__, "pool_freed": True}))

        # Normal completion: all items delivered and no slots active
        if not s.pool_cancelled and s.next_deliver == total_items and active_count(s) == 0:
            nxt.append(BufferedState(**{**s.__dict__, "pool_freed": True}))

        for ns in nxt:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# ============================================================================
# S3: batch_with_timeout partial-batch flush + timer quiesce
# ============================================================================

TM_IDLE = 0
TM_ARMED = 1
TM_FIRED = 2
TM_CANCELLED = 3


@dataclass(frozen=True)
class BatchTimeoutState:
    buf_count: int = 0       # 0..2 (batch cap = 2)
    timer: int = TM_IDLE
    pending_err: bool = False
    eof: bool = False
    returned: bool = False
    items_produced: int = 0
    items_emitted: int = 0
    double_flush: bool = False


def run_s3_batch_timeout(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    cap = 2
    init = BatchTimeoutState()
    q: collections.deque[BatchTimeoutState] = collections.deque([init])
    visited: set[BatchTimeoutState] = {init}
    transitions = 0

    def check(s: BatchTimeoutState) -> Optional[str]:
        if s.double_flush:
            return "NoDoubleFlush"
        if s.returned:
            if s.timer == TM_ARMED:
                return "TimerQuiescedOnReturn"
            if s.items_emitted != s.items_produced:
                return "NoLostItem"
        return None

    while q:
        s = q.popleft()
        err = check(s)
        if err is not None:
            return False, err, len(visited), transitions

        if s.returned:
            continue

        nxt: list[BatchTimeoutState] = []

        # Arm timeout timer once first item is buffered (or before pull)
        if s.timer == TM_IDLE:
            nxt.append(BatchTimeoutState(**{**s.__dict__, "timer": TM_ARMED}))

        # Upstream yields an item (while timer not fired and buf < cap)
        if s.timer in (TM_IDLE, TM_ARMED) and s.buf_count < cap and not s.eof and not s.pending_err:
            nbuf = s.buf_count + 1
            nprod = s.items_produced + 1
            if nbuf == cap:
                # Batch full -> cancel timer (unless mutated) and emit
                ntm = s.timer if mutation == "mut_batch_forget_timer_cancel" else (
                    TM_CANCELLED if s.timer == TM_ARMED else TM_IDLE
                )
                nxt.append(
                    BatchTimeoutState(
                        buf_count=0,
                        timer=ntm,
                        pending_err=s.pending_err,
                        eof=s.eof,
                        returned=True,
                        items_produced=nprod,
                        items_emitted=s.items_emitted + nbuf,
                    )
                )
            else:
                nxt.append(
                    BatchTimeoutState(
                        **{
                            **s.__dict__,
                            "buf_count": nbuf,
                            "items_produced": nprod,
                        }
                    )
                )

        # Upstream yields error
        if s.timer in (TM_IDLE, TM_ARMED) and not s.eof and not s.pending_err:
            ntm = TM_CANCELLED if s.timer == TM_ARMED else TM_IDLE
            if s.buf_count > 0:
                if mutation == "mut_batch_drop_partial_on_err":
                    # Bug: drops partial batch on error
                    nxt.append(
                        BatchTimeoutState(
                            buf_count=0,
                            timer=ntm,
                            pending_err=False,
                            eof=True,
                            returned=True,
                            items_produced=s.items_produced,
                            items_emitted=s.items_emitted,
                        )
                    )
                else:
                    # Flush partial batch first, defer error to next pull
                    nxt.append(
                        BatchTimeoutState(
                            buf_count=0,
                            timer=ntm,
                            pending_err=True,
                            eof=False,
                            returned=True,
                            items_produced=s.items_produced,
                            items_emitted=s.items_emitted + s.buf_count,
                        )
                    )
            else:
                nxt.append(
                    BatchTimeoutState(
                        buf_count=0,
                        timer=ntm,
                        pending_err=False,
                        eof=True,
                        returned=True,
                        items_produced=s.items_produced,
                        items_emitted=s.items_emitted,
                    )
                )

        # Upstream yields EOF
        if s.timer in (TM_IDLE, TM_ARMED) and not s.eof and not s.pending_err:
            ntm = TM_CANCELLED if s.timer == TM_ARMED else TM_IDLE
            nxt.append(
                BatchTimeoutState(
                    buf_count=0,
                    timer=ntm,
                    pending_err=False,
                    eof=True,
                    returned=True,
                    items_produced=s.items_produced,
                    items_emitted=s.items_emitted + s.buf_count,
                )
            )

        # Timeout fires while armed
        if s.timer == TM_ARMED:
            nxt.append(
                BatchTimeoutState(
                    buf_count=0,
                    timer=TM_FIRED,
                    pending_err=s.pending_err,
                    eof=s.eof,
                    returned=True,
                    items_produced=s.items_produced,
                    items_emitted=s.items_emitted + s.buf_count,
                )
            )

        for ns in nxt:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# ============================================================================
# S4: retry_with_backoff attempt bound + permit/timer zero-leak under cancel
# ============================================================================

RT_INIT = 0
RT_EXEC = 1
RT_BACKOFF = 2
RT_DONE = 3


@dataclass(frozen=True)
class RetryState:
    attempt: int = 0         # 0..max_attempts
    phase: int = RT_INIT
    permit_held: bool = False
    timer_armed: bool = False
    cancelled: bool = False


def run_s4_retry_backoff(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    max_attempts = 2
    init = RetryState()
    q: collections.deque[RetryState] = collections.deque([init])
    visited: set[RetryState] = {init}
    transitions = 0

    def check(s: RetryState) -> Optional[str]:
        if s.attempt > max_attempts:
            return "BoundedAttempts"
        if s.phase == RT_DONE:
            if s.permit_held:
                return "ZeroPermitLeak"
            if s.timer_armed:
                return "ZeroTimerLeak"
        return None

    while q:
        s = q.popleft()
        err = check(s)
        if err is not None:
            return False, err, len(visited), transitions

        if s.phase == RT_DONE:
            continue

        nxt: list[RetryState] = []

        # Ambient cancellation can arrive at any non-terminal state
        if not s.cancelled:
            nxt.append(RetryState(**{**s.__dict__, "cancelled": True}))

        if s.phase == RT_INIT:
            if s.cancelled:
                nxt.append(RetryState(**{**s.__dict__, "phase": RT_DONE}))
            else:
                can_run = (
                    s.attempt <= max_attempts
                    if mutation == "mut_retry_exceed_max_attempts"
                    else s.attempt < max_attempts
                )
                if can_run:
                    nxt.append(
                        RetryState(
                            attempt=s.attempt + 1,
                            phase=RT_EXEC,
                            permit_held=True,
                            timer_armed=False,
                            cancelled=s.cancelled,
                        )
                    )
                else:
                    nxt.append(RetryState(**{**s.__dict__, "phase": RT_DONE}))
        elif s.phase == RT_EXEC:
            # Attempt succeeds
            nxt.append(
                RetryState(
                    attempt=s.attempt,
                    phase=RT_DONE,
                    permit_held=False,
                    timer_armed=False,
                    cancelled=s.cancelled,
                )
            )
            # Attempt fails or cancelled
            if s.cancelled:
                leaked = True if mutation == "mut_retry_leak_permit_on_cancel" else False
                nxt.append(
                    RetryState(
                        attempt=s.attempt,
                        phase=RT_DONE,
                        permit_held=leaked,
                        timer_armed=False,
                        cancelled=True,
                    )
                )
            else:
                more = (
                    s.attempt <= max_attempts
                    if mutation == "mut_retry_exceed_max_attempts"
                    else s.attempt < max_attempts
                )
                if more:
                    nxt.append(
                        RetryState(
                            attempt=s.attempt,
                            phase=RT_BACKOFF,
                            permit_held=False,
                            timer_armed=True,
                            cancelled=s.cancelled,
                        )
                    )
                else:
                    nxt.append(
                        RetryState(
                            attempt=s.attempt,
                            phase=RT_DONE,
                            permit_held=False,
                            timer_armed=False,
                            cancelled=s.cancelled,
                        )
                    )
        elif s.phase == RT_BACKOFF:
            if s.cancelled:
                # Cancel backoff timer and exit cleanly
                nxt.append(
                    RetryState(
                        attempt=s.attempt,
                        phase=RT_DONE,
                        permit_held=False,
                        timer_armed=False,
                        cancelled=True,
                    )
                )
            else:
                # Backoff timer expires -> next attempt
                nxt.append(
                    RetryState(
                        attempt=s.attempt,
                        phase=RT_INIT,
                        permit_held=False,
                        timer_armed=False,
                        cancelled=s.cancelled,
                    )
                )

        for ns in nxt:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


SCENARIOS: list[tuple[str, Callable[[str], tuple[bool, Optional[str], int, int]]]] = [
    ("S1_timeout_when_any2_quiesce", run_s1_quiesce),
    ("S2_buffered_ordered_pool", run_s2_buffered_ordered),
    ("S3_batch_with_timeout_flush", run_s3_batch_timeout),
    ("S4_retry_with_backoff_cancel", run_s4_retry_backoff),
]

MUTATIONS: list[tuple[str, str, Callable[[str], tuple[bool, Optional[str], int, int]], str]] = [
    ("mut_timeout_skip_initiator_unit", "S1", run_s1_quiesce, "SingleResume|NoUafAfterFree"),
    ("mut_timeout_reentrant_timer_cancel", "S1", run_s1_quiesce, "NoReentrantTimerCancel"),
    ("mut_buffered_deliver_out_of_order", "S2", run_s2_buffered_ordered, "InOrderDelivery"),
    ("mut_buffered_destroy_before_drain", "S2", run_s2_buffered_ordered, "NoUafOnCancel"),
    ("mut_buffered_swallow_cancel_livelock", "S2", run_s2_buffered_ordered, "NoCancelLivelock"),
    ("mut_batch_drop_partial_on_err", "S3", run_s3_batch_timeout, "NoLostItem"),
    ("mut_batch_forget_timer_cancel", "S3", run_s3_batch_timeout, "TimerQuiescedOnReturn"),
    ("mut_retry_leak_permit_on_cancel", "S4", run_s4_retry_backoff, "ZeroPermitLeak"),
    ("mut_retry_exceed_max_attempts", "S4", run_s4_retry_backoff, "BoundedAttempts"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS checker for coro_ext v1.3.0 combinators")
    parser.add_argument("--self-test", action="store_true", help="Run baseline + all 8 mutation probes")
    args = parser.parse_args()

    t0 = time.monotonic()
    total_states = 0
    total_trans = 0
    for name, fn in SCENARIOS:
        ok, err, states, trans = fn("none")
        total_states += states
        total_trans += trans
        if not ok:
            print(f"[FAIL] baseline {name}: violated {err} (states={states}, trans={trans})")
            return 1
        print(f"[PASS] baseline {name}: states={states}, trans={trans}")

    if args.self_test:
        caught = 0
        for mut_name, sc, fn, expected in MUTATIONS:
            ok, err, states, _ = fn(mut_name)
            expected_set = set(expected.split("|"))
            if ok or err not in expected_set:
                print(
                    f"[FAIL] mutation {mut_name} ({sc}): ok={ok}, err={err}, expected={expected}"
                )
                return 1
            caught += 1
            print(f"[PASS] mutation {mut_name} ({sc}): caught {err} (states={states})")
        elapsed = time.monotonic() - t0
        print(
            f"SELF-TEST PASS: {len(SCENARIOS)}/{len(SCENARIOS)} baselines, "
            f"{caught}/{len(MUTATIONS)} mutations caught, "
            f"total_states={total_states}, total_trans={total_trans}, elapsed={elapsed:.3f}s"
        )
    else:
        elapsed = time.monotonic() - t0
        print(
            f"BASELINE PASS: {len(SCENARIOS)}/{len(SCENARIOS)} scenarios, "
            f"total_states={total_states}, total_trans={total_trans}, elapsed={elapsed:.3f}s"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
