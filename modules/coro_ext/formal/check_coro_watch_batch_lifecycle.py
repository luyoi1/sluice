#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/coro_ext Phase 2:
  Sub-model A: BatchRecvAwaiter (K=2, persistent batch_accept_fn, 3-unit remaining_,
               C-1 timer guard, partial-batch preservation on timeout/close/cancel)
  Sub-model B: Watch<T> latest-value broadcast (v1 -> v2 -> close(), 2 receivers,
               final-update-before-close drain, wake-all semantics)
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Optional


# ============================================================================
# Sub-model A: BatchRecvAwaiter (K = 2)
# ============================================================================

BW_IDLE = 0
BW_QUEUED = 1
BW_DISPATCHING = 2
BW_DONE = 3

BT_IDLE = 0
BT_ARMED = 1
BT_IN_CB = 2
BT_CANCELLED = 3
BT_DONE = 4

BI_PROD = 0
BI_RING = 1
BI_BATCH = 2
BI_DROPPED = 3


@dataclass(frozen=True)
class BatchState:
    init_step: int = 0          # 0=ENQUEUE, 1=ARM_TIMER, 2=DROP_INIT, 3=DONE
    waiter: int = BW_IDLE
    timer: int = BT_IDLE
    item1: int = BI_PROD
    item2: int = BI_PROD
    collected: int = 0
    closed: bool = False
    cancel_req: bool = False
    timer_armed_flag: bool = False
    waiter_done_flag: bool = False
    timer_claim_flag: bool = False
    remaining: int = 3          # Initiator + Timer + Waiter
    resume_count: int = 0
    result_kind: str = ""       # "", "full", "timeout", "closed", "cancelled"
    result_count: int = 0
    reentrant_timer_cancel: bool = False
    awaiter_freed: bool = False


def _brep(s: BatchState, **kw) -> BatchState:
    d = s.__dict__.copy()
    d.update(kw)
    return BatchState(**d)


def _bdrop(s: BatchState) -> tuple[int, int]:
    rem = s.remaining - 1
    res = s.resume_count + (1 if rem == 0 else 0)
    return rem, res


def run_batch_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    init = BatchState()
    q: collections.deque[BatchState] = collections.deque([init])
    visited: set[BatchState] = {init}
    transitions = 0

    def check(s: BatchState, has_out: bool) -> Optional[str]:
        if s.reentrant_timer_cancel:
            return "NoReentrantTimerCancel"
        if s.resume_count > 1 or s.remaining < 0:
            return "SingleResume"
        if s.item1 == BI_DROPPED or s.item2 == BI_DROPPED:
            return "NoLostItem"
        if s.awaiter_freed and (s.waiter == BW_DISPATCHING or s.timer == BT_IN_CB):
            return "NoUafAfterFree"
        if s.awaiter_freed:
            if s.resume_count != 1 or s.remaining != 0:
                return "SingleResume"
            # Partial batch preservation: result_count MUST equal collected items!
            if s.result_count != s.collected:
                return "PartialBatchPreserved"
            # Conservation law: collected + ring + prod == 2
            on_items = (1 if s.item1 != BI_DROPPED else 0) + (1 if s.item2 != BI_DROPPED else 0)
            if on_items != 2:
                return "NoLostItem"
            in_batch = (1 if s.item1 == BI_BATCH else 0) + (1 if s.item2 == BI_BATCH else 0)
            if in_batch != s.collected:
                return "NoLostItem"
        elif not has_out:
            return "SingleResume"
        return None

    while q:
        s = q.popleft()
        nxt: list[BatchState] = []

        # Initiator steps
        if s.init_step == 0:
            if s.cancel_req:
                # Early cancel won before enqueue
                nxt.append(
                    _brep(
                        s,
                        init_step=3,
                        waiter=BW_DONE,
                        timer=BT_DONE,
                        remaining=0,
                        resume_count=1,
                        result_kind="cancelled",
                        result_count=s.collected,
                    )
                )
            elif s.closed:
                nxt.append(
                    _brep(
                        s,
                        init_step=3,
                        waiter=BW_DONE,
                        timer=BT_DONE,
                        remaining=0,
                        resume_count=1,
                        result_kind="closed",
                        result_count=s.collected,
                    )
                )
            else:
                nxt.append(_brep(s, init_step=1, waiter=BW_QUEUED))
        elif s.init_step == 1:
            ns = _brep(s, init_step=2, timer=BT_ARMED, timer_armed_flag=True)
            # Dekker check: if waiter already finished, cancel timer once
            if ns.waiter_done_flag and not ns.timer_claim_flag:
                rem, res = _bdrop(ns)
                ns = _brep(
                    ns,
                    timer=BT_CANCELLED,
                    timer_claim_flag=True,
                    remaining=rem,
                    resume_count=res,
                )
            nxt.append(ns)
        elif s.init_step == 2:
            rem, res = _bdrop(s)
            nxt.append(_brep(s, init_step=3, remaining=rem, resume_count=res))

        # Producers send item1 / item2
        if not s.closed and not s.awaiter_freed:
            for item_key in ("item1", "item2"):
                if getattr(s, item_key) == BI_PROD:
                    if s.waiter == BW_QUEUED:
                        nc = s.collected + 1
                        if nc == 2:
                            # Batch full: unlink & dispatch once
                            nxt.append(
                                _brep(
                                    s,
                                    **{item_key: BI_BATCH},
                                    collected=nc,
                                    waiter=BW_DISPATCHING,
                                    result_kind="full",
                                    result_count=nc,
                                )
                            )
                        else:
                            # Persistent batch waiter stays queued!
                            nxt.append(_brep(s, **{item_key: BI_BATCH}, collected=nc))
                    elif s.waiter == BW_DONE and mutation == "mut_unlink_without_lock":
                        # Bug: unlocked unlink allowed producer to move item into dead batch waiter
                        nxt.append(_brep(s, **{item_key: BI_DROPPED}))
                    else:
                        nxt.append(_brep(s, **{item_key: BI_RING}))

        # Close channel
        if not s.closed and not s.awaiter_freed:
            if s.waiter == BW_QUEUED:
                rc = 0 if mutation == "mut_drop_partial_on_timeout" else s.collected
                nxt.append(
                    _brep(
                        s,
                        closed=True,
                        waiter=BW_DISPATCHING,
                        result_kind="closed",
                        result_count=rc,
                    )
                )
            else:
                nxt.append(_brep(s, closed=True))

        # External cancel
        if not s.cancel_req and not s.awaiter_freed:
            if s.waiter == BW_QUEUED:
                rc = 0 if mutation == "mut_drop_partial_on_timeout" else s.collected
                nxt.append(
                    _brep(
                        s,
                        cancel_req=True,
                        waiter=BW_DISPATCHING,
                        result_kind="cancelled",
                        result_count=rc,
                    )
                )
            else:
                nxt.append(_brep(s, cancel_req=True))

        # Waiter dispatch finishes (cancels timer if armed)
        if s.waiter == BW_DISPATCHING:
            ns = _brep(s, waiter=BW_DONE, waiter_done_flag=True)
            if ns.timer_armed_flag and not ns.timer_claim_flag:
                if ns.timer == BT_IN_CB:
                    ns = _brep(ns, reentrant_timer_cancel=True)
                elif ns.timer == BT_ARMED:
                    rem, res = _bdrop(ns)
                    ns = _brep(
                        ns,
                        timer=BT_CANCELLED,
                        timer_claim_flag=True,
                        remaining=rem,
                        resume_count=res,
                    )
            rem, res = _bdrop(ns)
            nxt.append(_brep(ns, remaining=rem, resume_count=res))

        # Timer fires on_timer_cb
        if s.timer == BT_ARMED and not s.timer_claim_flag:
            claim = (mutation != "mut_skip_timer_claim_guard")
            nxt.append(_brep(s, timer=BT_IN_CB, timer_claim_flag=claim))
        elif s.timer == BT_IN_CB:
            ns = s
            if ns.waiter == BW_QUEUED:
                if mutation == "mut_skip_timer_claim_guard":
                    ns = _brep(ns, reentrant_timer_cancel=True)
                rc = 0 if mutation == "mut_drop_partial_on_timeout" else ns.collected
                ns = _brep(
                    ns,
                    waiter=BW_DISPATCHING,
                    cancel_req=True,
                    result_kind="timeout",
                    result_count=rc,
                )
            rem, res = _bdrop(ns)
            nxt.append(
                _brep(ns, timer=BT_DONE, timer_claim_flag=True, remaining=rem, resume_count=res)
            )
        elif s.timer == BT_CANCELLED:
            nxt.append(_brep(s, timer=BT_DONE))

        # Consumer resumes and frees awaiter
        if s.resume_count == 1 and s.init_step == 3 and not s.awaiter_freed:
            nxt.append(_brep(s, awaiter_freed=True))

        err = check(s, bool(nxt))
        if err is not None:
            return False, err, len(visited), transitions

        transitions += len(nxt)
        for ns in nxt:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


# ============================================================================
# Sub-model B: Watch<T> Broadcast + Final-Update-Before-Close Drain
# ============================================================================

RX_IDLE = 0
RX_WAITING = 1
RX_WOKEN_VER = 2
RX_WOKEN_CLOSED = 3
RX_SAW_FINAL_CLOSED = 4


@dataclass(frozen=True)
class WatchState:
    version: int = 1            # 1 -> 2 -> (closed)
    closed: bool = False
    rx0_state: int = RX_IDLE
    rx0_seen: int = 1
    rx0_obs_ver: int = 1
    rx1_state: int = RX_IDLE
    rx1_seen: int = 1
    rx1_obs_ver: int = 1
    writer_step: int = 0        # 0=send(v2), 1=close(), 2=done


def _wrep(s: WatchState, **kw) -> WatchState:
    d = s.__dict__.copy()
    d.update(kw)
    return WatchState(**d)


def run_watch_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    init = WatchState()
    q: collections.deque[WatchState] = collections.deque([init])
    visited: set[WatchState] = {init}
    transitions = 0

    def check(s: WatchState, has_out: bool) -> Optional[str]:
        # NoLostWakeup: after version bumps, no waiter may remain stuck WAITING on an older version
        if s.writer_step >= 1:
            if s.rx0_state == RX_WAITING and s.rx0_seen < s.version:
                return "NoLostWakeup"
            if s.rx1_state == RX_WAITING and s.rx1_seen < s.version:
                return "NoLostWakeup"
        # FinalUpdateBeforeClose: neither rx may observe engine_closing while seen < version
        if s.rx0_state == RX_WOKEN_CLOSED and s.rx0_seen < s.version:
            return "FinalUpdateBeforeClose"
        if s.rx1_state == RX_WOKEN_CLOSED and s.rx1_seen < s.version:
            return "FinalUpdateBeforeClose"
        # Quiescent check after close
        if not has_out:
            if s.rx0_state == RX_WAITING or s.rx1_state == RX_WAITING:
                return "NoLostWakeup"
            if s.rx0_seen < s.version or s.rx1_seen < s.version:
                return "FinalUpdateBeforeClose"
        return None

    while q:
        s = q.popleft()
        nxt: list[WatchState] = []

        # Writer publishes v2, then closes
        if s.writer_step == 0:
            ns = _wrep(s, version=2, writer_step=1)
            if mutation == "mut_wake_only_one_waiter":
                # Bug: wakes only head waiter (rx0), leaving rx1 stuck!
                if ns.rx0_state == RX_WAITING:
                    ns = _wrep(ns, rx0_state=RX_WOKEN_VER, rx0_obs_ver=2)
                elif ns.rx1_state == RX_WAITING:
                    ns = _wrep(ns, rx1_state=RX_WOKEN_VER, rx1_obs_ver=2)
            else:
                if ns.rx0_state == RX_WAITING:
                    ns = _wrep(ns, rx0_state=RX_WOKEN_VER, rx0_obs_ver=2)
                if ns.rx1_state == RX_WAITING:
                    ns = _wrep(ns, rx1_state=RX_WOKEN_VER, rx1_obs_ver=2)
            nxt.append(ns)
        elif s.writer_step == 1:
            ns = _wrep(s, closed=True, writer_step=2)
            if ns.rx0_state == RX_WAITING:
                ns = _wrep(ns, rx0_state=RX_WOKEN_CLOSED)
            if ns.rx1_state == RX_WAITING:
                ns = _wrep(ns, rx1_state=RX_WOKEN_CLOSED)
            nxt.append(ns)

        # Receiver 0 & 1 changed() poll/suspend/resume
        for idx in (0, 1):
            st_k = f"rx{idx}_state"
            seen_k = f"rx{idx}_seen"
            obs_k = f"rx{idx}_obs_ver"
            st = getattr(s, st_k)
            seen = getattr(s, seen_k)
            obs = getattr(s, obs_k)
            if st == RX_IDLE:
                if mutation == "mut_check_closed_before_version":
                    if s.closed:
                        nxt.append(_wrep(s, **{st_k: RX_WOKEN_CLOSED}))
                    elif s.version != seen:
                        nxt.append(_wrep(s, **{st_k: RX_WOKEN_VER, obs_k: s.version}))
                    else:
                        nxt.append(_wrep(s, **{st_k: RX_WAITING}))
                else:
                    # Final-update-before-close: check version != seen FIRST!
                    if s.version != seen:
                        nxt.append(_wrep(s, **{st_k: RX_WOKEN_VER, obs_k: s.version}))
                    elif s.closed:
                        nxt.append(_wrep(s, **{st_k: RX_WOKEN_CLOSED}))
                    else:
                        nxt.append(_wrep(s, **{st_k: RX_WAITING}))
            elif st == RX_WOKEN_VER:
                nxt.append(_wrep(s, **{st_k: RX_IDLE, seen_k: obs}))
            elif st == RX_WOKEN_CLOSED:
                nxt.append(_wrep(s, **{st_k: RX_SAW_FINAL_CLOSED}))

        err = check(s, bool(nxt))
        if err is not None:
            return False, err, len(visited), transitions

        transitions += len(nxt)
        for ns in nxt:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    t0 = time.monotonic()
    bok, berr, bstates, btrans = run_batch_bfs("none")
    wok, werr, wstates, wtrans = run_watch_bfs("none")
    dt = time.monotonic() - t0
    if not bok:
        print(f"FAIL [batch/none]: invariant={berr} states={bstates}", file=sys.stderr)
        return 1
    if not wok:
        print(f"FAIL [watch/none]: invariant={werr} states={wstates}", file=sys.stderr)
        return 1
    print(
        f"PASS [check_coro_watch_batch_lifecycle]: "
        f"batch(states={bstates}, trans={btrans}) "
        f"watch(states={wstates}, trans={wtrans}) ({dt:.3f}s)"
    )

    if args.self_test:
        batch_muts = [
            ("mut_drop_partial_on_timeout", "PartialBatchPreserved"),
            ("mut_unlink_without_lock", "NoLostItem"),
            ("mut_skip_timer_claim_guard", "NoReentrantTimerCancel"),
        ]
        for mut, expected in batch_muts:
            ok, err, st, tr = run_batch_bfs(mut)
            if ok or err != expected:
                print(
                    f"SELF-TEST FAIL [batch/{mut}]: ok={ok} err={err} expected={expected}",
                    file=sys.stderr,
                )
                return 1
            print(f"  killed batch/{mut} -> {err} (states={st}, transitions={tr})")

        watch_muts = [
            ("mut_check_closed_before_version", "FinalUpdateBeforeClose"),
            ("mut_wake_only_one_waiter", "NoLostWakeup"),
        ]
        for mut, expected in watch_muts:
            ok, err, st, tr = run_watch_bfs(mut)
            if ok or err != expected:
                print(
                    f"SELF-TEST FAIL [watch/{mut}]: ok={ok} err={err} expected={expected}",
                    file=sys.stderr,
                )
                return 1
            print(f"  killed watch/{mut} -> {err} (states={st}, transitions={tr})")

        print("PASS [check_coro_watch_batch_lifecycle --self-test]: 5/5 mutations killed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
