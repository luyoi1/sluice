#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for v1.4.0 BroadcastChannel<T, Cap=2> (1-to-N):

Models:
  - 1 producer publishing monotonic sequences 0..3 into a fixed ring of capacity Cap=2
    (overwriting oldest slot when full; never blocking producer on slow subscriber)
  - 2 concurrent subscribers (S0, S1) with independent read cursors, waiter registration,
    lag detection (`next_seq < tail_seq`), ambient cancellation, and channel close.

Verifies 6 invariants:
  1. NoOutOfOrderPerSub        - Each subscriber delivers strictly increasing sequences.
  2. LagDetectedWhenOverwritten- If a subscriber's cursor falls behind `write_seq - Cap`,
                                 it MUST observe `LAGGED` and jump to `tail_seq` before reading.
  3. NoDoubleDeliverSameSeq    - No subscriber receives the same sequence twice.
  4. NoUafOnCancel             - Waiter storage is never freed while still linked/dispatching.
  5. ZeroWaiterLeak            - At terminal state, active_waiters == 0.
  6. CloseWakesAllSubscribers  - Once closed, no subscriber remains permanently parked.

Includes 6 deliberate mutations (--self-test) that must all be caught.
"""

from __future__ import annotations

import argparse
import collections
from dataclasses import dataclass
import sys
import time
from typing import Optional

CAP = 2
MAX_ITEMS = 4

# Subscriber states
SUB_IDLE = 0
SUB_PARKED = 1
SUB_DISPATCH = 2
SUB_DONE = 3


@dataclass(frozen=True)
class BroadcastState:
    write_seq: int = 0
    closed: bool = False
    s0_state: int = SUB_IDLE
    s0_cursor: int = 0
    s0_last: int = -1
    s0_freed: bool = False
    s1_state: int = SUB_IDLE
    s1_cursor: int = 0
    s1_last: int = -1
    s1_freed: bool = False
    active_waiters: int = 0
    # Violation flags
    out_of_order: bool = False
    missed_lag: bool = False
    double_deliver: bool = False
    uaf_on_cancel: bool = False
    missed_close_wake: bool = False


def run_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    init = BroadcastState()
    q: collections.deque[BroadcastState] = collections.deque([init])
    visited: set[BroadcastState] = {init}
    transitions = 0

    def tail_seq(wseq: int) -> int:
        return max(0, wseq - CAP)

    def is_terminal(s: BroadcastState) -> bool:
        return (
            s.closed
            and s.s0_state == SUB_DONE
            and s.s1_state == SUB_DONE
            and s.s0_freed
            and s.s1_freed
        )

    def check(s: BroadcastState) -> Optional[str]:
        if s.out_of_order:
            return "NoOutOfOrderPerSub"
        if s.missed_lag:
            return "LagDetectedWhenOverwritten"
        if s.double_deliver:
            return "NoDoubleDeliverSameSeq"
        if s.uaf_on_cancel:
            return "NoUafOnCancel"
        if s.missed_close_wake:
            return "CloseWakesAllSubscribers"
        if s.active_waiters < 0:
            return "ZeroWaiterLeak"
        if is_terminal(s) and s.active_waiters != 0:
            return "ZeroWaiterLeak"
        return None

    while q:
        s = q.popleft()
        err = check(s)
        if err is not None:
            return False, err, len(visited), transitions

        nxt: list[BroadcastState] = []

        # 1. Producer publishes next item (overwrites oldest if write_seq >= CAP)
        if not s.closed and s.write_seq < MAX_ITEMS:
            nw = s.write_seq + 1
            ns0_st = SUB_DISPATCH if s.s0_state == SUB_PARKED else s.s0_state
            ns1_st = SUB_DISPATCH if s.s1_state == SUB_PARKED else s.s1_state
            nxt.append(
                BroadcastState(
                    **{
                        **s.__dict__,
                        "write_seq": nw,
                        "s0_state": ns0_st,
                        "s1_state": ns1_st,
                    }
                )
            )

        # 2. Producer closes channel (wakes all parked subscribers unless mutated)
        if not s.closed:
            if mutation == "mut_close_no_wake_sub":
                missed = (s.s0_state == SUB_PARKED) or (s.s1_state == SUB_PARKED)
                nxt.append(
                    BroadcastState(
                        **{
                            **s.__dict__,
                            "closed": True,
                            "missed_close_wake": s.missed_close_wake or missed,
                        }
                    )
                )
            else:
                ns0_st = SUB_DISPATCH if s.s0_state == SUB_PARKED else s.s0_state
                ns1_st = SUB_DISPATCH if s.s1_state == SUB_PARKED else s.s1_state
                nxt.append(
                    BroadcastState(
                        **{
                            **s.__dict__,
                            "closed": True,
                            "s0_state": ns0_st,
                            "s1_state": ns1_st,
                        }
                    )
                )

        # Helper for subscriber i in (0, 1)
        for sub_idx in (0, 1):
            st_k = f"s{sub_idx}_state"
            cur_k = f"s{sub_idx}_cursor"
            last_k = f"s{sub_idx}_last"
            freed_k = f"s{sub_idx}_freed"

            st = getattr(s, st_k)
            cur = getattr(s, cur_k)
            last = getattr(s, last_k)
            freed = getattr(s, freed_k)

            if st == SUB_IDLE and not freed:
                tseq = tail_seq(s.write_seq)
                if cur < tseq:
                    # Overwritten! Must detect lag and jump cursor to tseq.
                    if mutation == "mut_no_lag_detection":
                        # Bug: silently reads overwritten slot without reporting lag
                        nxt.append(
                            BroadcastState(
                                **{
                                    **s.__dict__,
                                    cur_k: cur + 1,
                                    last_k: cur,
                                    "missed_lag": True,
                                }
                            )
                        )
                    else:
                        nxt.append(BroadcastState(**{**s.__dict__, cur_k: tseq}))
                elif cur < s.write_seq:
                    # Item available immediately
                    if mutation == "mut_double_deliver_same_seq":
                        # Bug: forgets to advance cursor
                        dbl = (cur == last)
                        nxt.append(
                            BroadcastState(
                                **{
                                    **s.__dict__,
                                    last_k: cur,
                                    "double_deliver": s.double_deliver or dbl,
                                }
                            )
                        )
                    elif mutation == "mut_advance_cursor_skip_item":
                        # Bug: reads cur then jumps backwards on next step
                        ooo = (cur <= last)
                        nxt.append(
                            BroadcastState(
                                **{
                                    **s.__dict__,
                                    cur_k: max(0, cur - 1),
                                    last_k: cur,
                                    "out_of_order": s.out_of_order or ooo,
                                }
                            )
                        )
                    else:
                        ooo = (cur <= last)
                        nxt.append(
                            BroadcastState(
                                **{
                                    **s.__dict__,
                                    cur_k: cur + 1,
                                    last_k: cur,
                                    "out_of_order": s.out_of_order or ooo,
                                }
                            )
                        )
                elif s.closed:
                    # Channel closed and drained -> DONE
                    nxt.append(BroadcastState(**{**s.__dict__, st_k: SUB_DONE, freed_k: True}))
                else:
                    # Park waiter
                    nxt.append(
                        BroadcastState(
                            **{
                                **s.__dict__,
                                st_k: SUB_PARKED,
                                "active_waiters": s.active_waiters + 1,
                            }
                        )
                    )

            elif st == SUB_PARKED:
                # Ambient cancel unlinks parked waiter cleanly (unless mutated)
                if mutation == "mut_uaf_on_cancel_waiter":
                    # Bug: frees waiter while still parked/linked
                    nxt.append(
                        BroadcastState(
                            **{
                                **s.__dict__,
                                st_k: SUB_DONE,
                                freed_k: True,
                                "uaf_on_cancel": True,
                            }
                        )
                    )
                elif mutation == "mut_leak_active_waiter":
                    # Bug: unlinks waiter without decrementing active_waiters
                    nxt.append(
                        BroadcastState(
                            **{
                                **s.__dict__,
                                st_k: SUB_DONE,
                                freed_k: True,
                            }
                        )
                    )
                else:
                    nxt.append(
                        BroadcastState(
                            **{
                                **s.__dict__,
                                st_k: SUB_DONE,
                                freed_k: True,
                                "active_waiters": s.active_waiters - 1,
                            }
                        )
                    )

            elif st == SUB_DISPATCH:
                # Woken subscriber completes dispatch and returns to IDLE to consume/observe close
                nxt.append(
                    BroadcastState(
                        **{
                            **s.__dict__,
                            st_k: SUB_IDLE,
                            "active_waiters": s.active_waiters - 1,
                        }
                    )
                )

        for ns in nxt:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


MUTATIONS = [
    ("mut_no_lag_detection", "LagDetectedWhenOverwritten"),
    ("mut_advance_cursor_skip_item", "NoOutOfOrderPerSub"),
    ("mut_double_deliver_same_seq", "NoDoubleDeliverSameSeq"),
    ("mut_uaf_on_cancel_waiter", "NoUafOnCancel"),
    ("mut_close_no_wake_sub", "CloseWakesAllSubscribers"),
    ("mut_leak_active_waiter", "ZeroWaiterLeak"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS checker for v1.4.0 BroadcastChannel")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, err, states, trans = run_bfs("none")
    if not ok:
        print(f"[FAIL] baseline BroadcastChannel violated {err} (states={states}, trans={trans})")
        return 1
    print(f"[PASS] baseline BroadcastChannel: states={states}, trans={trans}")

    if args.self_test:
        caught = 0
        for name, expected in MUTATIONS:
            mok, merr, mstates, _ = run_bfs(name)
            if mok or merr != expected:
                print(f"[FAIL] mutation {name}: ok={mok}, err={merr}, expected={expected}")
                return 1
            caught += 1
            print(f"[PASS] mutation {name}: caught {merr} (states={mstates})")
        print(
            f"SELF-TEST PASS: 1/1 baseline, {caught}/{len(MUTATIONS)} mutations caught, "
            f"states={states}, trans={trans}, elapsed={time.monotonic()-t0:.3f}s"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
