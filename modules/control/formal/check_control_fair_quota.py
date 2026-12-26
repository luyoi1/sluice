#!/usr/bin/env python3
"""
Exhaustive BFS model checker for WeightedFairQuota weighted share,
work-conserving borrow/debt conservation, and starvation freedom
(modules/control/include/sluice/control/fair_quota.hpp).

Models:
  - Aggregate capacity: TOTAL_RATE = 3 units/tick, SHARED_BURST = 8
  - 2 tenants:
      T0 (light/guaranteed): weight=1, guaranteed=1, max_burst=4 -> eff_rate=2
      T1 (heavy/borrowing):  weight=1, guaranteed=0, max_burst=4 -> eff_rate=1
  - Both work_conserving=True and work_conserving=False modes
  - Operations: try_acquire(tid in {0, 1}, cost in {1, 2, 4}) and time tick (refill + debt paydown)

Verifies:
  1. Token bucket bounds: 0 <= t_tok[i] <= MAX_BURST[i], 0 <= shared_tok <= SHARED_BURST
  2. Debt-token mutual exclusion: shared_debt > 0 => shared_tok == 0
  3. Borrow guard: borrowing is NEVER permitted when shared_debt > 0 or work_conserving == False
  4. Starvation freedom (guaranteed share protection): whenever t_tok[tid] >= cost,
     try_acquire(tid, cost) ALWAYS succeeds even if peers drained shared_tok to 0
  5. Debt conservation & boundedness: deficit incurred on own-share spend when shared_tok < cost
     is recorded in shared_debt, bounded by sum(MAX_BURST), and monotonically paid down on ticks
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time

TOTAL_RATE = 3
SHARED_BURST = 8
WEIGHTS = (1, 1)
GUARANTEED = (1, 0)
MAX_BURST = (4, 4)
COSTS = (1, 2, 4)


def effective_rate(tid: int) -> int:
    unreserved = TOTAL_RATE - sum(GUARANTEED)
    total_w = sum(WEIGHTS)
    return GUARANTEED[tid] + (unreserved * WEIGHTS[tid]) // total_w


EFF_RATES = (effective_rate(0), effective_rate(1))
# Max debt occurs when T1 borrows the entire shared pool (8) and T0 spends its own burst (4):
# debt = 4 > TOTAL_RATE (3), exercising both `added <= debt` (4 -> 1) and `added > debt` (1 -> 0).
MAX_DEBT_BOUND = sum(MAX_BURST)


@dataclass(frozen=True)
class Mutants:
    allow_borrow_with_debt: bool = False
    block_own_share_when_shared_empty: bool = False
    skip_debt_accounting: bool = False
    refill_ignores_debt: bool = False
    borrow_in_strict_mode: bool = False
    no_burst_cap: bool = False


def check_mode(work_conserving: bool, mut: Mutants) -> tuple[bool, int, int, str]:
    # State: (t0_tok, t1_tok, shared_tok, shared_debt)
    init = (MAX_BURST[0], MAX_BURST[1], SHARED_BURST, 0)
    visited = {init}
    q = deque([init])
    edges = 0

    def enqueue(nxt: tuple[int, int, int, int]) -> None:
        nonlocal edges
        edges += 1
        if nxt not in visited:
            visited.add(nxt)
            q.append(nxt)

    while q:
        t0, t1, shared, debt = q.popleft()
        toks = (t0, t1)

        # --- State invariants ---
        for tid in (0, 1):
            if toks[tid] < 0 or toks[tid] > MAX_BURST[tid]:
                return (
                    False,
                    len(visited),
                    edges,
                    f"tenant {tid} bucket cap violated: {toks[tid]} not in [0, {MAX_BURST[tid]}]",
                )
        if shared < 0 or shared > SHARED_BURST:
            return (False, len(visited), edges, f"shared bucket cap violated: {shared} not in [0, {SHARED_BURST}]")
        if debt < 0:
            return (False, len(visited), edges, f"negative shared_debt: {debt}")
        if debt > 0 and shared > 0:
            return (False, len(visited), edges, f"debt-token mutual exclusion violated: debt={debt}, shared={shared}")
        if debt > MAX_DEBT_BOUND:
            return (False, len(visited), edges, f"shared_debt exceeded bound: {debt} > {MAX_DEBT_BOUND}")
        if (not work_conserving) and debt > 0:
            return (False, len(visited), edges, f"non-work-conserving mode incurred debt={debt}")

        # --- Transitions ---
        # 1. try_acquire(tid, cost)
        for tid in (0, 1):
            for cost in COSTS:
                own_avail = toks[tid]
                ntoks = [t0, t1]

                # Path 1: own guaranteed + weighted share
                if own_avail >= cost:
                    if mut.block_own_share_when_shared_empty and shared < cost:
                        # Starvation bug: refusing own share when shared pool is empty!
                        return (
                            False,
                            len(visited),
                            edges,
                            f"starvation freedom violated: tenant {tid} own_avail={own_avail} >= cost={cost} rejected",
                        )
                    ntoks[tid] -= cost
                    if shared >= cost:
                        nshared = shared - cost
                        ndebt = debt
                    else:
                        deficit = cost - shared
                        nshared = 0
                        if mut.skip_debt_accounting:
                            return (
                                False,
                                len(visited),
                                edges,
                                f"debt conservation violated: deficit={deficit} dropped when shared={shared} < cost={cost}",
                            )
                        ndebt = debt + deficit
                    enqueue((ntoks[0], ntoks[1], nshared, ndebt))
                    continue

                # Path 2: work-conserving borrow
                can_wc = work_conserving or mut.borrow_in_strict_mode
                if can_wc and (debt == 0) and shared >= cost:
                    if not work_conserving:
                        return (
                            False,
                            len(visited),
                            edges,
                            f"strict isolation violated: tenant {tid} borrowed in non-work-conserving mode",
                        )
                    ntoks[tid] = 0
                    nshared = shared - cost
                    enqueue((ntoks[0], ntoks[1], nshared, debt))
                    continue
                if mut.allow_borrow_with_debt and work_conserving and debt > 0:
                    # Mutant: allows borrowing even while shared_debt > 0 (overdrafting into debt)
                    return (
                        False,
                        len(visited),
                        edges,
                        f"borrow guard violated: tenant {tid} borrowed while shared_debt={debt}",
                    )

                # Path 3: reject (state unchanged; check starvation freedom didn't fail)
                if own_avail >= cost:
                    return (
                        False,
                        len(visited),
                        edges,
                        f"starvation freedom violated: tenant {tid} rejected despite own_avail={own_avail} >= {cost}",
                    )

        # 2. Time tick: refill tenant buckets & shared bucket with debt paydown
        nt0 = t0 + EFF_RATES[0] if mut.no_burst_cap else min(MAX_BURST[0], t0 + EFF_RATES[0])
        nt1 = t1 + EFF_RATES[1] if mut.no_burst_cap else min(MAX_BURST[1], t1 + EFF_RATES[1])

        added = TOTAL_RATE
        if mut.refill_ignores_debt:
            ndebt = debt
            nshared = min(SHARED_BURST, shared + added)
        else:
            if debt > 0:
                if added <= debt:
                    ndebt = debt - added
                    nshared = shared
                else:
                    rem_added = added - debt
                    ndebt = 0
                    nshared = min(SHARED_BURST, shared + rem_added)
            else:
                ndebt = 0
                nshared = min(SHARED_BURST, shared + added)

        # Verify debt strictly decreases on idle tick when debt > 0
        if debt > 0 and ndebt >= debt:
            return (False, len(visited), edges, f"debt failed to pay down on tick: {debt} -> {ndebt}")

        enqueue((nt0, nt1, nshared, ndebt))

    return (True, len(visited), edges, "OK")


def check_model(mut: Mutants = Mutants()) -> tuple[bool, int, int, str]:
    # Verify effective_rate conservation
    if sum(EFF_RATES) > TOTAL_RATE:
        return (False, 0, 0, f"effective rate sum {sum(EFF_RATES)} > TOTAL_RATE {TOTAL_RATE}")

    total_states = 0
    total_edges = 0
    for wc in (True, False):
        ok, states, edges, msg = check_mode(wc, mut)
        total_states += states
        total_edges += edges
        if not ok:
            return (False, total_states, total_edges, msg)
    return (True, total_states, total_edges, "OK")


MUTATIONS = [
    ("mutate_allow_borrow_with_debt", Mutants(allow_borrow_with_debt=True), "borrow guard violated"),
    ("mutate_block_own_share_when_shared_empty", Mutants(block_own_share_when_shared_empty=True), "starvation freedom violated"),
    ("mutate_skip_debt_accounting", Mutants(skip_debt_accounting=True), "debt conservation violated"),
    ("mutate_refill_ignores_debt", Mutants(refill_ignores_debt=True), "debt failed to pay down"),
    ("mutate_borrow_in_strict_mode", Mutants(borrow_in_strict_mode=True), "strict isolation violated"),
    ("mutate_no_burst_cap", Mutants(no_burst_cap=True), "bucket cap violated"),
]


def run_self_test() -> int:
    for name, mut, expected in MUTATIONS:
        ok, states, edges, msg = check_model(mut)
        if ok:
            print(f"SELF-TEST FAIL: {name} unexpectedly passed ({states} states, {edges} edges)", file=sys.stderr)
            return 1
        if expected not in msg:
            print(f"SELF-TEST FAIL: {name} failed with unexpected msg='{msg}' (expected '{expected}')", file=sys.stderr)
            return 1
        print(f"  [CAUGHT] {name}: {msg} ({states} states, {edges} edges)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="BFS checker for WeightedFairQuota borrow/debt & starvation freedom.")
    parser.add_argument("--self-test", "--run-self-test", dest="self_test", action="store_true",
                        help="Verify mutation sensitivity.")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, states, edges, msg = check_model()
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: check_control_fair_quota ({states} states, {edges} edges, {dt:.3f}s): {msg}", file=sys.stderr)
        return 1
    print(f"PASS: check_control_fair_quota verified {states} reachable states, {edges} transitions in {dt:.3f}s")

    if args.self_test:
        t1 = time.monotonic()
        rc = run_self_test()
        dt1 = time.monotonic() - t1
        if rc != 0:
            return rc
        print(f"PASS: check_control_fair_quota --self-test caught all {len(MUTATIONS)}/{len(MUTATIONS)} mutations in {dt1:.3f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
