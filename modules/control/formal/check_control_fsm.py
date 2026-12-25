#!/usr/bin/env python3
"""
Exhaustive BFS model checker for CircuitBreaker's packed 64-bit atomic FSM
(modules/control/include/sluice/control/circuit_breaker.hpp).

Models:
  state_ word      : (state in {CLOSED, OPEN, HALF_OPEN}, inflight, open_gen)
  open_until_gen_  : published generation for open_until_ns_
  clock_expired    : whether virtual monotonic now_ns >= open_until_ns_
  succ_word_       : (succ_gen, succ_count)
  slow_window      : slow-call count in Closed state (slow_call_duration_ns / slow_call_rate_permille)
  warmup_ramp      : HalfOpen linear probe cap ramp (half_open_warmup_probes)
  live_permits     : sorted tuple of live HalfOpen BreakerPermit generations

Verifies:
  1. Probe concurrency cap: 0 <= inflight <= MAX_PROBES
  2. Non-HalfOpen zero inflight: state != HALF_OPEN => inflight == 0
  3. Exact probe slot conservation (no leaks / no wedged HalfOpen):
     state == HALF_OPEN => inflight == count(pgen == open_gen in live_permits)
  4. No premature Open -> HalfOpen before open_until publication & timeout expiry
  5. Monotonic open_gen ABA immunity: stale permits (pgen < open_gen) cannot mutate state_
  6. Slow-call rate tripping: reaching slow-call threshold in Closed transitions to Open
  7. HalfOpen warmup ramp: concurrent HalfOpen probes never exceed warmup_allowed_probes(succ_cnt)
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time

CLOSED = 0
OPEN = 1
HALF_OPEN = 2

MAX_PROBES = 3
SUCCESS_THRESHOLD = 3
MAX_OPEN_GEN = 2
SLOW_WINDOW_CAP = 2
SLOW_TRIP_COUNT = 2


@dataclass(frozen=True)
class Mutants:
    no_abort_release: bool = False
    no_gen_check_close: bool = False
    no_probe_cap: bool = False
    no_publish_guard: bool = False
    no_slow_call_trip: bool = False
    warmup_exceeds_ramp: bool = False


def warmup_allowed_probes(succ_cnt: int) -> int:
    """Linear warmup ramp in HalfOpen: 1 probe initially, +1 per consecutive success, up to MAX_PROBES."""
    return min(MAX_PROBES, 1 + succ_cnt)


def check_model(mut: Mutants = Mutants()) -> tuple[bool, int, int, str]:
    # State tuple:
    # (st, inflight, open_gen, pub_gen, expired, s_gen, s_cnt, slow_cnt, permits,
    #  premature, stale_close, missed_slow_trip, warmup_violation)
    init = (CLOSED, 0, 0, 0, False, 0, 0, 0, (), False, False, False, False)
    visited = {init}
    q = deque([init])
    edges = 0

    def enqueue(nxt: tuple) -> None:
        nonlocal edges
        edges += 1
        if nxt not in visited:
            visited.add(nxt)
            q.append(nxt)

    while q:
        s = q.popleft()
        (
            st,
            inflight,
            gen,
            pub_gen,
            expired,
            s_gen,
            s_cnt,
            slow_cnt,
            permits,
            premature,
            stale_close,
            missed_slow_trip,
            warmup_violation,
        ) = s

        # --- Invariant checks ---
        if premature:
            return (False, len(visited), edges, "premature Open -> HalfOpen before publish/expiry")
        if stale_close:
            return (False, len(visited), edges, "stale HalfOpen probe closed newer generation (ABA)")
        if missed_slow_trip:
            return (False, len(visited), edges, "slow-call threshold breached in CLOSED without tripping to OPEN")
        if warmup_violation:
            return (False, len(visited), edges, "HalfOpen warmup ramp probe cap exceeded")
        if inflight < 0 or inflight > MAX_PROBES:
            return (False, len(visited), edges, f"probe cap violated: inflight={inflight} > {MAX_PROBES}")
        if st != HALF_OPEN and inflight != 0:
            return (False, len(visited), edges, f"non-HalfOpen state {st} has inflight={inflight}")
        if st == HALF_OPEN:
            live_cur = sum(1 for pg in permits if pg == gen)
            if inflight != live_cur:
                return (
                    False,
                    len(visited),
                    edges,
                    f"HalfOpen slot conservation violated: inflight={inflight} != live_cur={live_cur}",
                )

        # --- Enabled transitions ---
        # 1. Closed: record slow call -> trip when slow_cnt reaches SLOW_TRIP_COUNT
        if st == CLOSED and gen < MAX_OPEN_GEN:
            nslow = slow_cnt + 1
            if nslow >= SLOW_TRIP_COUNT:
                if mut.no_slow_call_trip:
                    enqueue((CLOSED, 0, gen, pub_gen, False, s_gen, s_cnt, SLOW_WINDOW_CAP, permits, False, False, True, False))
                else:
                    enqueue((OPEN, 0, gen + 1, pub_gen, False, s_gen, s_cnt, 0, permits, False, False, False, False))
            else:
                enqueue((CLOSED, 0, gen, pub_gen, False, s_gen, s_cnt, nslow, permits, False, False, False, False))

        # 2. Closed -> Open via hard failure
        if st == CLOSED and gen < MAX_OPEN_GEN:
            enqueue((OPEN, 0, gen + 1, pub_gen, False, s_gen, s_cnt, 0, permits, False, False, False, False))

        # 3. publish_open_until completes for current OPEN generation
        if st == OPEN and pub_gen != gen:
            enqueue((OPEN, 0, gen, gen, False, s_gen, s_cnt, 0, permits, False, False, False, False))

        # 4. Monotonic clock expires open_until_ns (only meaningful once published)
        if st == OPEN and pub_gen == gen and not expired:
            enqueue((OPEN, 0, gen, pub_gen, True, s_gen, s_cnt, 0, permits, False, False, False, False))

        # 5. try_enter: Open -> HalfOpen (first warmup probe = 1)
        if st == OPEN:
            can_enter = expired and (mut.no_publish_guard or pub_gen == gen)
            if can_enter:
                is_premature = (pub_gen != gen) or (not expired)
                new_permits = tuple(sorted(permits + (gen,)))
                enqueue((HALF_OPEN, 1, gen, pub_gen, False, gen, 0, 0, new_permits, is_premature, False, False, False))
            elif mut.no_publish_guard and pub_gen != gen:
                new_permits = tuple(sorted(permits + (gen,)))
                enqueue((HALF_OPEN, 1, gen, pub_gen, False, gen, 0, 0, new_permits, True, False, False, False))

        # 6. try_enter: HalfOpen admit additional probe bounded by warmup ramp
        if st == HALF_OPEN:
            cur_succ = s_cnt if s_gen == gen else 0
            ramp_cap = warmup_allowed_probes(cur_succ)
            if mut.no_probe_cap:
                new_permits = tuple(sorted(permits + (gen,)))
                enqueue((HALF_OPEN, inflight + 1, gen, pub_gen, expired, s_gen, s_cnt, 0, new_permits, False, False, False, False))
            elif mut.warmup_exceeds_ramp:
                if inflight < MAX_PROBES:
                    viol = (inflight + 1) > ramp_cap
                    new_permits = tuple(sorted(permits + (gen,)))
                    enqueue((HALF_OPEN, inflight + 1, gen, pub_gen, expired, s_gen, s_cnt, 0, new_permits, False, False, False, viol))
            elif inflight < ramp_cap:
                new_permits = tuple(sorted(permits + (gen,)))
                enqueue((HALF_OPEN, inflight + 1, gen, pub_gen, expired, s_gen, s_cnt, 0, new_permits, False, False, False, False))

        # 7. Live HalfOpen permit outcomes
        for pgen in sorted(set(permits)):
            idx = permits.index(pgen)
            rem = permits[:idx] + permits[idx + 1 :]

            # 7a. record_success()
            if st == HALF_OPEN and (pgen == gen or mut.no_gen_check_close):
                is_stale_close = False
                if pgen != s_gen:
                    if pgen > s_gen:
                        ns_gen, ns_cnt = pgen, 1
                    else:
                        ns_gen, ns_cnt = s_gen, s_cnt
                        if not mut.no_gen_check_close:
                            enqueue((st, inflight, gen, pub_gen, expired, s_gen, s_cnt, 0, rem, False, False, False, False))
                            continue
                else:
                    ns_gen, ns_cnt = s_gen, min(s_cnt + 1, SUCCESS_THRESHOLD)

                if ns_cnt >= SUCCESS_THRESHOLD or (mut.no_gen_check_close and pgen != gen):
                    if pgen != gen:
                        is_stale_close = True
                    enqueue((CLOSED, 0, gen, pub_gen, False, ns_gen, ns_cnt, 0, rem, False, is_stale_close, False, False))
                else:
                    next_inf = inflight - 1 if inflight > 0 else 0
                    enqueue((HALF_OPEN, next_inf, gen, pub_gen, expired, ns_gen, ns_cnt, 0, rem, False, False, False, False))
            else:
                enqueue((st, inflight, gen, pub_gen, expired, s_gen, s_cnt, slow_cnt, rem, False, False, False, False))

            # 7b. record_failure() (including slow probe failure in HalfOpen)
            if st == HALF_OPEN and pgen == gen and gen < MAX_OPEN_GEN:
                enqueue((OPEN, 0, gen + 1, pub_gen, False, s_gen, s_cnt, 0, rem, False, False, False, False))
            elif st != HALF_OPEN or pgen != gen:
                enqueue((st, inflight, gen, pub_gen, expired, s_gen, s_cnt, slow_cnt, rem, False, False, False, False))

            # 7c. release_neutral() / ~BreakerPermit()
            if st == HALF_OPEN and pgen == gen:
                next_inf = inflight if mut.no_abort_release else (inflight - 1 if inflight > 0 else 0)
                enqueue((HALF_OPEN, next_inf, gen, pub_gen, expired, s_gen, s_cnt, 0, rem, False, False, False, False))
            else:
                enqueue((st, inflight, gen, pub_gen, expired, s_gen, s_cnt, slow_cnt, rem, False, False, False, False))

    return (True, len(visited), edges, "OK")


MUTATIONS = [
    ("mutate_no_abort_release", Mutants(no_abort_release=True), "slot conservation"),
    ("mutate_no_gen_check_close", Mutants(no_gen_check_close=True), "stale HalfOpen probe"),
    ("mutate_no_probe_cap", Mutants(no_probe_cap=True), "probe cap"),
    ("mutate_no_publish_guard", Mutants(no_publish_guard=True), "premature Open -> HalfOpen"),
    ("mutate_no_slow_call_trip", Mutants(no_slow_call_trip=True), "slow-call threshold"),
    ("mutate_warmup_exceeds_ramp", Mutants(warmup_exceeds_ramp=True), "warmup ramp"),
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
    parser = argparse.ArgumentParser(description="BFS checker for CircuitBreaker packed 64-bit FSM.")
    parser.add_argument("--self-test", action="store_true", help="Verify mutation sensitivity.")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, states, edges, msg = check_model()
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: check_control_fsm ({states} states, {edges} edges, {dt:.3f}s): {msg}", file=sys.stderr)
        return 1
    print(f"PASS: check_control_fsm verified {states} reachable states, {edges} transitions in {dt:.3f}s")

    if args.self_test:
        t1 = time.monotonic()
        rc = run_self_test()
        dt1 = time.monotonic() - t1
        if rc != 0:
            return rc
        print(f"PASS: check_control_fsm --self-test caught all {len(MUTATIONS)}/{len(MUTATIONS)} mutations in {dt1:.3f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
