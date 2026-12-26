#!/usr/bin/env python3
"""
Exhaustive BFS model checker for CodelShedder RFC 8289 state machine &
integer Newton-Raphson control_law
(modules/control/include/sluice/control/codel.hpp).

Models:
  - Exact integer Newton-Raphson `isqrt_u64` and Q16.16 `control_law(t, count)`
  - Canonical relative-clock state:
      (dropping, has_first_above, fa_rem, has_drop_next, dn_delta, drop_count, last_count, lifo_en)
    where:
      fa_rem   = max(0, first_above_time - now) in [0, INTERVAL]
      dn_delta = clamp(now - drop_next, -INTERVAL, RECENT_WINDOW)
  - Dequeue events with sojourn in {BELOW_TARGET, ABOVE_TARGET} and clock steps
    dt in {-1 (backward jitter clamped to 0), 0, 1, 2, INTERVAL, RECENT_WINDOW}

Verifies:
  1. Newton-Raphson isqrt_u64 exactness (x^2 <= n < (x+1)^2) and control_law monotonicity
     (step(c+1) <= step(c) for all c >= 1)
  2. Sojourn < target ALWAYS resets first_above_time, exits dropping state, and returns accept
  3. Never enters dropping state before sojourn >= target persists for full interval
  4. Dropping-state idle gap re-anchoring: when now - drop_next >= interval, drop_next
     re-anchors to now + step (never stays in the past causing back-to-back shed bursts)
  5. Re-entry within recent window (< 16 * interval) sets drop_count = delta (> 1) else 1
     and updates last_count = drop_count
  6. Adaptive LIFO discipline: prefer_lifo is NEVER emitted when enable_adaptive_lifo == False
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time

ACCEPT = 0
SHED = 1
PREFER_LIFO = 2

INTERVAL = 4
RECENT_WINDOW = 16 * INTERVAL  # 64
MAX_COUNT = 5
DT_CHOICES = (-1, 0, 1, 2, INTERVAL, RECENT_WINDOW)


@dataclass(frozen=True)
class Mutants:
    no_sojourn_reset: bool = False
    premature_drop_entry: bool = False
    no_reanchor_idle_gap: bool = False
    invert_control_law: bool = False
    wrong_recent_restart: bool = False
    lifo_when_disabled: bool = False


def isqrt_u64(n: int) -> int:
    """Exact mirror of sluice::control::detail::isqrt_u64."""
    if n <= 1:
        return n
    bits = n.bit_length()
    x = 1 << ((bits + 1) >> 1)
    nxt = (x + (n // x)) >> 1
    while nxt < x:
        x = nxt
        nxt = (x + (n // x)) >> 1
    return x


def control_law_step(interval: int, count: int, invert: bool = False) -> int:
    """Exact mirror of CodelShedder::control_law step = floor(interval / sqrt(count))."""
    c = 1 if count == 0 else count
    if invert:
        return interval * c
    sqrt_q16 = isqrt_u64(c << 32)
    return (interval << 16) // sqrt_q16


def verify_control_law_math(mut: Mutants) -> tuple[bool, str]:
    # 1. Verify isqrt_u64 exactness on dense range + 64-bit edge values
    test_vals = list(range(0, 2048)) + [
        (1 << 32) - 1,
        1 << 32,
        (1 << 32) + 1,
        (1 << 63) - 1,
        1 << 63,
        (1 << 64) - 1,
    ]
    for n in test_vals:
        r = isqrt_u64(n)
        if not (r * r <= n < (r + 1) * (r + 1)):
            return (False, f"isqrt_u64 exactness failed for n={n}: got {r}")

    # 2. Verify control_law monotonicity: step(c+1) <= step(c) for c in [1..512]
    prev = control_law_step(100_000_000, 1, invert=mut.invert_control_law)
    for c in range(2, 513):
        cur = control_law_step(100_000_000, c, invert=mut.invert_control_law)
        if cur > prev:
            return (False, f"control_law monotonicity violated: step({c})={cur} > step({c-1})={prev}")
        if cur == 0:
            return (False, f"control_law collapsed to 0 at count={c}")
        prev = cur

    return (True, "OK")


def clamp(v: int, lo: int, hi: int) -> int:
    return lo if v < lo else (hi if v > hi else v)


def check_model(mut: Mutants = Mutants()) -> tuple[bool, int, int, str]:
    ok_math, math_msg = verify_control_law_math(mut)
    if not ok_math:
        return (False, 0, 0, math_msg)

    # Explore both enable_adaptive_lifo = False and True
    # State: (dropping, has_fa, fa_rem, has_dn, dn_delta, drop_count, last_count, lifo_en)
    init_states = [
        (False, False, 0, False, 0, 0, 0, False),
        (False, False, 0, False, 0, 0, 0, True),
    ]
    visited = set(init_states)
    q = deque(init_states)
    edges = 0

    def enqueue(nxt: tuple) -> None:
        nonlocal edges
        edges += 1
        if nxt not in visited:
            visited.add(nxt)
            q.append(nxt)

    while q:
        dropping, has_fa, fa_rem, has_dn, dn_delta, drop_cnt, last_cnt, lifo_en = q.popleft()

        # State invariants
        if dropping and not has_dn:
            return (False, len(visited), edges, "dropping state without valid drop_next")
        if dropping and not has_fa:
            return (False, len(visited), edges, "dropping state without active first_above_time")
        if has_fa and (fa_rem < 0 or fa_rem > INTERVAL):
            return (False, len(visited), edges, f"fa_rem out of bounds: {fa_rem}")

        for dt_raw in DT_CHOICES:
            # Monotonic clock guard clamps backward jitter to 0
            dt = 0 if dt_raw < 0 else dt_raw

            # Advance relative clocks by dt
            adv_fa_rem = max(0, fa_rem - dt) if has_fa else 0
            adv_dn_delta = clamp(dn_delta + dt, -INTERVAL, RECENT_WINDOW) if has_dn else 0

            for above_target in (False, True):
                # --- RFC 8289 Section 4.2 ok_to_drop ---
                ok_to_drop = False
                n_has_fa = has_fa
                n_fa_rem = adv_fa_rem

                if not above_target:
                    if not mut.no_sojourn_reset:
                        n_has_fa = False
                        n_fa_rem = 0
                else:
                    if not n_has_fa:
                        n_has_fa = True
                        n_fa_rem = INTERVAL
                        if mut.premature_drop_entry:
                            ok_to_drop = True
                    else:
                        if n_fa_rem == 0:
                            ok_to_drop = True

                # --- RFC 8289 Section 4.3 dropping state machine ---
                n_dropping = dropping
                n_has_dn = has_dn
                n_dn_delta = adv_dn_delta
                n_drop_cnt = drop_cnt
                n_last_cnt = last_cnt
                action = ACCEPT

                if dropping:
                    if not ok_to_drop:
                        n_dropping = False
                        action = ACCEPT
                    elif adv_dn_delta >= 0:
                        if n_drop_cnt < MAX_COUNT:
                            n_drop_cnt += 1
                        step = max(1, control_law_step(INTERVAL, n_drop_cnt))
                        # Re-anchor if idle gap >= interval
                        if (not mut.no_reanchor_idle_gap) and adv_dn_delta >= INTERVAL:
                            # base = now -> new drop_next = now + step -> now - drop_next = -step
                            n_dn_delta = -step
                        else:
                            # base = drop_next -> new drop_next = drop_next + step
                            # new (now - drop_next') = adv_dn_delta - step
                            n_dn_delta = adv_dn_delta - step
                        action = SHED
                    else:
                        if lifo_en or mut.lifo_when_disabled:
                            action = PREFER_LIFO
                        else:
                            action = ACCEPT
                else:
                    if ok_to_drop:
                        n_dropping = True
                        delta = (drop_cnt - last_cnt) if (drop_cnt > last_cnt) else 1
                        if has_dn and delta > 1 and adv_dn_delta < RECENT_WINDOW:
                            n_drop_cnt = 0 if mut.wrong_recent_restart else delta
                        else:
                            n_drop_cnt = 1
                        n_last_cnt = n_drop_cnt
                        step = max(1, control_law_step(INTERVAL, n_drop_cnt))
                        n_dn_delta = -step
                        n_has_dn = True
                        action = SHED
                    elif n_has_fa and (lifo_en or mut.lifo_when_disabled):
                        action = PREFER_LIFO
                    else:
                        action = ACCEPT

                # --- Post-transition invariant checks ---
                if not above_target:
                    if n_has_fa or n_dropping or action != ACCEPT:
                        return (
                            False,
                            len(visited),
                            edges,
                            "sojourn < target failed to reset first_above / exit dropping / accept",
                        )

                if (not dropping) and n_dropping:
                    # Must only enter dropping after full interval elapsed
                    if (not has_fa) or (adv_fa_rem > 0):
                        return (
                            False,
                            len(visited),
                            edges,
                            "premature dropping entry before full interval elapsed",
                        )
                    if n_drop_cnt < 1 or n_last_cnt != n_drop_cnt:
                        return (
                            False,
                            len(visited),
                            edges,
                            f"invalid drop_count/last_count on drop entry: drop={n_drop_cnt}, last={n_last_cnt}",
                        )

                if dropping and ok_to_drop and adv_dn_delta >= INTERVAL:
                    # After large idle gap re-anchor, drop_next must be strictly in the future (dn_delta < 0)
                    if n_dn_delta >= 0:
                        return (
                            False,
                            len(visited),
                            edges,
                            f"idle-gap re-anchor failed: drop_next remained in past (dn_delta={n_dn_delta})",
                        )

                if (not lifo_en) and action == PREFER_LIFO:
                    return (
                        False,
                        len(visited),
                        edges,
                        "prefer_lifo emitted while enable_adaptive_lifo is False",
                    )

                n_dn_delta_clamped = clamp(n_dn_delta, -INTERVAL, RECENT_WINDOW)
                enqueue((n_dropping, n_has_fa, n_fa_rem, n_has_dn, n_dn_delta_clamped, n_drop_cnt, n_last_cnt, lifo_en))

    return (True, len(visited), edges, "OK")


MUTATIONS = [
    ("mutate_no_sojourn_reset", Mutants(no_sojourn_reset=True), "sojourn < target failed"),
    ("mutate_premature_drop_entry", Mutants(premature_drop_entry=True), "premature dropping entry"),
    ("mutate_no_reanchor_idle_gap", Mutants(no_reanchor_idle_gap=True), "idle-gap re-anchor failed"),
    ("mutate_invert_control_law", Mutants(invert_control_law=True), "control_law monotonicity violated"),
    ("mutate_wrong_recent_restart", Mutants(wrong_recent_restart=True), "invalid drop_count/last_count"),
    ("mutate_lifo_when_disabled", Mutants(lifo_when_disabled=True), "prefer_lifo emitted while enable_adaptive_lifo is False"),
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
    parser = argparse.ArgumentParser(description="BFS checker for CodelShedder RFC 8289 state machine.")
    parser.add_argument("--self-test", "--run-self-test", dest="self_test", action="store_true",
                        help="Verify mutation sensitivity.")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, states, edges, msg = check_model()
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: check_control_codel ({states} states, {edges} edges, {dt:.3f}s): {msg}", file=sys.stderr)
        return 1
    print(f"PASS: check_control_codel verified {states} reachable states, {edges} transitions in {dt:.3f}s")

    if args.self_test:
        t1 = time.monotonic()
        rc = run_self_test()
        dt1 = time.monotonic() - t1
        if rc != 0:
            return rc
        print(f"PASS: check_control_codel --self-test caught all {len(MUTATIONS)}/{len(MUTATIONS)} mutations in {dt1:.3f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
