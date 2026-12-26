#!/usr/bin/env python3
"""
Exhaustive BFS model checker for TenantConcurrencyQuota's lock-free 4-step CAS
acquisition, multi-step rollback, and release protocol
(modules/control/include/sluice/control/tenant_quota.hpp).

Models:
  - 2 registered tenants (tid in {0, 1}) with per-tenant caps (T_MAX_INF=2, T_MAX_BYTES=3)
  - Global aggregate caps (TOTAL_MAX_INF=2, TOTAL_MAX_BYTES=3)
  - 2 concurrent workers interleaving the 4-step try_acquire(tid, nbytes in {1, 2}):
      Step 1: CAS s.current_inflight += 1 (<= T_MAX_INF)
      Step 2: CAS s.current_bytes    += nbytes (<= T_MAX_BYTES), else rollback Step 1
      Step 3: CAS total_inflight     += 1 (<= TOTAL_MAX_INF), else rollback Step 2 -> Step 1
      Step 4: CAS total_bytes        += nbytes (<= TOTAL_MAX_BYTES), else rollback Step 3 -> 2 -> 1
  - Concurrent release(tid, nbytes) of any held lease

Verifies:
  1. Per-tenant & global cap conservation (0 <= counter <= cap for all 4 counters)
  2. Zero underflow on every rollback and release step
  3. Exact accounting conservation (zero leak):
       t_inf[t]   == held_inf[t]   + inflight_reserved_t_inf[t]
       t_bytes[t] == held_bytes[t] + inflight_reserved_t_bytes[t]
       g_inf      == sum(held_inf) + inflight_reserved_g_inf
       g_bytes    == sum(held_bytes) + inflight_reserved_g_bytes
  4. Quiescent cleanliness: when no workers are active and no leases are held, all counters == 0
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time

NUM_TENANTS = 2
T_MAX_INF = 2
T_MAX_BYTES = 3
TOTAL_MAX_INF = 2
TOTAL_MAX_BYTES = 3
NUM_WORKERS = 2
REQUEST_BYTES = (1, 2)

# Worker program counters
PC_IDLE = 0
PC_AFTER_S1 = 1        # holds t_inf
PC_AFTER_S2 = 2        # holds t_inf, t_bytes
PC_AFTER_S3 = 3        # holds t_inf, t_bytes, g_inf
PC_RB_S2_TINF = 4      # S2 failed -> undo t_inf
PC_RB_S3_TBYTES = 5    # S3 failed -> undo t_bytes, then t_inf
PC_RB_S3_TINF = 6      # S3 failed -> undo t_inf
PC_RB_S4_GINF = 7      # S4 failed -> undo g_inf, then t_bytes, then t_inf
PC_RB_S4_TBYTES = 8    # S4 failed -> undo t_bytes, then t_inf
PC_RB_S4_TINF = 9      # S4 failed -> undo t_inf


@dataclass(frozen=True)
class Mutants:
    skip_s2_rollback: bool = False
    skip_s3_bytes_rollback: bool = False
    skip_s4_ginf_rollback: bool = False
    skip_s4_tinf_rollback: bool = False
    no_global_byte_cap: bool = False
    double_release_underflow: bool = False


def expected_worker_reservations(workers: tuple[tuple[int, int, int], ...]) -> tuple[list[int], list[int], int, int]:
    """Compute exact counters currently reserved by in-flight acquire/rollback workers."""
    wt_inf = [0] * NUM_TENANTS
    wt_bytes = [0] * NUM_TENANTS
    wg_inf = 0
    wg_bytes = 0
    for pc, tid, nb in workers:
        if pc == PC_IDLE:
            continue
        if pc in (PC_AFTER_S1, PC_RB_S2_TINF, PC_RB_S3_TINF, PC_RB_S4_TINF):
            wt_inf[tid] += 1
        elif pc in (PC_AFTER_S2, PC_RB_S3_TBYTES, PC_RB_S4_TBYTES):
            wt_inf[tid] += 1
            wt_bytes[tid] += nb
        elif pc in (PC_AFTER_S3, PC_RB_S4_GINF):
            wt_inf[tid] += 1
            wt_bytes[tid] += nb
            wg_inf += 1
    return wt_inf, wt_bytes, wg_inf, wg_bytes


def check_model(mut: Mutants = Mutants()) -> tuple[bool, int, int, str]:
    # State: (t_inf, t_bytes, g_inf, g_bytes, workers, leases, underflow_flag)
    #   t_inf:   (t0_inf, t1_inf)
    #   t_bytes: (t0_bytes, t1_bytes)
    #   workers: sorted tuple of (pc, tid, nbytes) of length NUM_WORKERS
    #   leases:  sorted tuple of (tid, nbytes) for currently held leases
    init_workers = tuple((PC_IDLE, 0, 0) for _ in range(NUM_WORKERS))
    init = ((0, 0), (0, 0), 0, 0, init_workers, (), False)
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
        t_inf, t_bytes, g_inf, g_bytes, workers, leases, underflow = q.popleft()

        # --- Invariant checks ---
        if underflow:
            return (False, len(visited), edges, "counter underflow detected on decrement")
        for tid in range(NUM_TENANTS):
            if t_inf[tid] < 0 or t_inf[tid] > T_MAX_INF:
                return (False, len(visited), edges, f"tenant {tid} inflight cap violated: {t_inf[tid]} > {T_MAX_INF}")
            if t_bytes[tid] < 0 or t_bytes[tid] > T_MAX_BYTES:
                return (False, len(visited), edges, f"tenant {tid} bytes cap violated: {t_bytes[tid]} > {T_MAX_BYTES}")
        if g_inf < 0 or g_inf > TOTAL_MAX_INF:
            return (False, len(visited), edges, f"global inflight cap violated: {g_inf} > {TOTAL_MAX_INF}")
        if g_bytes < 0 or g_bytes > TOTAL_MAX_BYTES:
            return (False, len(visited), edges, f"global bytes cap violated: {g_bytes} > {TOTAL_MAX_BYTES}")

        # Exact conservation (zero leak)
        held_inf = [0] * NUM_TENANTS
        held_bytes = [0] * NUM_TENANTS
        for tid, nb in leases:
            held_inf[tid] += 1
            held_bytes[tid] += nb
        wt_inf, wt_bytes, wg_inf, wg_bytes = expected_worker_reservations(workers)

        for tid in range(NUM_TENANTS):
            if t_inf[tid] != held_inf[tid] + wt_inf[tid]:
                return (
                    False,
                    len(visited),
                    edges,
                    f"tenant {tid} inflight leak/mismatch: {t_inf[tid]} != held({held_inf[tid]})+work({wt_inf[tid]})",
                )
            if t_bytes[tid] != held_bytes[tid] + wt_bytes[tid]:
                return (
                    False,
                    len(visited),
                    edges,
                    f"tenant {tid} bytes leak/mismatch: {t_bytes[tid]} != held({held_bytes[tid]})+work({wt_bytes[tid]})",
                )
        if g_inf != sum(held_inf) + wg_inf:
            return (
                False,
                len(visited),
                edges,
                f"global inflight leak/mismatch: {g_inf} != held({sum(held_inf)})+work({wg_inf})",
            )
        if g_bytes != sum(held_bytes) + wg_bytes:
            return (
                False,
                len(visited),
                edges,
                f"global bytes leak/mismatch: {g_bytes} != held({sum(held_bytes)})+work({wg_bytes})",
            )

        # --- Transitions ---
        # 1. Worker steps (deduplicate identical worker states)
        seen_w: set[tuple[int, int, int]] = set()
        for wi, w in enumerate(workers):
            if w in seen_w:
                continue
            seen_w.add(w)
            pc, tid, nb = w
            other_w = workers[:wi] + workers[wi + 1 :]

            if pc == PC_IDLE:
                # Start try_acquire(ntid, nnb) -> Step 1: CAS s.current_inflight += 1
                for ntid in range(NUM_TENANTS):
                    for nnb in REQUEST_BYTES:
                        if t_inf[ntid] + 1 <= T_MAX_INF:
                            nt_inf = list(t_inf)
                            nt_inf[ntid] += 1
                            nw = tuple(sorted(other_w + ((PC_AFTER_S1, ntid, nnb),)))
                            enqueue((tuple(nt_inf), t_bytes, g_inf, g_bytes, nw, leases, False))
                        # else: Step 1 rejected cleanly (state unchanged)

            elif pc == PC_AFTER_S1:
                # Step 2: CAS s.current_bytes += nb
                if t_bytes[tid] + nb <= T_MAX_BYTES:
                    nt_bytes = list(t_bytes)
                    nt_bytes[tid] += nb
                    nw = tuple(sorted(other_w + ((PC_AFTER_S2, tid, nb),)))
                    enqueue((t_inf, tuple(nt_bytes), g_inf, g_bytes, nw, leases, False))
                else:
                    if mut.skip_s2_rollback:
                        nw = tuple(sorted(other_w + ((PC_IDLE, 0, 0),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))
                    else:
                        nw = tuple(sorted(other_w + ((PC_RB_S2_TINF, tid, nb),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))

            elif pc == PC_AFTER_S2:
                # Step 3: CAS total_inflight += 1
                if g_inf + 1 <= TOTAL_MAX_INF:
                    nw = tuple(sorted(other_w + ((PC_AFTER_S3, tid, nb),)))
                    enqueue((t_inf, t_bytes, g_inf + 1, g_bytes, nw, leases, False))
                else:
                    if mut.skip_s3_bytes_rollback:
                        nw = tuple(sorted(other_w + ((PC_RB_S3_TINF, tid, nb),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))
                    else:
                        nw = tuple(sorted(other_w + ((PC_RB_S3_TBYTES, tid, nb),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))

            elif pc == PC_AFTER_S3:
                # Step 4: CAS total_bytes += nb
                if mut.no_global_byte_cap or (g_bytes + nb <= TOTAL_MAX_BYTES):
                    nw = tuple(sorted(other_w + ((PC_IDLE, 0, 0),)))
                    nleases = tuple(sorted(leases + ((tid, nb),)))
                    enqueue((t_inf, t_bytes, g_inf, g_bytes + nb, nw, nleases, False))
                else:
                    if mut.skip_s4_ginf_rollback:
                        nw = tuple(sorted(other_w + ((PC_RB_S4_TBYTES, tid, nb),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))
                    else:
                        nw = tuple(sorted(other_w + ((PC_RB_S4_GINF, tid, nb),)))
                        enqueue((t_inf, t_bytes, g_inf, g_bytes, nw, leases, False))

            elif pc in (PC_RB_S2_TINF, PC_RB_S3_TINF, PC_RB_S4_TINF):
                nt_inf = list(t_inf)
                uf = nt_inf[tid] < 1
                nt_inf[tid] -= 1
                nw = tuple(sorted(other_w + ((PC_IDLE, 0, 0),)))
                enqueue((tuple(nt_inf), t_bytes, g_inf, g_bytes, nw, leases, uf))

            elif pc == PC_RB_S3_TBYTES:
                nt_bytes = list(t_bytes)
                uf = nt_bytes[tid] < nb
                nt_bytes[tid] -= nb
                nw = tuple(sorted(other_w + ((PC_RB_S3_TINF, tid, nb),)))
                enqueue((t_inf, tuple(nt_bytes), g_inf, g_bytes, nw, leases, uf))

            elif pc == PC_RB_S4_GINF:
                uf = g_inf < 1
                nw = tuple(sorted(other_w + ((PC_RB_S4_TBYTES, tid, nb),)))
                enqueue((t_inf, t_bytes, g_inf - 1, g_bytes, nw, leases, uf))

            elif pc == PC_RB_S4_TBYTES:
                nt_bytes = list(t_bytes)
                uf = nt_bytes[tid] < nb
                nt_bytes[tid] -= nb
                if mut.skip_s4_tinf_rollback:
                    nw = tuple(sorted(other_w + ((PC_IDLE, 0, 0),)))
                    enqueue((t_inf, tuple(nt_bytes), g_inf, g_bytes, nw, leases, uf))
                else:
                    nw = tuple(sorted(other_w + ((PC_RB_S4_TINF, tid, nb),)))
                    enqueue((t_inf, tuple(nt_bytes), g_inf, g_bytes, nw, leases, uf))

        # 2. Release any held lease (deduplicate identical leases)
        for lease in sorted(set(leases)):
            idx = leases.index(lease)
            rem_leases = leases[:idx] + leases[idx + 1 :]
            tid, nb = lease
            nt_inf = list(t_inf)
            nt_bytes = list(t_bytes)
            sub_ginf = 2 if mut.double_release_underflow else 1
            uf = (g_bytes < nb) or (nt_bytes[tid] < nb) or (g_inf < sub_ginf) or (nt_inf[tid] < 1)
            nt_bytes[tid] -= nb
            nt_inf[tid] -= 1
            enqueue((tuple(nt_inf), tuple(nt_bytes), g_inf - sub_ginf, g_bytes - nb, workers, rem_leases, uf))

    return (True, len(visited), edges, "OK")


MUTATIONS = [
    ("mutate_skip_s2_rollback", Mutants(skip_s2_rollback=True), "inflight leak/mismatch"),
    ("mutate_skip_s3_bytes_rollback", Mutants(skip_s3_bytes_rollback=True), "bytes leak/mismatch"),
    ("mutate_skip_s4_ginf_rollback", Mutants(skip_s4_ginf_rollback=True), "global inflight leak/mismatch"),
    ("mutate_skip_s4_tinf_rollback", Mutants(skip_s4_tinf_rollback=True), "inflight leak/mismatch"),
    ("mutate_no_global_byte_cap", Mutants(no_global_byte_cap=True), "global bytes cap violated"),
    ("mutate_double_release_underflow", Mutants(double_release_underflow=True), "underflow"),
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
    parser = argparse.ArgumentParser(description="BFS checker for TenantConcurrencyQuota 4-step CAS & rollback.")
    parser.add_argument("--self-test", "--run-self-test", dest="self_test", action="store_true",
                        help="Verify mutation sensitivity.")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, states, edges, msg = check_model()
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: check_control_tenant_quota ({states} states, {edges} edges, {dt:.3f}s): {msg}", file=sys.stderr)
        return 1
    print(f"PASS: check_control_tenant_quota verified {states} reachable states, {edges} transitions in {dt:.3f}s")

    if args.self_test:
        t1 = time.monotonic()
        rc = run_self_test()
        dt1 = time.monotonic() - t1
        if rc != 0:
            return rc
        print(f"PASS: check_control_tenant_quota --self-test caught all {len(MUTATIONS)}/{len(MUTATIONS)} mutations in {dt1:.3f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
