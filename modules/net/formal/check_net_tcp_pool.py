#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/net TcpConnectionPool<MaxConns>.

Verifies 4 core invariants across all interleavings of acquire (hit / miss / stale-probe eviction /
idle-timeout eviction / drain rejection), release_healthy, discard, stale-handle ABA calls,
begin_drain, and close_all_idle:
  1. SlotConservation          - idle + checked_out + free == MAX_CONNS at every state.
  2. GenerationalAbaRejected   - Stale handle release_healthy/discard never affects a re-allocated slot.
  3. DrainGuardBalance         - Draining rejects new acquires; all checked-out handles return/discard -> drained.
  4. ByteGateLeaseConservation - active_leases == idle + checked_out (0 lease leaks on discard/evict/drain).
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Optional

SLOT_FREE = 0
SLOT_IDLE = 1
SLOT_CHECKED_OUT = 2

MAX_CONNS = 2


@dataclass(frozen=True)
class PoolState:
    states: tuple[int, int] = (SLOT_FREE, SLOT_FREE)
    gens: tuple[int, int] = (1, 1)
    idle_count: int = 0
    checked_out_count: int = 0
    free_count: int = MAX_CONNS
    active_leases: int = 0
    draining: bool = False
    drained: bool = False
    drain_inflight: int = 0
    # Optional stale handle remembered from an earlier checkout of slot 0
    stale_handle_gen: int = 0
    ops_done: int = 0
    # Violation latches
    aba_corrupted: bool = False
    admitted_while_draining: bool = False


def run_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Explore all reachable interleavings for a given mutation mode."""
    init = PoolState()
    q: collections.deque[PoolState] = collections.deque([init])
    visited: set[PoolState] = {init}
    transitions = 0

    while q:
        s = q.popleft()

        # Invariant 1: SlotConservation
        actual_idle = sum(1 for st in s.states if st == SLOT_IDLE)
        actual_out = sum(1 for st in s.states if st == SLOT_CHECKED_OUT)
        actual_free = sum(1 for st in s.states if st == SLOT_FREE)
        if (
            s.idle_count != actual_idle
            or s.checked_out_count != actual_out
            or s.free_count != actual_free
            or (s.idle_count + s.checked_out_count + s.free_count) != MAX_CONNS
        ):
            return False, "SlotConservation", len(visited), transitions

        # Invariant 2: GenerationalAbaRejected
        if s.aba_corrupted:
            return False, "GenerationalAbaRejected", len(visited), transitions

        # Invariant 3: DrainGuardBalance
        if s.admitted_while_draining:
            return False, "DrainGuardBalance", len(visited), transitions
        if s.drain_inflight != s.checked_out_count:
            return False, "DrainGuardBalance", len(visited), transitions
        if s.draining and s.checked_out_count == 0 and not s.drained:
            return False, "DrainGuardBalance", len(visited), transitions
        if s.drained and (not s.draining or s.checked_out_count != 0):
            return False, "DrainGuardBalance", len(visited), transitions

        # Invariant 4: ByteGateLeaseConservation
        if s.active_leases != (s.idle_count + s.checked_out_count):
            return False, "ByteGateLeaseConservation", len(visited), transitions

        if s.ops_done >= 5:
            continue

        next_states: list[PoolState] = []

        # Transition 1: async_acquire()
        if s.draining:
            if mutation == "admit_while_draining":
                for i in range(MAX_CONNS):
                    if s.states[i] == SLOT_FREE:
                        st = list(s.states)
                        st[i] = SLOT_CHECKED_OUT
                        next_states.append(PoolState(
                            states=(st[0], st[1]),
                            gens=s.gens,
                            idle_count=s.idle_count,
                            checked_out_count=s.checked_out_count + 1,
                            free_count=s.free_count - 1,
                            active_leases=s.active_leases + 1,
                            draining=True,
                            drained=False,
                            drain_inflight=s.drain_inflight + 1,
                            stale_handle_gen=s.stale_handle_gen,
                            ops_done=s.ops_done + 1,
                            admitted_while_draining=True,
                        ))
                        break
        else:
            # 1a: Cache hit on first idle slot (healthy)
            idle_idx = next((i for i in range(MAX_CONNS) if s.states[i] == SLOT_IDLE), None)
            if idle_idx is not None:
                st = list(s.states)
                st[idle_idx] = SLOT_CHECKED_OUT
                next_states.append(PoolState(
                    states=(st[0], st[1]),
                    gens=s.gens,
                    idle_count=s.idle_count - 1,
                    checked_out_count=s.checked_out_count + 1,
                    free_count=s.free_count,
                    active_leases=s.active_leases,
                    draining=s.draining,
                    drained=s.drained,
                    drain_inflight=s.drain_inflight + 1,
                    stale_handle_gen=s.stale_handle_gen,
                    ops_done=s.ops_done + 1,
                ))

                # 1b: Stale probe_peer_closed() eviction of idle slot
                st2 = list(s.states)
                gn2 = list(s.gens)
                st2[idle_idx] = SLOT_FREE
                if mutation != "skip_gen_bump_on_evict":
                    gn2[idle_idx] = (gn2[idle_idx] % 7) + 1
                lease_delta = 0 if mutation == "leak_lease_on_stale_evict" else -1
                next_states.append(PoolState(
                    states=(st2[0], st2[1]),
                    gens=(gn2[0], gn2[1]),
                    idle_count=s.idle_count - 1,
                    checked_out_count=s.checked_out_count,
                    free_count=s.free_count + 1,
                    active_leases=s.active_leases + lease_delta,
                    draining=s.draining,
                    drained=s.drained,
                    drain_inflight=s.drain_inflight,
                    stale_handle_gen=s.stale_handle_gen,
                    ops_done=s.ops_done + 1,
                ))

            # 1c: Cache miss -> allocate free slot + ByteGate lease
            free_idx = next((i for i in range(MAX_CONNS) if s.states[i] == SLOT_FREE), None)
            if free_idx is not None:
                st = list(s.states)
                st[free_idx] = SLOT_CHECKED_OUT
                next_states.append(PoolState(
                    states=(st[0], st[1]),
                    gens=s.gens,
                    idle_count=s.idle_count,
                    checked_out_count=s.checked_out_count + 1,
                    free_count=s.free_count - 1,
                    active_leases=s.active_leases + 1,
                    draining=s.draining,
                    drained=s.drained,
                    drain_inflight=s.drain_inflight + 1,
                    stale_handle_gen=s.stale_handle_gen,
                    ops_done=s.ops_done + 1,
                ))

        # Transition 2: release_healthy() on any checked-out slot
        for i in range(MAX_CONNS):
            if s.states[i] == SLOT_CHECKED_OUT:
                new_out = s.checked_out_count - 1
                new_inf = s.drain_inflight - (0 if mutation == "leak_drain_guard_on_release" else 1)
                new_drained = s.draining and (new_inf == 0)
                st = list(s.states)
                gn = list(s.gens)
                if s.draining:
                    # During drain, release_healthy closes slot & releases ByteGate lease
                    st[i] = SLOT_FREE
                    gn[i] = (gn[i] % 7) + 1
                    lease_delta = 0 if mutation == "leak_lease_on_drain_close" else -1
                    next_states.append(PoolState(
                        states=(st[0], st[1]),
                        gens=(gn[0], gn[1]),
                        idle_count=s.idle_count,
                        checked_out_count=new_out,
                        free_count=s.free_count + 1,
                        active_leases=s.active_leases + lease_delta,
                        draining=s.draining,
                        drained=new_drained,
                        drain_inflight=new_inf,
                        stale_handle_gen=s.gens[0] if i == 0 else s.stale_handle_gen,
                        ops_done=s.ops_done + 1,
                    ))
                else:
                    st[i] = SLOT_IDLE
                    old_gen = gn[i]
                    if mutation != "skip_gen_bump_on_release_healthy":
                        gn[i] = (gn[i] % 7) + 1
                    free_delta = 1 if mutation == "double_count_free_on_release" else 0
                    next_states.append(PoolState(
                        states=(st[0], st[1]),
                        gens=(gn[0], gn[1]),
                        idle_count=s.idle_count + 1,
                        checked_out_count=new_out,
                        free_count=s.free_count + free_delta,
                        active_leases=s.active_leases,
                        draining=s.draining,
                        drained=new_drained,
                        drain_inflight=new_inf,
                        stale_handle_gen=old_gen if i == 0 else s.stale_handle_gen,
                        ops_done=s.ops_done + 1,
                    ))

        # Transition 3: discard() on any checked-out slot
        for i in range(MAX_CONNS):
            if s.states[i] == SLOT_CHECKED_OUT:
                st = list(s.states)
                gn = list(s.gens)
                st[i] = SLOT_FREE
                old_gen = gn[i]
                if mutation != "skip_gen_bump_on_discard":
                    gn[i] = (gn[i] % 7) + 1
                new_out = s.checked_out_count - 1
                new_inf = s.drain_inflight - 1
                new_drained = s.draining and (new_inf == 0)
                lease_delta = 0 if mutation == "leak_lease_on_discard" else -1
                next_states.append(PoolState(
                    states=(st[0], st[1]),
                    gens=(gn[0], gn[1]),
                    idle_count=s.idle_count,
                    checked_out_count=new_out,
                    free_count=s.free_count + 1,
                    active_leases=s.active_leases + lease_delta,
                    draining=s.draining,
                    drained=new_drained,
                    drain_inflight=new_inf,
                    stale_handle_gen=old_gen if i == 0 else s.stale_handle_gen,
                    ops_done=s.ops_done + 1,
                ))

        # Transition 4: Stale handle ABA discard attempt on slot 0
        if s.stale_handle_gen != 0 and s.states[0] == SLOT_CHECKED_OUT:
            if s.gens[0] == s.stale_handle_gen:
                # Stale handle matched a re-allocated slot (ABA violation!)
                next_states.append(PoolState(**{
                    **s.__dict__,
                    "aba_corrupted": True,
                    "ops_done": s.ops_done + 1,
                }))

        # Transition 5: begin_drain()
        if not s.draining:
            next_states.append(PoolState(**{
                **s.__dict__,
                "draining": True,
                "drained": (s.drain_inflight == 0),
                "ops_done": s.ops_done + 1,
            }))

        # Transition 6: close_all_idle()
        if s.idle_count > 0:
            st = list(s.states)
            gn = list(s.gens)
            closed = 0
            for i in range(MAX_CONNS):
                if st[i] == SLOT_IDLE:
                    st[i] = SLOT_FREE
                    gn[i] = (gn[i] % 7) + 1
                    closed += 1
            next_states.append(PoolState(
                states=(st[0], st[1]),
                gens=(gn[0], gn[1]),
                idle_count=0,
                checked_out_count=s.checked_out_count,
                free_count=s.free_count + closed,
                active_leases=s.active_leases - closed,
                draining=s.draining,
                drained=s.drained,
                drain_inflight=s.drain_inflight,
                stale_handle_gen=s.stale_handle_gen,
                ops_done=s.ops_done + 1,
            ))

        for ns in next_states:
            transitions += 1
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


MUTATIONS = [
    ("double_count_free_on_release", "SlotConservation"),
    ("skip_gen_bump_on_discard", "GenerationalAbaRejected"),
    ("skip_gen_bump_on_release_healthy", "GenerationalAbaRejected"),
    ("admit_while_draining", "DrainGuardBalance"),
    ("leak_drain_guard_on_release", "DrainGuardBalance"),
    ("leak_lease_on_discard", "ByteGateLeaseConservation"),
    ("leak_lease_on_stale_evict", "ByteGateLeaseConservation"),
    ("leak_lease_on_drain_close", "ByteGateLeaseConservation"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="Exhaustive BFS verifier for TcpConnectionPool")
    parser.add_argument("--self-test", "--run-self-test", dest="self_test", action="store_true",
                        help="Run baseline + 8 mutation tests")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, tag, states, trans = run_bfs("none")
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL: baseline violated {tag} (states={states}, transitions={trans}, {dt:.3f}s)", file=sys.stderr)
        return 1
    print(f"PASS: check_net_tcp_pool baseline verified ({states} states, {trans} transitions, {dt:.3f}s)")

    if args.self_test:
        for mut, expected in MUTATIONS:
            t1 = time.monotonic()
            mok, mtag, mstates, mtrans = run_bfs(mut)
            mdt = time.monotonic() - t1
            if mok or mtag != expected:
                print(
                    f"FAIL: mutation '{mut}' expected {expected}, got ok={mok} tag={mtag} "
                    f"(states={mstates}, transitions={mtrans}, {mdt:.3f}s)",
                    file=sys.stderr,
                )
                return 1
            print(f"PASS: mutation '{mut}' caught [{mtag}] ({mstates} states, {mtrans} transitions, {mdt:.3f}s)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
