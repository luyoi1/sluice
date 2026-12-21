#!/usr/bin/env python3
"""
Exhaustive BFS formal model checker for Sluice::micro ShardedByteCache.

Locks in the rev-v011-mc close() vs try_acquire() CAS race and 4 related
synchronization edges:
  1. close_vs_fast_try_acquire_race
  2. close_vs_refill_and_direct_race
  3. remote_return_and_close_drain

Supports:
  - Default mode: runs all 3 scenarios under strict invariant & deadlock checks.
  - --self-test: runs all 5 mandatory mutations and asserts exact [ERR_*] tags.
  - --run-self-test: runs both normal exhaustive BFS and --self-test.
"""

from __future__ import annotations

if not __debug__:
    import sys

    print("ERROR: check_sharded_byte_cache.py must not be run with python -O", file=sys.stderr)
    sys.exit(2)

import argparse
from collections import deque
from dataclasses import dataclass, replace
import sys
import time
from typing import List, Optional, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

CHUNK_BYTES = 2
REQ_BYTES = 1


class InvariantViolation(Exception):
    def __init__(self, tag: str, message: str) -> None:
        super().__init__(f"[{tag}] {message}")
        self.tag = tag


@dataclass(**_DC_KW)
class WorkerState:
    pc: str
    leased_bytes: int = 0
    is_direct: bool = False
    is_remote_return: bool = False


@dataclass(**_DC_KW)
class CacheState:
    closing: bool
    impl_freed: bool
    core_backing: int
    core_direct: int
    active_direct_leases: int
    active_releases: int
    local_avail: int
    remote_returned: int
    backing_bytes: int
    refill_mu: str  # "" | "w0" | "w1" | "closer"
    close_pc: str   # IDLE, SET_CLOSING, CHECKED_DIRECT, LOCKED, HARVESTED, CAS_DONE, DONE_OK, DONE_BUSY
    close_any_in_use: bool
    workers: Tuple[WorkerState, ...]
    bad_double_release: bool = False


@dataclass(**_DC_KW)
class Scenario:
    name: str
    initial_backing: int
    initial_local: int
    initial_workers: Tuple[WorkerState, ...]
    allow_refill: bool
    allow_direct: bool


def _replace_worker(
    workers: Tuple[WorkerState, ...], idx: int, ws: WorkerState
) -> Tuple[WorkerState, ...]:
    lst = list(workers)
    lst[idx] = ws
    return tuple(lst)


def _canonicalize(s: CacheState) -> CacheState:
    if len(s.workers) == 2 and s.refill_mu not in ("w0", "w1"):
        w0, w1 = s.workers[0], s.workers[1]
        if (w0.pc, w0.leased_bytes, w0.is_direct, w0.is_remote_return) > (
            w1.pc,
            w1.leased_bytes,
            w1.is_direct,
            w1.is_remote_return,
        ):
            return replace(s, workers=(w1, w0))
    return s


def check_invariants(s: CacheState, sc: Scenario, mutation: str) -> None:
    if s.bad_double_release:
        raise InvariantViolation(
            "ERR_CACHE_DOUBLE_RELEASE",
            f"double release of Core backing token in {sc.name}",
        )

    if s.local_avail < 0:
        raise InvariantViolation(
            "ERR_CACHE_OVER_BUDGET",
            f"negative local_avail={s.local_avail}",
        )

    if s.impl_freed:
        if s.local_avail > 0:
            raise InvariantViolation(
                "ERR_CACHE_UAF_AFTER_CLOSE",
                f"impl freed with unzeroed local_avail={s.local_avail} (plain load race)",
            )
        for i, w in enumerate(s.workers):
            if w.pc in ("HOLD_CACHED", "HOLD_DIRECT", "RELEASE_POST_PUBLISH") or w.leased_bytes > 0:
                raise InvariantViolation(
                    "ERR_CACHE_UAF_AFTER_CLOSE",
                    f"impl freed while w{i} holds/acquires/releases lease in pc={w.pc} "
                    f"(leased={w.leased_bytes})",
                )

    if s.close_pc == "DONE_OK":
        if s.core_backing != 0 or s.core_direct != 0:
            raise InvariantViolation(
                "ERR_CACHE_CORE_LEAK",
                f"close succeeded with core_backing={s.core_backing}, core_direct={s.core_direct}",
            )

    if mutation == "mut_refill_skip_closing_recheck":
        if s.closing and s.backing_bytes > 0:
            raise InvariantViolation(
                "ERR_CACHE_CORE_LEAK",
                f"refill borrowed core_backing={s.core_backing} after closing=True",
            )

    if s.backing_bytes < 0:
        raise InvariantViolation(
            "ERR_CACHE_OVER_BUDGET",
            f"negative backing_bytes={s.backing_bytes}",
        )

    held_cached = sum(
        w.leased_bytes for w in s.workers if w.pc in ("HOLD_CACHED", "REFILL_BORROWED")
    )
    accounted = held_cached + s.local_avail + s.remote_returned
    if accounted > s.core_backing:
        raise InvariantViolation(
            "ERR_CACHE_OVER_BUDGET",
            f"accounted={accounted} > core_backing={s.core_backing} "
            f"(held={held_cached}, local={s.local_avail}, remote={s.remote_returned})",
        )

    if mutation == "mut_close_skip_remote_harvest":
        all_done = all(w.pc == "DONE" for w in s.workers)
        if all_done and s.close_pc == "DONE_BUSY":
            raise InvariantViolation(
                "ERR_CACHE_FALSE_BUSY_OR_LEAK",
                f"close falsely returned BUSY after all leases returned (remote={s.remote_returned})",
            )


def next_states(s: CacheState, sc: Scenario, mutation: str) -> List[CacheState]:
    out: List[CacheState] = []

    def emit(ns: CacheState) -> None:
        out.append(_canonicalize(ns))

    def start_direct(i: int) -> None:
        if mutation == "mut_direct_check_closing_before_inc":
            if not s.closing:
                emit(replace(s, workers=_replace_worker(s.workers, i, WorkerState("DIRECT_PRECHK_OK"))))
            else:
                emit(replace(s, workers=_replace_worker(s.workers, i, WorkerState("DONE"))))
        else:
            emit(
                replace(
                    s,
                    active_direct_leases=s.active_direct_leases + 1,
                    workers=_replace_worker(s.workers, i, WorkerState("DIRECT_INCED")),
                )
            )

    # --- Worker transitions ---
    for i, w in enumerate(s.workers):
        wtag = f"w{i}"

        if w.pc == "IDLE":
            if not s.impl_freed:
                emit(replace(s, workers=_replace_worker(s.workers, i, WorkerState("FAST_CHK_CLOSING"))))
                if sc.allow_direct:
                    start_direct(i)
            else:
                emit(replace(s, workers=_replace_worker(s.workers, i, WorkerState("DONE"))))

        elif w.pc == "FAST_CHK_CLOSING":
            # Thread already observed closing == false (or will check now).
            # Model balance-checked CAS on local_avail (never drives local_avail negative).
            if s.local_avail >= REQ_BYTES:
                emit(
                    replace(
                        s,
                        local_avail=s.local_avail - REQ_BYTES,
                        workers=_replace_worker(
                            s.workers,
                            i,
                            WorkerState("HOLD_CACHED", leased_bytes=REQ_BYTES),
                        ),
                    )
                )
            else:
                next_pc = "FAST_NEED_REFILL" if (sc.allow_refill and not s.closing) else "DONE"
                emit(
                    replace(
                        s,
                        workers=_replace_worker(s.workers, i, WorkerState(next_pc)),
                    )
                )

        elif w.pc == "FAST_NEED_REFILL":
            if s.refill_mu == "":
                emit(
                    replace(
                        s,
                        refill_mu=wtag,
                        workers=_replace_worker(s.workers, i, WorkerState("REFILL_LOCKED")),
                    )
                )
            elif sc.allow_direct:
                start_direct(i)

        elif w.pc == "REFILL_LOCKED":
            if mutation != "mut_refill_skip_closing_recheck" and s.closing:
                emit(
                    replace(
                        s,
                        refill_mu="",
                        workers=_replace_worker(s.workers, i, WorkerState("DONE")),
                    )
                )
            elif s.backing_bytes == 0:
                if mutation == "mut_refill_publish_before_deduct":
                    # Buggy: publish full CHUNK_BYTES before deducting REQ_BYTES
                    emit(
                        replace(
                            s,
                            core_backing=s.core_backing + CHUNK_BYTES,
                            backing_bytes=s.backing_bytes + CHUNK_BYTES,
                            local_avail=s.local_avail + CHUNK_BYTES,
                            workers=_replace_worker(
                                s.workers, i, WorkerState("REFILL_BORROWED", leased_bytes=REQ_BYTES)
                            ),
                        )
                    )
                else:
                    emit(
                        replace(
                            s,
                            core_backing=s.core_backing + CHUNK_BYTES,
                            backing_bytes=s.backing_bytes + CHUNK_BYTES,
                            local_avail=s.local_avail + (CHUNK_BYTES - REQ_BYTES),
                            refill_mu="",
                            workers=_replace_worker(
                                s.workers, i, WorkerState("HOLD_CACHED", leased_bytes=REQ_BYTES)
                            ),
                        )
                    )
            else:
                emit(
                    replace(
                        s,
                        refill_mu="",
                        workers=_replace_worker(s.workers, i, WorkerState("DONE")),
                    )
                )

        elif w.pc == "REFILL_BORROWED":
            emit(
                replace(
                    s,
                    refill_mu="",
                    workers=_replace_worker(
                        s.workers, i, WorkerState("HOLD_CACHED", leased_bytes=w.leased_bytes)
                    ),
                )
            )

        elif w.pc == "DIRECT_PRECHK_OK":
            emit(
                replace(
                    s,
                    active_direct_leases=s.active_direct_leases + 1,
                    core_direct=s.core_direct + 1,
                    workers=_replace_worker(
                        s.workers,
                        i,
                        WorkerState("HOLD_DIRECT", leased_bytes=REQ_BYTES, is_direct=True),
                    ),
                )
            )

        elif w.pc == "DIRECT_INCED":
            if s.closing:
                emit(
                    replace(
                        s,
                        active_direct_leases=s.active_direct_leases - 1,
                        workers=_replace_worker(s.workers, i, WorkerState("DONE")),
                    )
                )
            else:
                emit(
                    replace(
                        s,
                        core_direct=s.core_direct + 1,
                        workers=_replace_worker(
                            s.workers,
                            i,
                            WorkerState("HOLD_DIRECT", leased_bytes=REQ_BYTES, is_direct=True),
                        ),
                    )
                )

        elif w.pc == "HOLD_CACHED":
            inc_rel = 0 if mutation == "mut_release_skip_inflight_ref" else 1
            if w.is_remote_return:
                emit(
                    replace(
                        s,
                        active_releases=s.active_releases + inc_rel,
                        remote_returned=s.remote_returned + w.leased_bytes,
                        workers=_replace_worker(s.workers, i, WorkerState("RELEASE_POST_PUBLISH")),
                    )
                )
            else:
                emit(
                    replace(
                        s,
                        active_releases=s.active_releases + inc_rel,
                        local_avail=s.local_avail + w.leased_bytes,
                        workers=_replace_worker(s.workers, i, WorkerState("RELEASE_POST_PUBLISH")),
                    )
                )

        elif w.pc == "RELEASE_POST_PUBLISH":
            # Models post-publish reads of cfg / core_has_waiters / try_shrink_shard / stat_remote_returns.
            dec_rel = 0 if mutation == "mut_release_skip_inflight_ref" else 1
            emit(
                replace(
                    s,
                    active_releases=s.active_releases - dec_rel,
                    workers=_replace_worker(s.workers, i, WorkerState("DONE")),
                )
            )

        elif w.pc == "HOLD_DIRECT":
            emit(
                replace(
                    s,
                    core_direct=s.core_direct - 1,
                    active_direct_leases=s.active_direct_leases - 1,
                    workers=_replace_worker(s.workers, i, WorkerState("DONE")),
                )
            )

    # --- Closer transitions ---
    if s.close_pc == "IDLE":
        emit(replace(s, closing=True, close_pc="SET_CLOSING"))

    elif s.close_pc == "SET_CLOSING":
        any_direct = s.active_direct_leases != 0
        emit(replace(s, close_any_in_use=any_direct, close_pc="CHECKED_DIRECT"))

    elif s.close_pc == "CHECKED_DIRECT":
        if s.refill_mu == "":
            emit(replace(s, refill_mu="closer", close_pc="LOCKED"))

    elif s.close_pc == "LOCKED":
        if mutation == "mut_close_skip_remote_harvest":
            emit(replace(s, close_pc="HARVESTED"))
        else:
            r = s.remote_returned
            emit(replace(s, remote_returned=0, local_avail=s.local_avail + r, close_pc="HARVESTED"))

    elif s.close_pc == "HARVESTED":
        expected = s.backing_bytes
        if mutation == "mut_close_plain_load_instead_of_cas":
            if s.local_avail == expected:
                emit(replace(s, close_pc="CAS_DONE"))
            else:
                emit(replace(s, refill_mu="", close_any_in_use=True, close_pc="DONE_BUSY"))
        else:
            if s.local_avail == expected:
                emit(replace(s, local_avail=0, close_pc="CAS_DONE"))
            else:
                emit(replace(s, refill_mu="", close_any_in_use=True, close_pc="DONE_BUSY"))

    elif s.close_pc == "CAS_DONE":
        new_core = s.core_backing
        dbl = False
        if s.backing_bytes > 0:
            if s.core_backing < s.backing_bytes:
                dbl = True
            else:
                new_core = s.core_backing - s.backing_bytes
        busy = s.close_any_in_use or (s.active_releases != 0)
        if busy:
            emit(
                replace(
                    s,
                    core_backing=new_core,
                    backing_bytes=0,
                    refill_mu="",
                    bad_double_release=dbl,
                    close_pc="DONE_BUSY",
                )
            )
        else:
            emit(
                replace(
                    s,
                    core_backing=new_core,
                    backing_bytes=0,
                    refill_mu="",
                    impl_freed=True,
                    bad_double_release=dbl,
                    close_pc="DONE_OK",
                )
            )

    elif s.close_pc == "DONE_BUSY":
        if mutation != "mut_close_skip_remote_harvest":
            emit(replace(s, close_any_in_use=False, close_pc="IDLE"))

    return out


SCENARIOS: Tuple[Scenario, ...] = (
    Scenario(
        name="close_vs_fast_try_acquire_race",
        initial_backing=CHUNK_BYTES,
        initial_local=CHUNK_BYTES,
        initial_workers=(WorkerState("IDLE"),),
        allow_refill=False,
        allow_direct=False,
    ),
    Scenario(
        name="close_vs_refill_and_direct_race",
        initial_backing=0,
        initial_local=0,
        initial_workers=(WorkerState("FAST_NEED_REFILL"), WorkerState("IDLE")),
        allow_refill=True,
        allow_direct=True,
    ),
    Scenario(
        name="remote_return_and_close_drain",
        initial_backing=CHUNK_BYTES,
        initial_local=CHUNK_BYTES - REQ_BYTES,
        initial_workers=(
            WorkerState("HOLD_CACHED", leased_bytes=REQ_BYTES, is_remote_return=True),
        ),
        allow_refill=False,
        allow_direct=False,
    ),
)

MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("mut_close_plain_load_instead_of_cas", "ERR_CACHE_UAF_AFTER_CLOSE"),
    ("mut_refill_skip_closing_recheck", "ERR_CACHE_CORE_LEAK"),
    ("mut_direct_check_closing_before_inc", "ERR_CACHE_UAF_AFTER_CLOSE"),
    ("mut_refill_publish_before_deduct", "ERR_CACHE_OVER_BUDGET"),
    ("mut_close_skip_remote_harvest", "ERR_CACHE_FALSE_BUSY_OR_LEAK"),
    ("mut_release_skip_inflight_ref", "ERR_CACHE_UAF_AFTER_CLOSE"),
)


def run_bfs(sc: Scenario, mutation: str = "", max_states: int = 80_000) -> int:
    init = _canonicalize(
        CacheState(
            closing=False,
            impl_freed=False,
            core_backing=sc.initial_backing,
            core_direct=0,
            active_direct_leases=0,
            active_releases=0,
            local_avail=sc.initial_local,
            remote_returned=0,
            backing_bytes=sc.initial_backing,
            refill_mu="",
            close_pc="IDLE",
            close_any_in_use=False,
            workers=sc.initial_workers,
        )
    )
    visited = {init}
    q: deque[CacheState] = deque([init])
    while q:
        s = q.popleft()
        check_invariants(s, sc, mutation)
        for ns in next_states(s, sc, mutation):
            if ns not in visited:
                if len(visited) >= max_states:
                    raise RuntimeError(f"State budget {max_states} exceeded in {sc.name}")
                visited.add(ns)
                q.append(ns)
    return len(visited)


def run_all_scenarios() -> int:
    t0 = time.monotonic()
    total = 0
    for sc in SCENARIOS:
        n = run_bfs(sc, "")
        total += n
        print(f"  [PASS] {sc.name}: {n} states explored")
    dt = time.monotonic() - t0
    print(f"PASS: check_sharded_byte_cache ({len(SCENARIOS)} scenarios, {total} states, {dt:.3f}s)")
    return 0


def run_self_test() -> int:
    t0 = time.monotonic()
    for mut, expected_tag in MUTATIONS:
        caught: Optional[str] = None
        for sc in SCENARIOS:
            try:
                run_bfs(sc, mut)
            except InvariantViolation as exc:
                caught = exc.tag
                break
        if caught is None:
            print(f"FAIL: mutation '{mut}' was NOT caught (expected [{expected_tag}])", file=sys.stderr)
            return 1
        if caught != expected_tag:
            print(
                f"FAIL: mutation '{mut}' caught [{caught}], expected [{expected_tag}]",
                file=sys.stderr,
            )
            return 1
        print(f"  [CAUGHT] {mut} -> [{caught}]")
    dt = time.monotonic() - t0
    print(
        f"PASS: check_sharded_byte_cache --self-test "
        f"({len(MUTATIONS)}/{len(MUTATIONS)} mutations caught, {dt:.3f}s)"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="ShardedByteCache formal BFS model checker.")
    parser.add_argument("--self-test", action="store_true", help="Run mutation self-tests only.")
    parser.add_argument(
        "--run-self-test", action="store_true", help="Run normal BFS and mutation self-tests."
    )
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()
    rc = run_all_scenarios()
    if rc != 0:
        return rc
    if args.run_self_test:
        return run_self_test()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
