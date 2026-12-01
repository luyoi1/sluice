#!/usr/bin/env python3
"""
Exhaustive state-space model checker mirroring formal/op_lifecycle.tla (v0.2 / SLUICE_1.2).
Explores all interleavings of:
  ByteGate:
    - AcquireOp (fast-path vs queued, symmetric anti-starvation, group cancel watermark, closing)
    - CancelOp (cancel head-of-line resets empty-queue skip counter & triggers drain_fifo)
    - CompleteDispatch (invokes complete_fn strictly once outside lock)
    - ReleaseLease + StaleRelease (one-shot generational token guard, lease_bytes conservation)
    - ShrinkLease (exhaustive 0 <= target < lb, idempotent target == lb, closing no-wake,
      4->2 selective grant with active_leases 1->2, work-conservation invariant)
    - GroupCancel (atomic suffix removal before same-lock drain_fifo)
    - EngineClose (Phase 1 queue closing broadcast)
  ResourceLane (SLUICE_1.2 PriorityOpQueue):
    - RunOp (fast-path vs queued priority key, cross-class anti-starvation)
    - Intra-class priority + bounded aging (kMaxIntraClassSkips, continuous non-empty window)
    - CancelOp + GroupCancel (non-empty remove preserves skip; empty queue resets skip)
    - CompleteDispatch + ReleasePermit (0 <= active_permits < capacity_k work conservation)
    - EngineClose

Supports `--self-test` to verify 5 mandatory mutations all trigger exact expected invariant tags:
  1. gate_skip_shrink_drain      -> [ERR_GATE_WORK_CONS]
  2. lane_skip_last_release_drain -> [ERR_LANE_WORK_CONS]
  3. lane_skip_aging_head_pick    -> [ERR_LANE_AGING_PICK]
  4. lane_remove_increments_skip  -> [ERR_LANE_REMOVE_SKIP]
  5. lane_aging_pick_no_reset     -> [ERR_POST_AGING_PREEMPT]

Do NOT execute while CPU benchmark lock is active.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Optional, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}


@dataclass(**_DC_KW)
class Config:
    name: str
    total_bytes: int
    fast_reserve: int
    max_fast_skips: int
    max_slow_skips: int
    ops: Tuple[Tuple[int, str, int, int], ...]  # (id, class, need_bytes, ordinal)
    enable_shrink: bool = False


SCENARIOS = (
    # Scenario 1: |Ops| = MaxFastSkips + 3 = 4 minimal exact Astra/Fable counterexample space
    Config(
        name="4op_fable_astra_exact",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=1,
        max_slow_skips=1,
        ops=(
            (0, "Fast", 1, 0),
            (1, "Slow", 4, 1),
            (2, "Fast", 3, 2),
            (3, "Fast", 1, 3),
        ),
    ),
    # Scenario 2: |Ops| = MaxFastSkips + 3 = 5, exact Astra/Fable counterexample space
    Config(
        name="5op_fable_astra_monster_slow",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 1, 0),
            (1, "Slow", 4, 1),
            (2, "Fast", 1, 2),
            (3, "Fast", 1, 3),
            (4, "Fast", 1, 4),
        ),
    ),
    # Scenario 3: |Ops| = 5 symmetric Slow-flood + Monster Fast space
    Config(
        name="5op_symmetric_slow_flood_monster_fast",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 3, 0),
            (1, "Slow", 1, 1),
            (2, "Slow", 1, 2),
            (3, "Slow", 1, 3),
            (4, "Fast", 4, 4),
        ),
    ),
    # Scenario 4: Astra R2 MAJOR #2 SlowThrottled control scenario
    Config(
        name="5op_symmetric_slow_throttled_control",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 1, 0),
            (1, "Slow", 1, 1),
            (2, "Slow", 1, 2),
            (3, "Slow", 1, 3),
            (4, "Fast", 4, 4),
        ),
    ),
    # Scenario 5: Slow-saturated fast-reserve non-blocking witness
    Config(
        name="5op_slow_saturated_fast_reserve_no_block",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Slow", 2, 0),
            (1, "Slow", 2, 1),
            (2, "Fast", 1, 2),
            (3, "Fast", 1, 3),
            (4, "Fast", 1, 4),
        ),
    ),
    # Scenario 6: Astra P2 B1 exact counterexample (T=5, R=1, S0=2, S1=3, MaxFastSkips=1)
    Config(
        name="5op_astra_p2_b1_t5_r1_counterexample",
        total_bytes=5,
        fast_reserve=1,
        max_fast_skips=1,
        max_slow_skips=1,
        ops=(
            (0, "Slow", 2, 0),
            (1, "Slow", 3, 1),
            (2, "Fast", 1, 2),
            (3, "Fast", 1, 3),
            (4, "Fast", 1, 4),
        ),
    ),
    # Scenario 7 (v0.2): ShrinkLease exhaustive 0<=target<lb with mandatory 4->2 witness (B granted, C queued, active 1->2)
    Config(
        name="3op_shrink_4to2_selective_grant",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 4, 0),
            (1, "Fast", 2, 1),
            (2, "Fast", 1, 2),
        ),
        enable_shrink=True,
    ),
    # Scenario 8 (v0.2): ShrinkLease Slow->0 unblocks queued Slow waiter while Held(0) blocks destroy
    Config(
        name="3op_shrink_slow_zero_unblocks",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Slow", 3, 0),
            (1, "Slow", 3, 1),
            (2, "Fast", 1, 2),
        ),
        enable_shrink=True,
    ),
)


@dataclass(**_DC_KW)
class State:
    engine_closing: bool
    cancel_from: int
    used_bytes: int
    used_slow_bytes: int
    fast_skip: int
    slow_skip: int
    fast_q: Tuple[int, ...]
    slow_q: Tuple[int, ...]
    phases: Tuple[str, ...]        # Init, Queued, Completing, Done, Rejected
    accepted_q: Tuple[bool, ...]   # True iff returned SLC_PENDING
    results: Tuple[str, ...]       # None, OK, Cancelled, Closing
    lease_states: Tuple[str, ...]  # None, Held, Released
    lease_bytes: Tuple[int, ...]   # Active leased bytes per op (0 unless Held)
    cb_counts: Tuple[int, ...]


def can_grant_fast(cfg: Config, need: int, used: int) -> bool:
    return used + need <= cfg.total_bytes


def can_grant_fast_during_slow_bypass(cfg: Config, need: int, used: int, used_slow: int) -> bool:
    used_fast = used - used_slow
    return can_grant_fast(cfg, need, used) and (used_fast + need <= cfg.fast_reserve)


def can_grant_slow(cfg: Config, need: int, used: int, fq: Tuple[int, ...], f_skips: int) -> bool:
    if used + need <= cfg.total_bytes - cfg.fast_reserve:
        return True
    if used == 0 and need <= cfg.total_bytes and (len(fq) == 0 or f_skips >= cfg.max_fast_skips):
        return True
    return False


def is_slow_throttled(cfg: Config, fq: Tuple[int, ...], used: int, s_skips: int) -> bool:
    return bool(fq) and used > 0 and s_skips >= cfg.max_slow_skips


def is_slow_head_blocked_by_slow(cfg: Config, sq: Tuple[int, ...], used_slow: int) -> bool:
    if not sq or used_slow <= 0:
        return False
    sop = sq[0]
    need = cfg.ops[sop][2]
    return (cfg.total_bytes - used_slow - cfg.fast_reserve) < need


def drain_fifo(
    cfg: Config,
    engine_closing: bool,
    fq: Tuple[int, ...],
    sq: Tuple[int, ...],
    used: int,
    used_slow: int,
    f_skips: int,
    s_skips: int,
    phases: list,
    results: list,
    lease_states: list,
    lease_bytes: list,
    stats: Optional[dict] = None,
):
    if engine_closing:
        return fq, sq, used, used_slow, f_skips, s_skips

    fq_list = list(fq)
    sq_list = list(sq)
    while True:
        throttled_slow = is_slow_throttled(cfg, tuple(fq_list), used, s_skips)
        slow_saturated_bypass = (
            bool(sq_list)
            and f_skips >= cfg.max_fast_skips
            and is_slow_head_blocked_by_slow(cfg, tuple(sq_list), used_slow)
        )

        if sq_list and f_skips >= cfg.max_fast_skips:
            sop = sq_list[0]
            need = cfg.ops[sop][2]
            if not throttled_slow and can_grant_slow(cfg, need, used, tuple(fq_list), f_skips):
                sq_list.pop(0)
                phases[sop] = "Completing"
                results[sop] = "OK"
                lease_states[sop] = "Held"
                lease_bytes[sop] = need
                used += need
                used_slow += need
                f_skips = 0
                s_skips = (s_skips + 1) if fq_list else 0
                continue
            if not slow_saturated_bypass:
                break

        if (
            stats is not None
            and cfg.name == "5op_astra_p2_b1_t5_r1_counterexample"
            and slow_saturated_bypass
            and fq_list
            and can_grant_fast(cfg, cfg.ops[fq_list[0]][2], used)
            and not can_grant_fast_during_slow_bypass(cfg, cfg.ops[fq_list[0]][2], used, used_slow)
        ):
            stats["p2_b1_drain_blocked_over_reserve"] += 1

        if fq_list and (
            can_grant_fast_during_slow_bypass(cfg, cfg.ops[fq_list[0]][2], used, used_slow)
            if slow_saturated_bypass
            else can_grant_fast(cfg, cfg.ops[fq_list[0]][2], used)
        ):
            fop = fq_list.pop(0)
            need = cfg.ops[fop][2]
            if (
                stats is not None
                and cfg.name == "5op_astra_p2_b1_t5_r1_counterexample"
                and slow_saturated_bypass
            ):
                stats["p2_b1_bypass_grants"] += 1
            phases[fop] = "Completing"
            results[fop] = "OK"
            lease_states[fop] = "Held"
            lease_bytes[fop] = need
            used += need
            s_skips = 0
            f_skips = (f_skips + 1) if sq_list else 0
            continue

        if sq_list and not throttled_slow and can_grant_slow(
            cfg, cfg.ops[sq_list[0]][2], used, tuple(fq_list), f_skips
        ):
            sop = sq_list.pop(0)
            need = cfg.ops[sop][2]
            phases[sop] = "Completing"
            results[sop] = "OK"
            lease_states[sop] = "Held"
            lease_bytes[sop] = need
            used += need
            used_slow += need
            f_skips = 0
            s_skips = (s_skips + 1) if fq_list else 0
            continue

        break

    return tuple(fq_list), tuple(sq_list), used, used_slow, f_skips, s_skips


def can_release_op(s: State, op_id: int) -> bool:
    return s.phases[op_id] == "Done" and s.lease_states[op_id] == "Held"


def gate_active_leases(s: State) -> int:
    return sum(1 for st in s.lease_states if st == "Held")


def gate_can_destroy(s: State) -> bool:
    return (
        gate_active_leases(s) == 0
        and not s.fast_q
        and not s.slow_q
        and all(p != "Completing" for p in s.phases)
    )


def gate_eval_shrink_noop_or_reject(s: State, op_id: int, target: int) -> Tuple[str, State]:
    lb = s.lease_bytes[op_id]
    if target > lb or target < 0:
        return "INVALID_ARG", s
    if target == lb:
        return "OK", s
    raise AssertionError("Helper only evaluates target >= lb or target < 0")


def check_invariants(cfg: Config, s: State, stats: dict):
    active_sum = 0
    active_slow_sum = 0
    held_count = 0
    for op_id, cls, need, _ in cfg.ops:
        st = s.lease_states[op_id]
        lb = s.lease_bytes[op_id]
        if st == "Held":
            held_count += 1
            if cfg.enable_shrink:
                assert 0 <= lb <= need, f"[{cfg.name}] Shrunk lease bytes out of range on op {op_id}: {lb} not in [0, {need}]"
            else:
                assert lb == need, f"[{cfg.name}] Active lease bytes mismatch on op {op_id}: {lb} != {need}"
            active_sum += lb
            if cls == "Slow":
                active_slow_sum += lb
            if cfg.enable_shrink and s.phases[op_id] == "Done":
                # Explicitly evaluate target == lb (idempotent, including 0->0) and target > lb (rejected)
                rc_eq, st_eq = gate_eval_shrink_noop_or_reject(s, op_id, lb)
                assert rc_eq == "OK" and st_eq == s, f"[{cfg.name}] target==lb must be no-op OK"
                rc_gt, st_gt = gate_eval_shrink_noop_or_reject(s, op_id, lb + 1)
                assert rc_gt == "INVALID_ARG" and st_gt == s, f"[{cfg.name}] target>lb must be INVALID_ARG"
                stats["shrink_idempotent_checks"] += 1
                if lb == 0:
                    # Held(0) keeps active_leases > 0 and therefore blocks destroy() with SLC_ERR_BUSY.
                    assert not gate_can_destroy(s), f"[{cfg.name}] Held(0) must block destroy()"
                    if s.used_bytes == 0 and not s.fast_q and not s.slow_q and all(
                        p != "Completing" for p in s.phases
                    ):
                        stats["shrink_held_zero_blocks_destroy"] += 1
        else:
            assert lb == 0, f"[{cfg.name}] Non-held op {op_id} has non-zero lease_bytes={lb}"
            assert not can_release_op(s, op_id), f"[{cfg.name}] Stale/unheld op {op_id} allowed release"

    assert held_count == gate_active_leases(s)
    assert s.used_bytes == active_sum, f"[{cfg.name}] Ledger mismatch: used={s.used_bytes}, active={active_sum}"
    assert s.used_slow_bytes == active_slow_sum, (
        f"[{cfg.name}] Slow ledger mismatch: used_slow={s.used_slow_bytes}, active_slow={active_slow_sum}"
    )
    assert 0 <= s.used_bytes <= cfg.total_bytes, f"[{cfg.name}] Budget out of bounds: {s.used_bytes}"
    stats["budget_checks"] += 1

    # CallbackAtMostOnce invariants
    for op_id, _, _, _ in cfg.ops:
        assert s.cb_counts[op_id] <= 1, f"[{cfg.name}] Double callback on op {op_id}: {s}"
        stats["cb_le_1"] += 1
        if s.accepted_q[op_id] and s.phases[op_id] == "Done":
            assert s.cb_counts[op_id] == 1, f"[{cfg.name}] Missing callback on done pending op {op_id}: {s}"
            stats["cb_pending_done_eq_1"] += 1
        if not s.accepted_q[op_id]:
            assert s.cb_counts[op_id] == 0, f"[{cfg.name}] Unexpected callback on non-pending op {op_id}: {s}"
            stats["cb_nonpending_eq_0"] += 1
        if s.phases[op_id] == "Queued":
            cls = cfg.ops[op_id][1]
            q = s.fast_q if cls == "Fast" else s.slow_q
            assert op_id in q, f"[{cfg.name}] Queued op {op_id} missing from FIFO: {s}"

    # Gate work-conservation invariant: in any non-closing stable state, no queued head may be immediately grantable.
    if not s.engine_closing and (s.fast_q or s.slow_q):
        ph_probe = list(s.phases)
        rs_probe = list(s.results)
        ls_probe = list(s.lease_states)
        lb_probe = list(s.lease_bytes)
        fq_p, sq_p, _, _, _, _ = drain_fifo(
            cfg, False, s.fast_q, s.slow_q, s.used_bytes, s.used_slow_bytes,
            s.fast_skip, s.slow_skip, ph_probe, rs_probe, ls_probe, lb_probe, None
        )
        assert fq_p == s.fast_q and sq_p == s.slow_q, (
            f"[ERR_GATE_WORK_CONS] [{cfg.name}] Gate work-conservation violation: grantable waiter left queued in {s}"
        )
        stats["gate_work_conservation_checks"] += 1

    if not s.engine_closing and s.used_bytes == 0:
        stats["idle_queue_checks"] += 1
        if s.fast_q:
            assert s.slow_q and s.fast_skip >= cfg.max_fast_skips, (
                f"[{cfg.name}] Stuck fast head at idle: {s}"
            )
            assert not can_grant_slow(
                cfg, cfg.ops[s.slow_q[0]][2], 0, s.fast_q, s.fast_skip
            ), f"[{cfg.name}] Runnable throttled slow head stuck: {s}"
        elif s.slow_q:
            assert cfg.ops[s.slow_q[0]][2] > cfg.total_bytes, (
                f"[{cfg.name}] Stuck slow head at idle: {s}"
            )

    if (
        not s.engine_closing
        and s.fast_q
        and s.slow_q
        and s.fast_skip >= cfg.max_fast_skips
        and is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes)
    ):
        assert not can_grant_fast_during_slow_bypass(
            cfg, cfg.ops[s.fast_q[0]][2], s.used_bytes, s.used_slow_bytes
        ), f"[{cfg.name}] Idle fast-reserve blocked behind slow-saturated slow_q: {s}"

    if (
        cfg.name == "5op_symmetric_slow_throttled_control"
        and not s.engine_closing
        and s.cancel_from == len(cfg.ops)
        and s.fast_q == (4,)
        and s.used_bytes == 2
        and s.slow_skip >= cfg.max_slow_skips
        and s.lease_states[0] == "Held"
        and s.lease_states[1] == "Released"
        and s.lease_states[2] == "Held"
        and s.phases[3] == "Queued"
    ):
        assert s.lease_states[3] == "None" and 3 in s.slow_q, (
            f"[{cfg.name}] SlowThrottled violation: op 3 granted/missing from slow_q: {s}"
        )
        stats["slow_throttle_control_states"] += 1


def transitions(cfg: Config, s: State, stats: Optional[dict] = None, mutate_skip_shrink_drain: bool = False):
    next_states = []
    n_ops = len(cfg.ops)
    check_ctrl = (stats is not None and cfg.name == "5op_symmetric_slow_throttled_control")

    for op_id, cls, need, ordinal in cfg.ops:
        # 1. AcquireOp
        if s.phases[op_id] == "Init":
            phases = list(s.phases)
            accepted_q = list(s.accepted_q)
            results = list(s.results)
            lease_states = list(s.lease_states)
            lease_bytes = list(s.lease_bytes)
            if s.engine_closing or ordinal >= s.cancel_from:
                phases[op_id] = "Rejected"
                results[op_id] = "Closing" if s.engine_closing else "Cancelled"
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                    s.fast_skip, s.slow_skip,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts
                ))
            elif (
                cls == "Fast"
                and not s.fast_q
                and (
                    (
                        s.slow_q
                        and s.fast_skip >= cfg.max_fast_skips
                        and is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes)
                        and can_grant_fast_during_slow_bypass(cfg, need, s.used_bytes, s.used_slow_bytes)
                    )
                    or (
                        not (s.slow_q and s.fast_skip >= cfg.max_fast_skips)
                        and can_grant_fast(cfg, need, s.used_bytes)
                    )
                )
            ):
                if (
                    stats is not None
                    and cfg.name == "5op_slow_saturated_fast_reserve_no_block"
                    and s.slow_q
                    and s.fast_skip >= cfg.max_fast_skips
                    and is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes)
                ):
                    stats["slow_saturated_fast_bypass"] += 1
                if (
                    cfg.name == "5op_astra_p2_b1_t5_r1_counterexample"
                    and s.slow_q
                    and s.fast_skip >= cfg.max_fast_skips
                    and is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes)
                ):
                    assert (s.used_bytes - s.used_slow_bytes) + need <= cfg.fast_reserve, (
                        f"[{cfg.name}] Bypass fast-path exceeded FastReserve: {s}"
                    )
                    if stats is not None:
                        stats["p2_b1_bypass_grants"] += 1
                phases[op_id] = "Done"
                results[op_id] = "OK"
                lease_states[op_id] = "Held"
                lease_bytes[op_id] = need
                next_f_skips = (s.fast_skip + 1) if s.slow_q else 0
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes + need, s.used_slow_bytes,
                    next_f_skips, 0,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts
                ))
            elif (
                cls == "Slow"
                and not s.slow_q
                and not is_slow_throttled(cfg, s.fast_q, s.used_bytes, s.slow_skip)
                and can_grant_slow(cfg, need, s.used_bytes, s.fast_q, s.fast_skip)
            ):
                phases[op_id] = "Done"
                results[op_id] = "OK"
                lease_states[op_id] = "Held"
                lease_bytes[op_id] = need
                next_s_skips = (s.slow_skip + 1) if s.fast_q else 0
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes + need, s.used_slow_bytes + need,
                    0, next_s_skips,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts
                ))
            else:
                phases[op_id] = "Queued"
                accepted_q[op_id] = True
                fq = s.fast_q + (op_id,) if cls == "Fast" else s.fast_q
                sq = s.slow_q + (op_id,) if cls == "Slow" else s.slow_q
                post = State(
                    s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                    s.fast_skip, s.slow_skip,
                    fq, sq, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts
                )
                next_states.append(post)
                if (
                    stats is not None
                    and cfg.name == "5op_astra_p2_b1_t5_r1_counterexample"
                    and cls == "Fast"
                    and not s.fast_q
                    and s.slow_q
                    and s.fast_skip >= cfg.max_fast_skips
                    and is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes)
                    and can_grant_fast(cfg, need, s.used_bytes)
                    and not can_grant_fast_during_slow_bypass(cfg, need, s.used_bytes, s.used_slow_bytes)
                ):
                    stats["p2_b1_acq_blocked_over_reserve"] += 1
            if (
                check_ctrl
                and op_id == 3
                and not s.engine_closing
                and s.cancel_from == n_ops
                and s.fast_q == (4,)
                and s.used_bytes == 2
                and s.slow_skip >= cfg.max_slow_skips
            ):
                post_acq = next_states[-1]
                assert post_acq.phases[3] == "Queued" and post_acq.lease_states[3] == "None", (
                    f"[{cfg.name}] SlowThrottled failed on AcquireOp(3) with used=2: {post_acq}"
                )
                stats["slow_throttle_acquire_transitions"] += 1

        # 2. CancelOp
        if s.phases[op_id] == "Queued":
            fq1 = tuple(x for x in s.fast_q if x != op_id) if cls == "Fast" else s.fast_q
            sq1 = tuple(x for x in s.slow_q if x != op_id) if cls == "Slow" else s.slow_q
            fs1 = 0 if not sq1 else s.fast_skip
            ss1 = 0 if not fq1 else s.slow_skip
            phases2 = list(s.phases)
            results2 = list(s.results)
            ls2 = list(s.lease_states)
            lb2 = list(s.lease_bytes)
            phases2[op_id] = "Completing"
            results2[op_id] = "Cancelled"
            fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                cfg, s.engine_closing, fq1, sq1, s.used_bytes, s.used_slow_bytes, fs1, ss1,
                phases2, results2, ls2, lb2
            )
            next_states.append(State(
                s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                fq2, sq2, tuple(phases2), s.accepted_q, tuple(results2),
                tuple(ls2), tuple(lb2), s.cb_counts
            ))

        # 3. CompleteDispatch
        if s.phases[op_id] == "Completing":
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            ph2[op_id] = "Done"
            cb2[op_id] += 1
            next_states.append(State(
                s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
                s.fast_q, s.slow_q, tuple(ph2), s.accepted_q, s.results,
                s.lease_states, s.lease_bytes, tuple(cb2)
            ))

        # 4. ReleaseLease
        if can_release_op(s, op_id):
            b = s.lease_bytes[op_id]
            us_rel = s.used_slow_bytes - (b if cls == "Slow" else 0)
            ph2 = list(s.phases)
            rs2 = list(s.results)
            ls2 = list(s.lease_states)
            lb2 = list(s.lease_bytes)
            ls2[op_id] = "Released"
            lb2[op_id] = 0
            fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                cfg, s.engine_closing, s.fast_q, s.slow_q, s.used_bytes - b, us_rel,
                s.fast_skip, s.slow_skip, ph2, rs2, ls2, lb2, stats
            )
            post_rel = State(
                s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                tuple(ls2), tuple(lb2), s.cb_counts
            )
            if (
                stats is not None
                and cfg.name == "5op_astra_p2_b1_t5_r1_counterexample"
                and op_id == 0
                and not s.engine_closing
                and s.cancel_from == n_ops
                and s.lease_states[0] == "Held"
                and s.phases[1] == "Queued"
                and s.fast_q
                and s.fast_skip >= cfg.max_fast_skips
                and (s.used_bytes - s.used_slow_bytes) == cfg.fast_reserve
            ):
                assert post_rel.lease_states[1] == "Held", (
                    f"[{cfg.name}] S1 did not acquire immediately upon S0 release: {post_rel}"
                )
                stats["p2_b1_s1_on_s0_release"] += 1
            if (
                check_ctrl
                and op_id == 1
                and not s.engine_closing
                and s.cancel_from == n_ops
                and s.fast_q == (4,)
                and s.slow_q == (3,)
                and s.used_bytes == 3
                and s.slow_skip >= cfg.max_slow_skips
                and s.lease_states[0] == "Held"
                and s.lease_states[2] == "Held"
            ):
                assert post_rel.used_bytes == 2 and post_rel.phases[3] == "Queued" and post_rel.lease_states[3] == "None", (
                    f"[{cfg.name}] SlowThrottled failed on ReleaseLease(1) -> DrainFifo with used=2: {post_rel}"
                )
                stats["slow_throttle_drain_transitions"] += 1
            next_states.append(post_rel)

        # 4b. ShrinkLease (v0.2): exhaustive 0 <= target < lb when Done && Held
        if cfg.enable_shrink and can_release_op(s, op_id):
            lb = s.lease_bytes[op_id]
            for target in range(0, lb):
                delta = lb - target
                u1 = s.used_bytes - delta
                us1 = s.used_slow_bytes - (delta if cls == "Slow" else 0)
                ph2 = list(s.phases)
                rs2 = list(s.results)
                ls2 = list(s.lease_states)
                lb2 = list(s.lease_bytes)
                # Debit step: slot stays Held, active_leases unchanged by debit itself.
                lb2[op_id] = target
                if mutate_skip_shrink_drain:
                    fq2, sq2, u2, us2, fs2, ss2 = (
                        s.fast_q, s.slow_q, u1, us1, s.fast_skip, s.slow_skip
                    )
                else:
                    fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                        cfg, s.engine_closing, s.fast_q, s.slow_q, u1, us1,
                        s.fast_skip, s.slow_skip, ph2, rs2, ls2, lb2, stats
                    )
                post_shrink = State(
                    s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                    fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                    tuple(ls2), tuple(lb2), s.cb_counts
                )
                if s.engine_closing:
                    assert post_shrink.phases == s.phases, (
                        f"[{cfg.name}] ShrinkLease woke waiter during closing: {post_shrink}"
                    )
                    if stats is not None:
                        stats["shrink_closing_no_wake"] += 1
                # Mandatory 4->2 selective grant witness (Astra R2-B2: active_leases 1 -> 2)
                if (
                    stats is not None
                    and cfg.name == "3op_shrink_4to2_selective_grant"
                    and op_id == 0
                    and lb == 4
                    and target == 2
                    and not s.engine_closing
                    and s.fast_q == (1, 2)
                    and gate_active_leases(s) == 1
                ):
                    assert post_shrink.lease_states[0] == "Held" and post_shrink.lease_bytes[0] == 2
                    assert post_shrink.lease_states[1] == "Held" and post_shrink.lease_bytes[1] == 2
                    assert post_shrink.phases[2] == "Queued" and post_shrink.lease_states[2] == "None"
                    assert post_shrink.used_bytes == 4
                    assert gate_active_leases(post_shrink) == 2, (
                        f"[{cfg.name}] 4->2 witness expected active_leases 1->2, got {gate_active_leases(post_shrink)}"
                    )
                    stats["shrink_4to2_witness"] += 1
                # Slow->0 unblocks queued Slow witness
                if (
                    stats is not None
                    and cfg.name == "3op_shrink_slow_zero_unblocks"
                    and op_id == 0
                    and lb == 3
                    and target == 0
                    and not s.engine_closing
                    and s.slow_q == (1,)
                    and s.fast_q == ()
                    and gate_active_leases(s) == 1
                ):
                    assert post_shrink.lease_states[0] == "Held" and post_shrink.lease_bytes[0] == 0
                    assert post_shrink.lease_states[1] == "Held" and post_shrink.lease_bytes[1] == 3
                    assert post_shrink.used_slow_bytes == 3
                    assert gate_active_leases(post_shrink) == 2
                    stats["shrink_slow_zero_unblock_witness"] += 1
                next_states.append(post_shrink)

    # 5. GroupCancel suffix pruning
    for k in range(n_ops):
        if k < s.cancel_from:
            ph2 = list(s.phases)
            rs2 = list(s.results)
            ls2 = list(s.lease_states)
            lb2 = list(s.lease_bytes)
            fq1 = []
            for x in s.fast_q:
                if cfg.ops[x][3] >= k:
                    ph2[x] = "Completing"
                    rs2[x] = "Cancelled"
                else:
                    fq1.append(x)
            sq1 = []
            for x in s.slow_q:
                if cfg.ops[x][3] >= k:
                    ph2[x] = "Completing"
                    rs2[x] = "Cancelled"
                else:
                    sq1.append(x)
            fs1 = 0 if not sq1 else s.fast_skip
            ss1 = 0 if not fq1 else s.slow_skip
            fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                cfg, s.engine_closing, tuple(fq1), tuple(sq1), s.used_bytes, s.used_slow_bytes,
                fs1, ss1, ph2, rs2, ls2, lb2, stats
            )
            next_states.append(State(
                s.engine_closing, k, u2, us2, fs2, ss2,
                fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                tuple(ls2), tuple(lb2), s.cb_counts
            ))

    # 6. EngineClose broadcast
    if not s.engine_closing:
        ph2 = list(s.phases)
        rs2 = list(s.results)
        for x in s.fast_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
        for x in s.slow_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
        next_states.append(State(
            True, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
            (), (), tuple(ph2), s.accepted_q, tuple(rs2),
            s.lease_states, s.lease_bytes, s.cb_counts
        ))

    return next_states


def run_scenario(cfg: Config, mutate_skip_shrink_drain: bool = False, quiet: bool = False):
    t0 = time.monotonic()
    n = len(cfg.ops)
    init = State(
        engine_closing=False,
        cancel_from=n,
        used_bytes=0,
        used_slow_bytes=0,
        fast_skip=0,
        slow_skip=0,
        fast_q=(),
        slow_q=(),
        phases=("Init",) * n,
        accepted_q=(False,) * n,
        results=("None",) * n,
        lease_states=("None",) * n,
        lease_bytes=(0,) * n,
        cb_counts=(0,) * n,
    )

    visited = {init}
    q = deque([init])
    terminal_count = 0
    stats = {
        "budget_checks": 0,
        "cb_le_1": 0,
        "cb_pending_done_eq_1": 0,
        "cb_nonpending_eq_0": 0,
        "idle_queue_checks": 0,
        "gate_work_conservation_checks": 0,
        "slow_throttle_control_states": 0,
        "slow_throttle_drain_transitions": 0,
        "slow_throttle_acquire_transitions": 0,
        "slow_saturated_fast_bypass": 0,
        "p2_b1_bypass_grants": 0,
        "p2_b1_acq_blocked_over_reserve": 0,
        "p2_b1_drain_blocked_over_reserve": 0,
        "p2_b1_s1_on_s0_release": 0,
        "shrink_idempotent_checks": 0,
        "shrink_held_zero_blocks_destroy": 0,
        "shrink_4to2_witness": 0,
        "shrink_closing_no_wake": 0,
        "shrink_slow_zero_unblock_witness": 0,
    }

    while q:
        cur = q.popleft()
        check_invariants(cfg, cur, stats)
        nxt = transitions(cfg, cur, stats, mutate_skip_shrink_drain=mutate_skip_shrink_drain)
        if not nxt:
            terminal_count += 1
            assert cur.engine_closing, f"[{cfg.name}] Non-closing deadlock terminal state: {cur}"
            assert cur.used_bytes == 0 and all(b == 0 for b in cur.lease_bytes), (
                f"[{cfg.name}] Leaked lease at terminal: {cur}"
            )
            assert not cur.fast_q and not cur.slow_q, f"[{cfg.name}] Non-empty queues at terminal: {cur}"
            for op_id, _, _, _ in cfg.ops:
                assert cur.phases[op_id] in ("Done", "Rejected"), f"[{cfg.name}] Unfinished op at terminal: {cur}"
                assert cur.lease_states[op_id] in ("None", "Released"), f"[{cfg.name}] Held lease at terminal: {cur}"
                assert cur.cb_counts[op_id] <= 1, f"[{cfg.name}] Terminal callback > 1: {cur}"
                if cur.accepted_q[op_id]:
                    assert cur.cb_counts[op_id] == 1, f"[{cfg.name}] Pending op callback != 1: {cur}"
                else:
                    assert cur.cb_counts[op_id] == 0, f"[{cfg.name}] Non-pending op callback != 0: {cur}"
        for st in nxt:
            if st not in visited:
                visited.add(st)
                q.append(st)

    if cfg.name == "5op_symmetric_slow_throttled_control":
        assert stats["slow_throttle_control_states"] > 0
        assert stats["slow_throttle_drain_transitions"] > 0
        assert stats["slow_throttle_acquire_transitions"] > 0

    if cfg.name == "5op_slow_saturated_fast_reserve_no_block":
        assert stats["slow_saturated_fast_bypass"] > 0

    if cfg.name == "5op_astra_p2_b1_t5_r1_counterexample":
        for key in (
            "p2_b1_bypass_grants",
            "p2_b1_acq_blocked_over_reserve",
            "p2_b1_drain_blocked_over_reserve",
            "p2_b1_s1_on_s0_release",
        ):
            assert stats[key] > 0, f"[{cfg.name}] Scenario 6 witness {key} was never reached!"

    if cfg.name == "3op_shrink_4to2_selective_grant":
        assert stats["shrink_4to2_witness"] > 0, f"[{cfg.name}] 4->2 selective grant witness never reached!"
        assert stats["shrink_closing_no_wake"] > 0, f"[{cfg.name}] closing shrink no-wake witness never reached!"
        assert stats["shrink_held_zero_blocks_destroy"] > 0, f"[{cfg.name}] Held(0) blocks destroy never reached!"

    if cfg.name == "3op_shrink_slow_zero_unblocks":
        assert stats["shrink_slow_zero_unblock_witness"] > 0, f"[{cfg.name}] Slow->0 unblock witness never reached!"

    dt = time.monotonic() - t0
    if not quiet:
        extra = ""
        if cfg.name == "3op_shrink_4to2_selective_grant":
            extra = (
                f", shrink_witness=(4to2={stats['shrink_4to2_witness']}, "
                f"closing_no_wake={stats['shrink_closing_no_wake']}, "
                f"held0_busy={stats['shrink_held_zero_blocks_destroy']})"
            )
        elif cfg.name == "3op_shrink_slow_zero_unblocks":
            extra = f", shrink_slow0_unblock={stats['shrink_slow_zero_unblock_witness']}"
        print(
            f"check_op_lifecycle.py [Gate:{cfg.name}] PASSED: "
            f"{len(visited)} states, {terminal_count} terminal, 0 violations | "
            f"work_cons={stats['gate_work_conservation_checks']}{extra} ({dt:.2f}s).",
            flush=True,
        )
    return len(visited), terminal_count


# ==============================================================================
# ResourceLane (SLUICE_1.2) PriorityOpQueue + Bounded Aging Formal Model
# ==============================================================================

SLC_LANE_PRIO_DEFAULT = (1 << 63) - 1


@dataclass(**_DC_KW)
class LaneConfig:
    name: str
    capacity_k: int
    fast_reserve_k: int
    max_fast_skips: int
    max_slow_skips: int
    max_intra_skips: int
    ops: Tuple[Tuple[int, str, int, int], ...]  # (id, class, priority_key, ordinal)
    enable_group_cancel: bool = True


LANE_SCENARIOS = (
    # 1. High-priority preemption + bounded aging + post-aging high-prio preemption witness (Fable F6)
    LaneConfig(
        name="lane_prio_preempt_and_aging",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),   # initial permit holder
            (1, "Fast", 100, 1),  # low-prio FIFO head
            (2, "Fast", 1, 2),    # high-prio #1
            (3, "Fast", 2, 3),    # high-prio #2 -> pushes intra_skip=2 -> aging picks op 1 (reset=0)
            (4, "Fast", 50, 4),   # medium-prio still queued -> after op 1 aged out, op 5 preempts op 4!
            (5, "Fast", 3, 5),    # post-aging high-prio preemptor
        ),
        enable_group_cancel=False,
    ),
    # 2. Equal priority key -> strict FIFO order & intra_skip == 0 everywhere
    LaneConfig(
        name="lane_equal_key_fifo",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 42, 0),
            (1, "Fast", 42, 1),
            (2, "Fast", 42, 2),
            (3, "Fast", 42, 3),
        ),
        enable_group_cancel=True,
    ),
    # 3. All default key (SLC_LANE_PRIO_DEFAULT) -> intra_skip == 0 in EVERY reachable state
    LaneConfig(
        name="lane_all_default_key",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", SLC_LANE_PRIO_DEFAULT, 0),
            (1, "Fast", SLC_LANE_PRIO_DEFAULT, 1),
            (2, "Fast", SLC_LANE_PRIO_DEFAULT, 2),
            (3, "Fast", SLC_LANE_PRIO_DEFAULT, 3),
        ),
        enable_group_cancel=True,
    ),
    # 4. Cancel FIFO head at intra_skip == max_intra (queue stays non-empty -> preserves skip)
    LaneConfig(
        name="lane_cancel_head_at_aging_limit",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),
            (1, "Fast", 100, 1),
            (2, "Fast", 1, 2),
            (3, "Fast", 2, 3),
            (4, "Fast", 90, 4),
        ),
        enable_group_cancel=True,
    ),
    # 5. Astra R2-B1 exact 6-op cross-empty-queue window reset witness:
    #    X holds permit -> A(10), H1(1), H2(1) queue -> release X->H1, H1->H2 (skip=2) ->
    #    cancel A (queue empties -> skip=0) -> B(10), J(1) queue -> release H2 -> J wins
    #    (3rd non-head pop across empty boundary, legal while continuous non-empty window <= 2!)
    LaneConfig(
        name="lane_cross_empty_window_reset",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),  # X (initial permit holder)
            (1, "Fast", 10, 1),  # A (window 1 FIFO head)
            (2, "Fast", 1, 2),   # H1
            (3, "Fast", 1, 3),   # H2
            (4, "Fast", 10, 4),  # B (window 2 FIFO head)
            (5, "Fast", 1, 5),   # J (window 2 non-head preemptor)
        ),
        enable_group_cancel=False,
    ),
    # 6. Cross-class (capacity_k=2, fast_reserve_k=1) + CancelOp + GroupCancel + 0 < active < cap work conservation
    LaneConfig(
        name="lane_cross_class_and_cancel",
        capacity_k=2,
        fast_reserve_k=1,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),
            (1, "Slow", 20, 1),
            (2, "Fast", 5, 2),
            (3, "Slow", 1, 3),
            (4, "Fast", 1, 4),
        ),
        enable_group_cancel=True,
    ),
    # 7. Full fast-reserve scenario (fast_reserve_k == capacity_k): Slow allowed only when active == 0
    LaneConfig(
        name="lane_full_fast_reserve",
        capacity_k=2,
        fast_reserve_k=2,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),
            (1, "Slow", 20, 1),
            (2, "Fast", 1, 2),
            (3, "Slow", 1, 3),
        ),
        enable_group_cancel=True,
    ),
)


@dataclass(**_DC_KW)
class LaneState:
    engine_closing: bool
    cancel_from: int
    active_permits: int
    active_slow_permits: int
    fast_skip: int
    slow_skip: int
    fast_q: Tuple[int, ...]         # FIFO order of queued op IDs
    slow_q: Tuple[int, ...]         # FIFO order of queued op IDs
    fast_intra_skip: int
    slow_intra_skip: int
    fast_non_head_run: int          # Ghost: consecutive non-head pops while fast_q continuously non-empty
    slow_non_head_run: int          # Ghost: consecutive non-head pops while slow_q continuously non-empty
    fast_aged_once: bool            # Ghost: whether aging head-pick occurred (for post-aging preempt witness)
    fast_reset_after_limit: bool    # Ghost: whether fast_q emptied after reaching max_intra_skips
    phases: Tuple[str, ...]         # Init, Queued, Completing, Done, Rejected
    accepted_q: Tuple[bool, ...]
    results: Tuple[str, ...]        # None, OK, Cancelled, Closing
    permit_held: Tuple[bool, ...]
    cb_counts: Tuple[int, ...]


def lane_can_grant_fast(cfg: LaneConfig, active: int) -> bool:
    return active < cfg.capacity_k


def lane_can_grant_slow(cfg: LaneConfig, active: int, fq: Tuple[int, ...], f_skips: int) -> bool:
    if active < (cfg.capacity_k - cfg.fast_reserve_k):
        return True
    if cfg.fast_reserve_k == cfg.capacity_k and active == 0:
        if not fq or f_skips >= cfg.max_fast_skips:
            return True
    return False


def lane_slow_quota_saturated(cfg: LaneConfig, active_slow: int) -> bool:
    if cfg.fast_reserve_k == cfg.capacity_k:
        return active_slow > 0
    return active_slow >= (cfg.capacity_k - cfg.fast_reserve_k)


def prio_q_peek(cfg: LaneConfig, q: Tuple[int, ...], intra_skip: int, mutate_skip_aging: bool = False) -> Optional[int]:
    if not q:
        return None
    if (not mutate_skip_aging) and intra_skip >= cfg.max_intra_skips:
        return q[0]
    # Strict total order: (priority_key, fifo_position)
    best_idx = 0
    best_key = cfg.ops[q[0]][2]
    for idx in range(1, len(q)):
        k = cfg.ops[q[idx]][2]
        if k < best_key:
            best_key = k
            best_idx = idx
    return q[best_idx]


def prio_q_pop(
    cfg: LaneConfig,
    q: Tuple[int, ...],
    intra_skip: int,
    non_head_run: int,
    aged_once: bool,
    reset_after_limit: bool = False,
    stats: Optional[dict] = None,
    mutate_skip_aging: bool = False,
    mutate_aging_pick_no_reset: bool = False,
):
    oldest = q[0]
    chosen = prio_q_peek(cfg, q, intra_skip, mutate_skip_aging=mutate_skip_aging)
    assert chosen is not None
    # Independent full-queue reference selection (NEVER disabled by mutate_skip_aging!)
    if intra_skip >= cfg.max_intra_skips:
        assert chosen == oldest, (
            f"[ERR_LANE_AGING_PICK] [{cfg.name}] Expected aging head-pick {oldest} at intra_skip={intra_skip}, got {chosen}"
        )
    else:
        ref_chosen = min(q, key=lambda op_id: (cfg.ops[op_id][2], q.index(op_id)))
        assert chosen == ref_chosen, (
            f"[ERR_LANE_PRIO_MIN] [{cfg.name}] Full-queue min (key, FIFO) mismatch: expected {ref_chosen}, got {chosen} in {q}"
        )

    new_q = tuple(x for x in q if x != chosen)
    if chosen == oldest:
        if intra_skip >= cfg.max_intra_skips:
            aged_once = True
            if stats is not None:
                stats["aging_head_picks"] += 1
            new_skip = intra_skip if mutate_aging_pick_no_reset else 0
        else:
            new_skip = 0
        new_run = 0
    else:
        if stats is not None:
            stats["prio_preempts"] += 1
            if aged_once:
                stats["post_aging_prio_preempts"] += 1
            if reset_after_limit:
                stats["cross_empty_non_head_pops"] += 1
        new_skip = 0 if not new_q else (intra_skip + 1)
        new_run = 0 if not new_q else (non_head_run + 1)
    return chosen, new_q, new_skip, new_run, aged_once


def prio_q_remove(
    q: Tuple[int, ...],
    op_id: int,
    intra_skip: int,
    non_head_run: int,
    mutate_remove_inc_skip: bool = False,
):
    new_q = tuple(x for x in q if x != op_id)
    if not new_q:
        return new_q, 0, 0
    if mutate_remove_inc_skip:
        return new_q, intra_skip + 1, non_head_run
    return new_q, intra_skip, non_head_run


def lane_drain_fifo(
    cfg: LaneConfig,
    engine_closing: bool,
    fq: Tuple[int, ...],
    sq: Tuple[int, ...],
    active: int,
    active_slow: int,
    f_skips: int,
    s_skips: int,
    f_intra: int,
    s_intra: int,
    f_run: int,
    s_run: int,
    f_aged: bool,
    f_reset_after_limit: bool,
    phases: list,
    results: list,
    permit_held: list,
    stats: Optional[dict] = None,
    mutate_skip_aging: bool = False,
    mutate_aging_pick_no_reset: bool = False,
):
    if engine_closing:
        return fq, sq, active, active_slow, f_skips, s_skips, f_intra, s_intra, f_run, s_run, f_aged

    while True:
        slow_throttled = bool(fq) and active > 0 and s_skips >= cfg.max_slow_skips

        if sq and f_skips >= cfg.max_fast_skips:
            if not slow_throttled and lane_can_grant_slow(cfg, active, fq, f_skips):
                sop, sq, s_intra, s_run, _ = prio_q_pop(
                    cfg, sq, s_intra, s_run, False, False, stats,
                    mutate_skip_aging=mutate_skip_aging,
                    mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
                )
                phases[sop] = "Completing"
                results[sop] = "OK"
                permit_held[sop] = True
                active += 1
                active_slow += 1
                f_skips = 0
                s_skips = (s_skips + 1) if fq else 0
                continue
            if not lane_slow_quota_saturated(cfg, active_slow):
                break

        if fq and lane_can_grant_fast(cfg, active):
            fop, fq, f_intra, f_run, f_aged = prio_q_pop(
                cfg, fq, f_intra, f_run, f_aged, f_reset_after_limit, stats,
                mutate_skip_aging=mutate_skip_aging,
                mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
            )
            phases[fop] = "Completing"
            results[fop] = "OK"
            permit_held[fop] = True
            active += 1
            s_skips = 0
            f_skips = (f_skips + 1) if sq else 0
            continue

        if sq and not slow_throttled and lane_can_grant_slow(cfg, active, fq, f_skips):
            sop, sq, s_intra, s_run, _ = prio_q_pop(
                cfg, sq, s_intra, s_run, False, False, stats,
                mutate_skip_aging=mutate_skip_aging,
                mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
            )
            phases[sop] = "Completing"
            results[sop] = "OK"
            permit_held[sop] = True
            active += 1
            active_slow += 1
            f_skips = 0
            s_skips = (s_skips + 1) if fq else 0
            continue

        break

    return fq, sq, active, active_slow, f_skips, s_skips, f_intra, s_intra, f_run, s_run, f_aged


def lane_has_grantable_waiter_spec(cfg: LaneConfig, s: LaneState) -> bool:
    """Independent declarative work-conservation spec predicate (does NOT call lane_drain_fifo)."""
    if s.engine_closing or s.active_permits >= cfg.capacity_k:
        return False
    if not s.fast_q and not s.slow_q:
        return False
    slow_quota = 1 if cfg.fast_reserve_k == cfg.capacity_k else (cfg.capacity_k - cfg.fast_reserve_k)
    slow_quota_sat = (s.active_slow_permits >= slow_quota)
    slow_throttled = bool(s.fast_q) and s.active_permits > 0 and s.slow_skip >= cfg.max_slow_skips
    slow_eligible = (
        bool(s.slow_q)
        and not slow_throttled
        and (
            s.active_permits < (cfg.capacity_k - cfg.fast_reserve_k)
            or (
                cfg.fast_reserve_k == cfg.capacity_k
                and s.active_permits == 0
                and (not s.fast_q or s.fast_skip >= cfg.max_fast_skips)
            )
        )
    )
    if slow_eligible:
        return True
    fast_blocked_for_slow = bool(s.slow_q) and s.fast_skip >= cfg.max_fast_skips and not slow_quota_sat
    fast_eligible = bool(s.fast_q) and not fast_blocked_for_slow
    return fast_eligible


def lane_check_invariants(cfg: LaneConfig, s: LaneState, stats: dict):
    held_total = sum(1 for h in s.permit_held if h)
    held_slow = sum(1 for i, h in enumerate(s.permit_held) if h and cfg.ops[i][1] == "Slow")
    slow_quota = 1 if cfg.fast_reserve_k == cfg.capacity_k else (cfg.capacity_k - cfg.fast_reserve_k)
    assert s.active_permits == held_total, f"[{cfg.name}] active_permits mismatch: {s.active_permits} != {held_total}"
    assert s.active_slow_permits == held_slow
    assert 0 <= s.active_permits <= cfg.capacity_k
    assert 0 <= s.active_slow_permits <= slow_quota, (
        f"[{cfg.name}] active_slow_permits exceeded slow_quota ({s.active_slow_permits} > {slow_quota}): {s}"
    )

    # Queue uniqueness, disjointness, and exact phase equivalence
    assert len(set(s.fast_q)) == len(s.fast_q), f"[{cfg.name}] Duplicate entry in fast_q: {s.fast_q}"
    assert len(set(s.slow_q)) == len(s.slow_q), f"[{cfg.name}] Duplicate entry in slow_q: {s.slow_q}"
    assert set(s.fast_q).isdisjoint(s.slow_q), f"[{cfg.name}] Overlapping fast_q and slow_q: {s}"
    queued_fast = {i for i, p in enumerate(s.phases) if p == "Queued" and cfg.ops[i][1] == "Fast"}
    queued_slow = {i for i, p in enumerate(s.phases) if p == "Queued" and cfg.ops[i][1] == "Slow"}
    assert set(s.fast_q) == queued_fast, f"[{cfg.name}] fast_q mismatch with Queued Fast ops: {s}"
    assert set(s.slow_q) == queued_slow, f"[{cfg.name}] slow_q mismatch with Queued Slow ops: {s}"

    # Bounded intra-class anti-starvation & continuous non-empty window invariants
    assert 0 <= s.fast_intra_skip <= cfg.max_intra_skips, (
        f"[ERR_LANE_INTRA_SKIP_BOUND] [{cfg.name}] fast_intra_skip exceeded max ({s.fast_intra_skip} > {cfg.max_intra_skips}): {s}"
    )
    assert 0 <= s.slow_intra_skip <= cfg.max_intra_skips, (
        f"[ERR_LANE_INTRA_SKIP_BOUND] [{cfg.name}] slow_intra_skip exceeded max ({s.slow_intra_skip} > {cfg.max_intra_skips}): {s}"
    )
    assert s.fast_non_head_run <= cfg.max_intra_skips, (
        f"[ERR_LANE_WINDOW_BOUND] [{cfg.name}] Continuous non-empty fast window exceeded max_intra_skips ({s.fast_non_head_run}): {s}"
    )
    assert s.slow_non_head_run <= cfg.max_intra_skips, (
        f"[ERR_LANE_WINDOW_BOUND] [{cfg.name}] Continuous non-empty slow window exceeded max_intra_skips ({s.slow_non_head_run}): {s}"
    )

    if cfg.name in ("lane_all_default_key", "lane_equal_key_fifo"):
        assert s.fast_intra_skip == 0 and s.slow_intra_skip == 0, (
            f"[{cfg.name}] All-equal/default key MUST keep intra_skip == 0: {s}"
        )

    # CallbackAtMostOnce
    for op_id, _, _, _ in cfg.ops:
        assert s.cb_counts[op_id] <= 1
        if s.accepted_q[op_id] and s.phases[op_id] == "Done":
            assert s.cb_counts[op_id] == 1
        if not s.accepted_q[op_id]:
            assert s.cb_counts[op_id] == 0

    # Independent declarative full-domain work-conservation invariant: 0 <= active_permits < capacity_k
    if not s.engine_closing and s.active_permits < cfg.capacity_k and (s.fast_q or s.slow_q):
        assert not lane_has_grantable_waiter_spec(cfg, s), (
            f"[ERR_LANE_WORK_CONS] [{cfg.name}] Lane work-conservation violation at active={s.active_permits}/{cfg.capacity_k}: {s}"
        )
        if s.active_permits == 0:
            stats["work_cons_zero_active"] += 1
        else:
            stats["work_cons_partial_active"] += 1


def lane_transitions(
    cfg: LaneConfig,
    s: LaneState,
    stats: Optional[dict] = None,
    mutate_skip_last_release_drain: bool = False,
    mutate_skip_aging: bool = False,
    mutate_remove_inc_skip: bool = False,
    mutate_aging_pick_no_reset: bool = False,
):
    next_states = []
    n_ops = len(cfg.ops)

    for op_id, cls, _, ordinal in cfg.ops:
        # 1. RunOp
        if s.phases[op_id] == "Init":
            ph2 = list(s.phases)
            aq2 = list(s.accepted_q)
            rs2 = list(s.results)
            pm2 = list(s.permit_held)
            if s.engine_closing or ordinal >= s.cancel_from:
                ph2[op_id] = "Rejected"
                rs2[op_id] = "Closing" if s.engine_closing else "Cancelled"
                next_states.append(LaneState(
                    s.engine_closing, s.cancel_from, s.active_permits, s.active_slow_permits,
                    s.fast_skip, s.slow_skip, s.fast_q, s.slow_q,
                    s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                    s.fast_aged_once, s.fast_reset_after_limit,
                    tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts
                ))
            else:
                fast_path = False
                nf_skip = s.fast_skip
                ns_skip = s.slow_skip
                if cls == "Fast":
                    throttled = (
                        bool(s.slow_q)
                        and s.fast_skip >= cfg.max_fast_skips
                        and not lane_slow_quota_saturated(cfg, s.active_slow_permits)
                    )
                    if not s.fast_q and not throttled and lane_can_grant_fast(cfg, s.active_permits):
                        fast_path = True
                        ns_skip = 0
                        nf_skip = (s.fast_skip + 1) if s.slow_q else 0
                else:
                    slow_throttled = (
                        bool(s.fast_q)
                        and s.active_permits > 0
                        and s.slow_skip >= cfg.max_slow_skips
                    )
                    if not s.slow_q and not slow_throttled and lane_can_grant_slow(
                        cfg, s.active_permits, s.fast_q, s.fast_skip
                    ):
                        fast_path = True
                        nf_skip = 0
                        ns_skip = (s.slow_skip + 1) if s.fast_q else 0

                if fast_path:
                    ph2[op_id] = "Done"
                    rs2[op_id] = "OK"
                    pm2[op_id] = True
                    next_states.append(LaneState(
                        s.engine_closing, s.cancel_from,
                        s.active_permits + 1,
                        s.active_slow_permits + (1 if cls == "Slow" else 0),
                        nf_skip, ns_skip, s.fast_q, s.slow_q,
                        s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                        s.fast_aged_once, s.fast_reset_after_limit,
                        tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts
                    ))
                else:
                    ph2[op_id] = "Queued"
                    aq2[op_id] = True
                    fq1 = s.fast_q + (op_id,) if cls == "Fast" else s.fast_q
                    sq1 = s.slow_q + (op_id,) if cls == "Slow" else s.slow_q
                    next_states.append(LaneState(
                        s.engine_closing, s.cancel_from, s.active_permits, s.active_slow_permits,
                        s.fast_skip, s.slow_skip, fq1, sq1,
                        s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                        s.fast_aged_once, s.fast_reset_after_limit,
                        tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts
                    ))

        # 2. CancelOp
        if s.phases[op_id] == "Queued":
            ph2 = list(s.phases)
            rs2 = list(s.results)
            pm2 = list(s.permit_held)
            ph2[op_id] = "Completing"
            rs2[op_id] = "Cancelled"
            frst1 = s.fast_reset_after_limit
            if cls == "Fast":
                was_head_at_limit = (s.fast_q and s.fast_q[0] == op_id and s.fast_intra_skip >= cfg.max_intra_skips)
                fq1, fi1, fr1 = prio_q_remove(
                    s.fast_q, op_id, s.fast_intra_skip, s.fast_non_head_run,
                    mutate_remove_inc_skip=mutate_remove_inc_skip
                )
                sq1, si1, sr1 = s.slow_q, s.slow_intra_skip, s.slow_non_head_run
                if fq1:
                    assert fi1 == s.fast_intra_skip, (
                        f"[ERR_LANE_REMOVE_SKIP] [{cfg.name}] Non-empty cancel changed fast_intra_skip ({s.fast_intra_skip} -> {fi1})"
                    )
                    if stats is not None and was_head_at_limit:
                        stats["cancel_head_at_limit_preserved"] += 1
                else:
                    assert fi1 == 0, (
                        f"[ERR_LANE_REMOVE_SKIP] [{cfg.name}] Empty cancel did not reset fast_intra_skip ({fi1})"
                    )
                    if was_head_at_limit:
                        frst1 = True
                        if stats is not None:
                            stats["cancel_last_reset_empty"] += 1
            else:
                fq1, fi1, fr1 = s.fast_q, s.fast_intra_skip, s.fast_non_head_run
                sq1, si1, sr1 = prio_q_remove(
                    s.slow_q, op_id, s.slow_intra_skip, s.slow_non_head_run,
                    mutate_remove_inc_skip=mutate_remove_inc_skip
                )
                if sq1:
                    assert si1 == s.slow_intra_skip, (
                        f"[ERR_LANE_REMOVE_SKIP] [{cfg.name}] Non-empty cancel changed slow_intra_skip ({s.slow_intra_skip} -> {si1})"
                    )
                else:
                    assert si1 == 0
            fs1 = 0 if not sq1 else s.fast_skip
            ss1 = 0 if not fq1 else s.slow_skip
            fq2, sq2, act2, acts2, fs2, ss2, fi2, si2, fr2, sr2, fa2 = lane_drain_fifo(
                cfg, s.engine_closing, fq1, sq1, s.active_permits, s.active_slow_permits,
                fs1, ss1, fi1, si1, fr1, sr1, s.fast_aged_once, frst1, ph2, rs2, pm2, stats,
                mutate_skip_aging=mutate_skip_aging,
                mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
            )
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, act2, acts2, fs2, ss2, fq2, sq2,
                fi2, si2, fr2, sr2, fa2, frst1, tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts
            ))

        # 3. CompleteDispatch
        if s.phases[op_id] == "Completing":
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            ph2[op_id] = "Done"
            cb2[op_id] += 1
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, s.active_permits, s.active_slow_permits,
                s.fast_skip, s.slow_skip, s.fast_q, s.slow_q,
                s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                s.fast_aged_once, s.fast_reset_after_limit,
                tuple(ph2), s.accepted_q, s.results, s.permit_held, tuple(cb2)
            ))

        # 4. ReleasePermit
        if s.phases[op_id] == "Done" and s.permit_held[op_id]:
            ph2 = list(s.phases)
            rs2 = list(s.results)
            pm2 = list(s.permit_held)
            pm2[op_id] = False
            act1 = s.active_permits - 1
            acts1 = s.active_slow_permits - (1 if cls == "Slow" else 0)
            if mutate_skip_last_release_drain and act1 == 0:
                fq2, sq2, act2, acts2, fs2, ss2, fi2, si2, fr2, sr2, fa2 = (
                    s.fast_q, s.slow_q, act1, acts1, s.fast_skip, s.slow_skip,
                    s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                    s.fast_aged_once
                )
            else:
                fq2, sq2, act2, acts2, fs2, ss2, fi2, si2, fr2, sr2, fa2 = lane_drain_fifo(
                    cfg, s.engine_closing, s.fast_q, s.slow_q, act1, acts1,
                    s.fast_skip, s.slow_skip, s.fast_intra_skip, s.slow_intra_skip,
                    s.fast_non_head_run, s.slow_non_head_run, s.fast_aged_once,
                    s.fast_reset_after_limit, ph2, rs2, pm2, stats,
                    mutate_skip_aging=mutate_skip_aging,
                    mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
                )
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, act2, acts2, fs2, ss2, fq2, sq2,
                fi2, si2, fr2, sr2, fa2, s.fast_reset_after_limit,
                tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts
            ))

    # 5. GroupCancel
    if cfg.enable_group_cancel:
        for k in range(n_ops):
            if k < s.cancel_from:
                ph2 = list(s.phases)
                rs2 = list(s.results)
                pm2 = list(s.permit_held)
                fq1, fi1, fr1 = s.fast_q, s.fast_intra_skip, s.fast_non_head_run
                for x in s.fast_q:
                    if cfg.ops[x][3] >= k:
                        ph2[x] = "Completing"
                        rs2[x] = "Cancelled"
                        prev_fi = fi1
                        fq1, fi1, fr1 = prio_q_remove(
                            fq1, x, fi1, fr1, mutate_remove_inc_skip=mutate_remove_inc_skip
                        )
                        if fq1:
                            assert fi1 == prev_fi, (
                                f"[ERR_LANE_REMOVE_SKIP] [{cfg.name}] GroupCancel non-empty changed fast_intra_skip"
                            )
                sq1, si1, sr1 = s.slow_q, s.slow_intra_skip, s.slow_non_head_run
                for x in s.slow_q:
                    if cfg.ops[x][3] >= k:
                        ph2[x] = "Completing"
                        rs2[x] = "Cancelled"
                        prev_si = si1
                        sq1, si1, sr1 = prio_q_remove(
                            sq1, x, si1, sr1, mutate_remove_inc_skip=mutate_remove_inc_skip
                        )
                        if sq1:
                            assert si1 == prev_si, (
                                f"[ERR_LANE_REMOVE_SKIP] [{cfg.name}] GroupCancel non-empty changed slow_intra_skip"
                            )
                fs1 = 0 if not sq1 else s.fast_skip
                ss1 = 0 if not fq1 else s.slow_skip
                fq2, sq2, act2, acts2, fs2, ss2, fi2, si2, fr2, sr2, fa2 = lane_drain_fifo(
                    cfg, s.engine_closing, fq1, sq1, s.active_permits, s.active_slow_permits,
                    fs1, ss1, fi1, si1, fr1, sr1, s.fast_aged_once, s.fast_reset_after_limit,
                    ph2, rs2, pm2, stats,
                    mutate_skip_aging=mutate_skip_aging,
                    mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
                )
                next_states.append(LaneState(
                    s.engine_closing, k, act2, acts2, fs2, ss2, fq2, sq2,
                    fi2, si2, fr2, sr2, fa2, s.fast_reset_after_limit,
                    tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts
                ))

    # 6. EngineClose
    if not s.engine_closing:
        ph2 = list(s.phases)
        rs2 = list(s.results)
        for x in s.fast_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
        for x in s.slow_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
        next_states.append(LaneState(
            True, s.cancel_from, s.active_permits, s.active_slow_permits,
            s.fast_skip, s.slow_skip, (), (),
            0, 0, 0, 0, s.fast_aged_once, s.fast_reset_after_limit,
            tuple(ph2), s.accepted_q, tuple(rs2), s.permit_held, s.cb_counts
        ))

    return next_states


def run_lane_scenario(
    cfg: LaneConfig,
    mutate_skip_last_release_drain: bool = False,
    mutate_skip_aging: bool = False,
    mutate_remove_inc_skip: bool = False,
    mutate_aging_pick_no_reset: bool = False,
    quiet: bool = False,
):
    t0 = time.monotonic()
    n = len(cfg.ops)
    init = LaneState(
        engine_closing=False,
        cancel_from=n,
        active_permits=0,
        active_slow_permits=0,
        fast_skip=0,
        slow_skip=0,
        fast_q=(),
        slow_q=(),
        fast_intra_skip=0,
        slow_intra_skip=0,
        fast_non_head_run=0,
        slow_non_head_run=0,
        fast_aged_once=False,
        fast_reset_after_limit=False,
        phases=("Init",) * n,
        accepted_q=(False,) * n,
        results=("None",) * n,
        permit_held=(False,) * n,
        cb_counts=(0,) * n,
    )

    visited = {init}
    q = deque([init])
    terminal_count = 0
    stats = {
        "prio_preempts": 0,
        "aging_head_picks": 0,
        "post_aging_prio_preempts": 0,
        "cancel_head_at_limit_preserved": 0,
        "cancel_last_reset_empty": 0,
        "cross_empty_non_head_pops": 0,
        "work_cons_zero_active": 0,
        "work_cons_partial_active": 0,
    }

    while q:
        cur = q.popleft()
        lane_check_invariants(cfg, cur, stats)
        nxt = lane_transitions(
            cfg, cur, stats,
            mutate_skip_last_release_drain=mutate_skip_last_release_drain,
            mutate_skip_aging=mutate_skip_aging,
            mutate_remove_inc_skip=mutate_remove_inc_skip,
            mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
        )
        if not nxt:
            terminal_count += 1
            assert cur.engine_closing, f"[{cfg.name}] Non-closing deadlock terminal state: {cur}"
            assert cur.active_permits == 0 and not any(cur.permit_held)
            assert not cur.fast_q and not cur.slow_q
            for op_id in range(n):
                assert cur.phases[op_id] in ("Done", "Rejected")
                if cur.accepted_q[op_id]:
                    assert cur.cb_counts[op_id] == 1
                else:
                    assert cur.cb_counts[op_id] == 0
        for st in nxt:
            if st not in visited:
                visited.add(st)
                q.append(st)

    if cfg.name == "lane_prio_preempt_and_aging":
        assert stats["prio_preempts"] > 0, f"[{cfg.name}] High-prio preemption witness never reached!"
        assert stats["aging_head_picks"] > 0, f"[{cfg.name}] Aging head-pick witness never reached!"
        assert stats["post_aging_prio_preempts"] > 0, (
            f"[ERR_POST_AGING_PREEMPT] [{cfg.name}] Post-aging high-prio preemption witness never reached!"
        )
    elif cfg.name == "lane_cancel_head_at_aging_limit":
        assert stats["cancel_head_at_limit_preserved"] > 0, (
            f"[{cfg.name}] Cancel head at aging limit (non-empty preserve) witness never reached!"
        )
    elif cfg.name == "lane_cross_empty_window_reset":
        assert stats["cancel_last_reset_empty"] > 0, (
            f"[{cfg.name}] Cross-empty-queue reset witness never reached!"
        )
        assert stats["cross_empty_non_head_pops"] > 0, (
            f"[{cfg.name}] Cross-empty-queue non-head pop witness never reached!"
        )
    elif cfg.name == "lane_cross_class_and_cancel":
        assert stats["work_cons_partial_active"] > 0, (
            f"[{cfg.name}] Partial-occupancy work-conservation witness never reached!"
        )

    dt = time.monotonic() - t0
    if not quiet:
        extra = ""
        if cfg.name == "lane_cross_empty_window_reset":
            extra = (
                f", reset_empty={stats['cancel_last_reset_empty']}, "
                f"cross_empty_non_head={stats['cross_empty_non_head_pops']}"
            )
        print(
            f"check_op_lifecycle.py [Lane:{cfg.name}] PASSED: "
            f"{len(visited)} states, {terminal_count} terminal, 0 violations | "
            f"preempt={stats['prio_preempts']}, aging={stats['aging_head_picks']}, "
            f"post_aging_preempt={stats['post_aging_prio_preempts']}, "
            f"wc_zero={stats['work_cons_zero_active']}, wc_part={stats['work_cons_partial_active']}{extra} ({dt:.2f}s).",
            flush=True,
        )
    return len(visited), terminal_count


def run_self_test():
    """Verify all 5 mandatory mutations are caught by their exact expected invariant tags."""
    mutations = [
        (
            "gate_skip_shrink_drain",
            "[ERR_GATE_WORK_CONS]",
            lambda: run_scenario(
                next(c for c in SCENARIOS if c.name == "3op_shrink_4to2_selective_grant"),
                mutate_skip_shrink_drain=True,
                quiet=True,
            ),
        ),
        (
            "lane_skip_last_release_drain",
            "[ERR_LANE_WORK_CONS]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_equal_key_fifo"),
                mutate_skip_last_release_drain=True,
                quiet=True,
            ),
        ),
        (
            "lane_skip_aging_head_pick",
            "[ERR_LANE_AGING_PICK]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_prio_preempt_and_aging"),
                mutate_skip_aging=True,
                quiet=True,
            ),
        ),
        (
            "lane_remove_increments_skip",
            "[ERR_LANE_REMOVE_SKIP]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_cancel_head_at_aging_limit"),
                mutate_remove_inc_skip=True,
                quiet=True,
            ),
        ),
        (
            "lane_aging_pick_no_reset",
            "[ERR_POST_AGING_PREEMPT]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_prio_preempt_and_aging"),
                mutate_aging_pick_no_reset=True,
                quiet=True,
            ),
        ),
    ]

    for name, expected_tag, fn in mutations:
        caught = False
        msg = ""
        try:
            fn()
        except AssertionError as exc:
            caught = True
            msg = str(exc)
        if not caught:
            print(f"SELF-TEST FAILED: mutation '{name}' was NOT caught!", file=sys.stderr)
            return 1
        if expected_tag not in msg:
            print(
                f"SELF-TEST FAILED: mutation '{name}' raised unexpected assertion (wanted '{expected_tag}'): {msg}",
                file=sys.stderr,
            )
            return 1
        print(f"SELF-TEST PASSED: mutation '{name}' caught {expected_tag} -> {msg}", flush=True)

    print(f"check_op_lifecycle.py --self-test PASSED: {len(mutations)}/{len(mutations)} mutations caught.", flush=True)
    return 0


def main():
    if not __debug__:
        print("ERROR: check_op_lifecycle.py must not run under -O / PYTHONOPTIMIZE", file=sys.stderr)
        sys.exit(2)

    parser = argparse.ArgumentParser(description="Sluice v0.2 formal model checker")
    parser.add_argument("--self-test", action="store_true", help="Run mutation self-tests")
    args = parser.parse_args()

    if args.self_test:
        sys.exit(run_self_test())

    total_states = 0
    total_terminals = 0
    for cfg in SCENARIOS:
        s_cnt, t_cnt = run_scenario(cfg)
        total_states += s_cnt
        total_terminals += t_cnt
    for lcfg in LANE_SCENARIOS:
        s_cnt, t_cnt = run_lane_scenario(lcfg)
        total_states += s_cnt
        total_terminals += t_cnt

    print(
        f"check_op_lifecycle.py TOTAL PASSED: {len(SCENARIOS)} Gate + {len(LANE_SCENARIOS)} Lane scenarios, "
        f"{total_states} reachable states, {total_terminals} terminal states, 0 violations.",
        flush=True,
    )


if __name__ == "__main__":
    main()
