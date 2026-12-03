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

Supports `--self-test` to verify 9 mandatory mutations all trigger exact expected invariant tags:
  1. gate_skip_shrink_drain       -> [ERR_GATE_WORK_CONS]
  2. lane_skip_last_release_drain -> [ERR_LANE_WORK_CONS]
  3. lane_skip_aging_head_pick    -> [ERR_LANE_AGING_PICK]
  4. lane_remove_increments_skip  -> [ERR_LANE_REMOVE_SKIP]
  5. lane_aging_pick_no_reset     -> [ERR_POST_AGING_PREEMPT]
  6. gate_overload_mutates_state  -> [ERR_GATE_OVERLOAD_MUTATE]
  7. lane_expire_increments_skip  -> [ERR_LANE_EXPIRE_SKIP]
  8. gate_early_cq_destroy        -> [ERR_CQ_EARLY_DESTROY]
  9. lane_sync_wake_after_cb      -> [ERR_SYNC_WAKE_AFTER_CB]

Do NOT execute while CPU benchmark lock is active.
"""

import argparse
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
import os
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
    max_waiters_total: int = 0
    max_waiters_slow: int = 0
    max_queued_bytes: int = 0
    enable_deadline: bool = False
    enable_cq: bool = False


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
    # Scenario 9 (v0.3): Overload fast-reject (max_waiters_total, max_waiters_slow preserves Fast, max_queued_bytes, 0 state mutation)
    Config(
        name="gate_overload_fast_slow_reserve",
        total_bytes=3,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 3, 0),
            (1, "Slow", 2, 1),
            (2, "Slow", 1, 2),
            (3, "Fast", 1, 3),
            (4, "Fast", 1, 4),
        ),
        max_waiters_total=2,
        max_waiters_slow=1,
        max_queued_bytes=3,
    ),
    # Scenario 10 (v0.3): Deadline expire 0 zombie lease + Cancel vs Expire + CQ close/destroy/pending drain
    Config(
        name="gate_deadline_expire_no_zombie",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 4, 0),
            (1, "Fast", 2, 1),
            (2, "Slow", 2, 2),
        ),
        enable_deadline=True,
        enable_cq=True,
    ),
    # Scenario 11 (v0.3, MINOR-04): Joint CQ + ShrinkLease witness (shrinking delivered lease after CQ close)
    Config(
        name="2op_cq_close_and_shrink",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 4, 0),
            (1, "Fast", 2, 1),
        ),
        enable_shrink=True,
        enable_cq=True,
    ),
    # Scenario 12 (v0.3, MAJOR-13): Joint ShrinkLease + Deadline (expired head penetrates to grant same-queue successor)
    Config(
        name="3op_shrink_with_deadline",
        total_bytes=4,
        fast_reserve=1,
        max_fast_skips=2,
        max_slow_skips=2,
        ops=(
            (0, "Fast", 4, 0),
            (1, "Fast", 3, 1),
            (2, "Fast", 2, 2),
        ),
        enable_shrink=True,
        enable_deadline=True,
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
    phases: Tuple[str, ...]        # Init, Queued, Completing, CqPending, Done, Rejected
    accepted_q: Tuple[bool, ...]   # True iff returned SLC_PENDING
    results: Tuple[str, ...]       # None, OK, Cancelled, Closing, Overloaded, Expired
    lease_states: Tuple[str, ...]  # None, Held, Released
    lease_bytes: Tuple[int, ...]   # Active leased bytes per op (0 unless Held)
    cb_counts: Tuple[int, ...]
    cq_closed: bool = False
    expired_q: Tuple[bool, ...] = ()
    cq_destroyed: bool = False
    consumer_leases: Tuple[bool, ...] = ()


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
    expired_q: Optional[list] = None,
):
    if engine_closing:
        return fq, sq, used, used_slow, f_skips, s_skips

    fq_list = list(fq)
    sq_list = list(sq)
    while True:
        if expired_q is not None:
            if fq_list and expired_q[fq_list[0]]:
                fop = fq_list.pop(0)
                expired_q[fop] = False
                phases[fop] = "Completing"
                results[fop] = "Expired"
                lease_states[fop] = "None"
                lease_bytes[fop] = 0
                if not fq_list:
                    s_skips = 0
                if stats is not None:
                    stats["deadline_expires"] += 1
                continue
            if sq_list and expired_q[sq_list[0]]:
                sop = sq_list.pop(0)
                expired_q[sop] = False
                phases[sop] = "Completing"
                results[sop] = "Expired"
                lease_states[sop] = "None"
                lease_bytes[sop] = 0
                if not sq_list:
                    f_skips = 0
                if stats is not None:
                    stats["deadline_expires"] += 1
                continue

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


def can_release_op(s: State, op_id: int, enable_cq: bool = False) -> bool:
    if enable_cq:
        if not (s.phases[op_id] == "Done" and s.consumer_leases and s.consumer_leases[op_id]):
            return False
        assert s.lease_states[op_id] == "Held", (
            f"[ERR_CQ_LEASE_DROP] Consumer holds lease token for op {op_id} not Held in gate: {s}"
        )
        return True
    return s.phases[op_id] == "Done" and s.lease_states[op_id] == "Held"


def cq_can_destroy(s: State) -> bool:
    # Real slc_cq_destroy() permits destroying an empty CQ whether open or closed,
    # and returns SLC_ERR_BUSY iff any bound op (Queued/Completing/CqPending) remains.
    return (not s.cq_destroyed) and all(p not in ("Queued", "Completing", "CqPending") for p in s.phases)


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
        if s.results[op_id] == "Expired":
            assert s.lease_states[op_id] == "None" and s.lease_bytes[op_id] == 0, (
                f"[ERR_GATE_EXPIRE_ZOMBIE] [{cfg.name}] Expired op {op_id} holds zombie lease: {s}"
            )
        if cfg.enable_deadline and s.expired_q and s.expired_q[op_id]:
            assert s.phases[op_id] == "Queued" and s.lease_states[op_id] == "None", (
                f"[ERR_GATE_EXPIRE_ZOMBIE] [{cfg.name}] Expired-in-queue op {op_id} granted zombie lease: {s}"
            )
        if cfg.enable_cq and s.phases[op_id] == "CqPending":
            assert s.cb_counts[op_id] == 0, f"[{cfg.name}] CqPending op {op_id} already delivered: {s}"
            assert not cq_can_destroy(s), (
                f"[ERR_CQ_LEASE_DROP] [{cfg.name}] CqDestroy permitted while CqPending op {op_id} remains: {s}"
            )
            stats["cq_destroy_busy_checks"] += 1
            if s.cq_closed and s.lease_states[op_id] == "Held":
                stats["cq_closed_pending_lease"] += 1

    # MAJOR-11: cq_destroyed implies zero bound ops (Queued/Completing/CqPending) remain.
    if cfg.enable_cq and s.cq_destroyed:
        assert all(p not in ("Queued", "Completing", "CqPending") for p in s.phases), (
            f"[ERR_CQ_EARLY_DESTROY] [{cfg.name}] CQ destroyed while bound ops remain: {s}"
        )

    # Gate work-conservation invariant (MAJOR-13): in any non-closing stable state, no NON-EXPIRED
    # queued head may be immediately grantable. Only actually-expired heads are exempt while waiting
    # for cleanup (DeadlineTick does not itself drain); an expired head in one queue MUST NOT disable
    # checking a valid grantable head in the other queue.
    if not s.engine_closing and (s.fast_q or s.slow_q):
        fast_head_exp = bool(s.expired_q and s.fast_q and s.expired_q[s.fast_q[0]])
        slow_head_exp = bool(s.expired_q and s.slow_q and s.expired_q[s.slow_q[0]])
        if not fast_head_exp and not slow_head_exp:
            ph_probe = list(s.phases)
            rs_probe = list(s.results)
            ls_probe = list(s.lease_states)
            lb_probe = list(s.lease_bytes)
            ex_probe = list(s.expired_q) if s.expired_q else None
            drain_fifo(
                cfg, False, s.fast_q, s.slow_q, s.used_bytes, s.used_slow_bytes,
                s.fast_skip, s.slow_skip, ph_probe, rs_probe, ls_probe, lb_probe, None,
                expired_q=ex_probe,
            )
            for op_id, _, _, _ in cfg.ops:
                is_exp = bool(s.expired_q and s.expired_q[op_id])
                if not is_exp and s.lease_states[op_id] != "Held":
                    assert ls_probe[op_id] != "Held", (
                        f"[ERR_GATE_WORK_CONS] [{cfg.name}] Gate work-conservation violation: "
                        f"non-expired grantable waiter {op_id} left queued in {s}"
                    )
        else:
            if s.fast_q and not fast_head_exp:
                need_f = cfg.ops[s.fast_q[0]][2]
                if s.slow_q and s.fast_skip >= cfg.max_fast_skips:
                    if is_slow_head_blocked_by_slow(cfg, s.slow_q, s.used_slow_bytes):
                        assert not can_grant_fast_during_slow_bypass(
                            cfg, need_f, s.used_bytes, s.used_slow_bytes
                        ), (
                            f"[ERR_GATE_WORK_CONS] [{cfg.name}] Gate work-conservation violation: "
                            f"non-expired fast head grantable via slow-bypass while slow head expired in {s}"
                        )
                else:
                    assert not can_grant_fast(cfg, need_f, s.used_bytes), (
                        f"[ERR_GATE_WORK_CONS] [{cfg.name}] Gate work-conservation violation: "
                        f"non-expired fast head grantable while slow head expired in {s}"
                    )
            if s.slow_q and not slow_head_exp:
                if not is_slow_throttled(cfg, s.fast_q, s.used_bytes, s.slow_skip):
                    assert not can_grant_slow(
                        cfg, cfg.ops[s.slow_q[0]][2], s.used_bytes, s.fast_q, s.fast_skip
                    ), (
                        f"[ERR_GATE_WORK_CONS] [{cfg.name}] Gate work-conservation violation: "
                        f"non-expired slow head grantable while fast head expired in {s}"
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


def check_post_drain_penetrates_expired_prefix(cfg: Config, s: State):
    """MAJOR-13: After any transition that executes drain_fifo, assert that:
    1. No non-empty queue head is still expired (even if it is the sole remaining entry);
    2. No non-expired successor in the SAME queue is grantable."""
    if s.engine_closing or (not s.fast_q and not s.slow_q) or not s.expired_q:
        return
    if s.fast_q:
        assert not s.expired_q[s.fast_q[0]], (
            f"[ERR_GATE_WORK_CONS] [{cfg.name}] Post-drain fast_q head {s.fast_q[0]} "
            f"remained expired in {s}"
        )
    if s.slow_q:
        assert not s.expired_q[s.slow_q[0]], (
            f"[ERR_GATE_WORK_CONS] [{cfg.name}] Post-drain slow_q head {s.slow_q[0]} "
            f"remained expired in {s}"
        )
    fq_live = tuple(x for x in s.fast_q if not s.expired_q[x])
    sq_live = tuple(x for x in s.slow_q if not s.expired_q[x])
    if not fq_live and not sq_live:
        return
    ph_p = list(s.phases)
    rs_p = list(s.results)
    ls_p = list(s.lease_states)
    lb_p = list(s.lease_bytes)
    drain_fifo(
        cfg, False, fq_live, sq_live, s.used_bytes, s.used_slow_bytes,
        s.fast_skip, s.slow_skip, ph_p, rs_p, ls_p, lb_p, None, expired_q=None,
    )
    for op_id in fq_live + sq_live:
        if s.lease_states[op_id] != "Held":
            assert ls_p[op_id] != "Held", (
                f"[ERR_GATE_WORK_CONS] [{cfg.name}] Post-drain non-expired successor {op_id} "
                f"blocked behind expired prefix in {s}"
            )


def transitions(
    cfg: Config,
    s: State,
    stats: Optional[dict] = None,
    mutate_skip_shrink_drain: bool = False,
    mutate_overload_mutates_state: bool = False,
    mutate_early_cq_destroy: bool = False,
):
    next_states = []
    n_ops = len(cfg.ops)
    check_ctrl = (stats is not None and cfg.name == "5op_symmetric_slow_throttled_control")

    for op_id, cls, need, ordinal in cfg.ops:
        # 1. AcquireOp
        if s.phases[op_id] == "Init" and not (cfg.enable_cq and s.cq_destroyed):
            phases = list(s.phases)
            accepted_q = list(s.accepted_q)
            results = list(s.results)
            lease_states = list(s.lease_states)
            lease_bytes = list(s.lease_bytes)
            if s.engine_closing or (cfg.enable_cq and s.cq_closed) or ordinal >= s.cancel_from:
                phases[op_id] = "Rejected"
                results[op_id] = "Closing" if (s.engine_closing or (cfg.enable_cq and s.cq_closed)) else "Cancelled"
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                    s.fast_skip, s.slow_skip,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                    s.cq_destroyed, s.consumer_leases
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
                cl2 = s.consumer_leases
                if cfg.enable_cq:
                    cl_list = list(s.consumer_leases)
                    cl_list[op_id] = True
                    cl2 = tuple(cl_list)
                next_f_skips = (s.fast_skip + 1) if s.slow_q else 0
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes + need, s.used_slow_bytes,
                    next_f_skips, 0,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                    s.cq_destroyed, cl2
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
                cl2 = s.consumer_leases
                if cfg.enable_cq:
                    cl_list = list(s.consumer_leases)
                    cl_list[op_id] = True
                    cl2 = tuple(cl_list)
                next_s_skips = (s.slow_skip + 1) if s.fast_q else 0
                next_states.append(State(
                    s.engine_closing, s.cancel_from, s.used_bytes + need, s.used_slow_bytes + need,
                    0, next_s_skips,
                    s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                    tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                    s.cq_destroyed, cl2
                ))
            else:
                # v0.3 Overload fast-reject check (0 state mutation on reject)
                queued_total = len(s.fast_q) + len(s.slow_q)
                queued_bytes = sum(cfg.ops[x][2] for x in s.fast_q) + sum(cfg.ops[x][2] for x in s.slow_q)
                hit_total = cfg.max_waiters_total > 0 and queued_total >= cfg.max_waiters_total
                hit_slow = cls == "Slow" and cfg.max_waiters_slow > 0 and len(s.slow_q) >= cfg.max_waiters_slow
                hit_bytes = cfg.max_queued_bytes > 0 and (queued_bytes + need) > cfg.max_queued_bytes
                if hit_total or hit_slow or hit_bytes:
                    phases[op_id] = "Rejected"
                    results[op_id] = "Overloaded"
                    post_fs = (s.fast_skip + 1) if mutate_overload_mutates_state else s.fast_skip
                    post_ov = State(
                        s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                        post_fs, s.slow_skip,
                        s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                        tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                        s.cq_destroyed, s.consumer_leases
                    )
                    # Full state-field equality check (MINOR-03): ONLY phases[op_id] & results[op_id] may change
                    exp_phases = list(s.phases)
                    exp_results = list(s.results)
                    exp_phases[op_id] = "Rejected"
                    exp_results[op_id] = "Overloaded"
                    expected_ov = State(
                        s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                        s.fast_skip, s.slow_skip,
                        s.fast_q, s.slow_q, tuple(exp_phases), s.accepted_q, tuple(exp_results),
                        s.lease_states, s.lease_bytes, s.cb_counts, s.cq_closed, s.expired_q,
                        s.cq_destroyed, s.consumer_leases
                    )
                    assert post_ov == expected_ov, (
                        f"[ERR_GATE_OVERLOAD_MUTATE] [{cfg.name}] Overload reject mutated gate state on op {op_id}"
                    )
                    if stats is not None:
                        if hit_total and not hit_slow and not hit_bytes:
                            stats["overload_total_only_reject"] += 1
                        if hit_slow:
                            stats["overload_slow_reject"] += 1
                        if hit_bytes:
                            stats["overload_bytes_reject"] += 1
                    next_states.append(post_ov)
                elif cfg.enable_cq and s.cq_closed:
                    phases[op_id] = "Rejected"
                    results[op_id] = "Closing"
                    next_states.append(State(
                        s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                        s.fast_skip, s.slow_skip,
                        s.fast_q, s.slow_q, tuple(phases), tuple(accepted_q), tuple(results),
                        tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                        s.cq_destroyed, s.consumer_leases
                    ))
                else:
                    if (
                        stats is not None
                        and cls == "Fast"
                        and cfg.max_waiters_slow > 0
                        and len(s.slow_q) >= cfg.max_waiters_slow
                    ):
                        stats["overload_slow_full_fast_admitted"] += 1
                    phases[op_id] = "Queued"
                    accepted_q[op_id] = True
                    fq = s.fast_q + (op_id,) if cls == "Fast" else s.fast_q
                    sq = s.slow_q + (op_id,) if cls == "Slow" else s.slow_q
                    post = State(
                        s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                        s.fast_skip, s.slow_skip,
                        fq, sq, tuple(phases), tuple(accepted_q), tuple(results),
                        tuple(lease_states), tuple(lease_bytes), s.cb_counts, s.cq_closed, s.expired_q,
                        s.cq_destroyed, s.consumer_leases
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
            ex2 = list(s.expired_q) if s.expired_q else None
            if ex2 is not None:
                if stats is not None and ex2[op_id]:
                    stats["cancel_beat_expired_tick"] += 1
                ex2[op_id] = False
            phases2[op_id] = "Completing"
            results2[op_id] = "Cancelled"
            fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                cfg, s.engine_closing, fq1, sq1, s.used_bytes, s.used_slow_bytes, fs1, ss1,
                phases2, results2, ls2, lb2, stats, expired_q=ex2
            )
            post_cancel = State(
                s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                fq2, sq2, tuple(phases2), s.accepted_q, tuple(results2),
                tuple(ls2), tuple(lb2), s.cb_counts, s.cq_closed,
                tuple(ex2) if ex2 is not None else (),
                s.cq_destroyed, s.consumer_leases
            )
            check_post_drain_penetrates_expired_prefix(cfg, post_cancel)
            next_states.append(post_cancel)

            # 2b. DeadlineTick & DeadlineExpire (v0.3: separate tick vs cleanup, never grants zombie lease)
            if cfg.enable_deadline and s.expired_q:
                if not s.expired_q[op_id]:
                    ex_tick = list(s.expired_q)
                    ex_tick[op_id] = True
                    next_states.append(State(
                        s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes,
                        s.fast_skip, s.slow_skip, s.fast_q, s.slow_q, s.phases, s.accepted_q,
                        s.results, s.lease_states, s.lease_bytes, s.cb_counts, s.cq_closed,
                        tuple(ex_tick),
                        s.cq_destroyed, s.consumer_leases
                    ))
                else:
                    phases_e = list(s.phases)
                    results_e = list(s.results)
                    ls_e = list(s.lease_states)
                    lb_e = list(s.lease_bytes)
                    ex_e = list(s.expired_q)
                    ex_e[op_id] = False
                    phases_e[op_id] = "Completing"
                    results_e[op_id] = "Expired"
                    assert ls_e[op_id] == "None" and lb_e[op_id] == 0, (
                        f"[ERR_GATE_EXPIRE_ZOMBIE] [{cfg.name}] Expired op {op_id} held lease"
                    )
                    fq_e, sq_e, u_e, us_e, fs_e, ss_e = drain_fifo(
                        cfg, s.engine_closing, fq1, sq1, s.used_bytes, s.used_slow_bytes, fs1, ss1,
                        phases_e, results_e, ls_e, lb_e, stats, expired_q=ex_e
                    )
                    if stats is not None:
                        stats["deadline_expires"] += 1
                    post_exp = State(
                        s.engine_closing, s.cancel_from, u_e, us_e, fs_e, ss_e,
                        fq_e, sq_e, tuple(phases_e), s.accepted_q, tuple(results_e),
                        tuple(ls_e), tuple(lb_e), s.cb_counts, s.cq_closed, tuple(ex_e),
                        s.cq_destroyed, s.consumer_leases
                    )
                    check_post_drain_penetrates_expired_prefix(cfg, post_exp)
                    next_states.append(post_exp)

        # 3. CompleteDispatch (or enqueue to CQ when enable_cq)
        if s.phases[op_id] == "Completing":
            if cfg.enable_cq:
                assert not s.cq_destroyed, (
                    f"[ERR_CQ_EARLY_DESTROY] [{cfg.name}] CQ delivery attempted after cq_destroyed on op {op_id}: {s}"
                )
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            if cfg.enable_cq:
                ph2[op_id] = "CqPending"
            else:
                ph2[op_id] = "Done"
                cb2[op_id] += 1
            next_states.append(State(
                s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
                s.fast_q, s.slow_q, tuple(ph2), s.accepted_q, s.results,
                s.lease_states, s.lease_bytes, tuple(cb2), s.cq_closed, s.expired_q,
                s.cq_destroyed, s.consumer_leases
            ))

        # 3b. CqDrain (v0.3, MAJOR-11: delivers event & transfers lease token to consumer_leases)
        if cfg.enable_cq and s.phases[op_id] == "CqPending":
            assert not s.cq_destroyed, (
                f"[ERR_CQ_EARLY_DESTROY] [{cfg.name}] CqDrain attempted after cq_destroyed on op {op_id}: {s}"
            )
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            cl2 = list(s.consumer_leases)
            ph2[op_id] = "Done"
            cb2[op_id] += 1
            if s.lease_states[op_id] == "Held":
                cl2[op_id] = True
                if stats is not None and s.cq_closed:
                    stats["cq_closed_delivered_lease"] += 1
            next_states.append(State(
                s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
                s.fast_q, s.slow_q, tuple(ph2), s.accepted_q, s.results,
                s.lease_states, s.lease_bytes, tuple(cb2), s.cq_closed, s.expired_q,
                s.cq_destroyed, tuple(cl2)
            ))

        # 4. ReleaseLease
        if can_release_op(s, op_id, cfg.enable_cq):
            b = s.lease_bytes[op_id]
            us_rel = s.used_slow_bytes - (b if cls == "Slow" else 0)
            ph2 = list(s.phases)
            rs2 = list(s.results)
            ls2 = list(s.lease_states)
            lb2 = list(s.lease_bytes)
            ex2 = list(s.expired_q) if s.expired_q else None
            ls2[op_id] = "Released"
            lb2[op_id] = 0
            cl2 = s.consumer_leases
            if cfg.enable_cq:
                cl_list = list(s.consumer_leases)
                cl_list[op_id] = False
                cl2 = tuple(cl_list)
                if stats is not None and s.cq_destroyed and s.accepted_q[op_id]:
                    stats["release_after_cq_destroy"] += 1
            fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                cfg, s.engine_closing, s.fast_q, s.slow_q, s.used_bytes - b, us_rel,
                s.fast_skip, s.slow_skip, ph2, rs2, ls2, lb2, stats, expired_q=ex2
            )
            post_rel = State(
                s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                tuple(ls2), tuple(lb2), s.cb_counts, s.cq_closed,
                tuple(ex2) if ex2 is not None else (),
                s.cq_destroyed, cl2
            )
            check_post_drain_penetrates_expired_prefix(cfg, post_rel)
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
        if cfg.enable_shrink and can_release_op(s, op_id, cfg.enable_cq):
            lb = s.lease_bytes[op_id]
            for target in range(0, lb):
                delta = lb - target
                u1 = s.used_bytes - delta
                us1 = s.used_slow_bytes - (delta if cls == "Slow" else 0)
                ph2 = list(s.phases)
                rs2 = list(s.results)
                ls2 = list(s.lease_states)
                lb2 = list(s.lease_bytes)
                ex2 = list(s.expired_q) if s.expired_q else None
                # Debit step: slot stays Held, active_leases unchanged by debit itself.
                lb2[op_id] = target
                if mutate_skip_shrink_drain:
                    fq2, sq2, u2, us2, fs2, ss2 = (
                        s.fast_q, s.slow_q, u1, us1, s.fast_skip, s.slow_skip
                    )
                else:
                    fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                        cfg, s.engine_closing, s.fast_q, s.slow_q, u1, us1,
                        s.fast_skip, s.slow_skip, ph2, rs2, ls2, lb2, stats, expired_q=ex2
                    )
                post_shrink = State(
                    s.engine_closing, s.cancel_from, u2, us2, fs2, ss2,
                    fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                    tuple(ls2), tuple(lb2), s.cb_counts, s.cq_closed,
                    tuple(ex2) if ex2 is not None else (),
                    s.cq_destroyed, s.consumer_leases
                )
                if not mutate_skip_shrink_drain:
                    check_post_drain_penetrates_expired_prefix(cfg, post_shrink)
                    if (
                        stats is not None
                        and cfg.name == "3op_shrink_with_deadline"
                        and not s.engine_closing
                        and op_id == 0
                        and target == 2
                        and s.fast_q == (1, 2)
                        and s.expired_q
                        and s.expired_q[1]
                        and not s.expired_q[2]
                        and post_shrink.results[1] == "Expired"
                        and post_shrink.lease_states[2] == "Held"
                    ):
                        stats["shrink_expired_prefix_successor_granted"] += 1
                if stats is not None and cfg.enable_cq and s.cq_closed and s.accepted_q[op_id]:
                    stats["cq_closed_shrink_witness"] += 1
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
            ex2 = list(s.expired_q) if s.expired_q else None
            fq1 = []
            removed_any = False
            for x in s.fast_q:
                if cfg.ops[x][3] >= k:
                    ph2[x] = "Completing"
                    rs2[x] = "Cancelled"
                    removed_any = True
                    if ex2 is not None:
                        ex2[x] = False
                else:
                    fq1.append(x)
            sq1 = []
            for x in s.slow_q:
                if cfg.ops[x][3] >= k:
                    ph2[x] = "Completing"
                    rs2[x] = "Cancelled"
                    removed_any = True
                    if ex2 is not None:
                        ex2[x] = False
                else:
                    sq1.append(x)
            if removed_any:
                fs1 = 0 if not sq1 else s.fast_skip
                ss1 = 0 if not fq1 else s.slow_skip
                fq2, sq2, u2, us2, fs2, ss2 = drain_fifo(
                    cfg, s.engine_closing, tuple(fq1), tuple(sq1), s.used_bytes, s.used_slow_bytes,
                    fs1, ss1, ph2, rs2, ls2, lb2, stats, expired_q=ex2
                )
            else:
                fq2, sq2, u2, us2, fs2, ss2 = (
                    tuple(fq1), tuple(sq1), s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip
                )
            post_gcancel = State(
                s.engine_closing, k, u2, us2, fs2, ss2,
                fq2, sq2, tuple(ph2), s.accepted_q, tuple(rs2),
                tuple(ls2), tuple(lb2), s.cb_counts, s.cq_closed,
                tuple(ex2) if ex2 is not None else (),
                s.cq_destroyed, s.consumer_leases
            )
            if removed_any:
                check_post_drain_penetrates_expired_prefix(cfg, post_gcancel)
            next_states.append(post_gcancel)

    # 6. EngineClose broadcast
    if not s.engine_closing:
        ph2 = list(s.phases)
        rs2 = list(s.results)
        ex2 = list(s.expired_q) if s.expired_q else None
        for x in s.fast_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
            if ex2 is not None:
                ex2[x] = False
        for x in s.slow_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
            if ex2 is not None:
                ex2[x] = False
        next_states.append(State(
            True, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
            (), (), tuple(ph2), s.accepted_q, tuple(rs2),
            s.lease_states, s.lease_bytes, s.cb_counts, s.cq_closed,
            tuple(ex2) if ex2 is not None else (),
            s.cq_destroyed, s.consumer_leases
        ))

    # 7. CqClose (v0.3)
    if cfg.enable_cq and not s.cq_closed and not s.cq_destroyed:
        next_states.append(State(
            s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
            s.fast_q, s.slow_q, s.phases, s.accepted_q, s.results,
            s.lease_states, s.lease_bytes, s.cb_counts, True, s.expired_q,
            s.cq_destroyed, s.consumer_leases
        ))

    # 8. CqDestroy (v0.3, MAJOR-11: models BUSY vs OK on open or closed empty CQ; consumer keeps delivered leases)
    if cfg.enable_cq and not s.cq_destroyed:
        can_destroy = True if mutate_early_cq_destroy else cq_can_destroy(s)
        if can_destroy:
            if stats is not None:
                stats["cq_destroy_ok"] += 1
                if not s.cq_closed:
                    stats["cq_destroy_open_ok"] += 1
                if any(s.consumer_leases[i] and s.accepted_q[i] for i in range(n_ops)):
                    stats["cq_destroy_while_consumer_holds_lease"] += 1
            next_states.append(State(
                s.engine_closing, s.cancel_from, s.used_bytes, s.used_slow_bytes, s.fast_skip, s.slow_skip,
                s.fast_q, s.slow_q, s.phases, s.accepted_q, s.results,
                s.lease_states, s.lease_bytes, s.cb_counts, s.cq_closed, s.expired_q,
                True, s.consumer_leases
            ))
        else:
            if stats is not None:
                stats["cq_destroy_busy_checks"] += 1

    return next_states


def run_scenario(
    cfg: Config,
    mutate_skip_shrink_drain: bool = False,
    mutate_overload_mutates_state: bool = False,
    mutate_early_cq_destroy: bool = False,
    quiet: bool = False,
):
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
        cq_closed=False,
        expired_q=((False,) * n) if cfg.enable_deadline else (),
        cq_destroyed=False,
        consumer_leases=((False,) * n) if cfg.enable_cq else (),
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
        "overload_total_only_reject": 0,
        "overload_slow_reject": 0,
        "overload_bytes_reject": 0,
        "overload_slow_full_fast_admitted": 0,
        "deadline_expires": 0,
        "cancel_beat_expired_tick": 0,
        "cq_destroy_busy_checks": 0,
        "cq_destroy_ok": 0,
        "cq_destroy_open_ok": 0,
        "cq_destroy_while_consumer_holds_lease": 0,
        "release_after_cq_destroy": 0,
        "cq_closed_pending_lease": 0,
        "cq_closed_delivered_lease": 0,
        "cq_closed_shrink_witness": 0,
        "shrink_expired_prefix_successor_granted": 0,
    }

    while q:
        cur = q.popleft()
        check_invariants(cfg, cur, stats)
        nxt = transitions(
            cfg, cur, stats,
            mutate_skip_shrink_drain=mutate_skip_shrink_drain,
            mutate_overload_mutates_state=mutate_overload_mutates_state,
            mutate_early_cq_destroy=mutate_early_cq_destroy,
        )
        if not nxt:
            terminal_count += 1
            assert cur.engine_closing, f"[{cfg.name}] Non-closing deadlock terminal state: {cur}"
            if cfg.enable_cq:
                assert cur.cq_destroyed, f"[ERR_CQ_LEASE_DROP] [{cfg.name}] CQ not destroyed at terminal: {cur}"
                assert all(p != "CqPending" for p in cur.phases), (
                    f"[ERR_CQ_LEASE_DROP] [{cfg.name}] CqPending event dropped at terminal: {cur}"
                )
                assert not any(cur.consumer_leases), (
                    f"[ERR_CQ_LEASE_DROP] [{cfg.name}] Consumer still holds lease at terminal: {cur}"
                )
            assert cur.used_bytes == 0 and all(b == 0 for b in cur.lease_bytes), (
                f"[{cfg.name}] Leaked lease at terminal: {cur}"
            )
            assert not cur.fast_q and not cur.slow_q, f"[{cfg.name}] Non-empty queues at terminal: {cur}"
            for op_id, _, _, _ in cfg.ops:
                if not (cfg.enable_cq and cur.cq_destroyed and cur.phases[op_id] == "Init"):
                    assert cur.phases[op_id] in ("Done", "Rejected"), f"[{cfg.name}] Unfinished op at terminal: {cur}"
                assert cur.lease_states[op_id] in ("None", "Released"), f"[{cfg.name}] Held lease at terminal: {cur}"
                assert cur.cb_counts[op_id] <= 1, f"[{cfg.name}] Terminal callback > 1: {cur}"
                if cur.accepted_q[op_id]:
                    assert cur.cb_counts[op_id] == 1, f"[{cfg.name}] Pending op callback != 1: {cur}"
                else:
                    assert cur.cb_counts[op_id] == 0, f"[{cfg.name}] Non-pending op callback != 0: {cur}"
        for st in nxt:
            if cur.cq_closed:
                assert st.cq_closed, f"[{cfg.name}] cq_closed regressed from True to False: {cur} -> {st}"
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

    if cfg.name == "gate_overload_fast_slow_reserve":
        assert stats["overload_total_only_reject"] > 0, f"[{cfg.name}] Total-only overload reject witness never reached!"
        assert stats["overload_slow_reject"] > 0, f"[{cfg.name}] Slow overload reject witness never reached!"
        assert stats["overload_bytes_reject"] > 0, f"[{cfg.name}] Queued-bytes overload reject witness never reached!"
        assert stats["overload_slow_full_fast_admitted"] > 0, (
            f"[{cfg.name}] Fast-admitted-while-Slow-full witness never reached!"
        )

    if cfg.name == "gate_deadline_expire_no_zombie":
        assert stats["deadline_expires"] > 0, f"[{cfg.name}] Deadline expire witness never reached!"
        assert stats["cancel_beat_expired_tick"] > 0, f"[{cfg.name}] Cancel-beats-expired-tick witness never reached!"
        assert stats["cq_destroy_busy_checks"] > 0, f"[{cfg.name}] CQ destroy BUSY witness never reached!"
        assert stats["cq_destroy_ok"] > 0, f"[{cfg.name}] CQ destroy OK witness never reached!"
        assert stats["cq_destroy_open_ok"] > 0, f"[{cfg.name}] CQ destroy while open witness never reached!"
        assert stats["cq_destroy_while_consumer_holds_lease"] > 0, (
            f"[{cfg.name}] CQ destroy while consumer holds delivered lease witness never reached!"
        )
        assert stats["release_after_cq_destroy"] > 0, (
            f"[{cfg.name}] Consumer release after CQ destroy witness never reached!"
        )
        assert stats["cq_closed_pending_lease"] > 0, f"[{cfg.name}] CQ closed pending-lease witness never reached!"
        assert stats["cq_closed_delivered_lease"] > 0, f"[{cfg.name}] CQ closed delivered-lease witness never reached!"

    if cfg.name == "2op_cq_close_and_shrink":
        assert stats["cq_closed_shrink_witness"] > 0, (
            f"[{cfg.name}] ShrinkLease after CQ close witness never reached!"
        )
        assert stats["cq_destroy_ok"] > 0, f"[{cfg.name}] CQ destroy OK witness never reached!"

    if cfg.name == "3op_shrink_with_deadline":
        assert stats["shrink_expired_prefix_successor_granted"] > 0, (
            f"[{cfg.name}] ShrinkLease expired-prefix same-queue successor grant witness never reached!"
        )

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
    enable_deadline: bool = False
    model_release_before_cb: bool = False
    sync_op_ids: Tuple[int, ...] = ()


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
    # 8. (v0.3) Deadline expire at aging limit: must NOT increment intra_skip, resets to 0 on empty
    LaneConfig(
        name="lane_prio_expire_at_aging_limit",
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
        enable_group_cancel=False,
        enable_deadline=True,
    ),
    # 9. (v0.3) Slow-class mirror of deadline expire at aging limit
    LaneConfig(
        name="lane_prio_expire_slow_at_aging_limit",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=1,
        ops=(
            (0, "Slow", 10, 0),
            (1, "Slow", 100, 1),
            (2, "Slow", 1, 2),
            (3, "Slow", 90, 3),
        ),
        enable_group_cancel=False,
        enable_deadline=True,
    ),
    # 10. (v0.3 R6/R7 MAJOR-13) Release/handoff + Pass 1b sync wake BEFORE predecessor done_cb
    LaneConfig(
        name="lane_release_before_cb_delivery",
        capacity_k=1,
        fast_reserve_k=0,
        max_fast_skips=2,
        max_slow_skips=2,
        max_intra_skips=2,
        ops=(
            (0, "Fast", 10, 0),
            (1, "Fast", 20, 1),
            (2, "Fast", 30, 2),
        ),
        enable_group_cancel=True,
        enable_deadline=False,
        model_release_before_cb=True,
        sync_op_ids=(2,),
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
    sync_woken: Tuple[bool, ...] = ()
    sync_grant_pred: Tuple[int, ...] = ()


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
    mutate_expire_inc_skip: bool = False,
    mutate_wake_after_cb: bool = False,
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
                    tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts, s.sync_woken, s.sync_grant_pred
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
                    sw2 = list(s.sync_woken)
                    if op_id in cfg.sync_op_ids:
                        sw2[op_id] = True
                    next_states.append(LaneState(
                        s.engine_closing, s.cancel_from,
                        s.active_permits + 1,
                        s.active_slow_permits + (1 if cls == "Slow" else 0),
                        nf_skip, ns_skip, s.fast_q, s.slow_q,
                        s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                        s.fast_aged_once, s.fast_reset_after_limit,
                        tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts, tuple(sw2), s.sync_grant_pred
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
                        tuple(ph2), tuple(aq2), tuple(rs2), tuple(pm2), s.cb_counts, s.sync_woken, s.sync_grant_pred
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
                fi2, si2, fr2, sr2, fa2, frst1, tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts, s.sync_woken, s.sync_grant_pred
            ))

            # 2b. DeadlineExpire (v0.3: must NOT increment intra_skip; resets to 0 on empty)
            if cfg.enable_deadline:
                ph_e = list(s.phases)
                rs_e = list(s.results)
                pm_e = list(s.permit_held)
                ph_e[op_id] = "Completing"
                rs_e[op_id] = "Expired"
                frst_e = s.fast_reset_after_limit
                if cls == "Fast":
                    was_head_lim = (
                        s.fast_q and s.fast_q[0] == op_id and s.fast_intra_skip >= cfg.max_intra_skips
                    )
                    fq_e, fi_e, fr_e = prio_q_remove(
                        s.fast_q, op_id, s.fast_intra_skip, s.fast_non_head_run,
                        mutate_remove_inc_skip=mutate_expire_inc_skip,
                    )
                    sq_e, si_e, sr_e = s.slow_q, s.slow_intra_skip, s.slow_non_head_run
                    if fq_e:
                        assert fi_e == s.fast_intra_skip, (
                            f"[ERR_LANE_EXPIRE_SKIP] [{cfg.name}] Non-empty expire changed fast_intra_skip ({s.fast_intra_skip} -> {fi_e})"
                        )
                        if stats is not None and was_head_lim:
                            stats["expire_head_at_limit_preserved"] += 1
                    else:
                        assert fi_e == 0, (
                            f"[ERR_LANE_EXPIRE_SKIP] [{cfg.name}] Empty expire did not reset fast_intra_skip ({fi_e})"
                        )
                        if was_head_lim:
                            frst_e = True
                            if stats is not None:
                                stats["expire_last_reset_empty"] += 1
                else:
                    was_slow_head_lim = (
                        bool(s.slow_q) and s.slow_q[0] == op_id and s.slow_intra_skip == cfg.max_intra_skips
                    )
                    fq_e, fi_e, fr_e = s.fast_q, s.fast_intra_skip, s.fast_non_head_run
                    sq_e, si_e, sr_e = prio_q_remove(
                        s.slow_q, op_id, s.slow_intra_skip, s.slow_non_head_run,
                        mutate_remove_inc_skip=mutate_expire_inc_skip,
                    )
                    if sq_e:
                        assert si_e == s.slow_intra_skip, (
                            f"[ERR_LANE_EXPIRE_SKIP] [{cfg.name}] Non-empty expire changed slow_intra_skip ({s.slow_intra_skip} -> {si_e})"
                        )
                        if stats is not None and was_slow_head_lim:
                            stats["slow_expire_head_at_limit_preserved"] += 1
                    else:
                        assert si_e == 0, (
                            f"[ERR_LANE_EXPIRE_SKIP] [{cfg.name}] Empty expire did not reset slow_intra_skip ({si_e})"
                        )
                        if stats is not None and was_slow_head_lim:
                            stats["slow_expire_last_reset_empty"] += 1
                fs_e = 0 if not sq_e else s.fast_skip
                ss_e = 0 if not fq_e else s.slow_skip
                fq_e2, sq_e2, act_e2, acts_e2, fs_e2, ss_e2, fi_e2, si_e2, fr_e2, sr_e2, fa_e2 = lane_drain_fifo(
                    cfg, s.engine_closing, fq_e, sq_e, s.active_permits, s.active_slow_permits,
                    fs_e, ss_e, fi_e, si_e, fr_e, sr_e, s.fast_aged_once, frst_e, ph_e, rs_e, pm_e, stats,
                    mutate_skip_aging=mutate_skip_aging,
                    mutate_aging_pick_no_reset=mutate_aging_pick_no_reset,
                )
                next_states.append(LaneState(
                    s.engine_closing, s.cancel_from, act_e2, acts_e2, fs_e2, ss_e2, fq_e2, sq_e2,
                    fi_e2, si_e2, fr_e2, sr_e2, fa_e2, frst_e, tuple(ph_e), s.accepted_q, tuple(rs_e), tuple(pm_e), s.cb_counts, s.sync_woken, s.sync_grant_pred
                ))

        # 2c. Pass 1b: WakeSyncWaiter (must happen BEFORE Pass 2 done_cb of the same-batch async predecessor)
        if op_id in cfg.sync_op_ids and s.phases[op_id] == "Completing" and not s.sync_woken[op_id]:
            sw2 = list(s.sync_woken)
            sw2[op_id] = True
            sgp2 = list(s.sync_grant_pred)
            pred = sgp2[op_id]
            sgp2[op_id] = -1
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            if s.results[op_id] != "OK":
                ph2[op_id] = "Done"
                cb2[op_id] += 1
            if (
                stats is not None
                and s.results[op_id] == "OK"
                and pred >= 0
                and s.accepted_q[pred]
                and s.phases[pred] == "Completing"
                and not s.permit_held[pred]
                and s.cb_counts[pred] == 0
            ):
                stats["sync_wake_before_pred_cb"] += 1
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, s.active_permits, s.active_slow_permits,
                s.fast_skip, s.slow_skip, s.fast_q, s.slow_q,
                s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                s.fast_aged_once, s.fast_reset_after_limit,
                tuple(ph2), s.accepted_q, s.results, s.permit_held, tuple(cb2), tuple(sw2), tuple(sgp2)
            ))

        # 3. CompleteDispatch (in release-before-cb mode, done_cb runs AFTER permit release AND Pass 1b sync wake
        #    for any sync successor granted a permit or cancelled in the same dispatch_op_batch())
        is_sync_op = op_id in cfg.sync_op_ids
        has_same_batch_unwoken_sync = (not is_sync_op) and bool(cfg.sync_op_ids) and any(
            s.phases[j] == "Completing"
            and not s.sync_woken[j]
            and (
                (s.results[j] == "OK" and s.sync_grant_pred[j] == op_id)
                or (
                    s.sync_grant_pred[j] <= -100
                    and (((-s.sync_grant_pred[j] - 100) & (1 << op_id)) != 0)
                )
            )
            for j in cfg.sync_op_ids
        )
        can_complete_dispatch = (
            s.phases[op_id] == "Completing"
            and (not cfg.model_release_before_cb or not s.permit_held[op_id])
            and (not is_sync_op or s.sync_woken[op_id])
            and (not has_same_batch_unwoken_sync or mutate_wake_after_cb)
        )
        if can_complete_dispatch:
            if has_same_batch_unwoken_sync:
                assert False, (
                    f"[ERR_SYNC_WAKE_AFTER_CB] [{cfg.name}] Async predecessor op {op_id} done_cb fired "
                    f"before Pass 1b woke same-batch sync successor (permit-granted or batch-cancelled) in {s}"
                )
            ph2 = list(s.phases)
            cb2 = list(s.cb_counts)
            ph2[op_id] = "Done"
            cb2[op_id] += 1
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, s.active_permits, s.active_slow_permits,
                s.fast_skip, s.slow_skip, s.fast_q, s.slow_q,
                s.fast_intra_skip, s.slow_intra_skip, s.fast_non_head_run, s.slow_non_head_run,
                s.fast_aged_once, s.fast_reset_after_limit,
                tuple(ph2), s.accepted_q, s.results, s.permit_held, tuple(cb2), s.sync_woken, s.sync_grant_pred
            ))

        # 4. ReleasePermit (in release-before-cb mode, queued op releases permit in Pass 1c
        #    and grants successor BEFORE Pass 2 invokes predecessor done_cb; sync op must be woken first)
        can_release = (
            s.permit_held[op_id]
            and (not is_sync_op or s.sync_woken[op_id])
            and (
                (s.phases[op_id] == "Completing" if cfg.model_release_before_cb else False)
                or s.phases[op_id] == "Done"
            )
        )
        if can_release:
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
            if (
                cfg.model_release_before_cb
                and stats is not None
                and s.accepted_q[op_id]
                and s.cb_counts[op_id] == 0
                and any(pm2[j] for j in range(n_ops) if j != op_id)
            ):
                stats["release_before_cb_successor_granted"] += 1
            if cfg.sync_op_ids:
                sgp2 = list(s.sync_grant_pred)
                if (not is_sync_op) and s.accepted_q[op_id] and s.phases[op_id] == "Completing" and s.cb_counts[op_id] == 0:
                    for j in cfg.sync_op_ids:
                        if pm2[j] and not s.permit_held[j]:
                            sgp2[j] = op_id
                sgp_next = tuple(sgp2)
            else:
                sgp_next = s.sync_grant_pred
            next_states.append(LaneState(
                s.engine_closing, s.cancel_from, act2, acts2, fs2, ss2, fq2, sq2,
                fi2, si2, fr2, sr2, fa2, s.fast_reset_after_limit,
                tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts, s.sync_woken, sgp_next
            ))

    # 5. GroupCancel
    if cfg.enable_group_cancel:
        for k in range(n_ops):
            if k < s.cancel_from:
                ph2 = list(s.phases)
                rs2 = list(s.results)
                pm2 = list(s.permit_held)
                cancelled_ops = []
                fq1, fi1, fr1 = s.fast_q, s.fast_intra_skip, s.fast_non_head_run
                for x in s.fast_q:
                    if cfg.ops[x][3] >= k:
                        ph2[x] = "Completing"
                        rs2[x] = "Cancelled"
                        cancelled_ops.append(x)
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
                        cancelled_ops.append(x)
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
                if cfg.sync_op_ids and cancelled_ops:
                    async_mask = 0
                    for x in cancelled_ops:
                        if x not in cfg.sync_op_ids:
                            async_mask |= (1 << x)
                    if async_mask != 0:
                        sgp2 = list(s.sync_grant_pred)
                        for x in cancelled_ops:
                            if x in cfg.sync_op_ids:
                                sgp2[x] = -(100 + async_mask)
                        sgp_next = tuple(sgp2)
                    else:
                        sgp_next = s.sync_grant_pred
                else:
                    sgp_next = s.sync_grant_pred
                next_states.append(LaneState(
                    s.engine_closing, k, act2, acts2, fs2, ss2, fq2, sq2,
                    fi2, si2, fr2, sr2, fa2, s.fast_reset_after_limit,
                    tuple(ph2), s.accepted_q, tuple(rs2), tuple(pm2), s.cb_counts, s.sync_woken, sgp_next
                ))

    # 6. EngineClose
    if not s.engine_closing:
        ph2 = list(s.phases)
        rs2 = list(s.results)
        cancelled_ops = []
        for x in s.fast_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
            cancelled_ops.append(x)
        for x in s.slow_q:
            ph2[x] = "Completing"
            rs2[x] = "Closing"
            cancelled_ops.append(x)
        if cfg.sync_op_ids and cancelled_ops:
            async_mask = 0
            for x in cancelled_ops:
                if x not in cfg.sync_op_ids:
                    async_mask |= (1 << x)
            if async_mask != 0:
                sgp2 = list(s.sync_grant_pred)
                for x in cancelled_ops:
                    if x in cfg.sync_op_ids:
                        sgp2[x] = -(100 + async_mask)
                sgp_next = tuple(sgp2)
            else:
                sgp_next = s.sync_grant_pred
        else:
            sgp_next = s.sync_grant_pred
        next_states.append(LaneState(
            True, s.cancel_from, s.active_permits, s.active_slow_permits,
            s.fast_skip, s.slow_skip, (), (),
            0, 0, 0, 0, s.fast_aged_once, s.fast_reset_after_limit,
            tuple(ph2), s.accepted_q, tuple(rs2), s.permit_held, s.cb_counts, s.sync_woken, sgp_next
        ))

    return next_states


def run_lane_scenario(
    cfg: LaneConfig,
    mutate_skip_last_release_drain: bool = False,
    mutate_skip_aging: bool = False,
    mutate_remove_inc_skip: bool = False,
    mutate_aging_pick_no_reset: bool = False,
    mutate_expire_inc_skip: bool = False,
    mutate_wake_after_cb: bool = False,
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
        sync_woken=(False,) * n if cfg.sync_op_ids else (),
        sync_grant_pred=(-1,) * n if cfg.sync_op_ids else (),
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
        "expire_head_at_limit_preserved": 0,
        "expire_last_reset_empty": 0,
        "slow_expire_head_at_limit_preserved": 0,
        "slow_expire_last_reset_empty": 0,
        "release_before_cb_successor_granted": 0,
        "sync_wake_before_pred_cb": 0,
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
            mutate_expire_inc_skip=mutate_expire_inc_skip,
            mutate_wake_after_cb=mutate_wake_after_cb,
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
    elif cfg.name == "lane_prio_expire_at_aging_limit":
        assert stats["expire_head_at_limit_preserved"] > 0, (
            f"[{cfg.name}] Expire head at aging limit (non-empty preserve) witness never reached!"
        )
        assert stats["expire_last_reset_empty"] > 0, (
            f"[{cfg.name}] Expire last at aging limit (empty reset) witness never reached!"
        )
    elif cfg.name == "lane_prio_expire_slow_at_aging_limit":
        assert stats["slow_expire_head_at_limit_preserved"] > 0, (
            f"[{cfg.name}] Slow expire head at aging limit (non-empty preserve) witness never reached!"
        )
        assert stats["slow_expire_last_reset_empty"] > 0, (
            f"[{cfg.name}] Slow expire last at aging limit (empty reset) witness never reached!"
        )
    elif cfg.name == "lane_release_before_cb_delivery":
        assert stats["release_before_cb_successor_granted"] > 0, (
            f"[{cfg.name}] Release-before-callback successor-grant witness never reached!"
        )
        assert stats["sync_wake_before_pred_cb"] > 0, (
            f"[{cfg.name}] Pass 1b sync-wake-before-predecessor-cb witness never reached!"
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
    """Verify all mandatory mutations are caught by their exact expected invariant tags."""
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
        (
            "gate_overload_mutates_state",
            "[ERR_GATE_OVERLOAD_MUTATE]",
            lambda: run_scenario(
                next(c for c in SCENARIOS if c.name == "gate_overload_fast_slow_reserve"),
                mutate_overload_mutates_state=True,
                quiet=True,
            ),
        ),
        (
            "lane_expire_increments_skip",
            "[ERR_LANE_EXPIRE_SKIP]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_prio_expire_at_aging_limit"),
                mutate_expire_inc_skip=True,
                quiet=True,
            ),
        ),
        (
            "gate_early_cq_destroy",
            "[ERR_CQ_EARLY_DESTROY]",
            lambda: run_scenario(
                next(c for c in SCENARIOS if c.name == "gate_deadline_expire_no_zombie"),
                mutate_early_cq_destroy=True,
                quiet=True,
            ),
        ),
        (
            "lane_sync_wake_after_cb",
            "[ERR_SYNC_WAKE_AFTER_CB]",
            lambda: run_lane_scenario(
                next(c for c in LANE_SCENARIOS if c.name == "lane_release_before_cb_delivery"),
                mutate_wake_after_cb=True,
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


def _run_job(job):
    kind, cfg = job
    if kind == "gate":
        return run_scenario(cfg)
    return run_lane_scenario(cfg)


def main():
    if not __debug__:
        print("ERROR: check_op_lifecycle.py must not run under -O / PYTHONOPTIMIZE", file=sys.stderr)
        sys.exit(2)

    parser = argparse.ArgumentParser(description="Sluice v0.3 formal model checker")
    parser.add_argument("--self-test", action="store_true", help="Run mutation self-tests")
    args = parser.parse_args()

    if args.self_test:
        sys.exit(run_self_test())

    t0 = time.monotonic()
    total_states = 0
    total_terminals = 0
    jobs = [("gate", cfg) for cfg in SCENARIOS] + [("lane", lcfg) for lcfg in LANE_SCENARIOS]
    max_workers = min(8, os.cpu_count() or 4, len(jobs))
    with ProcessPoolExecutor(max_workers=max_workers) as pool:
        for s_cnt, t_cnt in pool.map(_run_job, jobs):
            total_states += s_cnt
            total_terminals += t_cnt

    elapsed = time.monotonic() - t0
    assert total_states <= 4_000_000, (
        f"Formal model state budget exceeded: {total_states} > 4,000,000"
    )
    env_max_sec = os.environ.get("SLUICE_FORMAL_MAX_SECONDS")
    if env_max_sec is not None and env_max_sec.strip() != "":
        max_seconds = float(env_max_sec)
    else:
        cpus = max(1, os.cpu_count() or 1)
        max_seconds = max(20.0, 240.0 / cpus)
    assert elapsed < max_seconds, (
        f"Formal model time budget exceeded: {elapsed:.2f}s >= {max_seconds:.2f}s"
    )
    print(
        f"check_op_lifecycle.py TOTAL PASSED: {len(SCENARIOS)} Gate + {len(LANE_SCENARIOS)} Lane scenarios, "
        f"{total_states} reachable states, {total_terminals} terminal states, 0 violations ({elapsed:.2f}s, budget<{max_seconds:.2f}s).",
        flush=True,
    )


if __name__ == "__main__":
    main()
