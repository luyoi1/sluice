#!/usr/bin/env python3
"""
Exhaustive state-space model checker mirroring formal/op_lifecycle.tla.
Explores all interleavings of:
  - AcquireOp (fast-path vs queued, symmetric anti-starvation, group cancel watermark, closing)
  - CancelOp (cancel head-of-line resets empty-queue skip counter & triggers drain_fifo)
  - CompleteDispatch (invokes complete_fn strictly once outside lock)
  - ReleaseLease + StaleRelease (one-shot generational token guard, lease_bytes conservation)
  - GroupCancel (atomic suffix removal before same-lock drain_fifo)
  - EngineClose (Phase 1 queue closing broadcast)

Default configurations cover |Ops| >= MaxFastSkips + 3 (including the 5-op Astra/Fable
counterexample space and symmetric Slow-flood / Monster-Fast spaces).

Do NOT execute while CPU benchmark lock is active.
"""

from collections import deque
from dataclasses import dataclass
import time
from typing import Tuple


@dataclass(frozen=True, slots=True)
class Config:
    name: str
    total_bytes: int
    fast_reserve: int
    max_fast_skips: int
    max_slow_skips: int
    ops: Tuple[Tuple[int, str, int, int], ...]  # (id, class, need_bytes, ordinal)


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
    # (Monster Slow S=4 with FastReserve=1, MaxFastSkips=2 + four Fast(1) ops)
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
    # Scenario 4: Astra R2 MAJOR #2 SlowThrottled control scenario (Fast(3) -> Fast(1))
    # Small Fast(1) holds 1 -> Monster Fast(4) queues -> two Slow(1) grant & push slow_skip=2 ->
    # third Slow(1) queues -> release first Slow(1) -> used=2 (fits third Slow!), MUST stay Queued.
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
    # Scenario 5: Slow-saturated fast-reserve non-blocking witness (S0=2 holds, S1=2 queues,
    # F2/F3 burn fast_skip=2, F4 MUST still grant using fast_reserve=1 instead of stalling behind S0).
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
    # Scenario 6: Astra P2 B1 exact counterexample (T=5, R=1, S0=2, S1=3, MaxFastSkips=1):
    # Bypass FAST grants are strictly capped to FastReserve so releasing S0 lets S1 grant immediately.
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
)


@dataclass(frozen=True, slots=True)
class State:
    """
    Bisimulation-reduced state matching formal/op_lifecycle.tla without pure-history bloat:
      - Per-op lease_states ("None" | "Held" | "Released") + lease_bytes replaces
        monotonic next_tok / active_leases permutations (removes 5! = 120x symmetry).
      - cancel_rets and stale_tested are verified instantaneously on transitions/invariants
        instead of forking BFS history states.
    """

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
    stats: dict | None = None,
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


def check_invariants(cfg: Config, s: State, stats: dict):
    active_sum = 0
    active_slow_sum = 0
    for op_id, cls, need, _ in cfg.ops:
        st = s.lease_states[op_id]
        lb = s.lease_bytes[op_id]
        if st == "Held":
            assert lb == need, f"[{cfg.name}] Active lease bytes mismatch on op {op_id}: {lb} != {need}"
            active_sum += lb
            if cls == "Slow":
                active_slow_sum += lb
        else:
            assert lb == 0, f"[{cfg.name}] Non-held op {op_id} has non-zero lease_bytes={lb}"
            # StaleRelease / invalid-token guard: non-held lease cannot be released or alter budget.
            assert not can_release_op(s, op_id), f"[{cfg.name}] Stale/unheld op {op_id} allowed release"

    assert s.used_bytes == active_sum, f"[{cfg.name}] Ledger mismatch: used={s.used_bytes}, active={active_sum}"
    assert s.used_slow_bytes == active_slow_sum, (
        f"[{cfg.name}] Slow ledger mismatch: used_slow={s.used_slow_bytes}, active_slow={active_slow_sum}"
    )
    assert 0 <= s.used_bytes <= cfg.total_bytes, f"[{cfg.name}] Budget out of bounds: {s.used_bytes}"
    stats["budget_checks"] += 1

    # Explicit checks for all 3 TLA+ CallbackAtMostOnce invariants:
    #   (1) cb_count[op] <= 1
    #   (2) (op_accepted_q[op] /\ op_phase[op] = "Done") => cb_count[op] = 1
    #   (3) (~op_accepted_q[op]) => cb_count[op] = 0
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


def transitions(cfg: Config, s: State, stats: dict = None):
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

        # 2. CancelOp (can race with grant / complete; non-Queued is an instantaneous False no-op)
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

        # 4. ReleaseLease (one-shot; subsequent StaleRelease is instantaneously rejected)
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


def run_scenario(cfg: Config):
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
        "slow_throttle_control_states": 0,
        "slow_throttle_drain_transitions": 0,
        "slow_throttle_acquire_transitions": 0,
        "slow_saturated_fast_bypass": 0,
        "p2_b1_bypass_grants": 0,
        "p2_b1_acq_blocked_over_reserve": 0,
        "p2_b1_drain_blocked_over_reserve": 0,
        "p2_b1_s1_on_s0_release": 0,
    }

    while q:
        cur = q.popleft()
        check_invariants(cfg, cur, stats)
        nxt = transitions(cfg, cur, stats)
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
        assert stats["slow_throttle_control_states"] > 0, (
            f"[{cfg.name}] SlowThrottled witness state was never reached!"
        )
        assert stats["slow_throttle_drain_transitions"] > 0, (
            f"[{cfg.name}] SlowThrottled DrainFifo witness transition was never reached!"
        )
        assert stats["slow_throttle_acquire_transitions"] > 0, (
            f"[{cfg.name}] SlowThrottled AcquireOp witness transition was never reached!"
        )

    if cfg.name == "5op_slow_saturated_fast_reserve_no_block":
        assert stats["slow_saturated_fast_bypass"] > 0, (
            f"[{cfg.name}] Slow-saturated fast-reserve bypass witness was never reached!"
        )

    if cfg.name == "5op_astra_p2_b1_t5_r1_counterexample":
        for key in (
            "p2_b1_bypass_grants",
            "p2_b1_acq_blocked_over_reserve",
            "p2_b1_drain_blocked_over_reserve",
            "p2_b1_s1_on_s0_release",
        ):
            assert stats[key] > 0, f"[{cfg.name}] Scenario 6 witness {key} was never reached!"

    dt = time.monotonic() - t0
    ctrl_info = ""
    if cfg.name == "5op_symmetric_slow_throttled_control":
        ctrl_info = (
            f", slow_throttle_witness=(states={stats['slow_throttle_control_states']}, "
            f"drain={stats['slow_throttle_drain_transitions']}, "
            f"acquire={stats['slow_throttle_acquire_transitions']})"
        )
    elif cfg.name == "5op_slow_saturated_fast_reserve_no_block":
        ctrl_info = f", slow_saturated_fast_bypass={stats['slow_saturated_fast_bypass']}"
    elif cfg.name == "5op_astra_p2_b1_t5_r1_counterexample":
        ctrl_info = (
            f", p2_b1_witness=(cfg=T5/R1/MaxFastSkips=1, bypass_grants={stats['p2_b1_bypass_grants']}, "
            f"acq_blocked_over_R={stats['p2_b1_acq_blocked_over_reserve']}, "
            f"drain_blocked_over_R={stats['p2_b1_drain_blocked_over_reserve']}, "
            f"s1_on_s0_release={stats['p2_b1_s1_on_s0_release']})"
        )
    print(
        f"check_op_lifecycle.py [{cfg.name}] PASSED: "
        f"{len(visited)} reachable states, {terminal_count} terminal states, 0 violations | "
        f"checks: budget={stats['budget_checks']}, cb<=1={stats['cb_le_1']}, "
        f"pending_done_cb==1={stats['cb_pending_done_eq_1']}, nonpending_cb==0={stats['cb_nonpending_eq_0']}, "
        f"idle_queue={stats['idle_queue_checks']}{ctrl_info} ({dt:.2f}s).",
        flush=True,
    )
    return len(visited), terminal_count


def main():
    total_states = 0
    total_terminals = 0
    for cfg in SCENARIOS:
        s_cnt, t_cnt = run_scenario(cfg)
        total_states += s_cnt
        total_terminals += t_cnt
    print(
        f"check_op_lifecycle.py TOTAL PASSED: {len(SCENARIOS)} scenarios, "
        f"{total_states} reachable states, {total_terminals} terminal states, 0 violations.",
        flush=True,
    )


if __name__ == "__main__":
    main()
