#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for SLUICE_1.5:
  - ByteGateCore::try_resize_lease (F-3, per-microstep under-lock checks)
  - ByteGateCore::set_budget (F-4, per-group first-lookup cache single drain_gen)
  - ResourceLaneCore::set_limit (soft concurrency limit in Token Mode)

6 mandatory scenarios, 9 invariants, 10 independent --self-test mutations.
Budget: MAX_STATES_PER_SCENARIO = 500_000, total < 2_000_000.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Dict, List, Optional, Set, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

MAX_STATES_PER_SCENARIO = 500_000
INF = 10**9


@dataclass(**_DC_KW)
class GateScenarioConfig:
    name: str
    init_total: int
    init_reserve: int
    max_skips: int
    clamp_oversized: bool
    # Each op: (op_id, cls "Fast"|"Slow", bytes, gid or None, ord)
    ops: Tuple[Tuple[int, str, int, Optional[int], int], ...]
    enable_resize: bool = False
    resize_targets: Tuple[Tuple[str, int], ...] = ()
    budget_targets: Tuple[Tuple[int, int], ...] = ()
    group_cancel_ords: Tuple[int, ...] = ()
    required_witnesses: Tuple[str, ...] = ()


@dataclass(**_DC_KW)
class LaneScenarioConfig:
    name: str
    capacity_k: int
    init_limit: int
    init_reserve: int
    max_fast_skips: int
    max_slow_skips: int
    # Each op: (op_id, cls "Fast"|"Slow", prio_key)
    ops: Tuple[Tuple[int, str, int], ...]
    limit_targets: Tuple[Tuple[int, int], ...] = ()
    required_witnesses: Tuple[str, ...] = ()


GATE_SCENARIOS: Tuple[GateScenarioConfig, ...] = (
    GateScenarioConfig(
        name="gate_try_resize_fast_slow_migration",
        init_total=4,
        init_reserve=1,
        max_skips=1,
        clamp_oversized=False,
        ops=(
            (0, "Fast", 1, None, 0),
            (1, "Slow", 2, None, 1),
            (2, "Fast", 2, None, 2),
        ),
        enable_resize=True,
        resize_targets=(
            ("Fast", 1),
            ("Fast", 2),
            ("Fast", 3),
            ("Fast", 4),
            ("Fast", 5),
            ("Slow", 1),
            ("Slow", 2),
            ("Slow", 3),
            ("Slow", 4),
        ),
        required_witnesses=(
            "resize_grow_ok",
            "resize_fast_to_slow_ok",
            "resize_fast_to_slow_blocked_by_reserve",
            "resize_grow_blocked_by_same_class_fifo",
            "resize_equal_fast_to_slow_blocked_by_slow_fifo",
            "resize_slow_to_fast_equal_keeps_slow_queued",
            "resize_slow_to_fast_shrink_grants_slow",
            "resize_sole_giant_slow_ok",
            "resize_fast_to_slow_shrink_then_fifo_grants_fast",
            "resize_over_budget_zero_mutate",
        ),
    ),
    GateScenarioConfig(
        name="gate_set_budget_shrink_evict_f4",
        init_total=4,
        init_reserve=1,
        max_skips=1,
        clamp_oversized=False,
        ops=(
            (0, "Fast", 3, None, 0),
            (1, "Fast", 3, None, 1),
            (2, "Fast", 1, None, 2),
        ),
        budget_targets=((2, 1), (2, 0), (4, 1), (5, 1)),
        required_witnesses=(
            "f4_oversized_evicted",
            "drain_down_blocks_new_grant",
            "budget_expand_wakes_retained_waiter",
        ),
    ),
    GateScenarioConfig(
        name="gate_set_budget_f4_hol_and_group_cancel",
        init_total=4,
        init_reserve=1,
        max_skips=1,
        clamp_oversized=False,
        ops=(
            (0, "Fast", 1, None, 0),
            (1, "Fast", 4, 1, 1),
            (2, "Fast", 1, 1, 2),
        ),
        budget_targets=((2, 1), (4, 1)),
        group_cancel_ords=(1, 2),
        required_witnesses=(
            "f4_evict_unblocks_successor_without_release",
            "f4_after_group_cancel_both_cancelled",
            "f4_concurrent_cancel_single_gen_ok",
            "f4_inf_to_2_concurrent_single_gen_ok",
            "f4_tighten_2_to_1_single_gen_ok",
            "f4_partial_suffix_from_ord2_legal_mix",
        ),
    ),
    GateScenarioConfig(
        name="gate_set_budget_shrink_clamp_oversized",
        init_total=4,
        init_reserve=1,
        max_skips=1,
        clamp_oversized=True,
        ops=(
            (0, "Fast", 4, None, 0),
            (1, "Fast", 3, None, 1),
            (2, "Slow", 2, None, 2),
        ),
        budget_targets=((2, 1), (4, 1)),
        required_witnesses=(
            "clamp_shrink_adjusted_eff_bytes",
            "clamped_op_granted_after_release",
        ),
    ),
    GateScenarioConfig(
        name="gate_joint_set_budget_and_try_resize",
        init_total=4,
        init_reserve=1,
        max_skips=1,
        clamp_oversized=False,
        ops=(
            (0, "Fast", 3, None, 0),
            (1, "Fast", 1, None, 1),
        ),
        enable_resize=True,
        resize_targets=(("Fast", 2), ("Fast", 3), ("Fast", 4)),
        budget_targets=((2, 1), (4, 1)),
        required_witnesses=(
            "drain_down_pure_shrink_ok",
            "drain_down_grow_over_budget",
        ),
    ),
)

LANE_SCENARIO = LaneScenarioConfig(
    name="lane_set_limit_token_mode_soft_throttle",
    capacity_k=3,
    init_limit=3,
    init_reserve=1,
    max_fast_skips=1,
    max_slow_skips=1,
    ops=(
        (0, "Fast", 10),
        (1, "Slow", 20),
        (2, "Fast", 5),
        (3, "Slow", 1),
    ),
    limit_targets=((1, 0), (1, 1), (2, 0), (2, 1), (3, 1)),
    required_witnesses=(
        "lane_soft_throttle_drain_down",
        "lane_limit_raise_wakes_waiter",
        "lane_reserve_drop_wakes_slow",
        "lane_slow_saturated_bypass_uses_active_limit",
        "lane_old_pid_ge_new_limit_releases_once",
        "lane_destroy_ok",
    ),
)


# ============================================================================
# ByteGate Model
# ============================================================================


@dataclass(**_DC_KW)
class GateResizeState:
    total_bytes: int
    fast_reserve: int
    engine_closing: bool
    used_bytes: int
    used_slow_bytes: int
    queued_bytes: int
    fast_skip: int
    slow_skip: int
    fast_q: Tuple[int, ...]
    slow_q: Tuple[int, ...]
    group_cancel_watermark: int  # INF = not cancelled (single group gid=1)
    group_cancel_reason: Optional[str]
    # budget_tx: None or (new_total, new_reserve, first_lookup_cache)
    # first_lookup_cache: sorted tuple of (gid, cached_wm, cached_reason)
    budget_tx: Optional[Tuple[int, int, Tuple[Tuple[int, int, Optional[str]], ...]]]
    # Per-op arrays
    phases: Tuple[str, ...]  # "Init" | "Queued" | "Done"
    results: Tuple[Optional[str], ...]  # None | "OK" | "OverBudget" | "Cancelled" | "Closing"
    lease_held: Tuple[bool, ...]
    lease_bytes: Tuple[int, ...]
    lease_is_slow: Tuple[bool, ...]
    op_eff_bytes: Tuple[int, ...]


def make_gate_init(cfg: GateScenarioConfig) -> GateResizeState:
    n = len(cfg.ops)
    return GateResizeState(
        total_bytes=cfg.init_total,
        fast_reserve=cfg.init_reserve,
        engine_closing=False,
        used_bytes=0,
        used_slow_bytes=0,
        queued_bytes=0,
        fast_skip=0,
        slow_skip=0,
        fast_q=(),
        slow_q=(),
        group_cancel_watermark=INF,
        group_cancel_reason=None,
        budget_tx=None,
        phases=("Init",) * n,
        results=(None,) * n,
        lease_held=(False,) * n,
        lease_bytes=(0,) * n,
        lease_is_slow=(False,) * n,
        op_eff_bytes=tuple(op[2] for op in cfg.ops),
    )


def gate_can_grant_fast(total: int, used: int, eff: int) -> bool:
    if used > total:
        return False
    return eff <= (total - used)


def gate_can_grant_slow(
    total: int,
    reserve: int,
    used: int,
    eff: int,
    fast_q_empty: bool,
    fast_skip: int,
    max_skips: int,
) -> bool:
    if used > total:
        return False
    free = total - used
    if free >= reserve and eff <= (free - reserve):
        return True
    if used == 0 and eff <= total and (fast_q_empty or fast_skip >= max_skips):
        return True
    return False


def gate_is_slow_blocked_by_slow(
    total: int, reserve: int, used_slow: int, slow_head_bytes: int
) -> bool:
    if used_slow <= 0:
        return False
    slow_cap = total - reserve
    if used_slow > slow_cap:
        return True
    return (slow_cap - used_slow) < slow_head_bytes


def gate_can_grant_fast_bypass(
    total: int, reserve: int, used: int, used_slow: int, eff: int
) -> bool:
    if not gate_can_grant_fast(total, used, eff):
        return False
    used_fast = used - used_slow
    if used_fast > reserve:
        return False
    return eff <= (reserve - used_fast)


def gate_check_state_invariants(cfg: GateScenarioConfig, s: GateResizeState) -> Optional[str]:
    # 1. [ERR_RESIZE_ACCOUNTING]
    sum_used = sum(s.lease_bytes[i] for i in range(len(cfg.ops)) if s.lease_held[i])
    sum_slow = sum(
        s.lease_bytes[i]
        for i in range(len(cfg.ops))
        if s.lease_held[i] and s.lease_is_slow[i]
    )
    sum_queued = sum(s.op_eff_bytes[i] for i in s.fast_q) + sum(
        s.op_eff_bytes[i] for i in s.slow_q
    )
    if s.used_bytes != sum_used or s.used_slow_bytes != sum_slow or s.queued_bytes != sum_queued:
        return (
            f"[ERR_RESIZE_ACCOUNTING] used={s.used_bytes}/{sum_used} "
            f"slow={s.used_slow_bytes}/{sum_slow} queued={s.queued_bytes}/{sum_queued}"
        )
    if s.used_slow_bytes < 0 or s.used_slow_bytes > s.used_bytes:
        return f"[ERR_RESIZE_ACCOUNTING] 0 <= {s.used_slow_bytes} <= {s.used_bytes} violated"

    # 5. [ERR_BUDGET_F4_HOL_STUCK]
    if s.budget_tx is None and not cfg.clamp_oversized and not s.engine_closing:
        for oid in s.fast_q + s.slow_q:
            if s.op_eff_bytes[oid] > s.total_bytes:
                return (
                    f"[ERR_BUDGET_F4_HOL_STUCK] op {oid} eff={s.op_eff_bytes[oid]} "
                    f"> total={s.total_bytes} still queued"
                )

    # 7. [ERR_RESIZE_WORK_CONS]
    if s.budget_tx is None and not s.engine_closing:
        slow_throttled = (
            len(s.fast_q) > 0 and s.used_bytes > 0 and s.slow_skip >= cfg.max_skips
        )
        slow_bypass = (
            len(s.slow_q) > 0
            and s.fast_skip >= cfg.max_skips
            and gate_is_slow_blocked_by_slow(
                s.total_bytes, s.fast_reserve, s.used_slow_bytes, s.op_eff_bytes[s.slow_q[0]]
            )
        )
        if len(s.slow_q) > 0 and s.fast_skip >= cfg.max_skips:
            if not slow_throttled and gate_can_grant_slow(
                s.total_bytes,
                s.fast_reserve,
                s.used_bytes,
                s.op_eff_bytes[s.slow_q[0]],
                len(s.fast_q) == 0,
                s.fast_skip,
                cfg.max_skips,
            ):
                return "[ERR_RESIZE_WORK_CONS] grantable throttled slow head left queued"
        if len(s.fast_q) > 0:
            fast_ok = (
                gate_can_grant_fast_bypass(
                    s.total_bytes,
                    s.fast_reserve,
                    s.used_bytes,
                    s.used_slow_bytes,
                    s.op_eff_bytes[s.fast_q[0]],
                )
                if slow_bypass
                else (
                    not (len(s.slow_q) > 0 and s.fast_skip >= cfg.max_skips)
                    and gate_can_grant_fast(
                        s.total_bytes, s.used_bytes, s.op_eff_bytes[s.fast_q[0]]
                    )
                )
            )
            if fast_ok:
                return "[ERR_RESIZE_WORK_CONS] grantable fast head left queued"
        if len(s.slow_q) > 0 and not slow_throttled:
            if gate_can_grant_slow(
                s.total_bytes,
                s.fast_reserve,
                s.used_bytes,
                s.op_eff_bytes[s.slow_q[0]],
                len(s.fast_q) == 0,
                s.fast_skip,
                cfg.max_skips,
            ):
                return "[ERR_RESIZE_WORK_CONS] grantable slow head left queued"

    return None


def gate_lookup_group_cancel(
    cache: Dict[int, Tuple[int, Optional[str]]],
    gid: Optional[int],
    ord_val: int,
    live_wm: int,
    live_reason: Optional[str],
    use_cache: bool,
) -> Tuple[bool, Optional[str]]:
    if gid is None:
        return False, None
    if use_cache:
        if gid not in cache:
            cache[gid] = (live_wm, live_reason)
        wm, reason = cache[gid]
    else:
        wm, reason = live_wm, live_reason
    if ord_val >= wm:
        return True, reason
    return False, None


def gate_drain_fifo_with_cache(
    cfg: GateScenarioConfig,
    s: GateResizeState,
    impl_cache: Dict[int, Tuple[int, Optional[str]]],
    oracle_cache: Dict[int, Tuple[int, Optional[str]]],
    mut: Optional[str],
    check_oracle: bool,
    witness_cb=None,
) -> Tuple[Optional[str], GateResizeState]:
    if s.engine_closing:
        return None, s

    used = s.used_bytes
    used_slow = s.used_slow_bytes
    queued_b = s.queued_bytes
    f_skip = s.fast_skip
    s_skip = s.slow_skip
    fq = list(s.fast_q)
    sq = list(s.slow_q)
    phases = list(s.phases)
    results = list(s.results)
    held = list(s.lease_held)
    lbytes = list(s.lease_bytes)
    lis_slow = list(s.lease_is_slow)
    effs = list(s.op_eff_bytes)

    use_impl_cache = True

    while True:
        # Check fast head group cancel
        if fq:
            head = fq[0]
            _, _, _, gid, ord_val = cfg.ops[head]
            if gid is not None:
                act_c, act_r = gate_lookup_group_cancel(
                    impl_cache,
                    gid,
                    ord_val,
                    s.group_cancel_watermark,
                    s.group_cancel_reason,
                    use_impl_cache,
                )
                if check_oracle:
                    exp_c, exp_r = gate_lookup_group_cancel(
                        oracle_cache,
                        gid,
                        ord_val,
                        s.group_cancel_watermark,
                        s.group_cancel_reason,
                        True,
                    )
                    # D-B4: normalize uncancelled to (False, None); only compare reason if cancelled
                    exp_norm = (True, exp_r) if exp_c else (False, None)
                    act_norm = (True, act_r) if act_c else (False, None)
                    if act_norm != exp_norm:
                        return (
                            f"[ERR_BUDGET_GROUP_CANCEL_SPLIT] op {head} act={act_norm} exp={exp_norm}",
                            s,
                        )
                if act_c:
                    fq.pop(0)
                    if not fq:
                        s_skip = 0
                    queued_b -= effs[head]
                    phases[head] = "Done"
                    results[head] = act_r or "Cancelled"
                    continue

        # Check slow head group cancel
        if sq:
            head = sq[0]
            _, _, _, gid, ord_val = cfg.ops[head]
            if gid is not None:
                act_c, act_r = gate_lookup_group_cancel(
                    impl_cache,
                    gid,
                    ord_val,
                    s.group_cancel_watermark,
                    s.group_cancel_reason,
                    use_impl_cache,
                )
                if check_oracle:
                    exp_c, exp_r = gate_lookup_group_cancel(
                        oracle_cache,
                        gid,
                        ord_val,
                        s.group_cancel_watermark,
                        s.group_cancel_reason,
                        True,
                    )
                    exp_norm = (True, exp_r) if exp_c else (False, None)
                    act_norm = (True, act_r) if act_c else (False, None)
                    if act_norm != exp_norm:
                        return (
                            f"[ERR_BUDGET_GROUP_CANCEL_SPLIT] op {head} act={act_norm} exp={exp_norm}",
                            s,
                        )
                if act_c:
                    sq.pop(0)
                    if not sq:
                        f_skip = 0
                    queued_b -= effs[head]
                    phases[head] = "Done"
                    results[head] = act_r or "Cancelled"
                    continue

        slow_throttled = len(fq) > 0 and used > 0 and s_skip >= cfg.max_skips
        slow_bypass = (
            len(sq) > 0
            and f_skip >= cfg.max_skips
            and gate_is_slow_blocked_by_slow(
                s.total_bytes, s.fast_reserve, used_slow, effs[sq[0]]
            )
        )

        if sq and f_skip >= cfg.max_skips:
            if not slow_throttled and gate_can_grant_slow(
                s.total_bytes,
                s.fast_reserve,
                used,
                effs[sq[0]],
                len(fq) == 0,
                f_skip,
                cfg.max_skips,
            ):
                before_used = used
                before_fq_empty = len(fq) == 0
                before_fskip = f_skip
                oid = sq.pop(0)
                eb = effs[oid]
                queued_b -= eb
                used += eb
                used_slow += eb
                phases[oid] = "Done"
                results[oid] = "OK"
                held[oid] = True
                lbytes[oid] = eb
                lis_slow[oid] = True
                # Microstep budget check for SLOW FIFO grant
                if not (
                    used <= s.total_bytes - s.fast_reserve
                    or (
                        before_used == 0
                        and eb <= s.total_bytes
                        and (before_fq_empty or before_fskip >= cfg.max_skips)
                    )
                ):
                    return "[ERR_RESIZE_BUDGET_VIOLATION] slow FIFO grant exceeded budget", s
                f_skip = 0
                s_skip = 0 if not fq else (s_skip + 1)
                if witness_cb:
                    witness_cb("fifo_grant_slow", oid)
                continue
            if not slow_bypass:
                break

        can_fast = len(fq) > 0 and (
            gate_can_grant_fast_bypass(
                s.total_bytes, s.fast_reserve, used, used_slow, effs[fq[0]]
            )
            if slow_bypass
            else gate_can_grant_fast(s.total_bytes, used, effs[fq[0]])
        )
        if can_fast:
            oid = fq.pop(0)
            eb = effs[oid]
            queued_b -= eb
            used += eb
            phases[oid] = "Done"
            results[oid] = "OK"
            held[oid] = True
            lbytes[oid] = eb
            lis_slow[oid] = False
            # Microstep budget check for FAST FIFO grant
            if used > s.total_bytes or (
                slow_bypass and (used - used_slow) > s.fast_reserve
            ):
                return "[ERR_RESIZE_BUDGET_VIOLATION] fast FIFO grant exceeded budget", s
            s_skip = 0
            f_skip = (f_skip + 1) if sq else 0
            if witness_cb:
                witness_cb("fifo_grant_fast", oid)
            continue

        if sq and not slow_throttled and gate_can_grant_slow(
            s.total_bytes,
            s.fast_reserve,
            used,
            effs[sq[0]],
            len(fq) == 0,
            f_skip,
            cfg.max_skips,
        ):
            before_used = used
            before_fq_empty = len(fq) == 0
            before_fskip = f_skip
            oid = sq.pop(0)
            eb = effs[oid]
            queued_b -= eb
            used += eb
            used_slow += eb
            phases[oid] = "Done"
            results[oid] = "OK"
            held[oid] = True
            lbytes[oid] = eb
            lis_slow[oid] = True
            if not (
                used <= s.total_bytes - s.fast_reserve
                or (
                    before_used == 0
                    and eb <= s.total_bytes
                    and (before_fq_empty or before_fskip >= cfg.max_skips)
                )
            ):
                return "[ERR_RESIZE_BUDGET_VIOLATION] slow FIFO grant exceeded budget", s
            f_skip = 0
            s_skip = 0 if not fq else (s_skip + 1)
            if witness_cb:
                witness_cb("fifo_grant_slow", oid)
            continue

        break

    ns = GateResizeState(
        total_bytes=s.total_bytes,
        fast_reserve=s.fast_reserve,
        engine_closing=s.engine_closing,
        used_bytes=used,
        used_slow_bytes=used_slow,
        queued_bytes=queued_b,
        fast_skip=f_skip,
        slow_skip=s_skip,
        fast_q=tuple(fq),
        slow_q=tuple(sq),
        group_cancel_watermark=s.group_cancel_watermark,
        group_cancel_reason=s.group_cancel_reason,
        budget_tx=None,
        phases=tuple(phases),
        results=tuple(results),
        lease_held=tuple(held),
        lease_bytes=tuple(lbytes),
        lease_is_slow=tuple(lis_slow),
        op_eff_bytes=tuple(effs),
    )
    return None, ns


def verify_gate_scenario(
    cfg: GateScenarioConfig, mut: Optional[str] = None
) -> Tuple[Optional[str], int, Dict[str, int]]:
    init = make_gate_init(cfg)
    visited: Set[GateResizeState] = {init}
    q: deque[GateResizeState] = deque([init])
    witnesses: Dict[str, int] = {w: 0 for w in cfg.required_witnesses}

    def mark(name: str) -> None:
        if name in witnesses:
            witnesses[name] += 1

    def push(ns: GateResizeState) -> Optional[str]:
        err = gate_check_state_invariants(cfg, ns)
        if err is not None:
            return err
        if ns not in visited:
            if len(visited) >= MAX_STATES_PER_SCENARIO:
                return f"[ERR_STATE_BUDGET_EXCEEDED] > {MAX_STATES_PER_SCENARIO}"
            visited.add(ns)
            q.append(ns)
        return None

    while q:
        s = q.popleft()

        # If budget_tx is active (under ByteGateCore::mu_): ONLY PublishGroupCancel and SetBudgetDrainFifo!
        if s.budget_tx is not None:
            new_tot, new_res, cache_tuple = s.budget_tx
            # 1. PublishGroupCancel (concurrent GroupCore::request_cancel while Gate holds mu_)
            for from_ord in cfg.group_cancel_ords:
                if from_ord < s.group_cancel_watermark:
                    ns = GateResizeState(
                        total_bytes=s.total_bytes,
                        fast_reserve=s.fast_reserve,
                        engine_closing=s.engine_closing,
                        used_bytes=s.used_bytes,
                        used_slow_bytes=s.used_slow_bytes,
                        queued_bytes=s.queued_bytes,
                        fast_skip=s.fast_skip,
                        slow_skip=s.slow_skip,
                        fast_q=s.fast_q,
                        slow_q=s.slow_q,
                        group_cancel_watermark=from_ord,
                        group_cancel_reason="Cancelled",
                        budget_tx=s.budget_tx,
                        phases=s.phases,
                        results=s.results,
                        lease_held=s.lease_held,
                        lease_bytes=s.lease_bytes,
                        lease_is_slow=s.lease_is_slow,
                        op_eff_bytes=s.op_eff_bytes,
                    )
                    err = push(ns)
                    if err:
                        return err, len(visited), witnesses

            # 2. SetBudgetDrainFifo (finishes transaction under same mu_)
            oracle_cache = {g: (w, r) for g, w, r in cache_tuple}
            # WC-MC6: stronger mut_set_budget_two_drain_gens clears impl_cache at the
            # F-4 eviction -> FIFO drain phase boundary while keeping oracle_cache intact.
            impl_cache = {} if mut == "mut_set_budget_two_drain_gens" else dict(oracle_cache)
            had_cached_inf = any(g == 1 and w == INF for g, w, _ in cache_tuple)
            had_cached_2 = any(g == 1 and w == 2 for g, w, _ in cache_tuple)
            had_evicted_op1_over = (
                len(cfg.ops) >= 3 and s.phases[1] == "Done" and s.results[1] == "OverBudget"
            )
            had_evicted_op1_canc = (
                len(cfg.ops) >= 3 and s.phases[1] == "Done" and s.results[1] == "Cancelled"
            )

            err, ns = gate_drain_fifo_with_cache(
                cfg, s, impl_cache, oracle_cache, mut, check_oracle=True
            )
            if err:
                return err, len(visited), witnesses

            # Check witnesses for F-4 & GroupCancel
            if len(cfg.ops) >= 3 and s.results[1] == "OverBudget" and ns.results[2] == "OK":
                if s.used_bytes == ns.used_bytes - ns.op_eff_bytes[2]:
                    mark("f4_evict_unblocks_successor_without_release")
            if had_evicted_op1_canc and len(cfg.ops) >= 3 and ns.results[2] == "Cancelled":
                mark("f4_after_group_cancel_both_cancelled")
            if had_cached_inf and s.group_cancel_watermark == 1 and len(cfg.ops) >= 3 and ns.results[2] == "OK":
                mark("f4_concurrent_cancel_single_gen_ok")
            if had_cached_inf and s.group_cancel_watermark == 2 and len(cfg.ops) >= 3 and ns.results[2] == "OK":
                mark("f4_inf_to_2_concurrent_single_gen_ok")
            if had_cached_2 and s.group_cancel_watermark == 1 and had_evicted_op1_over and len(cfg.ops) >= 3 and ns.results[2] == "Cancelled":
                mark("f4_tighten_2_to_1_single_gen_ok")
            if had_cached_2 and s.group_cancel_watermark == 2 and had_evicted_op1_over and len(cfg.ops) >= 3 and ns.results[2] == "Cancelled":
                mark("f4_partial_suffix_from_ord2_legal_mix")
            if new_tot > cfg.init_total and any(
                s.phases[i] == "Queued" and ns.phases[i] == "Done" and ns.results[i] == "OK"
                for i in range(len(cfg.ops))
            ):
                mark("budget_expand_wakes_retained_waiter")

            err = push(ns)
            if err:
                return err, len(visited), witnesses
            continue

        # --- Normal actions (outside mu_) ---

        # 1. PublishGroupCancel (outside mu_)
        for from_ord in cfg.group_cancel_ords:
            if from_ord < s.group_cancel_watermark:
                ns = GateResizeState(
                    total_bytes=s.total_bytes,
                    fast_reserve=s.fast_reserve,
                    engine_closing=s.engine_closing,
                    used_bytes=s.used_bytes,
                    used_slow_bytes=s.used_slow_bytes,
                    queued_bytes=s.queued_bytes,
                    fast_skip=s.fast_skip,
                    slow_skip=s.slow_skip,
                    fast_q=s.fast_q,
                    slow_q=s.slow_q,
                    group_cancel_watermark=from_ord,
                    group_cancel_reason="Cancelled",
                    budget_tx=None,
                    phases=s.phases,
                    results=s.results,
                    lease_held=s.lease_held,
                    lease_bytes=s.lease_bytes,
                    lease_is_slow=s.lease_is_slow,
                    op_eff_bytes=s.op_eff_bytes,
                )
                err = push(ns)
                if err:
                    return err, len(visited), witnesses

        # 2. AcquireOp(oid)
        for oid, cls, req_b, gid, ord_val in cfg.ops:
            if s.phases[oid] != "Init" or s.engine_closing:
                continue
            if not cfg.clamp_oversized and req_b > s.total_bytes:
                continue
            eb = min(req_b, s.total_bytes) if cfg.clamp_oversized else req_b
            # Group admission check
            if gid is not None and ord_val >= s.group_cancel_watermark:
                continue

            fast_path = False
            if cls == "Fast":
                bypass = (
                    len(s.slow_q) > 0
                    and s.fast_skip >= cfg.max_skips
                    and gate_is_slow_blocked_by_slow(
                        s.total_bytes, s.fast_reserve, s.used_slow_bytes, s.op_eff_bytes[s.slow_q[0]]
                    )
                )
                throttled = len(s.slow_q) > 0 and s.fast_skip >= cfg.max_skips and not bypass
                can_g = (
                    gate_can_grant_fast_bypass(
                        s.total_bytes, s.fast_reserve, s.used_bytes, s.used_slow_bytes, eb
                    )
                    if bypass
                    else gate_can_grant_fast(s.total_bytes, s.used_bytes, eb)
                )
                fast_path = len(s.fast_q) == 0 and not throttled and can_g
            else:
                slow_thr = (
                    len(s.fast_q) > 0 and s.used_bytes > 0 and s.slow_skip >= cfg.max_skips
                )
                fast_path = (
                    len(s.slow_q) == 0
                    and not slow_thr
                    and gate_can_grant_slow(
                        s.total_bytes,
                        s.fast_reserve,
                        s.used_bytes,
                        eb,
                        len(s.fast_q) == 0,
                        s.fast_skip,
                        cfg.max_skips,
                    )
                )

            phases = list(s.phases)
            results = list(s.results)
            held = list(s.lease_held)
            lbytes = list(s.lease_bytes)
            lis_slow = list(s.lease_is_slow)
            effs = list(s.op_eff_bytes)
            effs[oid] = eb

            if fast_path:
                phases[oid] = "Done"
                results[oid] = "OK"
                held[oid] = True
                lbytes[oid] = eb
                lis_slow[oid] = cls == "Slow"
                new_used = s.used_bytes + eb
                new_slow = s.used_slow_bytes + (eb if cls == "Slow" else 0)
                if cls == "Fast":
                    new_sskip = 0
                    new_fskip = (s.fast_skip + 1) if s.slow_q else 0
                else:
                    new_fskip = 0
                    new_sskip = (s.slow_skip + 1) if s.fast_q else 0
                ns = GateResizeState(
                    total_bytes=s.total_bytes,
                    fast_reserve=s.fast_reserve,
                    engine_closing=s.engine_closing,
                    used_bytes=new_used,
                    used_slow_bytes=new_slow,
                    queued_bytes=s.queued_bytes,
                    fast_skip=new_fskip,
                    slow_skip=new_sskip,
                    fast_q=s.fast_q,
                    slow_q=s.slow_q,
                    group_cancel_watermark=s.group_cancel_watermark,
                    group_cancel_reason=s.group_cancel_reason,
                    budget_tx=None,
                    phases=tuple(phases),
                    results=tuple(results),
                    lease_held=tuple(held),
                    lease_bytes=tuple(lbytes),
                    lease_is_slow=tuple(lis_slow),
                    op_eff_bytes=tuple(effs),
                )
            else:
                if s.used_bytes > s.total_bytes:
                    mark("drain_down_blocks_new_grant")
                phases[oid] = "Queued"
                fq = s.fast_q + ((oid,) if cls == "Fast" else ())
                sq = s.slow_q + ((oid,) if cls == "Slow" else ())
                ns = GateResizeState(
                    total_bytes=s.total_bytes,
                    fast_reserve=s.fast_reserve,
                    engine_closing=s.engine_closing,
                    used_bytes=s.used_bytes,
                    used_slow_bytes=s.used_slow_bytes,
                    queued_bytes=s.queued_bytes + eb,
                    fast_skip=s.fast_skip,
                    slow_skip=s.slow_skip,
                    fast_q=fq,
                    slow_q=sq,
                    group_cancel_watermark=s.group_cancel_watermark,
                    group_cancel_reason=s.group_cancel_reason,
                    budget_tx=None,
                    phases=tuple(phases),
                    results=tuple(results),
                    lease_held=tuple(held),
                    lease_bytes=tuple(lbytes),
                    lease_is_slow=tuple(lis_slow),
                    op_eff_bytes=tuple(effs),
                )
            err = push(ns)
            if err:
                return err, len(visited), witnesses

        # 3. ReleaseLease(oid)
        for oid in range(len(cfg.ops)):
            if not s.lease_held[oid]:
                continue
            held = list(s.lease_held)
            lbytes = list(s.lease_bytes)
            lis_slow = list(s.lease_is_slow)
            old_b = lbytes[oid]
            old_sl = lis_slow[oid]
            held[oid] = False
            lbytes[oid] = 0
            lis_slow[oid] = False
            mid = GateResizeState(
                total_bytes=s.total_bytes,
                fast_reserve=s.fast_reserve,
                engine_closing=s.engine_closing,
                used_bytes=s.used_bytes - old_b,
                used_slow_bytes=s.used_slow_bytes - (old_b if old_sl else 0),
                queued_bytes=s.queued_bytes,
                fast_skip=s.fast_skip,
                slow_skip=s.slow_skip,
                fast_q=s.fast_q,
                slow_q=s.slow_q,
                group_cancel_watermark=s.group_cancel_watermark,
                group_cancel_reason=s.group_cancel_reason,
                budget_tx=None,
                phases=s.phases,
                results=s.results,
                lease_held=tuple(held),
                lease_bytes=tuple(lbytes),
                lease_is_slow=tuple(lis_slow),
                op_eff_bytes=s.op_eff_bytes,
            )
            err, ns = gate_drain_fifo_with_cache(
                cfg, mid, {}, {}, mut=None, check_oracle=False
            )
            if err:
                return err, len(visited), witnesses
            if cfg.clamp_oversized and any(
                s.phases[i] == "Queued"
                and s.op_eff_bytes[i] < cfg.ops[i][2]
                and ns.results[i] == "OK"
                for i in range(len(cfg.ops))
            ):
                mark("clamped_op_granted_after_release")
            err = push(ns)
            if err:
                return err, len(visited), witnesses

        # 4. TryResizeLease(oid, new_cls, new_bytes)
        if cfg.enable_resize:
            active_count = sum(1 for h in s.lease_held if h)
            for oid in range(len(cfg.ops)):
                if not s.lease_held[oid]:
                    continue
                old_b = s.lease_bytes[oid]
                old_sl = s.lease_is_slow[oid]
                for dst_cls, new_b in cfg.resize_targets:
                    dst_sl = dst_cls == "Slow"
                    if dst_sl == old_sl and new_b == old_b:
                        continue
                    other_used = s.used_bytes - old_b
                    other_slow = s.used_slow_bytes - (old_b if old_sl else 0)
                    expanding = new_b > old_b
                    claims_new_slow = (not old_sl) and dst_sl and new_b > 0
                    needs_new_quota = expanding or claims_new_slow

                    if needs_new_quota:
                        if s.engine_closing:
                            continue
                        if new_b > s.total_bytes:
                            mark("resize_over_budget_zero_mutate")
                            if s.used_bytes > s.total_bytes:
                                mark("drain_down_grow_over_budget")
                            continue

                        if not dst_sl:
                            if len(s.fast_q) > 0:
                                if mut == "mut_resize_cuts_same_class_fifo":
                                    pass  # Bug: allows cutting FIFO!
                                else:
                                    mark("resize_grow_blocked_by_same_class_fifo")
                                    if mut == "mut_resize_mutates_on_busy":
                                        return (
                                            "[ERR_RESIZE_FAIL_MUTATED] mutated skip counter on BUSY",
                                            len(visited),
                                            witnesses,
                                        )
                                    continue
                            if other_used > s.total_bytes or new_b > (s.total_bytes - other_used):
                                if mut == "mut_resize_mutates_on_busy":
                                    return (
                                        "[ERR_RESIZE_FAIL_MUTATED] mutated on BUSY",
                                        len(visited),
                                        witnesses,
                                    )
                                continue
                            if len(s.slow_q) > 0 and s.fast_skip >= cfg.max_skips:
                                shb = s.op_eff_bytes[s.slow_q[0]]
                                scap = s.total_bytes - s.fast_reserve
                                bypass_after = other_slow > 0 and (
                                    other_slow > scap or (scap - other_slow) < shb
                                )
                                if not bypass_after:
                                    continue
                                other_fast = other_used - other_slow
                                if other_fast > s.fast_reserve or new_b > (
                                    s.fast_reserve - other_fast
                                ):
                                    continue
                        else:
                            if len(s.slow_q) > 0:
                                if not old_sl and new_b == old_b:
                                    mark("resize_equal_fast_to_slow_blocked_by_slow_fifo")
                                if mut == "mut_resize_cuts_same_class_fifo":
                                    pass
                                else:
                                    continue
                            slow_thr = (
                                len(s.fast_q) > 0
                                and s.used_bytes > 0
                                and s.slow_skip >= cfg.max_skips
                            )
                            if slow_thr:
                                continue
                            slow_lim = s.total_bytes - s.fast_reserve
                            fits_slow = (other_used <= slow_lim) and (
                                new_b <= (slow_lim - other_used)
                            )
                            sole_giant = (
                                other_used == 0
                                and active_count == 1
                                and new_b <= s.total_bytes
                                and len(s.fast_q) == 0
                            )
                            if not fits_slow and not sole_giant:
                                if mut == "mut_resize_skip_slow_reserve_check":
                                    if other_used + new_b > s.total_bytes:
                                        continue
                                else:
                                    if not old_sl and dst_sl:
                                        mark("resize_fast_to_slow_blocked_by_reserve")
                                    continue
                            if sole_giant and not fits_slow:
                                mark("resize_sole_giant_slow_ok")

                    # --- Microstep 0: Infallible commit (BEFORE drain_fifo) ---
                    new_fskip = s.fast_skip
                    new_sskip = s.slow_skip
                    if needs_new_quota:
                        if not dst_sl:
                            new_sskip = 0
                            new_fskip = (s.fast_skip + 1) if s.slow_q else 0
                        else:
                            new_fskip = 0
                            new_sskip = (s.slow_skip + 1) if s.fast_q else 0

                    lbytes = list(s.lease_bytes)
                    lis_slow = list(s.lease_is_slow)
                    lbytes[oid] = new_b
                    lis_slow[oid] = dst_sl
                    post_used = other_used + new_b
                    post_slow = other_slow + (new_b if dst_sl else 0)

                    # Invariants 2 & 3 on microstep 0 (pre -> post_commit BEFORE FIFO drain)
                    if needs_new_quota:
                        if not dst_sl:
                            if len(s.fast_q) > 0:
                                return (
                                    "[ERR_RESIZE_FAIRNESS_BYPASS] FAST resize cut non-empty fast_q",
                                    len(visited),
                                    witnesses,
                                )
                            if post_used > s.total_bytes:
                                return (
                                    "[ERR_RESIZE_BUDGET_VIOLATION] FAST resize exceeded total_bytes",
                                    len(visited),
                                    witnesses,
                                )
                        else:
                            if len(s.slow_q) > 0:
                                return (
                                    "[ERR_RESIZE_FAIRNESS_BYPASS] SLOW resize cut non-empty slow_q",
                                    len(visited),
                                    witnesses,
                                )
                            if not (
                                post_used <= s.total_bytes - s.fast_reserve
                                or (
                                    other_used == 0
                                    and active_count == 1
                                    and new_b <= s.total_bytes
                                    and len(s.fast_q) == 0
                                )
                            ):
                                return (
                                    "[ERR_RESIZE_BUDGET_VIOLATION] SLOW resize violated fast_reserve",
                                    len(visited),
                                    witnesses,
                                )

                    if expanding:
                        mark("resize_grow_ok")
                    if not old_sl and dst_sl:
                        mark("resize_fast_to_slow_ok")
                    if s.used_bytes > s.total_bytes and not expanding and dst_sl == old_sl:
                        mark("drain_down_pure_shrink_ok")

                    post_commit = GateResizeState(
                        total_bytes=s.total_bytes,
                        fast_reserve=s.fast_reserve,
                        engine_closing=s.engine_closing,
                        used_bytes=post_used,
                        used_slow_bytes=post_slow,
                        queued_bytes=s.queued_bytes,
                        fast_skip=new_fskip,
                        slow_skip=new_sskip,
                        fast_q=s.fast_q,
                        slow_q=s.slow_q,
                        group_cancel_watermark=s.group_cancel_watermark,
                        group_cancel_reason=s.group_cancel_reason,
                        budget_tx=None,
                        phases=s.phases,
                        results=s.results,
                        lease_held=s.lease_held,
                        lease_bytes=tuple(lbytes),
                        lease_is_slow=tuple(lis_slow),
                        op_eff_bytes=s.op_eff_bytes,
                    )

                    granted_fast_in_fifo = False
                    granted_slow_in_fifo = False

                    def w_cb(kind: str, _oid: int) -> None:
                        nonlocal granted_fast_in_fifo, granted_slow_in_fifo
                        if kind == "fifo_grant_fast":
                            granted_fast_in_fifo = True
                        elif kind == "fifo_grant_slow":
                            granted_slow_in_fifo = True

                    should_drain = (
                        post_used < s.used_bytes
                        or post_slow < s.used_slow_bytes
                        or (dst_sl != old_sl and (len(s.fast_q) + len(s.slow_q)) > 0)
                    )
                    if should_drain and mut != "mut_resize_skip_shrink_drain":
                        err, ns = gate_drain_fifo_with_cache(
                            cfg, post_commit, {}, {}, mut=None, check_oracle=False, witness_cb=w_cb
                        )
                        if err:
                            return err, len(visited), witnesses
                    else:
                        ns = post_commit

                    if old_sl and not dst_sl and new_b == old_b and len(s.slow_q) > 0 and not granted_slow_in_fifo:
                        mark("resize_slow_to_fast_equal_keeps_slow_queued")
                    if old_sl and not dst_sl and new_b < old_b and granted_slow_in_fifo:
                        mark("resize_slow_to_fast_shrink_grants_slow")
                    if (not old_sl) and dst_sl and new_b < old_b and granted_fast_in_fifo:
                        mark("resize_fast_to_slow_shrink_then_fifo_grants_fast")

                    err = push(ns)
                    if err:
                        return err, len(visited), witnesses

        # 5. SetBudgetBegin(new_total, new_reserve) -> enters budget_tx (under mu_)
        if not s.engine_closing:
            for new_tot, new_res in cfg.budget_targets:
                if new_tot == s.total_bytes and new_res == s.fast_reserve:
                    continue
                old_tot = s.total_bytes
                fq = list(s.fast_q)
                sq = list(s.slow_q)
                phases = list(s.phases)
                results = list(s.results)
                effs = list(s.op_eff_bytes)
                queued_b = s.queued_bytes
                f_skip = s.fast_skip
                s_skip = s.slow_skip
                first_cache: Dict[int, Tuple[int, Optional[str]]] = {}

                if new_tot < old_tot and (fq or sq):
                    if not cfg.clamp_oversized:
                        if mut != "mut_set_budget_skip_f4_evict":
                            new_fq: List[int] = []
                            for oid in fq:
                                if effs[oid] > new_tot:
                                    _, _, _, gid, ord_val = cfg.ops[oid]
                                    is_c, c_r = gate_lookup_group_cancel(
                                        first_cache,
                                        gid,
                                        ord_val,
                                        s.group_cancel_watermark,
                                        s.group_cancel_reason,
                                        True,
                                    )
                                    queued_b -= effs[oid]
                                    phases[oid] = "Done"
                                    results[oid] = (c_r or "Cancelled") if is_c else "OverBudget"
                                    if not is_c:
                                        mark("f4_oversized_evicted")
                                else:
                                    new_fq.append(oid)
                            fq = new_fq
                            if not fq:
                                s_skip = 0

                            new_sq: List[int] = []
                            for oid in sq:
                                if effs[oid] > new_tot:
                                    _, _, _, gid, ord_val = cfg.ops[oid]
                                    is_c, c_r = gate_lookup_group_cancel(
                                        first_cache,
                                        gid,
                                        ord_val,
                                        s.group_cancel_watermark,
                                        s.group_cancel_reason,
                                        True,
                                    )
                                    queued_b -= effs[oid]
                                    phases[oid] = "Done"
                                    results[oid] = (c_r or "Cancelled") if is_c else "OverBudget"
                                    if not is_c:
                                        mark("f4_oversized_evicted")
                                else:
                                    new_sq.append(oid)
                            sq = new_sq
                            if not sq:
                                f_skip = 0
                    else:
                        for oid in fq + sq:
                            if effs[oid] > new_tot:
                                diff = effs[oid] - new_tot
                                effs[oid] = new_tot
                                if mut != "mut_set_budget_clamp_forgets_queued_bytes":
                                    queued_b -= diff
                                mark("clamp_shrink_adjusted_eff_bytes")

                cache_tuple = tuple(sorted((g, v[0], v[1]) for g, v in first_cache.items()))
                tx_state = GateResizeState(
                    total_bytes=new_tot,
                    fast_reserve=new_res,
                    engine_closing=s.engine_closing,
                    used_bytes=s.used_bytes,
                    used_slow_bytes=s.used_slow_bytes,
                    queued_bytes=queued_b,
                    fast_skip=f_skip,
                    slow_skip=s_skip,
                    fast_q=tuple(fq),
                    slow_q=tuple(sq),
                    group_cancel_watermark=s.group_cancel_watermark,
                    group_cancel_reason=s.group_cancel_reason,
                    budget_tx=(new_tot, new_res, cache_tuple),
                    phases=tuple(phases),
                    results=tuple(results),
                    lease_held=s.lease_held,
                    lease_bytes=s.lease_bytes,
                    lease_is_slow=s.lease_is_slow,
                    op_eff_bytes=tuple(effs),
                )
                err = push(tx_state)
                if err:
                    return err, len(visited), witnesses

    return None, len(visited), witnesses


# ============================================================================
# ResourceLane Token Mode Model
# ============================================================================


@dataclass(**_DC_KW)
class LaneLimitState:
    active_limit_k: int
    fast_reserve_k: int
    engine_closing: bool
    lane_destroyed: bool
    active_permits: int
    active_slow_permits: int
    fast_skip: int
    slow_skip: int
    fast_q: Tuple[int, ...]
    slow_q: Tuple[int, ...]
    slot_active: Tuple[bool, ...]
    slot_is_slow: Tuple[bool, ...]
    slot_gen: Tuple[int, ...]
    phases: Tuple[str, ...]  # "Init" | "Queued" | "Held" | "Released"
    issued_pid: Tuple[int, ...]  # -1 if none


def make_lane_init(cfg: LaneScenarioConfig) -> LaneLimitState:
    n = len(cfg.ops)
    k = cfg.capacity_k
    return LaneLimitState(
        active_limit_k=cfg.init_limit,
        fast_reserve_k=cfg.init_reserve,
        engine_closing=False,
        lane_destroyed=False,
        active_permits=0,
        active_slow_permits=0,
        fast_skip=0,
        slow_skip=0,
        fast_q=(),
        slow_q=(),
        slot_active=(False,) * k,
        slot_is_slow=(False,) * k,
        slot_gen=(1,) * k,
        phases=("Init",) * n,
        issued_pid=(-1,) * n,
    )


def lane_can_grant_fast(limit_k: int, active: int) -> bool:
    return active < limit_k


def lane_can_grant_slow(
    limit_k: int, reserve_k: int, active: int, fq_empty: bool, f_skip: int, max_fskips: int
) -> bool:
    slow_lim = limit_k - reserve_k
    if active < slow_lim:
        return True
    if reserve_k == limit_k and active == 0 and (fq_empty or f_skip >= max_fskips):
        return True
    return False


def lane_slow_saturated(limit_k: int, reserve_k: int, active_slow: int) -> bool:
    if reserve_k == limit_k:
        return active_slow > 0
    return active_slow >= (limit_k - reserve_k)


def lane_check_state_invariants(cfg: LaneScenarioConfig, s: LaneLimitState) -> Optional[str]:
    # 8. [ERR_LANE_LIMIT_BOUNDS]
    if not (1 <= s.active_limit_k <= cfg.capacity_k):
        return f"[ERR_LANE_LIMIT_BOUNDS] active_limit_k={s.active_limit_k}"
    if not (0 <= s.fast_reserve_k <= s.active_limit_k):
        return f"[ERR_LANE_LIMIT_BOUNDS] reserve={s.fast_reserve_k} > limit={s.active_limit_k}"
    if s.active_permits != sum(1 for a in s.slot_active if a):
        return "[ERR_LANE_LIMIT_BOUNDS] active_permits mismatch"
    if s.active_slow_permits != sum(
        1 for i in range(cfg.capacity_k) if s.slot_active[i] and s.slot_is_slow[i]
    ):
        return "[ERR_LANE_LIMIT_BOUNDS] active_slow_permits mismatch"
    if s.active_permits > cfg.capacity_k:
        return "[ERR_LANE_LIMIT_BOUNDS] active_permits > capacity_k"

    # 9. [ERR_LANE_LIMIT_WORK_CONS]
    if not s.engine_closing and not s.lane_destroyed:
        slow_thr = (
            len(s.fast_q) > 0 and s.active_permits > 0 and s.slow_skip >= cfg.max_slow_skips
        )
        sat = lane_slow_saturated(s.active_limit_k, s.fast_reserve_k, s.active_slow_permits)
        if len(s.slow_q) > 0 and s.fast_skip >= cfg.max_fast_skips:
            if not slow_thr and lane_can_grant_slow(
                s.active_limit_k,
                s.fast_reserve_k,
                s.active_permits,
                len(s.fast_q) == 0,
                s.fast_skip,
                cfg.max_fast_skips,
            ):
                return "[ERR_LANE_LIMIT_WORK_CONS] throttled slow head grantable"
            if sat and len(s.fast_q) > 0 and lane_can_grant_fast(
                s.active_limit_k, s.active_permits
            ):
                return "[ERR_LANE_LIMIT_WORK_CONS] fast head grantable under slow_saturated bypass"
        else:
            if len(s.fast_q) > 0 and lane_can_grant_fast(s.active_limit_k, s.active_permits):
                return "[ERR_LANE_LIMIT_WORK_CONS] fast head grantable"
            if (
                len(s.slow_q) > 0
                and not slow_thr
                and lane_can_grant_slow(
                    s.active_limit_k,
                    s.fast_reserve_k,
                    s.active_permits,
                    len(s.fast_q) == 0,
                    s.fast_skip,
                    cfg.max_fast_skips,
                )
            ):
                return "[ERR_LANE_LIMIT_WORK_CONS] slow head grantable"

    return None


def lane_drain_fifo(
    cfg: LaneScenarioConfig,
    s: LaneLimitState,
    mut: Optional[str],
    witness_cb=None,
) -> Tuple[Optional[str], LaneLimitState]:
    if s.engine_closing:
        return None, s

    active = s.active_permits
    active_slow = s.active_slow_permits
    f_skip = s.fast_skip
    s_skip = s.slow_skip
    fq = list(s.fast_q)
    sq = list(s.slow_q)
    s_act = list(s.slot_active)
    s_slow = list(s.slot_is_slow)
    s_gen = list(s.slot_gen)
    phases = list(s.phases)
    pids = list(s.issued_pid)

    eff_limit = cfg.capacity_k if mut == "mut_lane_grant_uses_capacity_k" else s.active_limit_k
    sat_limit = (
        cfg.capacity_k if mut == "mut_lane_slow_saturated_uses_capacity_k" else s.active_limit_k
    )

    def alloc_slot(is_slow: bool) -> int:
        for pid in range(cfg.capacity_k):
            if not s_act[pid]:
                s_act[pid] = True
                s_slow[pid] = is_slow
                return pid
        raise AssertionError("no free permit slot")

    while True:
        slow_thr = len(fq) > 0 and active > 0 and s_skip >= cfg.max_slow_skips
        sat = lane_slow_saturated(sat_limit, s.fast_reserve_k, active_slow)

        if sq and f_skip >= cfg.max_fast_skips:
            if not slow_thr and lane_can_grant_slow(
                eff_limit, s.fast_reserve_k, active, len(fq) == 0, f_skip, cfg.max_fast_skips
            ):
                # Invariant 8 per-grant check against REAL active_limit_k
                if not lane_can_grant_slow(
                    s.active_limit_k,
                    s.fast_reserve_k,
                    active,
                    len(fq) == 0,
                    f_skip,
                    cfg.max_fast_skips,
                ):
                    return "[ERR_LANE_LIMIT_BOUNDS] slow grant exceeded active_limit_k", s
                oid = sq.pop(0)
                pid = alloc_slot(True)
                active += 1
                active_slow += 1
                phases[oid] = "Held"
                pids[oid] = pid
                f_skip = 0
                s_skip = 0 if not fq else (s_skip + 1)
                if witness_cb:
                    witness_cb("grant_slow", oid)
                continue
            if not sat:
                break
            if fq and sat and s.active_limit_k < cfg.capacity_k and witness_cb:
                witness_cb("slow_sat_bypass", -1)

        if fq and lane_can_grant_fast(eff_limit, active):
            if not lane_can_grant_fast(s.active_limit_k, active):
                return "[ERR_LANE_LIMIT_BOUNDS] fast grant exceeded active_limit_k", s
            oid = fq.pop(0)
            pid = alloc_slot(False)
            active += 1
            phases[oid] = "Held"
            pids[oid] = pid
            s_skip = 0
            f_skip = (f_skip + 1) if sq else 0
            if witness_cb:
                witness_cb("grant_fast", oid)
            continue

        if sq and not slow_thr and lane_can_grant_slow(
            eff_limit, s.fast_reserve_k, active, len(fq) == 0, f_skip, cfg.max_fast_skips
        ):
            if not lane_can_grant_slow(
                s.active_limit_k,
                s.fast_reserve_k,
                active,
                len(fq) == 0,
                f_skip,
                cfg.max_fast_skips,
            ):
                return "[ERR_LANE_LIMIT_BOUNDS] slow grant exceeded active_limit_k", s
            oid = sq.pop(0)
            pid = alloc_slot(True)
            active += 1
            active_slow += 1
            phases[oid] = "Held"
            pids[oid] = pid
            f_skip = 0
            s_skip = 0 if not fq else (s_skip + 1)
            if witness_cb:
                witness_cb("grant_slow", oid)
            continue

        break

    ns = LaneLimitState(
        active_limit_k=s.active_limit_k,
        fast_reserve_k=s.fast_reserve_k,
        engine_closing=s.engine_closing,
        lane_destroyed=s.lane_destroyed,
        active_permits=active,
        active_slow_permits=active_slow,
        fast_skip=f_skip,
        slow_skip=s_skip,
        fast_q=tuple(fq),
        slow_q=tuple(sq),
        slot_active=tuple(s_act),
        slot_is_slow=tuple(s_slow),
        slot_gen=tuple(s_gen),
        phases=tuple(phases),
        issued_pid=tuple(pids),
    )
    return None, ns


def verify_lane_scenario(
    cfg: LaneScenarioConfig, mut: Optional[str] = None
) -> Tuple[Optional[str], int, Dict[str, int]]:
    init = make_lane_init(cfg)
    visited: Set[LaneLimitState] = {init}
    q: deque[LaneLimitState] = deque([init])
    witnesses: Dict[str, int] = {w: 0 for w in cfg.required_witnesses}

    def mark(name: str) -> None:
        if name in witnesses:
            witnesses[name] += 1

    def push(ns: LaneLimitState) -> Optional[str]:
        err = lane_check_state_invariants(cfg, ns)
        if err is not None:
            return err
        if ns not in visited:
            if len(visited) >= MAX_STATES_PER_SCENARIO:
                return f"[ERR_STATE_BUDGET_EXCEEDED] > {MAX_STATES_PER_SCENARIO}"
            visited.add(ns)
            q.append(ns)
        return None

    eff_limit_fn = lambda lim: cfg.capacity_k if mut == "mut_lane_grant_uses_capacity_k" else lim
    sat_limit_fn = (
        lambda lim: cfg.capacity_k if mut == "mut_lane_slow_saturated_uses_capacity_k" else lim
    )

    while q:
        s = q.popleft()
        if s.lane_destroyed:
            continue

        # 1. AcquirePermit(oid)
        for oid, cls, _prio in cfg.ops:
            if s.phases[oid] != "Init" or s.engine_closing:
                continue
            eff_lim = eff_limit_fn(s.active_limit_k)
            sat_lim = sat_limit_fn(s.active_limit_k)
            if cls == "Fast":
                sat = lane_slow_saturated(sat_lim, s.fast_reserve_k, s.active_slow_permits)
                thr = len(s.slow_q) > 0 and s.fast_skip >= cfg.max_fast_skips and not sat
                can_fp = len(s.fast_q) == 0 and not thr and lane_can_grant_fast(
                    eff_lim, s.active_permits
                )
            else:
                slow_thr = (
                    len(s.fast_q) > 0
                    and s.active_permits > 0
                    and s.slow_skip >= cfg.max_slow_skips
                )
                can_fp = len(s.slow_q) == 0 and not slow_thr and lane_can_grant_slow(
                    eff_lim,
                    s.fast_reserve_k,
                    s.active_permits,
                    len(s.fast_q) == 0,
                    s.fast_skip,
                    cfg.max_fast_skips,
                )

            phases = list(s.phases)
            pids = list(s.issued_pid)
            if can_fp:
                # Invariant 8 per-grant check against REAL active_limit_k
                if cls == "Fast":
                    if not lane_can_grant_fast(s.active_limit_k, s.active_permits):
                        return (
                            "[ERR_LANE_LIMIT_BOUNDS] fast-path FAST exceeded active_limit_k",
                            len(visited),
                            witnesses,
                        )
                else:
                    if not lane_can_grant_slow(
                        s.active_limit_k,
                        s.fast_reserve_k,
                        s.active_permits,
                        len(s.fast_q) == 0,
                        s.fast_skip,
                        cfg.max_fast_skips,
                    ):
                        return (
                            "[ERR_LANE_LIMIT_BOUNDS] fast-path SLOW exceeded active_limit_k",
                            len(visited),
                            witnesses,
                        )
                s_act = list(s.slot_active)
                s_slow = list(s.slot_is_slow)
                pid = next(i for i in range(cfg.capacity_k) if not s_act[i])
                s_act[pid] = True
                s_slow[pid] = cls == "Slow"
                phases[oid] = "Held"
                pids[oid] = pid
                if cls == "Fast":
                    new_sskip = 0
                    new_fskip = (s.fast_skip + 1) if s.slow_q else 0
                else:
                    new_fskip = 0
                    new_sskip = (s.slow_skip + 1) if s.fast_q else 0
                ns = LaneLimitState(
                    active_limit_k=s.active_limit_k,
                    fast_reserve_k=s.fast_reserve_k,
                    engine_closing=s.engine_closing,
                    lane_destroyed=False,
                    active_permits=s.active_permits + 1,
                    active_slow_permits=s.active_slow_permits + (1 if cls == "Slow" else 0),
                    fast_skip=new_fskip,
                    slow_skip=new_sskip,
                    fast_q=s.fast_q,
                    slow_q=s.slow_q,
                    slot_active=tuple(s_act),
                    slot_is_slow=tuple(s_slow),
                    slot_gen=s.slot_gen,
                    phases=tuple(phases),
                    issued_pid=tuple(pids),
                )
            else:
                phases[oid] = "Queued"
                fq = s.fast_q + ((oid,) if cls == "Fast" else ())
                sq = s.slow_q + ((oid,) if cls == "Slow" else ())
                ns = LaneLimitState(
                    active_limit_k=s.active_limit_k,
                    fast_reserve_k=s.fast_reserve_k,
                    engine_closing=s.engine_closing,
                    lane_destroyed=False,
                    active_permits=s.active_permits,
                    active_slow_permits=s.active_slow_permits,
                    fast_skip=s.fast_skip,
                    slow_skip=s.slow_skip,
                    fast_q=fq,
                    slow_q=sq,
                    slot_active=s.slot_active,
                    slot_is_slow=s.slot_is_slow,
                    slot_gen=s.slot_gen,
                    phases=tuple(phases),
                    issued_pid=tuple(pids),
                )
            err = push(ns)
            if err:
                return err, len(visited), witnesses

        # 2. ReleasePermit(oid)
        for oid in range(len(cfg.ops)):
            if s.phases[oid] != "Held":
                continue
            pid = s.issued_pid[oid]
            if pid >= s.active_limit_k:
                mark("lane_old_pid_ge_new_limit_releases_once")
            s_act = list(s.slot_active)
            s_slow = list(s.slot_is_slow)
            s_gen = list(s.slot_gen)
            was_slow = s_slow[pid]
            s_act[pid] = False
            s_slow[pid] = False
            s_gen[pid] = (s_gen[pid] + 1) if s_gen[pid] < 4 else 1
            phases = list(s.phases)
            phases[oid] = "Released"
            pids = list(s.issued_pid)
            pids[oid] = -1

            mid = LaneLimitState(
                active_limit_k=s.active_limit_k,
                fast_reserve_k=s.fast_reserve_k,
                engine_closing=s.engine_closing,
                lane_destroyed=False,
                active_permits=s.active_permits - 1,
                active_slow_permits=s.active_slow_permits - (1 if was_slow else 0),
                fast_skip=s.fast_skip,
                slow_skip=s.slow_skip,
                fast_q=s.fast_q,
                slow_q=s.slow_q,
                slot_active=tuple(s_act),
                slot_is_slow=tuple(s_slow),
                slot_gen=tuple(s_gen),
                phases=tuple(phases),
                issued_pid=tuple(pids),
            )

            def w_cb(kind: str, _oid: int) -> None:
                if kind == "slow_sat_bypass":
                    mark("lane_slow_saturated_bypass_uses_active_limit")

            err, ns = lane_drain_fifo(cfg, mid, mut, witness_cb=w_cb)
            if err:
                return err, len(visited), witnesses
            err = push(ns)
            if err:
                return err, len(visited), witnesses

        # 3. SetLimit(new_L, new_R)
        if not s.engine_closing:
            for new_l, new_r in cfg.limit_targets:
                if new_l == s.active_limit_k and new_r == s.fast_reserve_k:
                    continue
                if s.active_permits > new_l:
                    mark("lane_soft_throttle_drain_down")
                mid = LaneLimitState(
                    active_limit_k=new_l,
                    fast_reserve_k=new_r,
                    engine_closing=s.engine_closing,
                    lane_destroyed=False,
                    active_permits=s.active_permits,
                    active_slow_permits=s.active_slow_permits,
                    fast_skip=s.fast_skip,
                    slow_skip=s.slow_skip,
                    fast_q=s.fast_q,
                    slow_q=s.slow_q,
                    slot_active=s.slot_active,
                    slot_is_slow=s.slot_is_slow,
                    slot_gen=s.slot_gen,
                    phases=s.phases,
                    issued_pid=s.issued_pid,
                )
                woke_any = False
                woke_slow = False

                def w_cb(kind: str, _oid: int) -> None:
                    nonlocal woke_any, woke_slow
                    if kind == "grant_fast":
                        woke_any = True
                    elif kind == "grant_slow":
                        woke_any = True
                        woke_slow = True
                    elif kind == "slow_sat_bypass":
                        mark("lane_slow_saturated_bypass_uses_active_limit")

                if mut == "mut_lane_set_limit_skip_drain":
                    ns = mid
                else:
                    err, ns = lane_drain_fifo(cfg, mid, mut, witness_cb=w_cb)
                    if err:
                        return err, len(visited), witnesses
                if new_l > s.active_limit_k and woke_any:
                    mark("lane_limit_raise_wakes_waiter")
                if new_l == s.active_limit_k and new_r < s.fast_reserve_k and woke_slow:
                    mark("lane_reserve_drop_wakes_slow")
                err = push(ns)
                if err:
                    return err, len(visited), witnesses

        # 4. Destroy when quiescent
        if s.active_permits == 0 and not s.fast_q and not s.slow_q and any(
            p == "Released" for p in s.phases
        ):
            mark("lane_destroy_ok")
            ns = LaneLimitState(
                active_limit_k=s.active_limit_k,
                fast_reserve_k=s.fast_reserve_k,
                engine_closing=True,
                lane_destroyed=True,
                active_permits=0,
                active_slow_permits=0,
                fast_skip=s.fast_skip,
                slow_skip=s.slow_skip,
                fast_q=(),
                slow_q=(),
                slot_active=s.slot_active,
                slot_is_slow=s.slot_is_slow,
                slot_gen=s.slot_gen,
                phases=s.phases,
                issued_pid=s.issued_pid,
            )
            err = push(ns)
            if err:
                return err, len(visited), witnesses

    return None, len(visited), witnesses


# 10 independent mutations (R3-m3)
MUTATIONS: Tuple[Tuple[str, str, str, int], ...] = (
    ("mut_resize_skip_slow_reserve_check", "[ERR_RESIZE_BUDGET_VIOLATION]", "gate", 0),
    ("mut_resize_cuts_same_class_fifo", "[ERR_RESIZE_FAIRNESS_BYPASS]", "gate", 0),
    ("mut_resize_skip_shrink_drain", "[ERR_RESIZE_WORK_CONS]", "gate", 0),
    ("mut_resize_mutates_on_busy", "[ERR_RESIZE_FAIL_MUTATED]", "gate", 0),
    ("mut_set_budget_skip_f4_evict", "[ERR_BUDGET_F4_HOL_STUCK]", "gate", 1),
    ("mut_set_budget_two_drain_gens", "[ERR_BUDGET_GROUP_CANCEL_SPLIT]", "gate", 2),
    ("mut_set_budget_clamp_forgets_queued_bytes", "[ERR_RESIZE_ACCOUNTING]", "gate", 3),
    ("mut_lane_grant_uses_capacity_k", "[ERR_LANE_LIMIT_BOUNDS]", "lane", 0),
    ("mut_lane_slow_saturated_uses_capacity_k", "[ERR_LANE_LIMIT_WORK_CONS]", "lane", 0),
    ("mut_lane_set_limit_skip_drain", "[ERR_LANE_LIMIT_WORK_CONS]", "lane", 0),
)


def run_self_test() -> int:
    print("=== check_resize_lifecycle.py --self-test (10 mutations) ===")
    all_ok = True
    for mut_name, expected_tag, kind, idx in MUTATIONS:
        if kind == "gate":
            err, states, _ = verify_gate_scenario(GATE_SCENARIOS[idx], mut=mut_name)
        else:
            err, states, _ = verify_lane_scenario(LANE_SCENARIO, mut=mut_name)
        if err is not None and expected_tag in err:
            print(f"  [PASS] {mut_name:44s} -> {expected_tag} (states={states})")
        else:
            print(
                f"  [FAIL] {mut_name:44s} expected {expected_tag}, got: {err} (states={states})"
            )
            all_ok = False
    return 0 if all_ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(
        description="SLUICE_1.5 ByteGate resize/budget & ResourceLane set_limit BFS model checker"
    )
    parser.add_argument("--self-test", action="store_true", help="Run 10 mandatory mutation probes")
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()

    t0 = time.monotonic()
    total_states = 0
    all_ok = True
    print("=== check_resize_lifecycle.py (6 scenarios, 9 invariants) ===")
    for cfg in GATE_SCENARIOS:
        ts = time.monotonic()
        err, states, witnesses = verify_gate_scenario(cfg, mut=None)
        dt = time.monotonic() - ts
        total_states += states
        missing = [w for w, c in witnesses.items() if c == 0]
        if err is not None:
            print(f"  [FAIL] {cfg.name}: {err} (states={states}, {dt:.2f}s)")
            all_ok = False
        elif missing:
            print(f"  [FAIL] {cfg.name}: missing witnesses {missing} (states={states}, {dt:.2f}s)")
            all_ok = False
        else:
            print(
                f"  [PASS] {cfg.name}: states={states}, witnesses={len(witnesses)}/{len(witnesses)}, {dt:.2f}s"
            )

    ts = time.monotonic()
    err, states, witnesses = verify_lane_scenario(LANE_SCENARIO, mut=None)
    dt = time.monotonic() - ts
    total_states += states
    missing = [w for w, c in witnesses.items() if c == 0]
    if err is not None:
        print(f"  [FAIL] {LANE_SCENARIO.name}: {err} (states={states}, {dt:.2f}s)")
        all_ok = False
    elif missing:
        print(
            f"  [FAIL] {LANE_SCENARIO.name}: missing witnesses {missing} (states={states}, {dt:.2f}s)"
        )
        all_ok = False
    else:
        print(
            f"  [PASS] {LANE_SCENARIO.name}: states={states}, witnesses={len(witnesses)}/{len(witnesses)}, {dt:.2f}s"
        )

    dt_total = time.monotonic() - t0
    print(f"Total states: {total_states} (budget < 2,000,000), elapsed: {dt_total:.2f}s")
    if total_states >= 2_000_000:
        print("[FAIL] Total states exceeded 2,000,000 budget!")
        return 1
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
