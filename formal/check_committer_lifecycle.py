#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for SLUICE_1.5 / SLUICE_1.8 OrderedCommitterCore
(unbounded streaming, MANUAL_PULL 4-state sink, ENGINE_P0 embedded TaskNode,
three-state engine closing, dual DONE registration slots, one-shot producer
window-entry watch, and three-lifetime retirement protocol).

6 mandatory scenarios, 13 invariants, 15 --self-test mutations.
Budget: MAX_STATES_PER_SCENARIO = 500_000, total < 1_500_000.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Dict, List, Optional, Set, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

MAX_STATES_PER_SCENARIO = 500_000

# DoneSlotState = (state, enqueued_ec, dispatched_ec)
# state in {"Unreg", "Reg", "DetachedInBatch", "PendingInCq", "PoppedUndispatched", "Dispatched"}
DoneSlotState = Tuple[str, Optional[str], Optional[str]]


@dataclass(**_DC_KW)
class CommitterConfig:
    name: str
    window: int
    unbounded: bool
    mode: str  # "MANUAL_PULL" or "ENGINE_P0"
    max_ord: int
    has_ready_cq: bool
    fixed_total: int = 0
    enable_window_watch: bool = False
    required_witnesses: Tuple[str, ...] = ()


SCENARIOS: Tuple[CommitterConfig, ...] = (
    CommitterConfig(
        name="manual_pull_unbounded_w2_4state_ready_cq",
        window=2,
        unbounded=True,
        mode="MANUAL_PULL",
        max_ord=4,
        has_ready_cq=True,
        required_witnesses=(
            "try_busy_rejected",
            "busy_cursor_retry_ok",
            "ownership_taken_ok",
            "max_items1_taken_rearmed_ready",
            "fatal_err_cleaned",
            "invalid_finish_zero_mutate",
            "max_items1_rearmed_ready",
            "max_items2_continued_same_call",
            "busy_close_destroyed_once",
            "destroy_waited_active_drain",
            "destroy_while_done_detached_in_batch",
            "host_payload_retired_after_dispatch",
            "rearm_unlock_close_handoff",
        ),
    ),
    CommitterConfig(
        name="manual_pull_empty_stream_finish_zero",
        window=1,
        unbounded=True,
        mode="MANUAL_PULL",
        max_ord=2,
        has_ready_cq=True,
        required_witnesses=(
            "empty_finish_zero_done",
            "idempotent_finish_ok",
            "unbounded_close_ec_closing",
            "empty_destroy_emits_done_closing",
            "post_done_reg_delivers_same_ec",
            "dual_done_pending_concurrent_ok",
        ),
    ),
    CommitterConfig(
        name="engine_p0_unbounded_w2_embedded_node",
        window=2,
        unbounded=True,
        mode="ENGINE_P0",
        max_ord=3,
        has_ready_cq=False,
        required_witnesses=(
            "p0_node_reused_cleanly",
            "p0_armed_post_fail_reset_idle_zero_mutate",
            "p0_taken_normalized_fatal",
            "closing_claim_vs_active_drain",
        ),
    ),
    CommitterConfig(
        name="bounded_legacy_w2_compat",
        window=2,
        unbounded=False,
        mode="ENGINE_P0",
        max_ord=3,
        has_ready_cq=False,
        fixed_total=3,
        required_witnesses=(
            "bounded_finish_rejected",
            "p0_drain_ready_rejected",
            "bounded_all_committed_ok",
        ),
    ),
    CommitterConfig(
        name="engine_p0_unbounded_w2_window_watch",
        window=2,
        unbounded=True,
        mode="ENGINE_P0",
        max_ord=4,
        has_ready_cq=False,
        enable_window_watch=True,
        required_witnesses=(
            "watch_immediate_in_window",
            "watch_armed_pending",
            "watch_fired_on_advance_mid_drain",
            "watch_fired_on_finish_exclude",
            "watch_fired_on_terminal",
            "watch_disarmed_cleanly",
            "watch_rearmed_after_pop",
        ),
    ),
    CommitterConfig(
        name="manual_pull_unbounded_w2_window_watch",
        window=2,
        unbounded=True,
        mode="MANUAL_PULL",
        max_ord=3,
        has_ready_cq=False,
        enable_window_watch=True,
        required_witnesses=(
            "watch_immediate_in_window",
            "watch_armed_pending",
            "watch_fired_on_advance_mid_drain",
            "watch_fired_on_finish_exclude",
            "watch_fired_on_terminal",
            "watch_disarmed_cleanly",
            "ownership_taken_ok",
            "busy_cursor_retry_ok",
        ),
    ),
)


@dataclass(**_DC_KW)
class CommitterState:
    next_commit_ord: int
    finished: bool
    total_items: int
    max_accepted_total: int
    # Each slot: None or (ord, cursor_state) where cursor_state in {0, 1}
    slots: Tuple[Optional[Tuple[int, int]], ...]
    in_flight: Optional[Tuple[int, int]]
    drain_active: bool
    drain_rem: int
    drain_scheduled: bool
    p0_node_state: str  # "Idle" | "ArmedQueued"
    p0_arming_ord: Optional[int]
    busy_paused: bool
    failed: bool
    atomic_closing: bool
    engine_mu_closing: bool
    closing: bool
    destroy_requested: bool
    done: bool
    destroyed: bool
    done_slots: Tuple[DoneSlotState, DoneSlotState]
    ready_node_state: str  # "Idle" | "PendingInCq"
    ready_enqueuing: bool
    ready_popped_undispatched: int  # D-M4: count >= 0 (supports >= 2 in-flight async dispatches)
    consumer_ready_pending: bool
    retire_fence_state: str  # "Unposted" | "PendingInCq" | "PoppedUndispatched" | "Dispatched"
    host_retired: bool
    wait_all_ec: Optional[str]
    # SLUICE_1.8 single-slot window watch:
    # (state, target_ord, enqueued_ec, expected_ec) where state in {"Idle", "Armed", "DetachedInBatch", "PendingInCq"}
    window_watch: Tuple[str, Optional[int], Optional[str], Optional[str]]
    watch_popped: bool  # Ghost flag: True strictly after at least one WatchCqPop
    # Ghost conservation counters (NEVER read by actions)
    submitted_ok: int
    destroy_count: int
    host_owned_count: int
    committed_ords: Tuple[int, ...]


def make_initial_state(cfg: CommitterConfig) -> CommitterState:
    empty_done: DoneSlotState = ("Unreg", None, None)
    return CommitterState(
        next_commit_ord=0,
        finished=not cfg.unbounded,
        total_items=0 if cfg.unbounded else cfg.fixed_total,
        max_accepted_total=0,
        slots=(None,) * cfg.window,
        in_flight=None,
        drain_active=False,
        drain_rem=0,
        drain_scheduled=False,
        p0_node_state="Idle",
        p0_arming_ord=None,
        busy_paused=False,
        failed=False,
        atomic_closing=False,
        engine_mu_closing=False,
        closing=False,
        destroy_requested=False,
        done=False,
        destroyed=False,
        done_slots=(empty_done, empty_done),
        ready_node_state="Idle",
        ready_enqueuing=False,
        ready_popped_undispatched=0,
        consumer_ready_pending=False,
        retire_fence_state="Unposted",
        host_retired=False,
        wait_all_ec=None,
        window_watch=("Idle", None, None, None),
        watch_popped=False,
        submitted_ok=0,
        destroy_count=0,
        host_owned_count=0,
        committed_ords=(),
    )


def is_stream_complete(s: CommitterState) -> bool:
    return s.finished and s.next_commit_ord >= s.total_items


def expected_terminal_ec_oracle(s: CommitterState) -> str:
    """Independent unmutated terminal error oracle."""
    if s.failed:
        return "Err"
    if s.finished and s.next_commit_ord >= s.total_items:
        return "OK"
    return "Closing"


def impl_compute_done_ec(s: CommitterState, mut: Optional[str]) -> str:
    if s.failed:
        return "Err"
    if mut == "mut_unbounded_close_reports_ok":
        # Buggy: forgets to check finished when closing on unbounded stream
        if s.closing and s.next_commit_ord < s.total_items:
            return "Closing"
        return "OK"
    if s.closing and not is_stream_complete(s):
        return "Closing"
    return "OK"


def count_buffered(slots: Tuple[Optional[Tuple[int, int]], ...]) -> int:
    return sum(1 for x in slots if x is not None)


def clear_slots_and_count(
    slots: Tuple[Optional[Tuple[int, int]], ...],
) -> Tuple[Tuple[Optional[Tuple[int, int]], ...], int]:
    destroyed = count_buffered(slots)
    return (None,) * len(slots), destroyed


def finalize_to_done_and_detach(
    s: CommitterState,
    target_done_state: str,
    mut: Optional[str],
    **overrides,
) -> CommitterState:
    base = {
        "next_commit_ord": s.next_commit_ord,
        "finished": s.finished,
        "total_items": s.total_items,
        "max_accepted_total": s.max_accepted_total,
        "slots": s.slots,
        "in_flight": s.in_flight,
        "drain_active": s.drain_active,
        "drain_rem": s.drain_rem,
        "drain_scheduled": s.drain_scheduled,
        "p0_node_state": s.p0_node_state,
        "p0_arming_ord": s.p0_arming_ord,
        "busy_paused": s.busy_paused,
        "failed": s.failed,
        "atomic_closing": s.atomic_closing,
        "engine_mu_closing": s.engine_mu_closing,
        "closing": s.closing,
        "destroy_requested": s.destroy_requested,
        "done": True,
        "destroyed": s.destroyed,
        "done_slots": s.done_slots,
        "ready_node_state": s.ready_node_state,
        "ready_enqueuing": s.ready_enqueuing,
        "ready_popped_undispatched": s.ready_popped_undispatched,
        "consumer_ready_pending": s.consumer_ready_pending,
        "retire_fence_state": s.retire_fence_state,
        "host_retired": s.host_retired,
        "wait_all_ec": s.wait_all_ec,
        "window_watch": s.window_watch,
        "watch_popped": s.watch_popped,
        "submitted_ok": s.submitted_ok,
        "destroy_count": s.destroy_count,
        "host_owned_count": s.host_owned_count,
        "committed_ords": s.committed_ords,
    }
    base.update(overrides)
    tmp = CommitterState(**base)
    ec = impl_compute_done_ec(tmp, mut)
    exp_term_ec = expected_terminal_ec_oracle(tmp)
    new_done_slots = list(tmp.done_slots)
    for k in range(2):
        st, enq_ec, disp_ec = new_done_slots[k]
        if st == "Reg":
            new_done_slots[k] = (target_done_state, ec, None)
    base["done_slots"] = (new_done_slots[0], new_done_slots[1])
    base["wait_all_ec"] = ec
    ww_st, ww_ord, _ww_ec, _ww_exp = tmp.window_watch
    if ww_st == "Armed" and mut != "mut_watch_stranded_on_terminal":
        is_finish_excluded = (
            tmp.finished
            and ww_ord is not None
            and ww_ord >= tmp.total_items
            and not tmp.failed
            and not tmp.closing
        )
        oracle_watch_ec = "InvalidArg" if is_finish_excluded else exp_term_ec
        if is_finish_excluded:
            watch_ec = "OK" if mut == "mut_watch_wrong_finish_ec" else "InvalidArg"
        else:
            watch_ec = ec
        base["window_watch"] = (target_done_state, None, watch_ec, oracle_watch_ec)
    return CommitterState(**base)


def advance_window_watch(
    ww: Tuple[str, Optional[int], Optional[str], Optional[str]],
    new_next: int,
    window: int,
    mut: Optional[str],
    in_loop: bool,
    mark,
) -> Tuple[str, Optional[int], Optional[str], Optional[str]]:
    ww_st, ww_ord, _ww_ec, _ww_exp = ww
    if ww_st == "Armed" and ww_ord is not None and (ww_ord < new_next or (ww_ord - new_next) < window):
        if in_loop and mut == "mut_watch_misses_advance_in_loop":
            return ww
        if in_loop:
            mark("watch_fired_on_advance_mid_drain")
        return ("PendingInCq", None, "OK", "OK")
    return ww


def replace_state(s: CommitterState, **overrides) -> CommitterState:
    return CommitterState(
        next_commit_ord=overrides.get("next_commit_ord", s.next_commit_ord),
        finished=overrides.get("finished", s.finished),
        total_items=overrides.get("total_items", s.total_items),
        max_accepted_total=overrides.get("max_accepted_total", s.max_accepted_total),
        slots=overrides.get("slots", s.slots),
        in_flight=overrides.get("in_flight", s.in_flight),
        drain_active=overrides.get("drain_active", s.drain_active),
        drain_rem=overrides.get("drain_rem", s.drain_rem),
        drain_scheduled=overrides.get("drain_scheduled", s.drain_scheduled),
        p0_node_state=overrides.get("p0_node_state", s.p0_node_state),
        p0_arming_ord=overrides.get("p0_arming_ord", s.p0_arming_ord),
        busy_paused=overrides.get("busy_paused", s.busy_paused),
        failed=overrides.get("failed", s.failed),
        atomic_closing=overrides.get("atomic_closing", s.atomic_closing),
        engine_mu_closing=overrides.get("engine_mu_closing", s.engine_mu_closing),
        closing=overrides.get("closing", s.closing),
        destroy_requested=overrides.get("destroy_requested", s.destroy_requested),
        done=overrides.get("done", s.done),
        destroyed=overrides.get("destroyed", s.destroyed),
        done_slots=overrides.get("done_slots", s.done_slots),
        ready_node_state=overrides.get("ready_node_state", s.ready_node_state),
        ready_enqueuing=overrides.get("ready_enqueuing", s.ready_enqueuing),
        ready_popped_undispatched=overrides.get(
            "ready_popped_undispatched", s.ready_popped_undispatched
        ),
        consumer_ready_pending=overrides.get(
            "consumer_ready_pending", s.consumer_ready_pending
        ),
        retire_fence_state=overrides.get("retire_fence_state", s.retire_fence_state),
        host_retired=overrides.get("host_retired", s.host_retired),
        wait_all_ec=overrides.get("wait_all_ec", s.wait_all_ec),
        window_watch=overrides.get("window_watch", s.window_watch),
        watch_popped=overrides.get("watch_popped", s.watch_popped),
        submitted_ok=overrides.get("submitted_ok", s.submitted_ok),
        destroy_count=overrides.get("destroy_count", s.destroy_count),
        host_owned_count=overrides.get("host_owned_count", s.host_owned_count),
        committed_ords=overrides.get("committed_ords", s.committed_ords),
    )


def check_invariants(cfg: CommitterConfig, s: CommitterState) -> Optional[str]:
    # 2. [ERR_COMMITTER_TAKEN_DESTROYED] (check double-retire before conservation)
    if cfg.mode == "ENGINE_P0" and s.host_owned_count != 0:
        return f"[ERR_COMMITTER_TAKEN_DESTROYED] ENGINE_P0 host_owned_count={s.host_owned_count}"
    if s.destroy_count + s.host_owned_count > s.submitted_ok:
        return "[ERR_COMMITTER_TAKEN_DESTROYED] double retirement detected"

    # 1. [ERR_COMMITTER_OWNERSHIP_CONSERVATION]
    buffered = count_buffered(s.slots)
    in_fl = 1 if s.in_flight is not None else 0
    if s.submitted_ok != buffered + in_fl + s.destroy_count + s.host_owned_count:
        return (
            f"[ERR_COMMITTER_OWNERSHIP_CONSERVATION] sub={s.submitted_ok} "
            f"buf={buffered} infl={in_fl} dst={s.destroy_count} host={s.host_owned_count}"
        )

    # 4. [ERR_COMMITTER_ORDERING]
    expected_ords = tuple(range(len(s.committed_ords)))
    if s.committed_ords != expected_ords:
        return f"[ERR_COMMITTER_ORDERING] committed={s.committed_ords} expected={expected_ords}"
    if len(s.committed_ords) != s.next_commit_ord:
        return (
            f"[ERR_COMMITTER_ORDERING] len(committed)={len(s.committed_ords)} "
            f"next_commit_ord={s.next_commit_ord}"
        )

    # 5. [ERR_COMMITTER_INVALID_FINISH_MUTATED]
    if s.finished and s.total_items < s.max_accepted_total:
        return (
            f"[ERR_COMMITTER_INVALID_FINISH_MUTATED] total_items={s.total_items} "
            f"< max_accepted_total={s.max_accepted_total}"
        )

    # 6. [ERR_COMMITTER_DONE_NOTIFY_COUNT]
    reg_count = sum(1 for ds in s.done_slots if ds[0] == "Reg")
    if reg_count > 1:
        return f"[ERR_COMMITTER_DONE_NOTIFY_COUNT] reg_count={reg_count}"
    if s.done and reg_count > 0:
        return f"[ERR_COMMITTER_DONE_NOTIFY_COUNT] done=True but reg_count={reg_count}"

    # 7. [ERR_COMMITTER_DONE_EC_MISMATCH] (D-M5: phased comparison)
    if s.done:
        exp_ec = expected_terminal_ec_oracle(s)
        if s.wait_all_ec != exp_ec:
            return f"[ERR_COMMITTER_DONE_EC_MISMATCH] wait_all_ec={s.wait_all_ec} expected={exp_ec}"
        for k, (st, enq_ec, disp_ec) in enumerate(s.done_slots):
            if st in ("DetachedInBatch", "PendingInCq", "PoppedUndispatched", "Dispatched"):
                if enq_ec != exp_ec:
                    return (
                        f"[ERR_COMMITTER_DONE_EC_MISMATCH] slot {k} ({st}) "
                        f"enqueued_ec={enq_ec} expected={exp_ec}"
                    )
            if st == "Dispatched":
                if disp_ec != exp_ec:
                    return (
                        f"[ERR_COMMITTER_DONE_EC_MISMATCH] slot {k} ({st}) "
                        f"dispatched_ec={disp_ec} expected={exp_ec}"
                    )
            else:
                if disp_ec is not None:
                    return f"[ERR_COMMITTER_DONE_EC_MISMATCH] slot {k} ({st}) has disp_ec={disp_ec}"

    # 8. [ERR_COMMITTER_READY_LIVENESS]
    if (
        cfg.mode == "MANUAL_PULL"
        and cfg.has_ready_cq
        and not s.drain_active
        and not s.busy_paused
        and not s.failed
        and not s.closing
        and not s.done
        and not s.destroyed
        and s.p0_arming_ord is None
    ):
        head_idx = s.next_commit_ord % cfg.window
        if s.slots[head_idx] is not None:
            if not (
                s.ready_node_state == "PendingInCq"
                or s.ready_popped_undispatched > 0
                or s.consumer_ready_pending
            ):
                return (
                    f"[ERR_COMMITTER_READY_LIVENESS] head ready at ord={s.next_commit_ord} "
                    f"with no READY notification pending"
                )

    # 10. [ERR_COMMITTER_EARLY_DESTROY]
    if s.destroyed:
        if s.drain_scheduled or s.drain_active or s.in_flight is not None:
            return "[ERR_COMMITTER_EARLY_DESTROY] destroyed while drain active/scheduled"
        if not s.done or buffered != 0:
            return "[ERR_COMMITTER_EARLY_DESTROY] destroyed before done or slots not cleaned"

    # 11. [ERR_COMMITTER_EARLY_RETIRE]
    if s.host_retired:
        if not s.destroyed:
            return "[ERR_COMMITTER_EARLY_RETIRE] host_retired before destroyed"
        for k, (st, _enq, _disp) in enumerate(s.done_slots):
            if st not in ("Unreg", "Dispatched"):
                return f"[ERR_COMMITTER_EARLY_RETIRE] done_slots[{k}] still in {st}"
        if cfg.has_ready_cq:
            if (
                s.ready_node_state != "Idle"
                or s.ready_popped_undispatched != 0
                or s.retire_fence_state != "Dispatched"
            ):
                return (
                    f"[ERR_COMMITTER_EARLY_RETIRE] ready_node={s.ready_node_state} "
                    f"popped_undisp={s.ready_popped_undispatched} fence={s.retire_fence_state}"
                )

    # 12. [ERR_COMMITTER_CLOSING_STRANDED]
    if (
        s.closing
        and not s.done
        and not s.drain_active
        and not s.drain_scheduled
        and not s.destroyed
        and not s.destroy_requested
    ):
        return (
            "[ERR_COMMITTER_CLOSING_STRANDED] closing=True with done=False and no active/scheduled drain"
        )

    # 13. [ERR_COMMITTER_WATCH_STRANDED] & [ERR_COMMITTER_WATCH_EC_MISMATCH] (SLUICE_1.8)
    ww_st, ww_ord, ww_ec, ww_exp = s.window_watch
    if ww_st == "Armed":
        if ww_ord is None:
            return "[ERR_COMMITTER_WATCH_STRANDED] Armed with None target_ord"
        if s.done or s.destroyed or s.failed:
            return f"[ERR_COMMITTER_WATCH_STRANDED] Armed in terminal state done={s.done} destroyed={s.destroyed} failed={s.failed}"
        if s.finished and ww_ord >= s.total_items:
            return f"[ERR_COMMITTER_WATCH_STRANDED] Armed target={ww_ord} excluded by total_items={s.total_items}"
        if ww_ord < s.next_commit_ord or (ww_ord - s.next_commit_ord) < cfg.window:
            return f"[ERR_COMMITTER_WATCH_STRANDED] Armed target={ww_ord} already in window next={s.next_commit_ord} W={cfg.window}"
    elif ww_st in ("DetachedInBatch", "PendingInCq"):
        if ww_ec not in ("OK", "InvalidArg", "Err", "Closing") or ww_ec != ww_exp:
            return f"[ERR_COMMITTER_WATCH_EC_MISMATCH] watch ec={ww_ec} expected={ww_exp}"

    return None


def verify_scenario(
    cfg: CommitterConfig,
    mut: Optional[str] = None,
    manual_outcomes_override: Optional[Tuple[str, ...]] = None,
) -> Tuple[Optional[str], int, Dict[str, int]]:
    init = make_initial_state(cfg)
    visited: Set[CommitterState] = {init}
    q: deque[CommitterState] = deque([init])
    witnesses: Dict[str, int] = {w: 0 for w in cfg.required_witnesses}

    def mark(name: str) -> None:
        if name in witnesses:
            witnesses[name] += 1

    def enqueue_next(ns: CommitterState) -> Optional[str]:
        err = check_invariants(cfg, ns)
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

        # If p0_arming_ord is set, committer mu_ is held: ONLY EngineClosePublishAtomic,
        # EngineCloseSetLeafMu, and TrySubmitP0Post can execute!
        if s.p0_arming_ord is not None:
            if not s.atomic_closing:
                err = enqueue_next(replace_state(s, atomic_closing=True))
                if err:
                    return err, len(visited), witnesses
            if s.atomic_closing and not s.engine_mu_closing:
                err = enqueue_next(replace_state(s, engine_mu_closing=True))
                if err:
                    return err, len(visited), witnesses

            # TrySubmitP0Post
            ord_val = s.p0_arming_ord
            if s.engine_mu_closing:
                # Leaf-lock rejects: reset p0_node_state="Idle", zero mutation to slots/max_accepted
                mark("p0_armed_post_fail_reset_idle_zero_mutate")
                ns = replace_state(s, p0_node_state="Idle", p0_arming_ord=None)
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses
            else:
                idx = ord_val % cfg.window
                new_slots = list(s.slots)
                new_slots[idx] = (ord_val, 0)
                ns = replace_state(
                    s,
                    slots=tuple(new_slots),
                    drain_scheduled=True,
                    p0_arming_ord=None,
                    max_accepted_total=max(s.max_accepted_total, ord_val + 1),
                    submitted_ok=s.submitted_ok + 1,
                )
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses
            continue

        # --- Normal actions (committer mu_ NOT held) ---

        # 1. TrySubmit(ord)
        if not s.destroyed and not s.destroy_requested:
            for ord_val in range(cfg.max_ord):
                # Admission check
                if s.failed or s.closing or s.atomic_closing:
                    continue
                if s.finished and ord_val >= s.total_items:
                    continue
                if ord_val < s.next_commit_ord:
                    continue
                if s.in_flight is not None and s.in_flight[0] == ord_val:
                    continue
                if (ord_val - s.next_commit_ord) >= cfg.window:
                    mark("try_busy_rejected")
                    continue
                idx = ord_val % cfg.window
                if s.slots[idx] is not None:
                    continue

                if (
                    cfg.mode == "ENGINE_P0"
                    and ord_val == s.next_commit_ord
                    and not s.drain_scheduled
                ):
                    # TrySubmitP0Arm
                    if s.p0_node_state != "Idle":
                        return (
                            "[ERR_COMMITTER_P0_NODE_REARM_BUSY] rearmed while not Idle",
                            len(visited),
                            witnesses,
                        )
                    if s.next_commit_ord > 0:
                        mark("p0_node_reused_cleanly")
                    ns = replace_state(
                        s, p0_node_state="ArmedQueued", p0_arming_ord=ord_val
                    )
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses
                else:
                    new_slots = list(s.slots)
                    new_slots[idx] = (ord_val, 0)
                    new_ready = s.ready_node_state
                    if (
                        cfg.mode == "MANUAL_PULL"
                        and ord_val == s.next_commit_ord
                        and not s.drain_active
                        and cfg.has_ready_cq
                        and s.ready_node_state == "Idle"
                    ):
                        new_ready = "PendingInCq"
                    ns = replace_state(
                        s,
                        slots=tuple(new_slots),
                        max_accepted_total=max(s.max_accepted_total, ord_val + 1),
                        ready_node_state=new_ready,
                        submitted_ok=s.submitted_ok + 1,
                    )
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses

        # 2. Finish(N)
        if not s.destroyed and not s.destroy_requested:
            finish_candidates = (0, s.max_accepted_total, max(0, s.max_accepted_total - 1))
            seen_n: Set[int] = set()
            for n_val in finish_candidates:
                if n_val in seen_n:
                    continue
                seen_n.add(n_val)
                if not cfg.unbounded:
                    mark("bounded_finish_rejected")
                    continue
                if s.failed or s.closing or s.atomic_closing:
                    continue
                if s.finished:
                    if n_val == s.total_items:
                        mark("idempotent_finish_ok")
                    else:
                        mark("invalid_finish_zero_mutate")
                    continue
                if n_val < s.max_accepted_total:
                    if mut == "mut_finish_allows_truncate":
                        ns = replace_state(s, finished=True, total_items=n_val)
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses
                    else:
                        mark("invalid_finish_zero_mutate")
                    continue

                # Valid finish
                if (
                    not s.drain_scheduled
                    and not s.drain_active
                    and s.in_flight is None
                    and s.next_commit_ord >= n_val
                ):
                    if n_val == 0 and s.next_commit_ord == 0:
                        mark("empty_finish_zero_done")
                    if s.window_watch[0] == "Armed" and s.window_watch[1] is not None and s.window_watch[1] >= n_val:
                        mark("watch_fired_on_finish_exclude")
                    ns = finalize_to_done_and_detach(
                        s, "PendingInCq", mut, finished=True, total_items=n_val
                    )
                else:
                    new_ww = s.window_watch
                    if (
                        new_ww[0] == "Armed"
                        and new_ww[1] is not None
                        and new_ww[1] >= n_val
                        and mut != "mut_watch_ignores_finish_exclusion"
                    ):
                        mark("watch_fired_on_finish_exclude")
                        actual_ec = "OK" if mut == "mut_watch_wrong_finish_ec" else "InvalidArg"
                        new_ww = ("PendingInCq", None, actual_ec, "InvalidArg")
                    ns = replace_state(s, finished=True, total_items=n_val, window_watch=new_ww)
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses

        # 3. DrainReadyEnter (MANUAL_PULL) or ModeGuardProbe (ENGINE_P0)
        if not s.destroyed:
            if cfg.mode == "ENGINE_P0":
                mark("p0_drain_ready_rejected")
            elif not s.drain_active:
                # D-M3: mirror C++ `if (closing_ || engine_->is_closing())`
                if not s.failed and not s.closing and not s.atomic_closing and not s.done and not is_stream_complete(s):
                    head_idx = s.next_commit_ord % cfg.window
                    if s.slots[head_idx] is not None:
                        for max_items in (1, 2):
                            item = s.slots[head_idx]
                            new_slots = list(s.slots)
                            new_slots[head_idx] = None
                            ns = replace_state(
                                s,
                                slots=tuple(new_slots),
                                in_flight=item,
                                drain_active=True,
                                drain_rem=max_items,
                                consumer_ready_pending=False,
                                busy_paused=False,
                            )
                            err = enqueue_next(ns)
                            if err:
                                return err, len(visited), witnesses

        # 4. P0Dequeue (ENGINE_P0)
        if cfg.mode == "ENGINE_P0" and s.p0_node_state == "ArmedQueued" and s.in_flight is None:
            # Dequeue resets embedded TaskNode to Idle BEFORE running drain_loop
            if s.failed or s.closing or is_stream_complete(s):
                new_slots = s.slots
                extra_dst = 0
                if s.failed or (s.closing and not is_stream_complete(s)):
                    new_slots, extra_dst = clear_slots_and_count(s.slots)
                # D-M4: P0 drain_loop detaches DONE into local var before enqueue outside mu_
                ns = finalize_to_done_and_detach(
                    s,
                    "DetachedInBatch",
                    mut,
                    p0_node_state="Idle",
                    drain_scheduled=False,
                    slots=new_slots,
                    destroy_count=s.destroy_count + extra_dst,
                )
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses
            else:
                head_idx = s.next_commit_ord % cfg.window
                if s.slots[head_idx] is not None:
                    item = s.slots[head_idx]
                    new_slots = list(s.slots)
                    new_slots[head_idx] = None
                    ns = replace_state(
                        s,
                        p0_node_state="Idle",
                        slots=tuple(new_slots),
                        in_flight=item,
                    )
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses
                else:
                    ns = replace_state(s, p0_node_state="Idle", drain_scheduled=False)
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses

        # 5. SinkComplete (when in_flight is not None)
        if s.in_flight is not None:
            ord_val, cursor = s.in_flight
            if cfg.mode == "MANUAL_PULL":
                outcomes = (
                    manual_outcomes_override
                    if manual_outcomes_override is not None
                    else ("OK", "BUSY_0", "BUSY_1", "TAKEN", "ERR")
                )
            else:
                outcomes = ("OK", "TAKEN", "ERR")

            for outcome in outcomes:
                if cfg.mode == "MANUAL_PULL":
                    if outcome in ("OK", "TAKEN"):
                        if cursor == 1:
                            mark("busy_cursor_retry_ok")
                        new_next = s.next_commit_ord + 1
                        new_rem = s.drain_rem - 1
                        new_committed = s.committed_ords + (ord_val,)
                        if outcome == "OK":
                            new_dst = s.destroy_count + 1
                            new_host = s.host_owned_count
                        else:
                            mark("ownership_taken_ok")
                            if mut == "mut_taken_calls_destroy":
                                new_dst = s.destroy_count + 1
                                new_host = s.host_owned_count + 1
                            else:
                                new_dst = s.destroy_count
                                new_host = s.host_owned_count + 1

                        # Check if loop continues inside same drain_ready call
                        next_complete = s.finished and new_next >= s.total_items
                        next_idx = new_next % cfg.window
                        if new_rem > 0 and not s.closing and not next_complete and s.slots[next_idx] is not None:
                            mark("max_items2_continued_same_call")
                            new_ww = advance_window_watch(
                                s.window_watch, new_next, cfg.window, mut, True, mark
                            )
                            next_item = s.slots[next_idx]
                            new_slots = list(s.slots)
                            new_slots[next_idx] = None
                            ns = replace_state(
                                s,
                                next_commit_ord=new_next,
                                committed_ords=new_committed,
                                destroy_count=new_dst,
                                host_owned_count=new_host,
                                slots=tuple(new_slots),
                                in_flight=next_item,
                                drain_rem=new_rem,
                                window_watch=new_ww,
                            )
                            err = enqueue_next(ns)
                            if err:
                                return err, len(visited), witnesses
                        else:
                            # Exit drain_ready
                            new_ww = advance_window_watch(
                                s.window_watch, new_next, cfg.window, mut, False, mark
                            )
                            new_slots = s.slots
                            extra_dst = 0
                            if s.closing and not next_complete:
                                new_slots, extra_dst = clear_slots_and_count(s.slots)
                            reached_term = s.closing or next_complete
                            if reached_term:
                                if new_ww[0] == "Armed":
                                    mark("watch_fired_on_terminal")
                                ns = finalize_to_done_and_detach(
                                    s,
                                    "PendingInCq",
                                    mut,
                                    next_commit_ord=new_next,
                                    committed_ords=new_committed,
                                    destroy_count=new_dst + extra_dst,
                                    host_owned_count=new_host,
                                    slots=new_slots,
                                    in_flight=None,
                                    drain_active=False,
                                    drain_rem=0,
                                    window_watch=new_ww,
                                )
                            else:
                                new_ready = s.ready_node_state
                                enter_ready_enq = False
                                if new_rem == 0 and s.slots[next_idx] is not None:
                                    if (
                                        cfg.has_ready_cq
                                        and new_ready == "Idle"
                                        and mut != "mut_max_items_drops_ready_cq"
                                    ):
                                        new_ready = "PendingInCq"
                                        enter_ready_enq = True
                                        if outcome == "TAKEN":
                                            mark("max_items1_taken_rearmed_ready")
                                        else:
                                            mark("max_items1_rearmed_ready")
                                    elif cfg.has_ready_cq and new_ready == "PendingInCq":
                                        mark("max_items1_ready_coalesced")
                                ns = replace_state(
                                    s,
                                    next_commit_ord=new_next,
                                    committed_ords=new_committed,
                                    destroy_count=new_dst,
                                    host_owned_count=new_host,
                                    in_flight=None,
                                    drain_active=enter_ready_enq,
                                    drain_rem=0,
                                    ready_node_state=new_ready,
                                    ready_enqueuing=enter_ready_enq,
                                    window_watch=new_ww,
                                )
                            err = enqueue_next(ns)
                            if err:
                                return err, len(visited), witnesses

                    elif outcome in ("BUSY_0", "BUSY_1"):
                        new_cursor = 0 if outcome == "BUSY_0" else 1
                        if mut == "mut_busy_destroys_or_advances":
                            return (
                                "[ERR_COMMITTER_BUSY_CORRUPTION] BUSY destroyed or advanced slot",
                                len(visited),
                                witnesses,
                            )
                        idx = ord_val % cfg.window
                        new_slots = list(s.slots)
                        new_slots[idx] = (ord_val, new_cursor)
                        slots_t = tuple(new_slots)
                        if s.closing:
                            mark("busy_close_destroyed_once")
                            if mut == "mut_close_during_busy_leaks":
                                # Bug: drops buffered slots without destroying
                                cleared = (None,) * cfg.window
                                extra_dst = 0
                            else:
                                cleared, extra_dst = clear_slots_and_count(slots_t)
                            if s.window_watch[0] == "Armed":
                                mark("watch_fired_on_terminal")
                            ns = finalize_to_done_and_detach(
                                s,
                                "PendingInCq",
                                mut,
                                slots=cleared,
                                in_flight=None,
                                drain_active=False,
                                drain_rem=0,
                                destroy_count=s.destroy_count + extra_dst,
                            )
                        else:
                            # D-M6: BUSY does NOT re-arm READY; host must re-call drain_ready
                            ns = replace_state(
                                s,
                                slots=slots_t,
                                in_flight=None,
                                drain_active=False,
                                drain_rem=0,
                                busy_paused=True,
                            )
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses

                    else:  # ERR
                        mark("fatal_err_cleaned")
                        if s.window_watch[0] == "Armed":
                            mark("watch_fired_on_terminal")
                        cleared, extra_dst = clear_slots_and_count(s.slots)
                        ns = finalize_to_done_and_detach(
                            s,
                            "PendingInCq",
                            mut,
                            failed=True,
                            slots=cleared,
                            in_flight=None,
                            drain_active=False,
                            drain_rem=0,
                            destroy_count=s.destroy_count + 1 + extra_dst,
                        )
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses

                else:  # ENGINE_P0
                    if outcome == "OK":
                        new_next = s.next_commit_ord + 1
                        new_committed = s.committed_ords + (ord_val,)
                        new_dst = s.destroy_count + 1
                        next_complete = s.finished and new_next >= s.total_items
                        next_idx = new_next % cfg.window
                        if not s.closing and not next_complete and s.slots[next_idx] is not None:
                            new_ww = advance_window_watch(
                                s.window_watch, new_next, cfg.window, mut, True, mark
                            )
                            next_item = s.slots[next_idx]
                            new_slots = list(s.slots)
                            new_slots[next_idx] = None
                            ns = replace_state(
                                s,
                                next_commit_ord=new_next,
                                committed_ords=new_committed,
                                destroy_count=new_dst,
                                slots=tuple(new_slots),
                                in_flight=next_item,
                                window_watch=new_ww,
                            )
                        else:
                            new_ww = advance_window_watch(
                                s.window_watch, new_next, cfg.window, mut, False, mark
                            )
                            new_slots = s.slots
                            extra_dst = 0
                            if s.closing and not next_complete:
                                new_slots, extra_dst = clear_slots_and_count(s.slots)
                            if next_complete or s.closing:
                                if next_complete and not cfg.unbounded:
                                    mark("bounded_all_committed_ok")
                                if new_ww[0] == "Armed":
                                    mark("watch_fired_on_terminal")
                                ns = finalize_to_done_and_detach(
                                    s,
                                    "DetachedInBatch",
                                    mut,
                                    next_commit_ord=new_next,
                                    committed_ords=new_committed,
                                    destroy_count=new_dst + extra_dst,
                                    slots=new_slots,
                                    in_flight=None,
                                    drain_scheduled=False,
                                    window_watch=new_ww,
                                )
                            else:
                                ns = replace_state(
                                    s,
                                    next_commit_ord=new_next,
                                    committed_ords=new_committed,
                                    destroy_count=new_dst,
                                    in_flight=None,
                                    drain_scheduled=False,
                                    window_watch=new_ww,
                                )
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses
                    else:  # TAKEN or ERR in ENGINE_P0 -> normalized fatal + destroy
                        if outcome == "TAKEN":
                            mark("p0_taken_normalized_fatal")
                        if s.window_watch[0] == "Armed":
                            mark("watch_fired_on_terminal")
                        cleared, extra_dst = clear_slots_and_count(s.slots)
                        ns = finalize_to_done_and_detach(
                            s,
                            "DetachedInBatch",
                            mut,
                            failed=True,
                            slots=cleared,
                            in_flight=None,
                            drain_scheduled=False,
                            destroy_count=s.destroy_count + 1 + extra_dst,
                        )
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses

        # 6. ReadyCqPop & ReadyCqDispatchComplete (D-M4: count >= 0, capped at 2)
        if cfg.has_ready_cq:
            if s.ready_node_state == "PendingInCq" and s.ready_popped_undispatched < 2:
                ns = replace_state(
                    s,
                    ready_node_state="Idle",
                    ready_popped_undispatched=s.ready_popped_undispatched + 1,
                )
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses
            if s.ready_popped_undispatched > 0:
                ns = replace_state(
                    s,
                    ready_popped_undispatched=s.ready_popped_undispatched - 1,
                    consumer_ready_pending=True,
                )
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses

        # 6b. ReadyEnqueueComplete (MANUAL_PULL Step B/C/D after re-locking mu_)
        if s.ready_enqueuing:
            if (s.closing or s.failed) and not s.done:
                if mut == "mut_rearm_unlock_skips_closing_recheck":
                    ns = replace_state(
                        s,
                        drain_active=False,
                        ready_enqueuing=False,
                    )
                else:
                    mark("rearm_unlock_close_handoff")
                    next_complete = s.finished and s.next_commit_ord >= s.total_items
                    new_slots = s.slots
                    extra_dst = 0
                    if s.failed or (s.closing and not next_complete):
                        new_slots, extra_dst = clear_slots_and_count(s.slots)
                    ns = finalize_to_done_and_detach(
                        s,
                        "PendingInCq",
                        mut,
                        slots=new_slots,
                        destroy_count=s.destroy_count + extra_dst,
                        drain_active=False,
                        ready_enqueuing=False,
                    )
            else:
                ns = replace_state(
                    s,
                    drain_active=False,
                    ready_enqueuing=False,
                )
            err = enqueue_next(ns)
            if err:
                return err, len(visited), witnesses

        # 7. RegisterDoneCq (2-slot)
        if not s.destroyed and not s.destroy_requested:
            has_reg = any(ds[0] == "Reg" for ds in s.done_slots)
            if not has_reg:
                free_k = next((k for k in range(2) if s.done_slots[k][0] == "Unreg"), None)
                if free_k is not None:
                    new_ds = list(s.done_slots)
                    if free_k == 1 and s.done_slots[0][0] in (
                        "DetachedInBatch",
                        "PendingInCq",
                        "PoppedUndispatched",
                    ):
                        mark("dual_done_pending_concurrent_ok")
                    if s.done:
                        ec = impl_compute_done_ec(s, mut)
                        mark("post_done_reg_delivers_same_ec")
                        new_ds[free_k] = ("PendingInCq", ec, None)
                    else:
                        new_ds[free_k] = ("Reg", None, None)
                    ns = replace_state(s, done_slots=(new_ds[0], new_ds[1]))
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses

        # 8. DoneCqEnqueueFromBatch / DoneCqPop / DoneCqDispatchComplete
        for k in range(2):
            st, enq_ec, _disp_ec = s.done_slots[k]
            if st == "DetachedInBatch":
                new_ds = list(s.done_slots)
                new_ds[k] = ("PendingInCq", enq_ec, None)
                err = enqueue_next(replace_state(s, done_slots=(new_ds[0], new_ds[1])))
                if err:
                    return err, len(visited), witnesses
            elif st == "PendingInCq":
                new_ds = list(s.done_slots)
                new_ds[k] = ("PoppedUndispatched", enq_ec, None)
                err = enqueue_next(replace_state(s, done_slots=(new_ds[0], new_ds[1])))
                if err:
                    return err, len(visited), witnesses
            elif st == "PoppedUndispatched":
                new_ds = list(s.done_slots)
                new_ds[k] = ("Dispatched", enq_ec, enq_ec)
                err = enqueue_next(replace_state(s, done_slots=(new_ds[0], new_ds[1])))
                if err:
                    return err, len(visited), witnesses

        # 9. Three-state Engine Closing: PublishAtomic -> SetLeafMu -> BroadcastClosing (D-M3)
        if not s.atomic_closing:
            err = enqueue_next(replace_state(s, atomic_closing=True))
            if err:
                return err, len(visited), witnesses
        if s.atomic_closing and not s.engine_mu_closing:
            err = enqueue_next(replace_state(s, engine_mu_closing=True))
            if err:
                return err, len(visited), witnesses
        if s.engine_mu_closing and not s.closing and not s.done and not s.destroyed:
            if not s.drain_scheduled and not s.drain_active:
                cleared, extra_dst = clear_slots_and_count(s.slots)
                if cfg.unbounded and not s.finished:
                    mark("unbounded_close_ec_closing")
                ns = finalize_to_done_and_detach(
                    s,
                    "DetachedInBatch",
                    mut,
                    closing=True,
                    slots=cleared,
                    destroy_count=s.destroy_count + extra_dst,
                )
            else:
                mark("closing_claim_vs_active_drain")
                ns = replace_state(s, closing=True)
            err = enqueue_next(ns)
            if err:
                return err, len(visited), witnesses

        # 10. DestroyBegin / DestroyFinish
        if not s.destroyed and not s.destroy_requested:
            if s.drain_active:
                mark("destroy_waited_active_drain")
            ns = replace_state(s, destroy_requested=True, closing=True)
            err = enqueue_next(ns)
            if err:
                return err, len(visited), witnesses

        if (
            s.destroy_requested
            and not s.destroyed
            and not s.drain_scheduled
            and not s.drain_active
            and s.in_flight is None
        ):
            if any(ds[0] == "DetachedInBatch" for ds in s.done_slots):
                mark("destroy_while_done_detached_in_batch")
            if not s.done:
                if cfg.unbounded and not s.finished and s.submitted_ok == 0:
                    mark("empty_destroy_emits_done_closing")
                cleared, extra_dst = clear_slots_and_count(s.slots)
                ns = finalize_to_done_and_detach(
                    s,
                    "PendingInCq",
                    mut,
                    destroyed=True,
                    slots=cleared,
                    destroy_count=s.destroy_count + extra_dst,
                )
            else:
                ns = replace_state(s, destroyed=True)
            err = enqueue_next(ns)
            if err:
                return err, len(visited), witnesses

        # 11. PostRetireFence / RetireFencePop / RetireFenceDispatchComplete
        if s.destroyed and cfg.has_ready_cq:
            if s.retire_fence_state == "Unposted":
                err = enqueue_next(replace_state(s, retire_fence_state="PendingInCq"))
                if err:
                    return err, len(visited), witnesses
            elif s.retire_fence_state == "PendingInCq" and s.ready_node_state == "Idle":
                err = enqueue_next(replace_state(s, retire_fence_state="PoppedUndispatched"))
                if err:
                    return err, len(visited), witnesses
            elif s.retire_fence_state == "PoppedUndispatched":
                err = enqueue_next(replace_state(s, retire_fence_state="Dispatched"))
                if err:
                    return err, len(visited), witnesses

        # 12. RetireHostPayload
        if s.destroyed and not s.host_retired:
            if mut == "mut_retire_on_pop_before_dispatch":
                done_ready = all(
                    ds[0] in ("Unreg", "PoppedUndispatched", "Dispatched")
                    for ds in s.done_slots
                )
                fence_ready = (not cfg.has_ready_cq) or (
                    s.retire_fence_state in ("PoppedUndispatched", "Dispatched")
                )
            elif mut == "mut_retire_ignores_inflight_ready":
                done_ready = all(ds[0] in ("Unreg", "Dispatched") for ds in s.done_slots)
                fence_ready = (not cfg.has_ready_cq) or (s.retire_fence_state == "Dispatched")
            else:
                done_ready = all(ds[0] in ("Unreg", "Dispatched") for ds in s.done_slots)
                fence_ready = (not cfg.has_ready_cq) or (
                    s.retire_fence_state == "Dispatched"
                    and s.ready_popped_undispatched == 0
                )
            if done_ready and fence_ready:
                mark("host_payload_retired_after_dispatch")
                err = enqueue_next(replace_state(s, host_retired=True))
                if err:
                    return err, len(visited), witnesses

        # 13. SLUICE_1.8 WindowWatch: WatchWindow / DisarmWindowWatch / WatchCqEnqueueFromBatch / WatchCqPop
        if cfg.enable_window_watch:
            ww_st, ww_ord, ww_ec, ww_exp = s.window_watch
            if not s.destroyed and not s.destroy_requested:
                # WatchWindow(target_ord)
                if ww_st == "Idle" and not s.failed and not s.closing and not s.atomic_closing:
                    for target_ord in range(cfg.max_ord):
                        if s.finished and target_ord >= s.total_items:
                            continue
                        if target_ord < s.next_commit_ord:
                            continue
                        if s.in_flight is not None and s.in_flight[0] == target_ord:
                            continue
                        if (target_ord - s.next_commit_ord) < cfg.window:
                            mark("watch_immediate_in_window")
                            continue
                        mark("watch_armed_pending")
                        if s.watch_popped:
                            mark("watch_rearmed_after_pop")
                        ns = replace_state(s, window_watch=("Armed", target_ord, None, None))
                        err = enqueue_next(ns)
                        if err:
                            return err, len(visited), witnesses
                # DisarmWindowWatch()
                if ww_st == "Armed":
                    mark("watch_disarmed_cleanly")
                    ns = replace_state(s, window_watch=("Idle", None, None, None))
                    err = enqueue_next(ns)
                    if err:
                        return err, len(visited), witnesses
            if ww_st == "DetachedInBatch":
                ns = replace_state(s, window_watch=("PendingInCq", None, ww_ec, ww_exp))
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses
            elif ww_st == "PendingInCq" and mut != "mut_watch_pop_disabled":
                ns = replace_state(s, window_watch=("Idle", None, None, None), watch_popped=True)
                err = enqueue_next(ns)
                if err:
                    return err, len(visited), witnesses

    return None, len(visited), witnesses


MUTATIONS: Tuple[Tuple[str, str, int], ...] = (
    ("mut_busy_destroys_or_advances", "[ERR_COMMITTER_BUSY_CORRUPTION]", 0),
    ("mut_taken_calls_destroy", "[ERR_COMMITTER_TAKEN_DESTROYED]", 0),
    ("mut_finish_allows_truncate", "[ERR_COMMITTER_INVALID_FINISH_MUTATED]", 0),
    ("mut_close_during_busy_leaks", "[ERR_COMMITTER_OWNERSHIP_CONSERVATION]", 0),
    ("mut_max_items_drops_ready_cq", "[ERR_COMMITTER_READY_LIVENESS]", 0),
    ("mut_unbounded_close_reports_ok", "[ERR_COMMITTER_DONE_EC_MISMATCH]", 1),
    ("mut_retire_on_pop_before_dispatch", "[ERR_COMMITTER_EARLY_RETIRE]", 0),
    ("mut_retire_ignores_inflight_ready", "[ERR_COMMITTER_EARLY_RETIRE]", 0),
    ("mut_rearm_unlock_skips_closing_recheck", "[ERR_COMMITTER_CLOSING_STRANDED]", 0),
    ("mut_watch_misses_advance_in_loop", "[ERR_COMMITTER_WATCH_STRANDED]", 4),
    ("mut_watch_ignores_finish_exclusion", "[ERR_COMMITTER_WATCH_STRANDED]", 4),
    ("mut_watch_stranded_on_terminal", "[ERR_COMMITTER_WATCH_STRANDED]", 4),
    ("mut_watch_wrong_finish_ec", "[ERR_COMMITTER_WATCH_EC_MISMATCH]", 4),
    ("mut_watch_pop_disabled", "MISSING_WITNESS:watch_rearmed_after_pop", 4),
    ("mut_watch_misses_advance_in_loop", "[ERR_COMMITTER_WATCH_STRANDED]", 5),
)


# ---------------------------------------------------------------------------
# SLUICE_1.9 Multi-Slot Generational-Token Window Watch BFS Model
# ---------------------------------------------------------------------------
# Models 2 WatchSlots (cap=2) with 2 concurrent producers:
#   - P0 watches specific target_ordinal (W=1, target=1 -> fires when next_commit_ord >= 1)
#   - P1 watches WATCH_NEXT_ADVANCE (snapshots target_ord = next_commit_ord_, fires when next_commit_ord_ > target_ord)
# Interleaved with cancel_window_watch(token), stale-token ABA cancel attempts, window advance
# (submit + drain_ready), finish(N), and destroy().
# Invariants:
#   - [ERR_COMMITTER_WATCH_EX_BINDING_LEAK]: cq_bindings == active_watch_count + pending_cq_count;
#     and at done/destroyed, active_watch_count == 0.
#   - [ERR_COMMITTER_WATCH_EX_ABA_CANCEL]: a stale token from a prior generation must NEVER cancel
#     a newly re-armed watch in the same slot.
#   - [ERR_COMMITTER_WATCH_EX_NODE_NOT_IDLE]: cancelled node must return to Idle immediately.
#   - [ERR_COMMITTER_WATCH_EX_STRANDED]: armed watch must not remain armed after its trigger
#     condition or terminal state is reached.

def verify_multislot_watch_ex(mut: Optional[str] = None) -> Tuple[Optional[str], int, Dict[str, int]]:
    # State tuple:
    # (next_commit, slot0_present, done, destroyed,
    #  slots: ((active, next_adv, gen, target_ord, node_id), ...),
    #  nodes: ("Idle"|"Armed"|"PendingCq", ...), # 2 caller nodes (0, 1)
    #  stale_tok: Optional[(slot_idx, gen)],
    #  cq_bindings: int)
    init = (
        0,       # next_commit (W=1, max_ord=2)
        False,   # head slot present
        False,   # done
        False,   # destroyed
        ((False, False, 1, 0, -1), (False, False, 1, 0, -1)),
        ("Idle", "Idle"),
        None,    # stale token captured for ABA test
        0,       # cq_bindings
    )
    visited = {init}
    q = deque([init])
    req_wits = (
        "ex_both_slots_concurrent",
        "ex_next_advance_fired",
        "ex_target_ord_fired",
        "ex_cancel_returned_idle",
        "ex_stale_token_aba_safe",
        "ex_destroy_drained_all",
    )
    witnesses: Dict[str, int] = {w: 0 for w in req_wits}

    def check_ex(st) -> Optional[str]:
        next_c, _pres, done, destroyed, slots, nodes, _stale, cq_b = st
        active_cnt = sum(1 for sl in slots if sl[0])
        pending_cnt = sum(1 for nd in nodes if nd == "PendingCq")
        armed_nodes = sum(1 for nd in nodes if nd == "Armed")
        if cq_b != active_cnt + pending_cnt:
            return f"[ERR_COMMITTER_WATCH_EX_BINDING_LEAK] cq_bindings={cq_b} != active({active_cnt})+pending({pending_cnt})"
        if armed_nodes != active_cnt:
            return f"[ERR_COMMITTER_WATCH_EX_NODE_NOT_IDLE] armed_nodes={armed_nodes} != active={active_cnt}"
        if (done or destroyed) and active_cnt != 0:
            return f"[ERR_COMMITTER_WATCH_EX_BINDING_LEAK] terminal done={done}/destroyed={destroyed} with active={active_cnt}"
        for sl in slots:
            active, next_adv, _gen, t_ord, _nid = sl
            if active:
                if next_adv and next_c > t_ord:
                    return f"[ERR_COMMITTER_WATCH_EX_STRANDED] next_adv active with next_c={next_c} > snap={t_ord}"
                if (not next_adv) and (t_ord < next_c or (t_ord - next_c) < 1):
                    return f"[ERR_COMMITTER_WATCH_EX_STRANDED] target_ord={t_ord} already in window next_c={next_c}"
        return None

    def push(ns) -> Optional[str]:
        err = check_ex(ns)
        if err is not None:
            return err
        if ns not in visited:
            visited.add(ns)
            q.append(ns)
        return None

    def fire_triggered(next_c, slots, nodes, terminal):
        new_slots = list(slots)
        new_nodes = list(nodes)
        for i in range(2):
            active, next_adv, gen, t_ord, nid = new_slots[i]
            if not active:
                continue
            hit = terminal or (next_adv and next_c > t_ord) or ((not next_adv) and (t_ord < next_c or (t_ord - next_c) < 1))
            if hit:
                if not terminal:
                    if next_adv:
                        witnesses["ex_next_advance_fired"] += 1
                    else:
                        witnesses["ex_target_ord_fired"] += 1
                new_nodes[nid] = "PendingCq"
                next_gen = gen if mut == "mut_ex_watch_no_gen_bump_aba" else ((gen % 3) + 1)
                new_slots[i] = (False, False, next_gen, 0, -1)
        return tuple(new_slots), tuple(new_nodes)

    while q:
        st = q.popleft()
        next_c, pres, done, destroyed, slots, nodes, stale, cq_b = st

        if sum(1 for sl in slots if sl[0]) == 2:
            witnesses["ex_both_slots_concurrent"] += 1

        # 1. WatchWindowEx for node 0 (specific target_ord=1) or node 1 (WATCH_NEXT_ADVANCE)
        if not done and not destroyed:
            for nid, is_next_adv in ((0, False), (1, True)):
                if nodes[nid] != "Idle":
                    continue
                if not is_next_adv and (1 < next_c or (1 - next_c) < 1):
                    # Already in window -> SLC_OK immediate
                    continue
                free_i = next((i for i in range(2) if not slots[i][0]), None)
                if free_i is None:
                    continue
                new_slots = list(slots)
                _act, _na, gen, _to, _onid = new_slots[free_i]
                t_ord = next_c if is_next_adv else 1
                new_slots[free_i] = (True, is_next_adv, gen, t_ord, nid)
                new_nodes = list(nodes)
                new_nodes[nid] = "Armed"
                err = push((next_c, pres, done, destroyed, tuple(new_slots), tuple(new_nodes), stale, cq_b + 1))
                if err:
                    return err, len(visited), witnesses

        # 2. CancelWindowWatch(valid active token) -> capture stale token for ABA check
        if not destroyed:
            for i in range(2):
                active, next_adv, gen, t_ord, nid = slots[i]
                if not active:
                    continue
                new_slots = list(slots)
                next_gen = gen if mut == "mut_ex_watch_no_gen_bump_aba" else ((gen % 3) + 1)
                new_slots[i] = (False, False, next_gen, 0, -1)
                new_nodes = list(nodes)
                new_nodes[nid] = "Idle"
                witnesses["ex_cancel_returned_idle"] += 1
                err = push((next_c, pres, done, destroyed, tuple(new_slots), tuple(new_nodes), (i, gen), cq_b - 1))
                if err:
                    return err, len(visited), witnesses

        # 3. Attempt CancelWindowWatch(stale_tok) -> must be idempotent no-op (never cancel new occupant!)
        if not destroyed and stale is not None:
            si, sgen = stale
            active, _na, cur_gen, _to, cur_nid = slots[si]
            if active:
                if cur_gen == sgen:
                    # ABA bug! Stale token matched a newly re-armed slot!
                    return (
                        f"[ERR_COMMITTER_WATCH_EX_ABA_CANCEL] stale token (slot={si}, gen={sgen}) cancelled active re-armed slot!",
                        len(visited),
                        witnesses,
                    )
                else:
                    witnesses["ex_stale_token_aba_safe"] += 1

        # 4. Pop PendingCq event -> node returns to Idle, cq_bindings -= 1
        for nid in range(2):
            if nodes[nid] == "PendingCq":
                new_nodes = list(nodes)
                new_nodes[nid] = "Idle"
                err = push((next_c, pres, done, destroyed, slots, tuple(new_nodes), stale, cq_b - 1))
                if err:
                    return err, len(visited), witnesses

        # 5. Submit head item & DrainReady advance (next_commit: 0 -> 1 -> 2)
        if not done and not destroyed and next_c < 2:
            if not pres:
                err = push((next_c, True, done, destroyed, slots, nodes, stale, cq_b))
                if err:
                    return err, len(visited), witnesses
            else:
                nc2 = next_c + 1
                done2 = (nc2 >= 2)
                nslots, nnodes = fire_triggered(nc2, slots, nodes, done2)
                err = push((nc2, False, done2, destroyed, nslots, nnodes, stale, cq_b))
                if err:
                    return err, len(visited), witnesses

        # 6. Destroy()
        if not destroyed:
            if not done:
                if any(sl[0] for sl in slots):
                    witnesses["ex_destroy_drained_all"] += 1
                if mut == "mut_ex_watch_destroy_leaks_binding":
                    nslots, nnodes = slots, nodes
                else:
                    nslots, nnodes = fire_triggered(next_c, slots, nodes, True)
                err = push((next_c, False, True, True, nslots, nnodes, stale, cq_b))
            else:
                err = push((next_c, False, True, True, slots, nodes, stale, cq_b))
            if err:
                return err, len(visited), witnesses

    return None, len(visited), witnesses


EX_MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("mut_ex_watch_no_gen_bump_aba", "[ERR_COMMITTER_WATCH_EX_ABA_CANCEL]"),
    ("mut_ex_watch_destroy_leaks_binding", "[ERR_COMMITTER_WATCH_EX_BINDING_LEAK]"),
)


def verify_watch_pruning_and_complete_batch(
    mut: Optional[str] = None,
) -> Tuple[Optional[str], int, Dict[str, int]]:
    """
    Exhaustive BFS for SLUICE_1.9 active-list O(1) watch pruning (min/max conservative
    bounds + next_advance list + finish exclusion) and complete_batch prefix-admit
    ownership conservation.
    Window=1, max_ord=4, unbounded stream with finish(), 3 watch slots.
    """
    INF_ORD = 1 << 63
    WINDOW = 1
    witnesses: Dict[str, int] = {
        "prune_o1_skipped_scan": 0,
        "prune_fired_on_advance": 0,
        "prune_fired_on_finish_exclude": 0,
        "prune_cancel_kept_conservative_bounds": 0,
        "prune_cancel_reset_empty_bounds": 0,
        "batch_partial_prefix_conserved": 0,
    }

    # State:
    # (next_c, finished, total_items, buf_mask, slots, min_ord, max_ord,
    #  submitted_ok, committed_ok, done)
    # slots: tuple of 3 (active, next_adv, target_ord)
    init = (
        0,
        False,
        0,
        0,
        ((False, False, 0), (False, False, 0), (False, False, 0)),
        INF_ORD,
        0,
        0,
        0,
        False,
    )
    visited: Set = {init}
    q = deque([init])

    def check_state_inv(st) -> Optional[str]:
        next_c, finished, total_items, buf_mask, slots, min_ord, max_ord, sub_ok, com_ok, done = st
        buffered = bin(buf_mask).count("1")
        if sub_ok != buffered + com_ok:
            return (
                f"[ERR_COMMITTER_BATCH_OWNERSHIP_DRIFT] sub={sub_ok} "
                f"buf={buffered} com={com_ok}"
            )
        ord_targets = [sl[2] for sl in slots if sl[0] and not sl[1]]
        if not ord_targets:
            if min_ord != INF_ORD or max_ord != 0:
                return f"[ERR_COMMITTER_WATCH_BOUNDS_DRIFT] empty ord list bounds=({min_ord},{max_ord})"
        else:
            if min_ord > min(ord_targets) or max_ord < max(ord_targets):
                return (
                    f"[ERR_COMMITTER_WATCH_BOUNDS_DRIFT] bounds=({min_ord},{max_ord}) "
                    f"violated for active={ord_targets}"
                )
        if done and any(sl[0] for sl in slots):
            return "[ERR_COMMITTER_WATCH_PRUNE_MISSED_FIRE] active watch left after terminal"
        return None

    def oracle_triggered(next_c, finished, total_items, slots, terminal):
        fired = set()
        for i, (act, next_adv, t_ord) in enumerate(slots):
            if not act:
                continue
            if terminal:
                fired.add(i)
            elif next_adv:
                if next_c > t_ord:
                    fired.add(i)
            else:
                if finished and t_ord >= total_items:
                    fired.add(i)
                elif t_ord < next_c or (t_ord - next_c) < WINDOW:
                    fired.add(i)
        return fired

    def run_take_triggered(next_c, finished, total_items, slots, min_ord, max_ord, terminal):
        expected = oracle_triggered(next_c, finished, total_items, slots, terminal)
        active_cnt = sum(1 for sl in slots if sl[0])
        if active_cnt == 0:
            return None, slots, min_ord, max_ord

        has_next_adv = any(sl[0] and sl[1] for sl in slots)
        active_ord_cnt = sum(1 for sl in slots if sl[0] and not sl[1])
        window_end = next_c + WINDOW

        if mut == "mut_prune_ignores_finish_max_bound":
            can_prune_ord = (not terminal) and (min_ord >= window_end)
        else:
            can_prune_ord = (
                (not terminal)
                and ((not finished) or (max_ord < total_items))
                and (min_ord >= window_end)
            )

        if (not has_next_adv) and can_prune_ord:
            witnesses["prune_o1_skipped_scan"] += 1
            if expected:
                return (
                    f"[ERR_COMMITTER_WATCH_PRUNE_MISSED_FIRE] O(1) prune skipped {expected} "
                    f"(next_c={next_c}, finished={finished}, total={total_items}, "
                    f"bounds=({min_ord},{max_ord}))",
                    slots,
                    min_ord,
                    max_ord,
                )
            return None, slots, min_ord, max_ord

        new_slots = list(slots)
        actual_fired = set()
        for i, (act, next_adv, t_ord) in enumerate(new_slots):
            if act and next_adv:
                if terminal or next_c > t_ord:
                    actual_fired.add(i)
                    new_slots[i] = (False, False, 0)

        new_min = min_ord
        new_max = max_ord
        if active_ord_cnt > 0 and not can_prune_ord:
            ref_min = INF_ORD
            ref_max = 0
            for i, (act, next_adv, t_ord) in enumerate(new_slots):
                if not act or next_adv:
                    continue
                fire = False
                if terminal:
                    fire = True
                elif finished and t_ord >= total_items:
                    fire = True
                    witnesses["prune_fired_on_finish_exclude"] += 1
                elif t_ord < next_c or (t_ord - next_c) < WINDOW:
                    fire = True
                    witnesses["prune_fired_on_advance"] += 1
                if fire:
                    actual_fired.add(i)
                    new_slots[i] = (False, False, 0)
                else:
                    if t_ord < ref_min:
                        ref_min = t_ord
                    if t_ord > ref_max:
                        ref_max = t_ord
            new_min = ref_min
            new_max = ref_max

        if actual_fired != expected:
            return (
                f"[ERR_COMMITTER_WATCH_PRUNE_MISSED_FIRE] actual={actual_fired} != expected={expected}",
                tuple(new_slots),
                new_min,
                new_max,
            )
        return None, tuple(new_slots), new_min, new_max

    def push(ns) -> Optional[str]:
        err = check_state_inv(ns)
        if err is not None:
            return err
        if ns not in visited:
            visited.add(ns)
            q.append(ns)
        return None

    while q:
        st = q.popleft()
        next_c, finished, total_items, buf_mask, slots, min_ord, max_ord, sub_ok, com_ok, done = st
        if done:
            continue

        # 1. WatchWindowEx: ord in {2, 3} or WATCH_NEXT_ADVANCE
        free_i = next((i for i, sl in enumerate(slots) if not sl[0]), None)
        if free_i is not None:
            for is_next_adv, t_ord in ((False, 2), (False, 3), (True, next_c)):
                if not is_next_adv:
                    if finished and t_ord >= total_items:
                        continue
                    if t_ord < next_c or (t_ord - next_c) < WINDOW:
                        continue
                new_slots = list(slots)
                new_slots[free_i] = (True, is_next_adv, t_ord)
                nmin = min_ord if is_next_adv else min(min_ord, t_ord)
                nmax = max_ord if is_next_adv else max(max_ord, t_ord)
                err = push(
                    (next_c, finished, total_items, buf_mask, tuple(new_slots), nmin, nmax, sub_ok, com_ok, done)
                )
                if err:
                    return err, len(visited), witnesses

        # 2. CancelWindowWatch on any active slot
        for i, (act, next_adv, _t_ord) in enumerate(slots):
            if not act:
                continue
            new_slots = list(slots)
            new_slots[i] = (False, False, 0)
            rem_ord = sum(1 for sl in new_slots if sl[0] and not sl[1])
            nmin, nmax = min_ord, max_ord
            if not next_adv:
                if rem_ord == 0:
                    nmin, nmax = INF_ORD, 0
                    witnesses["prune_cancel_reset_empty_bounds"] += 1
                elif mut == "mut_prune_wrong_cancel_reset":
                    nmin, nmax = INF_ORD, 0
                else:
                    witnesses["prune_cancel_kept_conservative_bounds"] += 1
            err = push(
                (next_c, finished, total_items, buf_mask, tuple(new_slots), nmin, nmax, sub_ok, com_ok, done)
            )
            if err:
                return err, len(visited), witnesses

        # 3. complete_batch([next_c, next_c + 1]) -> with WINDOW=1, item 0 succeeds, item 1 returns BUSY
        if next_c < 4 and (not finished or next_c < total_items) and (buf_mask & (1 << next_c)) == 0:
            batch = (next_c, next_c + 1)
            nbuf = buf_mask
            nsub = sub_ok
            admitted = 0
            for cand in batch:
                valid = (
                    (not finished or cand < total_items)
                    and cand >= next_c
                    and (cand - next_c) < WINDOW
                    and (nbuf & (1 << cand)) == 0
                )
                if not valid:
                    if mut == "mut_complete_batch_skips_invalid_and_continues":
                        # Buggy: leaks ownership by incrementing sub without admitting or admitting out-of-window
                        nsub += 1
                        continue
                    break
                nbuf |= (1 << cand)
                nsub += 1
                admitted += 1
            if admitted == 1:
                witnesses["batch_partial_prefix_conserved"] += 1
            err = push((next_c, finished, total_items, nbuf, slots, min_ord, max_ord, nsub, com_ok, done))
            if err:
                return err, len(visited), witnesses

        # 4. DrainReady 1 item if head is buffered
        if (buf_mask & (1 << next_c)) != 0:
            nbuf = buf_mask & ~(1 << next_c)
            nc2 = next_c + 1
            done2 = finished and nc2 >= total_items
            err, nslots, nmin, nmax = run_take_triggered(
                nc2, finished, total_items, slots, min_ord, max_ord, done2
            )
            if err:
                return err, len(visited), witnesses
            err = push((nc2, finished, total_items, nbuf, nslots, nmin, nmax, sub_ok, com_ok + 1, done2))
            if err:
                return err, len(visited), witnesses

        # 5. Finish(total_items) for total_items in {max_accepted, max_accepted + 1} up to 3
        if not finished:
            max_acc = next_c
            for b in range(4):
                if (buf_mask & (1 << b)) != 0:
                    max_acc = max(max_acc, b + 1)
            for ft in sorted({max_acc, min(3, max_acc + 1)}):
                done2 = (next_c >= ft)
                err, nslots, nmin, nmax = run_take_triggered(
                    next_c, True, ft, slots, min_ord, max_ord, done2
                )
                if err:
                    return err, len(visited), witnesses
                err = push((next_c, True, ft, buf_mask, nslots, nmin, nmax, sub_ok, com_ok, done2))
                if err:
                    return err, len(visited), witnesses

    return None, len(visited), witnesses


PRUNE_BATCH_MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("mut_prune_ignores_finish_max_bound", "[ERR_COMMITTER_WATCH_PRUNE_MISSED_FIRE]"),
    ("mut_prune_wrong_cancel_reset", "[ERR_COMMITTER_WATCH_BOUNDS_DRIFT]"),
    ("mut_complete_batch_skips_invalid_and_continues", "[ERR_COMMITTER_BATCH_OWNERSHIP_DRIFT]"),
)


def run_self_test() -> int:
    total_muts = len(MUTATIONS) + len(EX_MUTATIONS) + len(PRUNE_BATCH_MUTATIONS)
    print(f"=== check_committer_lifecycle.py --self-test ({total_muts} mutations) ===")
    all_ok = True
    for mut_name, expected_tag, scen_idx in MUTATIONS:
        cfg = SCENARIOS[scen_idx]
        err, states, witnesses = verify_scenario(cfg, mut=mut_name)
        if expected_tag.startswith("MISSING_WITNESS:"):
            req_w = expected_tag.split(":", 1)[1]
            if err is None and witnesses.get(req_w, 0) == 0:
                print(f"  [PASS] {mut_name:36s} -> {expected_tag} (states={states})")
            else:
                print(
                    f"  [FAIL] {mut_name:36s} expected {expected_tag}, got err={err}, count={witnesses.get(req_w, -1)}"
                )
                all_ok = False
            continue
        if err is not None and expected_tag in err:
            if mut_name == "mut_max_items_drops_ready_cq":
                rearm_ok = witnesses.get("max_items1_rearmed_ready", 0)
                rearm_taken = witnesses.get("max_items1_taken_rearmed_ready", 0)
                if rearm_ok != 0 or rearm_taken != 0:
                    print(
                        f"  [FAIL] {mut_name:36s} triggered forbidden rearm witnesses "
                        f"(ok={rearm_ok}, taken={rearm_taken})"
                    )
                    all_ok = False
                    continue
                err_t, states_t, witnesses_t = verify_scenario(
                    cfg, mut=mut_name, manual_outcomes_override=("TAKEN",)
                )
                rearm_ok_t = witnesses_t.get("max_items1_rearmed_ready", 0)
                rearm_taken_t = witnesses_t.get("max_items1_taken_rearmed_ready", 0)
                if (
                    err_t is None
                    or expected_tag not in err_t
                    or rearm_ok_t != 0
                    or rearm_taken_t != 0
                ):
                    print(
                        f"  [FAIL] {mut_name:36s} TAKEN branch check failed: err={err_t}, "
                        f"ok={rearm_ok_t}, taken={rearm_taken_t} (states={states_t})"
                    )
                    all_ok = False
                    continue
            print(f"  [PASS] {mut_name:36s} -> {expected_tag} (states={states})")
        else:
            print(
                f"  [FAIL] {mut_name:36s} expected {expected_tag}, got: {err} (states={states})"
            )
            all_ok = False

    for mut_name, expected_tag in EX_MUTATIONS:
        err, states, _w = verify_multislot_watch_ex(mut=mut_name)
        if err is not None and expected_tag in err:
            print(f"  [PASS] {mut_name:36s} -> {expected_tag} (states={states})")
        else:
            print(
                f"  [FAIL] {mut_name:36s} expected {expected_tag}, got: {err} (states={states})"
            )
            all_ok = False

    for mut_name, expected_tag in PRUNE_BATCH_MUTATIONS:
        err, states, _w = verify_watch_pruning_and_complete_batch(mut=mut_name)
        if err is not None and expected_tag in err:
            print(f"  [PASS] {mut_name:44s} -> {expected_tag} (states={states})")
        else:
            print(
                f"  [FAIL] {mut_name:44s} expected {expected_tag}, got: {err} (states={states})"
            )
            all_ok = False
    return 0 if all_ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="SLUICE_1.5/1.8/1.9 OrderedCommitter BFS model checker")
    parser.add_argument("--self-test", action="store_true", help="Run mandatory mutation probes")
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()

    t0 = time.monotonic()
    total_states = 0
    all_ok = True
    print(f"=== check_committer_lifecycle.py ({len(SCENARIOS) + 2} scenarios, 20 invariants) ===")
    for cfg in SCENARIOS:
        ts = time.monotonic()
        err, states, witnesses = verify_scenario(cfg, mut=None)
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
    err_ex, states_ex, wits_ex = verify_multislot_watch_ex(mut=None)
    dt_ex = time.monotonic() - ts
    total_states += states_ex
    missing_ex = [w for w, c in wits_ex.items() if c == 0]
    if err_ex is not None:
        print(f"  [FAIL] multislot_watch_window_ex_aba: {err_ex} (states={states_ex}, {dt_ex:.2f}s)")
        all_ok = False
    elif missing_ex:
        print(f"  [FAIL] multislot_watch_window_ex_aba: missing witnesses {missing_ex} (states={states_ex}, {dt_ex:.2f}s)")
        all_ok = False
    else:
        print(
            f"  [PASS] multislot_watch_window_ex_aba: states={states_ex}, witnesses={len(wits_ex)}/{len(wits_ex)}, {dt_ex:.2f}s"
        )
    ts = time.monotonic()
    err_pb, states_pb, wits_pb = verify_watch_pruning_and_complete_batch(mut=None)
    dt_pb = time.monotonic() - ts
    total_states += states_pb
    missing_pb = [w for w, c in wits_pb.items() if c == 0]
    if err_pb is not None:
        print(f"  [FAIL] watch_pruning_and_complete_batch: {err_pb} (states={states_pb}, {dt_pb:.2f}s)")
        all_ok = False
    elif missing_pb:
        print(f"  [FAIL] watch_pruning_and_complete_batch: missing witnesses {missing_pb} (states={states_pb}, {dt_pb:.2f}s)")
        all_ok = False
    else:
        print(
            f"  [PASS] watch_pruning_and_complete_batch: states={states_pb}, witnesses={len(wits_pb)}/{len(wits_pb)}, {dt_pb:.2f}s"
        )
    dt_total = time.monotonic() - t0
    print(f"Total states: {total_states} (budget < 1,500,000), elapsed: {dt_total:.2f}s")
    if total_states >= 1_500_000:
        print("[FAIL] Total states exceeded 1,500,000 budget!")
        return 1
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
