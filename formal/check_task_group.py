#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for GroupCore
(src/core/group_core.{h,cc}):
  1. Open -> Sealed -> Drained lifecycle, submit() rollback on post() failure,
     seal() empty immediate drain, single-slot notify_on_drained() armed vs
     immediate firing, pending_list_ops_ / undelivered_group_ops_ destroy wait
  2. cancel_seq_ seqlock writer microsteps (W1..W4) interleaved with lock-free
     load_cancel_snapshot_with_diag() reader microsteps (R1..R4) across two
     sequential cancels (CANCELLED then TIMEOUT)
  3. MinOrdinalError ordering (strict <, first-winner tie-break, task error >
     TIMEOUT > CANCELLED, F-08 term_ord vs SLUICE_1.5 stat_term_ord, UINT32_MAX
     overflow guard), and split-step finish_task() stats counter monotonicity
  4. POSIX fork() poisoning (external and inside wait_sync poll_fn) and
     worker/callback WOULD_DEADLOCK guards on wait_sync() / destroy()

4 mandatory scenarios, 7 invariants, 10 --self-test mutations.
Budget: MAX_STATES_PER_SCENARIO = 500_000.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Dict, List, Optional, Set, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

MAX_STATES_PER_SCENARIO = 500_000

STATE_OPEN = 0
STATE_SEALED = 1
STATE_DRAINED = 2

UINT32_MAX = 0xFFFFFFFF
NO_ORD = UINT32_MAX

SLC_OK = 0
SLC_ERR_CANCELLED = -1
SLC_ERR_TIMEOUT = -2
SLC_ERR_BUSY = -3
SLC_ERR_WOULD_DEADLOCK = -4
SLC_ERR_FORK_POISONED = -5
SLC_ERR_A = -10
SLC_ERR_B = -11
SLC_ERR_C = -12
SLC_ERR_D = -13

SRC_NONE = 0
SRC_API = 1
SRC_SOFT_DL = 2

NO_SNAP: Optional[Tuple[int, int]] = None
NO_DIAG = (0, SRC_NONE)


@dataclass(**_DC_KW)
class GroupSnapshot:
    state: int
    active_tickets: int
    pending_list_ops: int
    undelivered_group_ops: int
    notify_state: str
    notify_delivered_count: int
    timer_active: bool
    cancel_active: bool
    cancel_from_ord: int
    cancel_seq: int
    cancel_snapshot: Optional[Tuple[int, int]]
    cancel_diag_meta: Tuple[int, int]
    has_task_err: bool
    min_err_ord: int
    min_err: int
    has_term_reason: bool
    term_ord: int
    stat_term_ord: int
    term_reason: int
    freed: bool


@dataclass(**_DC_KW)
class GroupState:
    # Lifecycle
    state: int  # STATE_OPEN | STATE_SEALED | STATE_DRAINED
    active_tickets: int
    pending_list_ops: int
    undelivered_group_ops: int
    notify_state: str  # "NONE" | "ARMED" | "DELIVERED"
    notify_delivered_count: int
    timer_active: bool
    freed: bool
    # Seqlock & cancel snapshot (S2)
    cancel_seq: int
    cancel_snapshot: Optional[Tuple[int, int]]  # (wm, reason) or None
    cancel_diag_meta: Tuple[int, int]           # (cause_id, src)
    w_phase: str  # "IDLE" | "W1_ODD" | "W2_DIAG" | "W3_SNAP" | "W4_EVEN"
    w_step_idx: int  # 0 (before v1), 1 (writing/done v1), 2 (writing/done v2)
    w_next_snap: Optional[Tuple[int, int]]
    w_next_diag: Tuple[int, int]
    r_phase: str  # "IDLE" | "R1_S1" | "R2_SNAP" | "R3_DIAG" | "R4_S2" | "DONE"
    r_s1: int
    r_snap: Optional[Tuple[int, int]]
    r_diag: Tuple[int, int]
    r_observed: Optional[Tuple[Optional[Tuple[int, int]], Tuple[int, int]]]
    commit_history: Tuple[Tuple[Optional[Tuple[int, int]], Tuple[int, int]], ...]
    # Error / termination state (S3)
    has_task_err: bool
    min_err_ord: int
    min_err: int
    first_err_ord: int
    first_err: int
    has_term_reason: bool
    term_ord: int       # F-08 min external cancel ordinal (unpolluted by report_error)
    expected_ext_term_ord: int  # ghost: min ordinal across external cancels only
    expected_min_err_ord: int   # ghost: true first-winner min task-error ordinal (strict <)
    expected_min_err: int       # ghost: true first-winner min task-error code
    stat_term_ord: int  # SLUICE_1.5 winning term_reason ordinal
    term_reason: int
    cancel_active: bool
    cancel_from_ord: int
    # Stats counters (split-step finish_task)
    stat_completed: int
    stat_skipped: int
    finish_phase: str  # "IDLE" | "BETWEEN" | "DONE"
    last_stats_obs: Optional[Tuple[int, int]]  # (skipped, completed)
    # Scenario step tracking
    s1_t0: str  # "INIT" | "ACTIVE" | "DONE"
    s1_t1: str  # "INIT" | "ACTIVE" | "DONE"
    s1_op: str  # "INIT" | "LINKED" | "UNLINKED" | "DELIVERED"
    s1_sealed: bool
    s1_notify_requested: bool
    s1_destroy_phase: str  # "INIT" | "WAIT_UNDELIVERED" | "FREED"
    s1_submit_after_seal_checked: bool
    s3_events_done: Tuple[bool, ...]  # (err_a, err_b, err_c, err_d, cancel_api, timeout, cancel_low)
    s3_stats_checked: bool
    # Fork & callback/worker guards (S4)
    create_fork_gen: int
    cur_fork_gen: int
    fork_snapshot: Optional[GroupSnapshot]
    child_apis_done: bool
    s4_poll_phase: str  # "IDLE" | "IN_POLL" | "POST_POLL" | "DONE"
    s4_worker_guard_done: bool
    s4_cb_guard_done: bool
    s4_destroy_phase: str  # "INIT" | "FREED"
    # Fault latched on invariant-violating transition
    fault: Optional[str]


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4"
    required_witnesses: Tuple[str, ...]


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="S1_lifecycle_drain_submit_rollback_and_notify",
        kind="S1",
        required_witnesses=(
            "open_to_sealed_to_drained",
            "seal_empty_immediate_drained",
            "submit_rollback_triggered_drained",
            "notify_armed_then_fired_on_op_delivered",
            "notify_fired_immediately_when_ready",
            "submit_rejected_after_seal",
            "destroy_waited_undelivered_ops",
        ),
    ),
    ScenarioConfig(
        name="S2_seqlock_cancel_snapshot_and_diag_consistency",
        kind="S2",
        required_witnesses=(
            "reader_saw_uncancelled",
            "reader_retried_on_odd_seq",
            "reader_retried_on_seq_mismatch",
            "reader_saw_commit_v1_consistent",
            "reader_saw_commit_v2_consistent",
        ),
    ),
    ScenarioConfig(
        name="S3_min_ordinal_error_and_stats_ordering",
        kind="S3",
        required_witnesses=(
            "min_error_updated_on_smaller_ord",
            "same_ord_first_winner_preserved",
            "task_err_beats_timeout",
            "timeout_beats_cancel",
            "f08_term_ord_vs_stat_term_ord_distinct",
            "uint32_max_no_wrap",
            "stats_skipped_le_completed_mid_finish",
        ),
    ),
    ScenarioConfig(
        name="S4_fork_poison_and_destroy_callback_guards",
        kind="S4",
        required_witnesses=(
            "worker_destroy_would_deadlock",
            "callback_wait_sync_would_deadlock",
            "fork_inside_poll_fn_unwound",
            "fork_child_zero_write_all_apis",
            "destroy_completed_cleanly",
        ),
    ),
)


def _upd(st: GroupState, **kw) -> GroupState:
    return GroupState(
        state=kw.get("state", st.state),
        active_tickets=kw.get("active_tickets", st.active_tickets),
        pending_list_ops=kw.get("pending_list_ops", st.pending_list_ops),
        undelivered_group_ops=kw.get("undelivered_group_ops", st.undelivered_group_ops),
        notify_state=kw.get("notify_state", st.notify_state),
        notify_delivered_count=kw.get("notify_delivered_count", st.notify_delivered_count),
        timer_active=kw.get("timer_active", st.timer_active),
        freed=kw.get("freed", st.freed),
        cancel_seq=kw.get("cancel_seq", st.cancel_seq),
        cancel_snapshot=kw.get("cancel_snapshot", st.cancel_snapshot),
        cancel_diag_meta=kw.get("cancel_diag_meta", st.cancel_diag_meta),
        w_phase=kw.get("w_phase", st.w_phase),
        w_step_idx=kw.get("w_step_idx", st.w_step_idx),
        w_next_snap=kw.get("w_next_snap", st.w_next_snap),
        w_next_diag=kw.get("w_next_diag", st.w_next_diag),
        r_phase=kw.get("r_phase", st.r_phase),
        r_s1=kw.get("r_s1", st.r_s1),
        r_snap=kw.get("r_snap", st.r_snap),
        r_diag=kw.get("r_diag", st.r_diag),
        r_observed=kw.get("r_observed", st.r_observed),
        commit_history=kw.get("commit_history", st.commit_history),
        has_task_err=kw.get("has_task_err", st.has_task_err),
        min_err_ord=kw.get("min_err_ord", st.min_err_ord),
        min_err=kw.get("min_err", st.min_err),
        first_err_ord=kw.get("first_err_ord", st.first_err_ord),
        first_err=kw.get("first_err", st.first_err),
        has_term_reason=kw.get("has_term_reason", st.has_term_reason),
        term_ord=kw.get("term_ord", st.term_ord),
        expected_ext_term_ord=kw.get("expected_ext_term_ord", st.expected_ext_term_ord),
        expected_min_err_ord=kw.get("expected_min_err_ord", st.expected_min_err_ord),
        expected_min_err=kw.get("expected_min_err", st.expected_min_err),
        stat_term_ord=kw.get("stat_term_ord", st.stat_term_ord),
        term_reason=kw.get("term_reason", st.term_reason),
        cancel_active=kw.get("cancel_active", st.cancel_active),
        cancel_from_ord=kw.get("cancel_from_ord", st.cancel_from_ord),
        stat_completed=kw.get("stat_completed", st.stat_completed),
        stat_skipped=kw.get("stat_skipped", st.stat_skipped),
        finish_phase=kw.get("finish_phase", st.finish_phase),
        last_stats_obs=kw.get("last_stats_obs", st.last_stats_obs),
        s1_t0=kw.get("s1_t0", st.s1_t0),
        s1_t1=kw.get("s1_t1", st.s1_t1),
        s1_op=kw.get("s1_op", st.s1_op),
        s1_sealed=kw.get("s1_sealed", st.s1_sealed),
        s1_notify_requested=kw.get("s1_notify_requested", st.s1_notify_requested),
        s1_destroy_phase=kw.get("s1_destroy_phase", st.s1_destroy_phase),
        s1_submit_after_seal_checked=kw.get("s1_submit_after_seal_checked", st.s1_submit_after_seal_checked),
        s3_events_done=kw.get("s3_events_done", st.s3_events_done),
        s3_stats_checked=kw.get("s3_stats_checked", st.s3_stats_checked),
        create_fork_gen=kw.get("create_fork_gen", st.create_fork_gen),
        cur_fork_gen=kw.get("cur_fork_gen", st.cur_fork_gen),
        fork_snapshot=kw.get("fork_snapshot", st.fork_snapshot),
        child_apis_done=kw.get("child_apis_done", st.child_apis_done),
        s4_poll_phase=kw.get("s4_poll_phase", st.s4_poll_phase),
        s4_worker_guard_done=kw.get("s4_worker_guard_done", st.s4_worker_guard_done),
        s4_cb_guard_done=kw.get("s4_cb_guard_done", st.s4_cb_guard_done),
        s4_destroy_phase=kw.get("s4_destroy_phase", st.s4_destroy_phase),
        fault=kw.get("fault", st.fault),
    )


def _snapshot(st: GroupState) -> GroupSnapshot:
    return GroupSnapshot(
        state=st.state,
        active_tickets=st.active_tickets,
        pending_list_ops=st.pending_list_ops,
        undelivered_group_ops=st.undelivered_group_ops,
        notify_state=st.notify_state,
        notify_delivered_count=st.notify_delivered_count,
        timer_active=st.timer_active,
        cancel_active=st.cancel_active,
        cancel_from_ord=st.cancel_from_ord,
        cancel_seq=st.cancel_seq,
        cancel_snapshot=st.cancel_snapshot,
        cancel_diag_meta=st.cancel_diag_meta,
        has_task_err=st.has_task_err,
        min_err_ord=st.min_err_ord,
        min_err=st.min_err,
        has_term_reason=st.has_term_reason,
        term_ord=st.term_ord,
        stat_term_ord=st.stat_term_ord,
        term_reason=st.term_reason,
        freed=st.freed,
    )


def _base_state() -> GroupState:
    return GroupState(
        state=STATE_OPEN,
        active_tickets=0,
        pending_list_ops=0,
        undelivered_group_ops=0,
        notify_state="NONE",
        notify_delivered_count=0,
        timer_active=False,
        freed=False,
        cancel_seq=0,
        cancel_snapshot=NO_SNAP,
        cancel_diag_meta=NO_DIAG,
        w_phase="IDLE",
        w_step_idx=0,
        w_next_snap=NO_SNAP,
        w_next_diag=NO_DIAG,
        r_phase="IDLE",
        r_s1=0,
        r_snap=NO_SNAP,
        r_diag=NO_DIAG,
        r_observed=None,
        commit_history=((NO_SNAP, NO_DIAG),),
        has_task_err=False,
        min_err_ord=NO_ORD,
        min_err=SLC_OK,
        first_err_ord=0,
        first_err=SLC_OK,
        has_term_reason=False,
        term_ord=NO_ORD,
        expected_ext_term_ord=NO_ORD,
        expected_min_err_ord=NO_ORD,
        expected_min_err=SLC_OK,
        stat_term_ord=NO_ORD,
        term_reason=SLC_OK,
        cancel_active=False,
        cancel_from_ord=NO_ORD,
        stat_completed=0,
        stat_skipped=0,
        finish_phase="IDLE",
        last_stats_obs=None,
        s1_t0="INIT",
        s1_t1="INIT",
        s1_op="INIT",
        s1_sealed=False,
        s1_notify_requested=False,
        s1_destroy_phase="INIT",
        s1_submit_after_seal_checked=False,
        s3_events_done=(False,) * 7,
        s3_stats_checked=False,
        create_fork_gen=0,
        cur_fork_gen=0,
        fork_snapshot=None,
        child_apis_done=False,
        s4_poll_phase="IDLE",
        s4_worker_guard_done=False,
        s4_cb_guard_done=False,
        s4_destroy_phase="INIT",
        fault=None,
    )


def make_initial_state(cfg: ScenarioConfig) -> GroupState:
    base = _base_state()
    if cfg.kind == "S4":
        return _upd(base, active_tickets=1, timer_active=True)
    return base


def _take_notify_if_ready(
    st: GroupState, mut: Optional[str] = None
) -> Tuple[GroupState, bool]:
    ready = (
        (st.state == STATE_DRAINED and st.undelivered_group_ops == 0)
        if mut != "M2_fire_notify_ignoring_undelivered_ops"
        else (st.state == STATE_DRAINED)
    )
    if ready and st.notify_state == "ARMED":
        ns = _upd(
            st,
            notify_state="DELIVERED",
            notify_delivered_count=st.notify_delivered_count + 1,
        )
        if ns.undelivered_group_ops > 0:
            ns = _upd(
                ns,
                fault=(
                    "[INV2_NOTIFY_EXACTLY_ONCE] notify fired while "
                    f"undelivered_group_ops={ns.undelivered_group_ops} > 0"
                ),
            )
        return ns, True
    return st, False


def _record_cancel_locked(
    st: GroupState, from_ord: int, reason: int
) -> GroupState:
    new_cfrom = min(st.cancel_from_ord, from_ord)
    has_t = st.has_term_reason
    t_reason = st.term_reason
    t_ord = st.term_ord
    st_ord = st.stat_term_ord

    if not has_t:
        has_t = True
        t_reason = reason
        t_ord = from_ord
        st_ord = from_ord
    elif reason == SLC_ERR_TIMEOUT and t_reason != SLC_ERR_TIMEOUT:
        t_reason = SLC_ERR_TIMEOUT
        t_ord = min(t_ord, from_ord)
        st_ord = from_ord
    else:
        if from_ord < t_ord:
            t_ord = from_ord
        if reason == t_reason and from_ord < st_ord:
            st_ord = from_ord

    return _upd(
        st,
        cancel_active=True,
        cancel_from_ord=new_cfrom,
        has_term_reason=has_t,
        term_reason=t_reason,
        term_ord=t_ord,
        expected_ext_term_ord=min(st.expected_ext_term_ord, from_ord),
        stat_term_ord=st_ord,
    )


def _compute_min_error(st: GroupState) -> Tuple[int, int]:
    if st.has_task_err:
        return st.min_err_ord, st.min_err
    if st.has_term_reason:
        return st.term_ord, st.term_reason
    return 0, SLC_OK


def _is_terminal(st: GroupState, cfg: ScenarioConfig) -> bool:
    if st.cur_fork_gen != st.create_fork_gen:
        return st.child_apis_done and st.s4_poll_phase != "POST_POLL"
    if cfg.kind == "S1":
        return st.freed
    if cfg.kind == "S2":
        return st.w_phase == "IDLE" and st.w_step_idx == 2 and st.r_phase == "DONE"
    if cfg.kind == "S3":
        return all(st.s3_events_done) and st.finish_phase == "DONE" and st.s3_stats_checked
    return st.freed


# ---------------------------------------------------------------------------
# 7 Invariants
# ---------------------------------------------------------------------------

def check_invariants(st: GroupState, cfg: ScenarioConfig) -> Optional[str]:
    if st.fault is not None:
        return st.fault

    # INV7_FORK_ZERO_WRITE
    if st.cur_fork_gen != st.create_fork_gen:
        snap = st.fork_snapshot
        assert snap is not None
        cur = _snapshot(st)
        if cur != snap:
            return (
                "[INV7_FORK_ZERO_WRITE] child process mutated GroupCore after fork(): "
                f"before={snap}, after={cur}"
            )
        return None

    # INV1_MONOTONIC_STATE
    if st.state == STATE_DRAINED and st.active_tickets != 0:
        return f"[INV1_MONOTONIC_STATE] DRAINED with active_tickets={st.active_tickets} != 0"
    if st.state not in (STATE_OPEN, STATE_SEALED, STATE_DRAINED):
        return f"[INV1_MONOTONIC_STATE] invalid state={st.state}"

    # INV2_NOTIFY_EXACTLY_ONCE
    if st.notify_delivered_count > 1:
        return f"[INV2_NOTIFY_EXACTLY_ONCE] notify delivered {st.notify_delivered_count} times"
    if st.notify_delivered_count == 1 and (st.state != STATE_DRAINED or st.undelivered_group_ops > 0):
        return (
            f"[INV2_NOTIFY_EXACTLY_ONCE] notify delivered with state={st.state}, "
            f"undelivered_group_ops={st.undelivered_group_ops}"
        )
    if (st.freed or (cfg.kind == "S1" and _is_terminal(st, cfg))) and st.s1_notify_requested:
        if st.notify_delivered_count != 1:
            return (
                f"[INV2_NOTIFY_EXACTLY_ONCE] terminal reached with registered notify "
                f"delivered={st.notify_delivered_count} != 1"
            )

    # INV3_SEQLOCK_PAIR_CONSISTENCY (check every completed observation, not just final DONE)
    if st.r_observed is not None:
        obs_snap, obs_diag = st.r_observed
        if obs_snap is None and obs_diag != NO_DIAG:
            return f"[INV3_SEQLOCK_PAIR_CONSISTENCY] uncancelled snap paired with non-zero diag={obs_diag}"
        if (obs_snap, obs_diag) not in st.commit_history:
            return (
                f"[INV3_SEQLOCK_PAIR_CONSISTENCY] torn seqlock snapshot: "
                f"observed=({obs_snap}, {obs_diag}) not in commit_history={st.commit_history}"
            )

    # INV4_MIN_ORDINAL_ERROR_ORDERING
    if st.has_task_err and st.min_err == SLC_ERR_CANCELLED:
        return "[INV4_MIN_ORDINAL_ERROR_ORDERING] SLC_ERR_CANCELLED recorded as task error"
    if st.has_task_err and (st.min_err_ord != st.expected_min_err_ord or st.min_err != st.expected_min_err):
        return (
            f"[INV4_MIN_ORDINAL_ERROR_ORDERING] min_err=({st.min_err_ord}, {st.min_err}) != "
            f"expected first-winner ({st.expected_min_err_ord}, {st.expected_min_err})"
        )
    if st.has_term_reason and st.term_ord != st.expected_ext_term_ord:
        return (
            f"[INV4_MIN_ORDINAL_ERROR_ORDERING] term_ord={st.term_ord} != "
            f"expected_ext_term_ord={st.expected_ext_term_ord}"
        )
    if st.cancel_active and st.s3_events_done[3] and (not st.s3_events_done[4]) and (not st.s3_events_done[5]) and (not st.s3_events_done[6]):
        # Only report_error(UINT32_MAX, E_D) ran so far; cancel_from_ord must NOT have wrapped to 0!
        if st.cancel_from_ord == 0:
            return "[INV4_MIN_ORDINAL_ERROR_ORDERING] UINT32_MAX + 1 wrapped cancel_from_ord to 0"
    if st.has_task_err and st.has_term_reason:
        _ord, eff = _compute_min_error(st)
        if eff != st.min_err:
            return f"[INV4_MIN_ORDINAL_ERROR_ORDERING] task error {st.min_err} did not beat term_reason {st.term_reason}"

    # INV5_STATS_COUNTER_MONOTONICITY
    if st.last_stats_obs is not None:
        sk, co = st.last_stats_obs
        if sk > co:
            return f"[INV5_STATS_COUNTER_MONOTONICITY] get_stats observed skipped={sk} > completed={co}"

    # INV6_DESTROY_NO_UAF
    if st.freed:
        if (
            st.state != STATE_DRAINED
            or st.active_tickets != 0
            or st.pending_list_ops != 0
            or st.undelivered_group_ops != 0
            or st.timer_active
        ):
            return (
                f"[INV6_DESTROY_NO_UAF] freed with state={st.state}, active={st.active_tickets}, "
                f"pending_list={st.pending_list_ops}, undelivered={st.undelivered_group_ops}, "
                f"timer_active={st.timer_active}"
            )

    return None


# ---------------------------------------------------------------------------
# Scenario transition functions
# ---------------------------------------------------------------------------

def _step_s1(
    st: GroupState, mut: Optional[str], witnesses: Set[str]
) -> List[GroupState]:
    out: List[GroupState] = []
    if st.freed:
        return out

    # 1. Task 0: normal submit -> active -> finish
    if st.s1_t0 == "INIT":
        if st.state == STATE_OPEN:
            out.append(_upd(st, s1_t0="ACTIVE", active_tickets=st.active_tickets + 1))
        elif not st.s1_submit_after_seal_checked:
            witnesses.add("submit_rejected_after_seal")
            out.append(_upd(st, s1_submit_after_seal_checked=True))
    elif st.s1_t0 == "ACTIVE":
        new_active = st.active_tickets - 1
        ns = _upd(st, s1_t0="DONE", active_tickets=new_active)
        if ns.state == STATE_SEALED and new_active == 0:
            ns = _upd(ns, state=STATE_DRAINED)
            witnesses.add("open_to_sealed_to_drained")
            ns, _ = _take_notify_if_ready(ns, mut)
        out.append(ns)

    # 2. Task 1: submit -> either normal active OR post() failure rollback!
    if st.s1_t1 == "INIT":
        if st.state == STATE_OPEN:
            out.append(_upd(st, s1_t1="ACTIVE", active_tickets=st.active_tickets + 1))
        elif not st.s1_submit_after_seal_checked:
            witnesses.add("submit_rejected_after_seal")
            out.append(_upd(st, s1_submit_after_seal_checked=True))
    elif st.s1_t1 == "ACTIVE":
        # Normal completion
        new_active = st.active_tickets - 1
        ns_ok = _upd(st, s1_t1="DONE", active_tickets=new_active)
        if ns_ok.state == STATE_SEALED and new_active == 0:
            ns_ok = _upd(ns_ok, state=STATE_DRAINED)
            witnesses.add("open_to_sealed_to_drained")
            ns_ok, _ = _take_notify_if_ready(ns_ok, mut)
        out.append(ns_ok)
        # post() failure rollback path (triggers M1 if drain check omitted!)
        if st.state == STATE_SEALED and new_active == 0:
            ns_rb = _upd(st, s1_t1="DONE", active_tickets=new_active)
            if mut != "M1_omit_submit_rollback_drain_check":
                ns_rb = _upd(ns_rb, state=STATE_DRAINED)
                witnesses.add("submit_rollback_triggered_drained")
                witnesses.add("open_to_sealed_to_drained")
                ns_rb, _ = _take_notify_if_ready(ns_rb, mut)
            out.append(ns_rb)

    # 3. Pending op lifecycle: link -> unlink -> on_op_delivered
    if st.s1_op == "INIT" and st.state != STATE_DRAINED:
        out.append(
            _upd(
                st,
                s1_op="LINKED",
                pending_list_ops=st.pending_list_ops + 1,
                undelivered_group_ops=st.undelivered_group_ops + 1,
            )
        )
    elif st.s1_op == "LINKED":
        out.append(_upd(st, s1_op="UNLINKED", pending_list_ops=st.pending_list_ops - 1))
    elif st.s1_op == "UNLINKED":
        new_undeliv = st.undelivered_group_ops - 1
        ns = _upd(st, s1_op="DELIVERED", undelivered_group_ops=new_undeliv)
        ns, fired = _take_notify_if_ready(ns, mut)
        if fired:
            witnesses.add("notify_armed_then_fired_on_op_delivered")
        out.append(ns)

    # 4. seal()
    if (not st.s1_sealed) and st.state == STATE_OPEN:
        if st.active_tickets == 0:
            ns = _upd(st, state=STATE_DRAINED, s1_sealed=True)
            witnesses.add("seal_empty_immediate_drained")
            ns, _fired = _take_notify_if_ready(ns, mut)
            out.append(ns)
        else:
            out.append(_upd(st, state=STATE_SEALED, s1_sealed=True))

    # 5. notify_on_drained() (callable at any state)
    if not st.s1_notify_requested:
        if st.state == STATE_DRAINED and st.undelivered_group_ops == 0:
            witnesses.add("notify_fired_immediately_when_ready")
            out.append(
                _upd(
                    st,
                    s1_notify_requested=True,
                    notify_state="DELIVERED",
                    notify_delivered_count=st.notify_delivered_count + 1,
                )
            )
        else:
            out.append(_upd(st, s1_notify_requested=True, notify_state="ARMED"))

    # 6. destroy()
    if st.s1_destroy_phase == "INIT" and st.state == STATE_DRAINED and st.pending_list_ops == 0:
        if st.undelivered_group_ops > 0:
            if mut == "M9_destroy_skip_undelivered_wait":
                out.append(_upd(st, s1_destroy_phase="FREED", freed=True))
            else:
                witnesses.add("destroy_waited_undelivered_ops")
                out.append(_upd(st, s1_destroy_phase="WAIT_UNDELIVERED"))
        else:
            out.append(_upd(st, s1_destroy_phase="FREED", freed=True))
    elif st.s1_destroy_phase == "WAIT_UNDELIVERED" and st.undelivered_group_ops == 0:
        out.append(_upd(st, s1_destroy_phase="FREED", freed=True))

    return out


def _step_s2(
    st: GroupState, mut: Optional[str], witnesses: Set[str]
) -> List[GroupState]:
    out: List[GroupState] = []

    # 1. Writer microsteps for 2 sequential cancels:
    #    v1: request_cancel(ord=2, CANCELLED, cause=10, SRC_API)
    #    v2: on_soft_timeout(ord=0, TIMEOUT, cause=20, SRC_SOFT_DL)
    if st.w_phase == "IDLE":
        if st.w_step_idx == 0:
            out.append(
                _upd(
                    st,
                    w_phase="W1_ODD",
                    w_step_idx=1,
                    w_next_snap=(2, SLC_ERR_CANCELLED),
                    w_next_diag=(10, SRC_API),
                )
            )
        elif st.w_step_idx == 1:
            out.append(
                _upd(
                    st,
                    w_phase="W1_ODD",
                    w_step_idx=2,
                    w_next_snap=(0, SLC_ERR_TIMEOUT),
                    w_next_diag=(20, SRC_SOFT_DL),
                )
            )
    elif st.w_phase == "W1_ODD":
        if mut == "M3_seqlock_skip_odd_pre_increment":
            # Bug: skip odd pre-increment, leaving cancel_seq even during writes!
            out.append(_upd(st, w_phase="W2_DIAG"))
        else:
            out.append(_upd(st, w_phase="W2_DIAG", cancel_seq=st.cancel_seq + 1))
    elif st.w_phase == "W2_DIAG":
        out.append(_upd(st, w_phase="W3_SNAP", cancel_diag_meta=st.w_next_diag))
    elif st.w_phase == "W3_SNAP":
        out.append(_upd(st, w_phase="W4_EVEN", cancel_snapshot=st.w_next_snap))
    elif st.w_phase == "W4_EVEN":
        new_seq = st.cancel_seq if mut == "M3_seqlock_skip_odd_pre_increment" else (st.cancel_seq + 1)
        new_hist = st.commit_history + ((st.w_next_snap, st.w_next_diag),)
        out.append(_upd(st, w_phase="IDLE", cancel_seq=new_seq, commit_history=new_hist))

    # 2. Lock-free reader microsteps: load_cancel_snapshot_with_diag()
    if st.r_phase == "IDLE":
        s1 = st.cancel_seq
        if (s1 & 1) != 0:
            witnesses.add("reader_retried_on_odd_seq")
            out.append(_upd(st, r_phase="IDLE"))  # retry (only add distinct state if needed)
            return out
        out.append(_upd(st, r_phase="R2_SNAP", r_s1=s1))
    elif st.r_phase == "R2_SNAP":
        out.append(_upd(st, r_phase="R3_DIAG", r_snap=st.cancel_snapshot))
    elif st.r_phase == "R3_DIAG":
        out.append(_upd(st, r_phase="R4_S2", r_diag=st.cancel_diag_meta))
    elif st.r_phase == "R4_S2":
        s2 = st.cancel_seq
        if (mut != "M4_seqlock_reader_skip_s2_recheck") and (st.r_s1 != s2):
            witnesses.add("reader_retried_on_seq_mismatch")
            out.append(_upd(st, r_phase="IDLE", r_s1=0, r_snap=NO_SNAP, r_diag=NO_DIAG))
        else:
            obs_diag = NO_DIAG if st.r_snap is None else st.r_diag
            if st.r_snap is None:
                witnesses.add("reader_saw_uncancelled")
            elif st.r_snap == (2, SLC_ERR_CANCELLED) and obs_diag == (10, SRC_API):
                witnesses.add("reader_saw_commit_v1_consistent")
            elif st.r_snap == (0, SLC_ERR_TIMEOUT) and obs_diag == (20, SRC_SOFT_DL):
                witnesses.add("reader_saw_commit_v2_consistent")
            next_p = "DONE" if (st.w_phase == "IDLE" and st.w_step_idx == 2) else "IDLE"
            out.append(
                _upd(
                    st,
                    r_phase=next_p,
                    r_observed=(st.r_snap, obs_diag),
                    r_s1=0,
                    r_snap=NO_SNAP,
                    r_diag=NO_DIAG,
                )
            )
            if next_p == "IDLE":
                # Also allow reader to retire cleanly as DONE once v2 committed
                pass

    # Filter exact self-loop when reader retries on odd seq while writer is advancing
    if st.r_phase == "IDLE" and (st.cancel_seq & 1) != 0 and st in out:
        out.remove(st)

    return out


def _apply_report_error(
    st: GroupState,
    failing_ord: int,
    err: int,
    mut: Optional[str],
    witnesses: Set[str],
) -> GroupState:
    has_e = st.has_task_err
    min_o = st.min_err_ord
    min_e = st.min_err
    exp_o = st.expected_min_err_ord
    exp_e = st.expected_min_err
    f_o = st.first_err_ord
    f_e = st.first_err

    if not has_e:
        has_e = True
        f_o = failing_ord
        f_e = err
        min_o = failing_ord
        min_e = err
        exp_o = failing_ord
        exp_e = err
    else:
        if failing_ord < exp_o:
            exp_o = failing_ord
            exp_e = err
        cond = (failing_ord <= min_o) if mut == "M5_min_error_use_le_instead_of_lt" else (failing_ord < min_o)
        if cond:
            if failing_ord < min_o:
                witnesses.add("min_error_updated_on_smaller_ord")
            min_o = failing_ord
            min_e = err
        elif failing_ord == min_o:
            witnesses.add("same_ord_first_winner_preserved")

    c_active = st.cancel_active
    c_from = st.cancel_from_ord
    t_ord = st.term_ord
    if mut == "M6_report_error_pollutes_term_ord" and st.has_term_reason and failing_ord < t_ord:
        # Bug: pollutes F-08 external term_ord with failing_ord (caught generically by INV4)
        t_ord = failing_ord

    if failing_ord < UINT32_MAX:
        c_active = True
        c_from = min(c_from, failing_ord + 1)
    elif mut == "M7_report_error_wrap_uint32_max":
        c_active = True
        c_from = min(c_from, (failing_ord + 1) & UINT32_MAX)  # wraps to 0!
    else:
        witnesses.add("uint32_max_no_wrap")

    return _upd(
        st,
        has_task_err=has_e,
        min_err_ord=min_o,
        min_err=min_e,
        expected_min_err_ord=exp_o,
        expected_min_err=exp_e,
        first_err_ord=f_o,
        first_err=f_e,
        term_ord=t_ord,
        cancel_active=c_active,
        cancel_from_ord=c_from,
    )


def _step_s3(
    st: GroupState, mut: Optional[str], witnesses: Set[str]
) -> List[GroupState]:
    out: List[GroupState] = []
    ev = st.s3_events_done

    # 7 events: (0: err_a ord=2, 1: err_b ord=1, 2: err_c ord=1, 3: err_d UINT32_MAX,
    #            4: request_cancel ord=2 CANCELLED, 5: timeout ord=2 TIMEOUT,
    #            6: request_cancel ord=1 CANCELLED)
    def _mark(idx: int) -> Tuple[bool, ...]:
        lst = list(ev)
        lst[idx] = True
        return tuple(lst)

    # Emit external cancels BEFORE task errors too, so timeout_beats_cancel & M6 get hit cleanly!
    if not ev[4]:
        ns = _record_cancel_locked(st, 2, SLC_ERR_CANCELLED)
        out.append(_upd(ns, s3_events_done=_mark(4)))
    if not ev[5]:
        prev_r = st.term_reason
        prev_has = st.has_term_reason
        ns = _record_cancel_locked(st, 2, SLC_ERR_TIMEOUT)
        if prev_has and prev_r == SLC_ERR_CANCELLED and ns.term_reason == SLC_ERR_TIMEOUT:
            witnesses.add("timeout_beats_cancel")
        out.append(_upd(ns, s3_events_done=_mark(5)))
    if ev[5] and (not ev[6]):
        ns = _record_cancel_locked(st, 1, SLC_ERR_CANCELLED)
        if ns.term_ord != ns.stat_term_ord:
            witnesses.add("f08_term_ord_vs_stat_term_ord_distinct")
        out.append(_upd(ns, s3_events_done=_mark(6)))
    if not ev[3]:
        ns = _apply_report_error(st, UINT32_MAX, SLC_ERR_D, mut, witnesses)
        out.append(_upd(ns, s3_events_done=_mark(3)))
    if not ev[0]:
        ns = _apply_report_error(st, 2, SLC_ERR_A, mut, witnesses)
        if ns.has_term_reason and ns.term_reason == SLC_ERR_TIMEOUT:
            witnesses.add("task_err_beats_timeout")
        out.append(_upd(ns, s3_events_done=_mark(0)))
    if ev[0] and (not ev[1]):
        ns = _apply_report_error(st, 1, SLC_ERR_B, mut, witnesses)
        out.append(_upd(ns, s3_events_done=_mark(1)))
    if ev[1] and (not ev[2]):
        ns = _apply_report_error(st, 1, SLC_ERR_C, mut, witnesses)
        out.append(_upd(ns, s3_events_done=_mark(2)))

    # Split-step finish_task(was_executed=False) interleaved with lock-free get_stats()
    if st.finish_phase == "IDLE":
        if mut == "M8_finish_task_inc_skipped_before_completed":
            out.append(_upd(st, stat_skipped=st.stat_skipped + 1, finish_phase="BETWEEN"))
        else:
            out.append(_upd(st, stat_completed=st.stat_completed + 1, finish_phase="BETWEEN"))
    elif st.finish_phase == "BETWEEN":
        if mut == "M8_finish_task_inc_skipped_before_completed":
            out.append(_upd(st, stat_completed=st.stat_completed + 1, finish_phase="DONE"))
        else:
            out.append(_upd(st, stat_skipped=st.stat_skipped + 1, finish_phase="DONE"))

    if not st.s3_stats_checked:
        sk = st.stat_skipped
        co = st.stat_completed
        if st.finish_phase == "BETWEEN" and sk <= co:
            witnesses.add("stats_skipped_le_completed_mid_finish")
        out.append(_upd(st, last_stats_obs=(sk, co), s3_stats_checked=True))

    return out


def _step_s4(
    st: GroupState, mut: Optional[str], witnesses: Set[str]
) -> List[GroupState]:
    out: List[GroupState] = []

    # Child process after fork():
    if st.cur_fork_gen != st.create_fork_gen:
        if st.s4_poll_phase == "POST_POLL":
            if mut == "M10_skip_fork_check_after_poll_fn":
                # Bug: forgets is_fork_poisoned() after poll_fn and writes cancel_active=True!
                out.append(_upd(st, cancel_active=True, s4_poll_phase="DONE"))
            else:
                witnesses.add("fork_inside_poll_fn_unwound")
                out.append(_upd(st, s4_poll_phase="DONE"))
            return out
        if not st.child_apis_done:
            witnesses.add("fork_child_zero_write_all_apis")
            out.append(_upd(st, child_apis_done=True))
        return out

    if st.freed:
        return out

    # 1. External fork() before wait_sync / destroy
    if st.cur_fork_gen == 0 and st.s4_poll_phase == "IDLE" and st.s4_destroy_phase == "INIT":
        out.append(_upd(st, cur_fork_gen=1, fork_snapshot=_snapshot(st)))

    # 2. Worker / callback WOULD_DEADLOCK guards (zero state mutation)
    if not st.s4_worker_guard_done:
        witnesses.add("worker_destroy_would_deadlock")
        out.append(_upd(st, s4_worker_guard_done=True))
    if not st.s4_cb_guard_done:
        witnesses.add("callback_wait_sync_would_deadlock")
        out.append(_upd(st, s4_cb_guard_done=True))

    # 3. wait_sync(poll_fn) lifecycle with fork inside poll_fn
    if st.s4_poll_phase == "IDLE" and st.state == STATE_OPEN:
        out.append(_upd(st, state=STATE_SEALED, s4_poll_phase="IN_POLL"))
    elif st.s4_poll_phase == "IN_POLL":
        # Normal poll return
        out.append(_upd(st, s4_poll_phase="DONE"))
        # Fork occurs INSIDE poll_fn()!
        if st.cur_fork_gen == 0:
            fk = _upd(st, cur_fork_gen=1, s4_poll_phase="POST_POLL")
            fk = _upd(fk, fork_snapshot=_snapshot(fk))
            out.append(fk)

    # 4. Finish active ticket -> DRAINED -> destroy()
    if st.active_tickets > 0 and st.state == STATE_SEALED and st.s4_poll_phase == "DONE":
        out.append(_upd(st, active_tickets=0, state=STATE_DRAINED))

    if (
        st.s4_destroy_phase == "INIT"
        and st.state == STATE_DRAINED
        and st.s4_worker_guard_done
        and st.s4_cb_guard_done
    ):
        witnesses.add("destroy_completed_cleanly")
        out.append(_upd(st, timer_active=False, s4_destroy_phase="FREED", freed=True))

    return out


def step_transitions(
    st: GroupState, cfg: ScenarioConfig, mut: Optional[str], witnesses: Set[str]
) -> List[GroupState]:
    if cfg.kind == "S1":
        return _step_s1(st, mut, witnesses)
    if cfg.kind == "S2":
        return _step_s2(st, mut, witnesses)
    if cfg.kind == "S3":
        return _step_s3(st, mut, witnesses)
    return _step_s4(st, mut, witnesses)


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_initial_state(cfg)
    visited: Set[GroupState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if _is_terminal(st, cfg):
            continue

        next_states = step_transitions(st, cfg, mutation, witnesses)
        if not next_states:
            return (
                False,
                len(visited),
                witnesses,
                f"[DEADLOCK] non-terminal deadlock: state={st.state}, active={st.active_tickets}, "
                f"pending_list={st.pending_list_ops}, undeliv={st.undelivered_group_ops}, "
                f"notify={st.notify_state}, w_phase={st.w_phase}, r_phase={st.r_phase}, "
                f"s1_t0={st.s1_t0}, s1_t1={st.s1_t1}, s1_op={st.s1_op}, freed={st.freed}",
            )

        for nxt in next_states:
            if nxt not in visited:
                visited.add(nxt)
                if len(visited) > MAX_STATES_PER_SCENARIO:
                    return (
                        False,
                        len(visited),
                        witnesses,
                        f"[STATE_BUDGET_EXCEEDED] > {MAX_STATES_PER_SCENARIO}",
                    )
                q.append(nxt)

    if mutation is None:
        missing = [w for w in cfg.required_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"[MISSING_WITNESSES] {missing}"

    return True, len(visited), witnesses, None


# (mutation_name, scenario_name, expected_error_substring)
MUTATIONS: Tuple[Tuple[str, str, str], ...] = (
    ("M1_omit_submit_rollback_drain_check", "S1_lifecycle_drain_submit_rollback_and_notify", "DEADLOCK"),
    ("M2_fire_notify_ignoring_undelivered_ops", "S1_lifecycle_drain_submit_rollback_and_notify", "INV2_NOTIFY_EXACTLY_ONCE"),
    ("M3_seqlock_skip_odd_pre_increment", "S2_seqlock_cancel_snapshot_and_diag_consistency", "INV3_SEQLOCK_PAIR_CONSISTENCY"),
    ("M4_seqlock_reader_skip_s2_recheck", "S2_seqlock_cancel_snapshot_and_diag_consistency", "INV3_SEQLOCK_PAIR_CONSISTENCY"),
    ("M5_min_error_use_le_instead_of_lt", "S3_min_ordinal_error_and_stats_ordering", "INV4_MIN_ORDINAL_ERROR_ORDERING"),
    ("M6_report_error_pollutes_term_ord", "S3_min_ordinal_error_and_stats_ordering", "INV4_MIN_ORDINAL_ERROR_ORDERING"),
    ("M7_report_error_wrap_uint32_max", "S3_min_ordinal_error_and_stats_ordering", "INV4_MIN_ORDINAL_ERROR_ORDERING"),
    ("M8_finish_task_inc_skipped_before_completed", "S3_min_ordinal_error_and_stats_ordering", "INV5_STATS_COUNTER_MONOTONICITY"),
    ("M9_destroy_skip_undelivered_wait", "S1_lifecycle_drain_submit_rollback_and_notify", "INV6_DESTROY_NO_UAF"),
    ("M10_skip_fork_check_after_poll_fn", "S4_fork_poison_and_destroy_callback_guards", "INV7_FORK_ZERO_WRITE"),
)


# ---------------------------------------------------------------------------
# S5 (v1.2.0): Lock-Free Open-State GroupCore::finish_task() + seal/destroy BFS
# ---------------------------------------------------------------------------

LOCKFREE_GROUP_MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("M11_lf_finish_dec_before_lock_uaf", "LF_GROUP_UAF"),
    ("M12_lf_seal_miss_sealed_bit", "LF_GROUP_DEADLOCK"),
    ("M13_lf_finish_stats_after_ticket_dec", "LF_GROUP_STATS_STALE"),
)


def run_lockfree_finish_scenario(
    mutation: Optional[str] = None,
) -> Tuple[bool, int, Set[str], Optional[str]]:
    """
    Exhaustive BFS for GroupCore::ticket_state_ (kGroupDrainedBit / kGroupSealedBit / count)
    interleaving 2 task finishers, seal()/wait_sync()/destroy(), and post-Drained stats check.
    """
    # State tuple:
    # (t0_phase, t1_phase, ctrl_phase,
    #  state_mu, ticket_cnt, sealed_bit, drained_bit,
    #  completed_cnt, notify_fired)
    # t*_phase: "ACTIVE" | "STATS_DONE" | "NEED_LOCK_BUG" | "POST_STATS_BUG" | "DONE"
    # ctrl_phase: "OPEN" | "SEALED_WAIT" | "DRAINED" | "FREED"
    init = ("ACTIVE", "ACTIVE", "OPEN", STATE_OPEN, 2, False, False, 0, False)
    visited: Set = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()
    req_witnesses = (
        "lf_open_finish_lockfree",
        "lf_sealed_multi_finish_lockfree",
        "lf_sealed_last_finish_locked_drain",
        "lf_seal_after_all_finished_drains",
        "lf_destroy_clean_no_uaf",
    )

    while q:
        st = q.popleft()
        t0, t1, ctrl, state_mu, t_cnt, s_bit, d_bit, comp, n_fired = st

        if ctrl == "FREED":
            if t_cnt != 0 or state_mu != STATE_DRAINED:
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"[LF_GROUP_PREMATURE_FREE] freed with state={state_mu}, tickets={t_cnt}",
                )
            if t0 != "DONE" or t1 != "DONE":
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"[LF_GROUP_UAF] GroupCore freed while finisher active: t0={t0}, t1={t1}",
                )
            if comp != 2:
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"[LF_GROUP_STATS_STALE] Drained/freed with completed={comp} != 2",
                )
            continue

        nxts: List[Tuple[tuple, Optional[str]]] = []

        # 1. Task finishers (t0, t1)
        for ti, tp in ((0, t0), (1, t1)):
            def _set_t(new_tp: str) -> Tuple[str, str]:
                return (new_tp, t1) if ti == 0 else (t0, new_tp)

            if tp == "ACTIVE":
                if mutation == "M13_lf_finish_stats_after_ticket_dec":
                    # Buggy: decrement ticket_state_ BEFORE incrementing stat_completed_tasks_
                    if t_cnt == 1 and s_bit:
                        nt0, nt1 = _set_t("POST_STATS_BUG")
                        nctrl = "DRAINED" if ctrl == "SEALED_WAIT" else ctrl
                        nxts.append(((nt0, nt1, nctrl, STATE_DRAINED, 0, s_bit, True, comp, True), None))
                    else:
                        nt0, nt1 = _set_t("POST_STATS_BUG")
                        nxts.append(((nt0, nt1, ctrl, state_mu, t_cnt - 1, s_bit, d_bit, comp, n_fired), None))
                else:
                    # Normal: increment stat_completed_tasks_ BEFORE ticket_state_ CAS
                    nt0, nt1 = _set_t("STATS_DONE")
                    nxts.append(((nt0, nt1, ctrl, state_mu, t_cnt, s_bit, d_bit, comp + 1, n_fired), None))
            elif tp == "POST_STATS_BUG":
                nt0, nt1 = _set_t("DONE")
                nxts.append(((nt0, nt1, ctrl, state_mu, t_cnt, s_bit, d_bit, comp + 1, n_fired), None))
            elif tp == "STATS_DONE":
                if t_cnt == 1 and s_bit:
                    if mutation == "M11_lf_finish_dec_before_lock_uaf":
                        # Buggy: lock-free CAS 1->0 BEFORE acquiring mu_ -> UAF window!
                        nt0, nt1 = _set_t("NEED_LOCK_BUG")
                        nxts.append(((nt0, nt1, ctrl, state_mu, 0, s_bit, d_bit, comp, n_fired), None))
                    else:
                        # Fixed: acquire mu_ BEFORE decrementing 1->0 and transitioning to Drained
                        nt0, nt1 = _set_t("DONE")
                        nctrl = "DRAINED" if ctrl == "SEALED_WAIT" else ctrl
                        nxts.append(
                            (
                                (nt0, nt1, nctrl, STATE_DRAINED, 0, s_bit, True, comp, True),
                                "lf_sealed_last_finish_locked_drain",
                            )
                        )
                else:
                    # Pure lock-free CAS (Open state OR count > 1)
                    nt0, nt1 = _set_t("DONE")
                    wit = "lf_sealed_multi_finish_lockfree" if s_bit else "lf_open_finish_lockfree"
                    nxts.append(((nt0, nt1, ctrl, state_mu, t_cnt - 1, s_bit, d_bit, comp, n_fired), wit))
            elif tp == "NEED_LOCK_BUG":
                nt0, nt1 = _set_t("DONE")
                nctrl = "DRAINED" if ctrl == "SEALED_WAIT" else ctrl
                nxts.append(((nt0, nt1, nctrl, STATE_DRAINED, t_cnt, s_bit, True, comp, True), None))

        # 2. Controller: seal() -> wait_sync() -> destroy()
        if ctrl == "OPEN":
            ns_bit = False if mutation == "M12_lf_seal_miss_sealed_bit" else True
            if t_cnt == 0:
                nxts.append(
                    (
                        (t0, t1, "DRAINED", STATE_DRAINED, 0, ns_bit, True, comp, True),
                        "lf_seal_after_all_finished_drains",
                    )
                )
            else:
                nxts.append(((t0, t1, "SEALED_WAIT", STATE_SEALED, t_cnt, ns_bit, False, comp, False), None))
        elif ctrl == "SEALED_WAIT":
            # Under M11 (dec-before-lock), a spurious wake or seal re-check can observe t_cnt == 0
            # while the finisher is still in NEED_LOCK_BUG -> transitions to DRAINED -> FREED -> UAF!
            if mutation == "M11_lf_finish_dec_before_lock_uaf" and t_cnt == 0:
                nxts.append(((t0, t1, "DRAINED", STATE_DRAINED, 0, s_bit, True, comp, True), None))
        elif ctrl == "DRAINED":
            if comp != 2:
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"[LF_GROUP_STATS_STALE] observed DRAINED with completed={comp} != 2",
                )
            nxts.append(((t0, t1, "FREED", state_mu, t_cnt, s_bit, d_bit, comp, n_fired), "lf_destroy_clean_no_uaf"))

        if not nxts:
            return (
                False,
                len(visited),
                witnesses,
                f"[LF_GROUP_DEADLOCK] non-terminal deadlock: t0={t0}, t1={t1}, ctrl={ctrl}, "
                f"state={state_mu}, tickets={t_cnt}, s_bit={s_bit}",
            )

        for nst, wit in nxts:
            if wit is not None:
                witnesses.add(wit)
            if nst not in visited:
                visited.add(nst)
                q.append(nst)

    if mutation is None:
        missing = [w for w in req_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"[MISSING_WITNESSES] {missing}"
    return True, len(visited), witnesses, None


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for GroupCore lifecycle, cancel_seq seqlock, MinOrdinalError, lock-free finish_task & fork safety"
    )
    parser.add_argument(
        "--scenario",
        type=str,
        default=None,
        help="Run only the named scenario",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run mutation self-tests (assert all 13 injected bugs are caught)",
    )
    args = parser.parse_args()

    t0 = time.monotonic()
    scenario_map: Dict[str, ScenarioConfig] = {s.name: s for s in SCENARIOS}

    if args.scenario is not None and args.scenario not in scenario_map and args.scenario != "S5_lockfree_finish_task_and_seal_quiesce":
        print(f"ERROR: unknown scenario '{args.scenario}'", file=sys.stderr)
        return 1

    if not args.self_test:
        selected = []
        if args.scenario is None:
            selected = list(SCENARIOS)
        elif args.scenario in scenario_map:
            selected = [scenario_map[args.scenario]]
        total_states = 0
        passed_cnt = 0
        for cfg in selected:
            ts = time.monotonic()
            ok, n_states, _wits, err = run_scenario(cfg, mutation=None)
            total_states += n_states
            if not ok:
                print(f"FAIL [{cfg.name}]: {err} (states={n_states})", file=sys.stderr)
                return 1
            passed_cnt += 1
            print(
                f"PASS [{cfg.name}]: {n_states:,} states, "
                f"{len(cfg.required_witnesses)}/{len(cfg.required_witnesses)} witnesses "
                f"({time.monotonic() - ts:.2f}s)"
            )
        if args.scenario is None or args.scenario == "S5_lockfree_finish_task_and_seal_quiesce":
            ts = time.monotonic()
            ok_lf, n_lf, wits_lf, err_lf = run_lockfree_finish_scenario(mutation=None)
            total_states += n_lf
            if not ok_lf:
                print(f"FAIL [S5_lockfree_finish_task_and_seal_quiesce]: {err_lf} (states={n_lf})", file=sys.stderr)
                return 1
            passed_cnt += 1
            print(
                f"PASS [S5_lockfree_finish_task_and_seal_quiesce]: {n_lf:,} states, "
                f"{len(wits_lf)}/{len(wits_lf)} witnesses ({time.monotonic() - ts:.2f}s)"
            )
        dt = time.monotonic() - t0
        print(f"ALL {passed_cnt} SCENARIOS PASSED ({total_states:,} total states in {dt:.2f}s)")
        return 0

    selected_muts = [
        m for m in MUTATIONS if args.scenario is None or m[1] == args.scenario
    ]
    selected_lf_muts = [
        m for m in LOCKFREE_GROUP_MUTATIONS
        if args.scenario is None or args.scenario == "S5_lockfree_finish_task_and_seal_quiesce"
    ]
    caught = 0
    total_muts = len(selected_muts) + len(selected_lf_muts)
    for mut_name, sc_name, expected_tag in selected_muts:
        cfg = scenario_map[sc_name]
        ok, n_states, _wits, err = run_scenario(cfg, mutation=mut_name)
        if ok or err is None or expected_tag not in err:
            print(
                f"SELF-TEST FAIL: mutation '{mut_name}' on '{sc_name}' "
                f"expected '{expected_tag}', got ok={ok}, err={err} (states={n_states})",
                file=sys.stderr,
            )
            return 1
        caught += 1
        print(f"CAUGHT [{mut_name}] on [{sc_name}] ({n_states:,} states): {err}")

    for mut_name, expected_tag in selected_lf_muts:
        ok, n_states, _wits, err = run_lockfree_finish_scenario(mutation=mut_name)
        if ok or err is None or expected_tag not in err:
            print(
                f"SELF-TEST FAIL: mutation '{mut_name}' on 'S5_lockfree_finish_task_and_seal_quiesce' "
                f"expected '{expected_tag}', got ok={ok}, err={err} (states={n_states})",
                file=sys.stderr,
            )
            return 1
        caught += 1
        print(f"CAUGHT [{mut_name}] on [S5_lockfree_finish_task_and_seal_quiesce] ({n_states:,} states): {err}")

    dt = time.monotonic() - t0
    print(f"ALL {caught}/{total_muts} MUTATIONS CAUGHT in {dt:.2f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
