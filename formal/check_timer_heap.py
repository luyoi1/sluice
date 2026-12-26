#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for TimerHeap, SLUICE_1.7 TimerCore
(UserTimer) and EngineCore::timer_arm_op (UserTimerOp)
(src/core/timer_heap.{h,cc}, src/core/timer_core.{h,cc},
src/core/byte_gate.cc:1371-1500, src/core/group_core.cc:419-431,
src/core/priority_pool.cc:440-782, src/core/op_state.cc:22-355):
  1. Min-heap ordering, O(log M) reverse index bijection (back_idx),
     reserved_slots_ / group_entries_ capacity accounting, upsert sift_up/sift_down,
     and remove_at_locked middle removal requiring sift_up
  2. Active Gate/Lane fire vs concurrent destroy() cancel_target_sync() with
     re-arm race (on_deadline_timer upsert before observing closing_),
     cancel_cv_.wait/notify_all, and post-wait second try_remove_locked()
  3. Early release of firing_id_/firing_target_ BEFORE dispatch_op_batch(),
     pending_ops_ keeping target alive until retired, and on_timer_thread
     self-deadlock guard
  4. Group schedule/fire/cancel plus begin_closing()/shutdown() clear_all_locked()
  5. SLUICE_1.7 TimerCore (UserTimer) callback mode: create child-handle ordering,
     arm/rearm/cancel/fire/callback_inflight_ (Issue #69), self-rearm & self-destroy
     guard, engine closing broadcast, and fork-poisoning early exit
  6. SLUICE_1.7 TimerCore (UserTimer) CQ mode: cq_node_ kArmed vs destroy() BUSY,
     CQ binding balance, and engine closing CQ Step-3 handoff
  7. SLUICE_1.7 EngineCore::timer_arm_op (UserTimerOp): lazy slot reservation race,
     DeadlineRbTree min re-arm, cancel vs fire kCancelStep retirement fence,
     engine close broadcast, pending_timer_ops_ quiesce barrier, and shutdown
  8. v1.7.0 TimerHeap/timer_op_mu_ 0-ABI lock optimization: prev_min!=new_min &
     was_min upsert guards with equal-deadline ties (dl=10,10,20), slc-timer pop
     vs concurrent arm/cancel race, unconditional on_timer_op_deadline() re-arm,
     and cancel_waiters_ exact accounting on cancel_cv_.notify_all()

8 mandatory scenarios, 12 invariants, 23 --self-test mutations.
Budget: MAX_STATES_PER_SCENARIO = 500_000.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Dict, List, Optional, Set, Tuple, Union

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

MAX_STATES_PER_SCENARIO = 500_000
INVALID_IDX = -1

KIND_GROUP = "GROUP"
KIND_GATE = "GATE"
KIND_LANE = "LANE"
KIND_USER_TIMER = "USER_TIMER"
KIND_USER_TIMER_OP = "USER_TIMER_OP"


@dataclass(**_DC_KW)
class Entry:
    deadline_ms: int
    timer_id: int
    target: int
    kind: str  # KIND_GROUP | KIND_GATE | KIND_LANE | KIND_USER_TIMER | KIND_USER_TIMER_OP


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4" | "S5" | "S6" | "S7" | "S8"
    num_targets: int
    required_witnesses: Tuple[str, ...]


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="S1_heap_reverse_index_3targets_upserts",
        kind="S1",
        num_targets=6,  # 3 dynamic Gate targets (0..2) + 3 background Gate targets (3..5)
        required_witnesses=(
            "upsert_inserted",
            "upsert_sifted_up",
            "upsert_sifted_down",
            "remove_middle_sift_up",
            "pop_root_removed",
            "disarm_removed",
        ),
    ),
    ScenarioConfig(
        name="S2_active_fire_vs_destroy_rearm_race",
        kind="S2",
        num_targets=1,
        required_witnesses=(
            "rearm_during_cancel_wait",
            "destroy_waited_cancel_cv",
            "post_wait_recheck_removed_entry",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S3_early_release_firing_vs_dispatch_batch_callback",
        kind="S3",
        num_targets=1,
        required_witnesses=(
            "early_release_before_dispatch",
            "destroy_returned_busy_pending_ops",
            "destroy_completed_during_callback",
            "timer_thread_cancel_skipped_wait",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S4_group_schedule_fire_cancel_and_shutdown",
        kind="S4",
        num_targets=2,
        required_witnesses=(
            "group_scheduled",
            "group_soft_timeout_fired",
            "group_cancel_waited_firing_id",
            "begin_closing_cleared_heap",
            "shutdown_joined_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S5_user_timer_cb_fire_rearm_destroy_fork",
        kind="S5",
        num_targets=1,
        required_witnesses=(
            "user_timer_created",
            "user_timer_fired_cb",
            "user_timer_self_rearmed_in_cb",
            "cb_self_destroy_rejected",
            "destroy_busy_callback_inflight",
            "stale_gen_ignored",
            "destroy_busy_pending_close",
            "destroy_waited_cancel_cv",
            "fork_during_cb_exited_cleanly",
            "destroy_fork_poisoned",
            "user_timer_destroyed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S6_user_timer_cq_mode_binding_close_destroy",
        kind="S6",
        num_targets=1,
        required_witnesses=(
            "cq_timer_armed",
            "cq_timer_cancelled_released_binding",
            "cq_timer_fired_enqueued",
            "cq_timer_close_claimed_enqueued",
            "destroy_busy_cq_armed",
            "destroy_busy_pending_close",
            "cq_drained_to_idle",
            "cq_timer_destroyed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S7_user_timer_op_arm_cancel_fire_quiesce_destroy",
        kind="S7",
        num_targets=2,
        required_witnesses=(
            "lazy_slot_race_released_extra",
            "timer_op_fired_and_rearmed_next",
            "timer_op_cancelled_updated_heap",
            "cancel_lost_race_cleanly",
            "retire_waited_for_cancel_ref",
            "close_cancelled_queued_timer_op",
            "destroy_waited_pending_timer_ops",
            "engine_destroyed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S8_timer_op_min_guard_and_equal_dl",
        kind="S8",
        num_targets=3,
        required_witnesses=(
            "arm_inserted_empty_upserted",
            "arm_earlier_min_upserted",
            "arm_skipped_upsert_non_min",
            "arm_skipped_upsert_equal_dl",
            "cancel_skipped_upsert_non_min",
            "cancel_skipped_upsert_equal_dl",
            "cancel_min_shifted_upserted",
            "cancel_last_disarmed",
            "popped_race_concurrent_arm_or_cancel",
            "on_deadline_unconditional_rearm",
            "s8_all_ops_completed_cleanly",
        ),
    ),
)


@dataclass(**_DC_KW)
class TimerState:
    heap: Tuple[Entry, ...]
    back_idx: Tuple[int, ...]
    cap: int
    group_entries: int
    reserved_slots: int
    next_id: int
    firing_id: int
    firing_target: int  # -1 if None
    closing: bool
    stop: bool
    # Timer thread state:
    #   "T_IDLE" | "T_POPPED" | "T_IN_CB" | "T_PRE_DISPATCH" |
    #   "T_DISPATCH_RETIRE" | "T_DISPATCH_CB" | "T_POST_DISPATCH" |
    #   "T_CLEAR_FIRING" | "T_SELF_WAIT" | "T_JOINED"
    t_phase: str
    t_cur_target: int
    t_cur_tid: int
    t_cur_kind: str
    t_did_rearm: bool
    t_did_self_cancel: bool
    # Per-target lifecycle / accounting (used by S1..S4)
    target_closing: Tuple[bool, ...]
    target_freed: Tuple[bool, ...]
    pending_ops: Tuple[int, ...]
    # Destroyer / canceler state (for S2/S3/S4)
    #   "D_INIT" | "D_AFTER_FIRST_REMOVE" | "D_WAIT_CV" | "D_WOKEN" | "D_RECHECK" | "D_FREED"
    d_phase: str
    d_target: int
    d_tid: int
    d_saw_busy: bool
    d_post_wait_done: bool
    # S1 op budget
    s1_ops_left: int
    # S4 group scheduling tracking
    g_scheduled_once: Tuple[bool, ...]
    g_tid: Tuple[int, ...]
    g_cancel_phase: Tuple[str, ...]  # "NONE" | "WAIT_CV" | "WOKEN" | "RECHECK" | "DONE"
    g_cancel_tid: Tuple[int, ...]
    did_begin_closing: bool
    cancel_waiters: int
    # Fault latched on invariant-violating transition
    fault: Optional[str]


def _set_tuple(t: Tuple, idx: int, val) -> Tuple:
    lst = list(t)
    lst[idx] = val
    return tuple(lst)


def _update_state(st: TimerState, **kw) -> TimerState:
    return TimerState(
        heap=kw.get("heap", st.heap),
        back_idx=kw.get("back_idx", st.back_idx),
        cap=kw.get("cap", st.cap),
        group_entries=kw.get("group_entries", st.group_entries),
        reserved_slots=kw.get("reserved_slots", st.reserved_slots),
        next_id=kw.get("next_id", st.next_id),
        firing_id=kw.get("firing_id", st.firing_id),
        firing_target=kw.get("firing_target", st.firing_target),
        closing=kw.get("closing", st.closing),
        stop=kw.get("stop", st.stop),
        t_phase=kw.get("t_phase", st.t_phase),
        t_cur_target=kw.get("t_cur_target", st.t_cur_target),
        t_cur_tid=kw.get("t_cur_tid", st.t_cur_tid),
        t_cur_kind=kw.get("t_cur_kind", st.t_cur_kind),
        t_did_rearm=kw.get("t_did_rearm", st.t_did_rearm),
        t_did_self_cancel=kw.get("t_did_self_cancel", st.t_did_self_cancel),
        target_closing=kw.get("target_closing", st.target_closing),
        target_freed=kw.get("target_freed", st.target_freed),
        pending_ops=kw.get("pending_ops", st.pending_ops),
        d_phase=kw.get("d_phase", st.d_phase),
        d_target=kw.get("d_target", st.d_target),
        d_tid=kw.get("d_tid", st.d_tid),
        d_saw_busy=kw.get("d_saw_busy", st.d_saw_busy),
        d_post_wait_done=kw.get("d_post_wait_done", st.d_post_wait_done),
        s1_ops_left=kw.get("s1_ops_left", st.s1_ops_left),
        g_scheduled_once=kw.get("g_scheduled_once", st.g_scheduled_once),
        g_tid=kw.get("g_tid", st.g_tid),
        g_cancel_phase=kw.get("g_cancel_phase", st.g_cancel_phase),
        g_cancel_tid=kw.get("g_cancel_tid", st.g_cancel_tid),
        did_begin_closing=kw.get("did_begin_closing", st.did_begin_closing),
        cancel_waiters=kw.get("cancel_waiters", st.cancel_waiters),
        fault=kw.get("fault", st.fault),
    )


# ---------------------------------------------------------------------------
# Faithful TimerHeap primitives (matching src/core/timer_heap.cc line-for-line)
# ---------------------------------------------------------------------------

def _place_entry(
    heap: List[Entry], back: List[int], idx: int, e: Entry, update_back: bool = True
) -> None:
    heap[idx] = e
    if update_back:
        back[e.target] = idx


def _swap_entries(
    heap: List[Entry], back: List[int], a: int, b: int, mut: Optional[str]
) -> None:
    if a == b:
        return
    tmp = heap[a]
    _place_entry(heap, back, a, heap[b], update_back=True)
    # M3_corrupt_back_idx_on_swap forgets to update back_idx for the swapped-in entry at b
    _place_entry(
        heap, back, b, tmp,
        update_back=(mut != "M3_corrupt_back_idx_on_swap"),
    )


def _sift_up(heap: List[Entry], back: List[int], idx: int, mut: Optional[str]) -> None:
    while idx > 0:
        parent = (idx - 1) // 2
        if heap[parent].deadline_ms <= heap[idx].deadline_ms:
            break
        _swap_entries(heap, back, parent, idx, mut)
        idx = parent


def _sift_down(heap: List[Entry], back: List[int], idx: int, mut: Optional[str]) -> None:
    n = len(heap)
    while True:
        smallest = idx
        left = idx * 2 + 1
        right = idx * 2 + 2
        if left < n and heap[left].deadline_ms < heap[smallest].deadline_ms:
            smallest = left
        if right < n and heap[right].deadline_ms < heap[smallest].deadline_ms:
            smallest = right
        if smallest == idx:
            break
        _swap_entries(heap, back, idx, smallest, mut)
        idx = smallest


def _remove_at(
    heap: List[Entry], back: List[int], group_entries: int, idx: int, mut: Optional[str]
) -> Tuple[int, Optional[str]]:
    wit: Optional[str] = None
    removed = heap[idx]
    if removed.kind == KIND_GROUP and group_entries > 0:
        group_entries -= 1
    back[removed.target] = INVALID_IDX
    last = len(heap) - 1
    last_entry = heap.pop()
    if idx != last:
        _place_entry(heap, back, idx, last_entry, update_back=True)
        if idx > 0 and heap[idx].deadline_ms < heap[(idx - 1) // 2].deadline_ms:
            if mut == "M4_skip_sift_up_on_remove_middle":
                _sift_down(heap, back, idx, mut)
            else:
                _sift_up(heap, back, idx, mut)
                wit = "remove_middle_sift_up"
        else:
            _sift_down(heap, back, idx, mut)
    return group_entries, wit


def _upsert_target(
    st: TimerState, target: int, kind: str, deadline_ms: int, mut: Optional[str]
) -> Tuple[TimerState, Optional[str]]:
    if st.stop or st.closing:
        return st, None
    heap = list(st.heap)
    back = list(st.back_idx)
    idx = back[target]
    if idx != INVALID_IDX:
        old_dl = heap[idx].deadline_ms
        heap[idx] = Entry(deadline_ms=deadline_ms, timer_id=heap[idx].timer_id, target=target, kind=kind)
        wit: Optional[str] = None
        if deadline_ms < old_dl:
            _sift_up(heap, back, idx, mut)
            wit = "upsert_sifted_up"
        elif deadline_ms > old_dl:
            _sift_down(heap, back, idx, mut)
            wit = "upsert_sifted_down"
        return _update_state(st, heap=tuple(heap), back_idx=tuple(back)), wit

    if len(heap) >= st.cap:
        return (
            _update_state(
                st,
                fault=f"[INV3_CAPACITY_RESERVED] upsert overflow: size={len(heap)} >= cap={st.cap}",
            ),
            None,
        )
    tid = st.next_id
    heap.append(Entry(deadline_ms=deadline_ms, timer_id=tid, target=target, kind=kind))
    _place_entry(heap, back, len(heap) - 1, heap[-1], update_back=True)
    _sift_up(heap, back, len(heap) - 1, mut)
    return (
        _update_state(st, heap=tuple(heap), back_idx=tuple(back), next_id=tid + 1),
        "upsert_inserted",
    )


def _try_remove_target(
    st: TimerState, target: int, kind: str, mut: Optional[str], timer_id: Optional[int] = None
) -> Tuple[TimerState, bool, Optional[str]]:
    idx = st.back_idx[target]
    if idx == INVALID_IDX or idx >= len(st.heap):
        return st, False, None
    e = st.heap[idx]
    if e.target != target or e.kind != kind:
        return st, False, None
    if timer_id is not None and e.timer_id != timer_id:
        return st, False, None
    heap = list(st.heap)
    back = list(st.back_idx)
    ge, wit = _remove_at(heap, back, st.group_entries, idx, mut)
    return (
        _update_state(st, heap=tuple(heap), back_idx=tuple(back), group_entries=ge),
        True,
        wit,
    )


def _clear_all(st: TimerState, mut: Optional[str]) -> TimerState:
    if mut == "M7_omit_clear_all_back_idx_on_shutdown":
        # Bug: clears heap & counters without resetting back_idx entries to INVALID_IDX!
        return _update_state(st, heap=(), group_entries=0)
    return _update_state(
        st,
        heap=(),
        back_idx=tuple(INVALID_IDX for _ in st.back_idx),
        group_entries=0,
    )


def make_initial_state(cfg: ScenarioConfig) -> TimerState:
    n = cfg.num_targets
    if cfg.kind == "S1":
        # Valid 6-entry min-heap:
        #   idx 0: B3 (dl=1), idx 1: B4 (dl=10), idx 2: B5 (dl=5),
        #   idx 3: T0 (dl=12), idx 4: T1 (dl=13), idx 5: T2 (dl=6)
        # Removing T0 (idx 3) pulls T2 (dl=6) under B4 (dl=10), exercising sift_up on remove_middle!
        heap = (
            Entry(deadline_ms=1, timer_id=1, target=3, kind=KIND_GATE),
            Entry(deadline_ms=10, timer_id=2, target=4, kind=KIND_GATE),
            Entry(deadline_ms=5, timer_id=3, target=5, kind=KIND_GATE),
            Entry(deadline_ms=12, timer_id=4, target=0, kind=KIND_GATE),
            Entry(deadline_ms=13, timer_id=5, target=1, kind=KIND_GATE),
            Entry(deadline_ms=6, timer_id=6, target=2, kind=KIND_GATE),
        )
        back = (3, 4, 5, 0, 1, 2)
        return TimerState(
            heap=heap, back_idx=back, cap=6, group_entries=0, reserved_slots=6,
            next_id=7, firing_id=0, firing_target=-1, closing=False, stop=False,
            t_phase="T_IDLE", t_cur_target=-1, t_cur_tid=0, t_cur_kind=KIND_GATE,
            t_did_rearm=False, t_did_self_cancel=False,
            target_closing=(False,) * n, target_freed=(False,) * n, pending_ops=(0,) * n,
            d_phase="D_INIT", d_target=-1, d_tid=0, d_saw_busy=False, d_post_wait_done=False,
            s1_ops_left=4,
            g_scheduled_once=(), g_tid=(), g_cancel_phase=(), g_cancel_tid=(),
            did_begin_closing=False, cancel_waiters=0, fault=None,
        )

    if cfg.kind in ("S2", "S3"):
        heap = (Entry(deadline_ms=10, timer_id=1, target=0, kind=KIND_GATE),)
        back = (0,)
        return TimerState(
            heap=heap, back_idx=back, cap=1, group_entries=0, reserved_slots=1,
            next_id=2, firing_id=0, firing_target=-1, closing=False, stop=False,
            t_phase="T_IDLE", t_cur_target=-1, t_cur_tid=0, t_cur_kind=KIND_GATE,
            t_did_rearm=False, t_did_self_cancel=False,
            target_closing=(False,), target_freed=(False,), pending_ops=(0,),
            d_phase="D_INIT", d_target=0, d_tid=0, d_saw_busy=False, d_post_wait_done=False,
            s1_ops_left=0,
            g_scheduled_once=(), g_tid=(), g_cancel_phase=(), g_cancel_tid=(),
            did_begin_closing=False, cancel_waiters=0, fault=None,
        )

    # S4: 2 Group targets, initially unscheduled
    return TimerState(
        heap=(), back_idx=(INVALID_IDX, INVALID_IDX), cap=2, group_entries=0, reserved_slots=0,
        next_id=1, firing_id=0, firing_target=-1, closing=False, stop=False,
        t_phase="T_IDLE", t_cur_target=-1, t_cur_tid=0, t_cur_kind=KIND_GROUP,
        t_did_rearm=False, t_did_self_cancel=False,
        target_closing=(False, False), target_freed=(False, False), pending_ops=(0, 0),
        d_phase="D_INIT", d_target=-1, d_tid=0, d_saw_busy=False, d_post_wait_done=False,
        s1_ops_left=0,
        g_scheduled_once=(False, False), g_tid=(0, 0),
        g_cancel_phase=("NONE", "NONE"), g_cancel_tid=(0, 0),
        did_begin_closing=False, cancel_waiters=0, fault=None,
    )


def _is_terminal(st: TimerState, cfg: ScenarioConfig) -> bool:
    if cfg.kind == "S1":
        return st.s1_ops_left == 0 and st.t_phase == "T_IDLE"
    if cfg.kind in ("S2", "S3"):
        return st.d_phase == "D_FREED" and st.t_phase == "T_IDLE"
    # S4
    return (
        st.stop
        and st.t_phase == "T_JOINED"
        and all(p in ("NONE", "DONE") for p in st.g_cancel_phase)
    )


def check_invariants(st: TimerState, cfg: ScenarioConfig) -> Optional[str]:
    if st.fault is not None:
        return st.fault

    # INV1_HEAP_ORDER
    for i in range(1, len(st.heap)):
        parent = (i - 1) // 2
        if st.heap[parent].deadline_ms > st.heap[i].deadline_ms:
            return (
                f"[INV1_HEAP_ORDER] heap[{parent}].dl={st.heap[parent].deadline_ms} > "
                f"heap[{i}].dl={st.heap[i].deadline_ms}, heap={st.heap}"
            )

    # INV2_REVERSE_INDEX_BIJECTION
    in_heap_targets: Set[int] = set()
    for i, e in enumerate(st.heap):
        if e.target in in_heap_targets:
            return f"[INV2_REVERSE_INDEX_BIJECTION] duplicate target {e.target} in heap"
        in_heap_targets.add(e.target)
        if st.back_idx[e.target] != i:
            return (
                f"[INV2_REVERSE_INDEX_BIJECTION] heap[{i}].target={e.target} but "
                f"back_idx[{e.target}]={st.back_idx[e.target]}"
            )
    for t, bidx in enumerate(st.back_idx):
        if t not in in_heap_targets and bidx != INVALID_IDX:
            return (
                f"[INV2_REVERSE_INDEX_BIJECTION] target {t} not in heap but "
                f"back_idx[{t}]={bidx} != INVALID_IDX"
            )

    # INV4_NO_TARGET_UAF
    for t, freed in enumerate(st.target_freed):
        if freed:
            if st.firing_target == t:
                return f"[INV4_NO_TARGET_UAF] target {t} freed while firing_target=={t}"
            if st.t_phase in ("T_POPPED", "T_IN_CB", "T_CLEAR_FIRING") and st.t_cur_target == t:
                return f"[INV4_NO_TARGET_UAF] target {t} freed while timer thread in {st.t_phase}"
            if st.pending_ops[t] > 0:
                return f"[INV4_NO_TARGET_UAF] target {t} freed with pending_ops={st.pending_ops[t]}"
            if t in in_heap_targets or st.back_idx[t] != INVALID_IDX:
                return (
                    f"[INV4_NO_TARGET_UAF] target {t} freed while still armed in heap "
                    f"(back_idx={st.back_idx[t]})"
                )

    # INV3_CAPACITY_RESERVED
    actual_groups = sum(1 for e in st.heap if e.kind == KIND_GROUP)
    actual_reserved_used = sum(1 for e in st.heap if e.kind in (KIND_GATE, KIND_LANE))
    if st.group_entries != actual_groups:
        return (
            f"[INV3_CAPACITY_RESERVED] group_entries={st.group_entries} != actual={actual_groups}"
        )
    if len(st.heap) > st.cap or (st.group_entries + st.reserved_slots) > st.cap:
        return (
            f"[INV3_CAPACITY_RESERVED] size={len(st.heap)}, group={st.group_entries}, "
            f"reserved={st.reserved_slots}, cap={st.cap}"
        )
    if actual_reserved_used > st.reserved_slots:
        return (
            f"[INV3_CAPACITY_RESERVED] reserved used {actual_reserved_used} > "
            f"reserved_slots={st.reserved_slots}"
        )

    # INV5_POST_CANCEL_SYNC_CLEAN
    if cfg.kind in ("S2", "S3") and st.d_phase == "D_FREED":
        t = st.d_target
        if t in in_heap_targets or st.back_idx[t] != INVALID_IDX:
            return (
                f"[INV5_POST_CANCEL_SYNC_CLEAN] cancel_target_sync returned with target {t} "
                f"still in heap (back_idx={st.back_idx[t]})"
            )
        if st.firing_target == t:
            return (
                f"[INV5_POST_CANCEL_SYNC_CLEAN] cancel_target_sync returned with "
                f"firing_target=={t}"
            )
    if cfg.kind == "S4":
        for g, cphase in enumerate(st.g_cancel_phase):
            if cphase == "DONE":
                if g in in_heap_targets or st.back_idx[g] != INVALID_IDX:
                    return (
                        f"[INV5_POST_CANCEL_SYNC_CLEAN] group {g} cancel DONE with "
                        f"back_idx[{g}]={st.back_idx[g]}"
                    )

    # INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT (explicit check for self-wait on timer thread)
    if st.t_phase == "T_SELF_WAIT":
        return (
            "[INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT] timer thread called cancel_cv_.wait() "
            f"on itself while firing_target={st.firing_target}"
        )

    # INV11_CANCEL_WAITERS_BALANCE
    if st.cancel_waiters < 0:
        return f"[INV11_CANCEL_WAITERS_BALANCE] negative cancel_waiters={st.cancel_waiters}"
    if _is_terminal(st, cfg) and st.cancel_waiters != 0:
        return (
            f"[INV11_CANCEL_WAITERS_BALANCE] terminal state with "
            f"cancel_waiters={st.cancel_waiters} != 0"
        )

    return None


def _step_s1(st: TimerState, mut: Optional[str]) -> List[Tuple[TimerState, Optional[str]]]:
    out: List[Tuple[TimerState, Optional[str]]] = []
    if st.s1_ops_left == 0:
        return out

    # Dynamic targets 0..2 can disarm or upsert with deadlines exercising sift_up & sift_down
    for t in (0, 1, 2):
        if st.back_idx[t] != INVALID_IDX:
            # Disarm target t
            ns, removed, wit = _try_remove_target(st, t, KIND_GATE, mut)
            if removed:
                out.append((
                    _update_state(ns, s1_ops_left=st.s1_ops_left - 1),
                    wit or "disarm_removed",
                ))
            # Upsert with earlier or later deadline
            for dl in (2, 14):
                cur_dl = st.heap[st.back_idx[t]].deadline_ms
                if dl != cur_dl:
                    ns, wit = _upsert_target(st, t, KIND_GATE, dl, mut)
                    out.append((
                        _update_state(ns, s1_ops_left=st.s1_ops_left - 1),
                        wit,
                    ))
        else:
            # Re-insert target t
            for dl in (2, 7):
                ns, wit = _upsert_target(st, t, KIND_GATE, dl, mut)
                out.append((
                    _update_state(ns, s1_ops_left=st.s1_ops_left - 1),
                    wit,
                ))

    # Timer thread pop root (remove_at_locked(0))
    if st.heap:
        root = st.heap[0]
        ns, removed, wit = _try_remove_target(st, root.target, root.kind, mut)
        if removed:
            out.append((
                _update_state(ns, s1_ops_left=st.s1_ops_left - 1),
                wit or "pop_root_removed",
            ))

    return out


def _step_s2(st: TimerState, mut: Optional[str]) -> List[Tuple[TimerState, Optional[str]]]:
    out: List[Tuple[TimerState, Optional[str]]] = []

    # 1. Timer thread transitions
    if st.t_phase == "T_IDLE":
        if st.heap and not st.stop:
            e = st.heap[0]
            heap = list(st.heap)
            back = list(st.back_idx)
            ge, _ = _remove_at(heap, back, st.group_entries, 0, mut)
            out.append((
                _update_state(
                    st,
                    heap=tuple(heap),
                    back_idx=tuple(back),
                    group_entries=ge,
                    firing_id=e.timer_id,
                    firing_target=e.target,
                    t_phase="T_POPPED",
                    t_cur_target=e.target,
                    t_cur_tid=e.timer_id,
                    t_cur_kind=e.kind,
                ),
                None,
            ))

    elif st.t_phase == "T_POPPED":
        out.append((_update_state(st, t_phase="T_IN_CB"), None))

    elif st.t_phase == "T_IN_CB":
        # Path A: on_deadline_timer observed closing_ == True (no re-arm)
        out.append((_update_state(st, t_phase="T_CLEAR_FIRING"), None))
        # Path B: on_deadline_timer read Gate::closing_ == False BEFORE destroy() set it,
        # and re-arms T0 via upsert_target_nonblocking() while firing_target_ == T0!
        if not st.t_did_rearm and st.back_idx[0] == INVALID_IDX:
            ns, _ = _upsert_target(st, 0, KIND_GATE, 20, mut)
            wit = "rearm_during_cancel_wait" if st.d_phase == "D_WAIT_CV" else None
            out.append((
                _update_state(ns, t_phase="T_CLEAR_FIRING", t_did_rearm=True),
                wit,
            ))

    elif st.t_phase == "T_CLEAR_FIRING":
        # Acquire mu_, clear firing_id_/firing_target_,
        # if (cancel_waiters_ > 0u) cancel_cv_.notify_all()
        new_d = st.d_phase
        if (
            st.d_phase == "D_WAIT_CV"
            and st.cancel_waiters > 0
            and mut != "M8_omit_cancel_cv_notify"
        ):
            new_d = "D_WOKEN"
        out.append((
            _update_state(
                st,
                firing_id=0,
                firing_target=-1,
                t_phase="T_IDLE",
                t_cur_target=-1,
                t_cur_tid=0,
                d_phase=new_d,
            ),
            None,
        ))

    # 2. Destroyer thread transitions: destroy() -> cancel_target_sync(0)
    if st.d_phase == "D_INIT":
        # Set target closing_, then enter cancel_target_sync(0) under LockGuard(mu_):
        # first try_remove_locked() + firing_target_ check execute atomically under mu_.
        ns, _, _ = _try_remove_target(st, 0, KIND_GATE, mut)
        if mut == "M2_skip_cancel_cv_wait":
            # Bug: skips while (firing_target_ == target) cancel_cv_.wait(mu_) and frees immediately!
            out.append((
                _update_state(
                    ns,
                    target_closing=(True,),
                    reserved_slots=max(0, ns.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                ),
                "destroy_completed_cleanly",
            ))
        elif ns.firing_target == 0:
            inc = 0 if mut == "M22_cancel_waiters_forgot_increment_or_decrement" else 1
            out.append((
                _update_state(
                    ns,
                    target_closing=(True,),
                    d_phase="D_WAIT_CV",
                    cancel_waiters=ns.cancel_waiters + inc,
                ),
                "destroy_waited_cancel_cv",
            ))
        else:
            out.append((
                _update_state(
                    ns,
                    target_closing=(True,),
                    reserved_slots=max(0, ns.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                    d_post_wait_done=True,
                ),
                "destroy_completed_cleanly",
            ))

    elif st.d_phase == "D_WOKEN":
        # Woken from cancel_cv_.wait(mu_) holding TimerHeap::mu_
        if st.firing_target == 0:
            out.append((_update_state(st, d_phase="D_WAIT_CV"), None))
        elif mut == "M1_omit_post_wait_recheck":
            # Bug: omits second try_remove_locked() after exiting wait loop!
            out.append((
                _update_state(
                    st,
                    reserved_slots=max(0, st.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                    cancel_waiters=st.cancel_waiters - 1,
                ),
                "destroy_completed_cleanly",
            ))
        else:
            # Second try_remove_locked() under the SAME mu_ acquisition
            ns, removed, _ = _try_remove_target(st, 0, KIND_GATE, mut)
            dec = 0 if mut == "M23_cancel_waiters_forgot_decrement" else 1
            wit = "post_wait_recheck_removed_entry" if removed else "destroy_completed_cleanly"
            out.append((
                _update_state(
                    ns,
                    reserved_slots=max(0, ns.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                    d_post_wait_done=True,
                    cancel_waiters=ns.cancel_waiters - dec,
                ),
                wit,
            ))

    return out


def _step_s3(st: TimerState, mut: Optional[str]) -> List[Tuple[TimerState, Optional[str]]]:
    out: List[Tuple[TimerState, Optional[str]]] = []

    # 1. Timer thread transitions
    if st.t_phase == "T_IDLE":
        if st.heap and not st.stop:
            e = st.heap[0]
            heap = list(st.heap)
            back = list(st.back_idx)
            ge, _ = _remove_at(heap, back, st.group_entries, 0, mut)
            out.append((
                _update_state(
                    st,
                    heap=tuple(heap),
                    back_idx=tuple(back),
                    group_entries=ge,
                    firing_id=e.timer_id,
                    firing_target=e.target,
                    t_phase="T_IN_CB",
                    t_cur_target=e.target,
                    t_cur_tid=e.timer_id,
                    t_cur_kind=e.kind,
                ),
                None,
            ))

    elif st.t_phase == "T_IN_CB":
        # Re-entrant cancel_target_sync(T0) on timer thread while firing_target_ == T0
        if not st.t_did_self_cancel:
            if mut == "M6_skip_on_timer_thread_guard":
                # Bug: omits if (!on_timer_thread), calls cancel_cv_.wait(mu_) on itself!
                out.append((
                    _update_state(st, t_phase="T_SELF_WAIT", t_did_self_cancel=True),
                    None,
                ))
            else:
                ns, _, _ = _try_remove_target(st, 0, KIND_GATE, mut)
                out.append((
                    _update_state(ns, t_did_self_cancel=True),
                    "timer_thread_cancel_skipped_wait",
                ))
        # Produce batch_head with 1 op holding pending_ops_ = 1 ONLY if Gate::closing_ is False
        # (matches byte_gate.cc:1378 under Gate::mu_); otherwise return empty batch.
        if not st.target_closing[0]:
            out.append((
                _update_state(
                    st,
                    pending_ops=(1,),
                    t_phase="T_PRE_DISPATCH",
                ),
                None,
            ))
        else:
            out.append((
                _update_state(
                    st,
                    t_phase="T_PRE_DISPATCH",
                ),
                None,
            ))

    elif st.t_phase == "T_PRE_DISPATCH":
        if mut == "M5_clear_firing_after_dispatch_batch":
            # Bug: keeps firing_id_/firing_target_ held across dispatch_op_batch()!
            out.append((_update_state(st, t_phase="T_DISPATCH_RETIRE"), None))
        else:
            # Real code (timer_heap.cc:556-560): clear firing_* & notify if cancel_waiters_ > 0
            new_d = "D_WOKEN" if (st.d_phase == "D_WAIT_CV" and st.cancel_waiters > 0) else st.d_phase
            out.append((
                _update_state(
                    st,
                    firing_id=0,
                    firing_target=-1,
                    t_phase="T_DISPATCH_RETIRE",
                    d_phase=new_d,
                ),
                "early_release_before_dispatch",
            ))

    elif st.t_phase == "T_DISPATCH_RETIRE":
        # dispatch_op_batch retires op (pending_ops_ -> 0) before invoking user callback
        out.append((
            _update_state(st, pending_ops=(0,), t_phase="T_DISPATCH_CB"),
            None,
        ))

    elif st.t_phase == "T_DISPATCH_CB":
        # User callback synchronizes with any in-flight destroy() (AB-BA test for M5!):
        # - If destroy() hasn't started yet (D_INIT) or already finished (D_FREED), callback can return!
        # - If destroy() is currently in flight (D_AFTER_FIRST_REMOVE/D_WAIT_CV/D_WOKEN/D_RECHECK),
        #   callback waits for D_FREED (modeling join()/wait for destroyer completion).
        if st.d_phase in ("D_INIT", "D_FREED"):
            next_t = "T_POST_DISPATCH" if (st.firing_target != -1) else "T_IDLE"
            wit = "destroy_completed_during_callback" if st.d_phase == "D_FREED" else None
            out.append((
                _update_state(
                    st,
                    t_phase=next_t,
                    t_cur_target=-1 if next_t == "T_IDLE" else st.t_cur_target,
                    t_cur_tid=0 if next_t == "T_IDLE" else st.t_cur_tid,
                ),
                wit,
            ))

    elif st.t_phase == "T_POST_DISPATCH":
        # M5 only: clears firing_* after dispatch_op_batch() returns
        new_d = "D_WOKEN" if (st.d_phase == "D_WAIT_CV" and st.cancel_waiters > 0) else st.d_phase
        out.append((
            _update_state(
                st,
                firing_id=0,
                firing_target=-1,
                t_phase="T_IDLE",
                t_cur_target=-1,
                t_cur_tid=0,
                d_phase=new_d,
            ),
            None,
        ))

    # 2. Destroyer thread transitions
    if st.d_phase == "D_INIT":
        if st.pending_ops[0] > 0:
            if not st.d_saw_busy:
                out.append((
                    _update_state(st, d_saw_busy=True),
                    "destroy_returned_busy_pending_ops",
                ))
        else:
            # Set target closing_, then enter cancel_target_sync(0) atomically under mu_
            ns, _, _ = _try_remove_target(st, 0, KIND_GATE, mut)
            if ns.firing_target == 0:
                out.append((
                    _update_state(
                        ns,
                        target_closing=(True,),
                        d_phase="D_WAIT_CV",
                        cancel_waiters=ns.cancel_waiters + 1,
                    ),
                    None,
                ))
            else:
                wit = (
                    "destroy_completed_during_callback"
                    if ns.t_phase in ("T_DISPATCH_RETIRE", "T_DISPATCH_CB")
                    else "destroy_completed_cleanly"
                )
                out.append((
                    _update_state(
                        ns,
                        target_closing=(True,),
                        reserved_slots=max(0, ns.reserved_slots - 1),
                        target_freed=(True,),
                        d_phase="D_FREED",
                        d_post_wait_done=True,
                    ),
                    wit,
                ))

    elif st.d_phase == "D_WOKEN":
        # Woken from cancel_cv_.wait(mu_) holding TimerHeap::mu_
        if st.firing_target == 0:
            out.append((_update_state(st, d_phase="D_WAIT_CV"), None))
        else:
            ns, _, _ = _try_remove_target(st, 0, KIND_GATE, mut)
            wit = (
                "destroy_completed_during_callback"
                if st.t_phase in ("T_DISPATCH_RETIRE", "T_DISPATCH_CB")
                else "destroy_completed_cleanly"
            )
            out.append((
                _update_state(
                    ns,
                    reserved_slots=max(0, ns.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                    d_post_wait_done=True,
                    cancel_waiters=ns.cancel_waiters - 1,
                ),
                wit,
            ))

    return out


def _step_s4(st: TimerState, mut: Optional[str]) -> List[Tuple[TimerState, Optional[str]]]:
    out: List[Tuple[TimerState, Optional[str]]] = []

    # 1. Group schedule / cancel
    for g in (0, 1):
        if (not st.g_scheduled_once[g]) and (not st.closing) and (not st.stop):
            heap = list(st.heap)
            back = list(st.back_idx)
            tid = st.next_id
            dl = 10 + g * 10
            heap.append(Entry(deadline_ms=dl, timer_id=tid, target=g, kind=KIND_GROUP))
            _place_entry(heap, back, len(heap) - 1, heap[-1], update_back=True)
            _sift_up(heap, back, len(heap) - 1, mut)
            out.append((
                _update_state(
                    st,
                    heap=tuple(heap),
                    back_idx=tuple(back),
                    group_entries=st.group_entries + 1,
                    next_id=tid + 1,
                    g_scheduled_once=_set_tuple(st.g_scheduled_once, g, True),
                    g_tid=_set_tuple(st.g_tid, g, tid),
                ),
                "group_scheduled",
            ))

        cphase = st.g_cancel_phase[g]
        if cphase == "NONE" and st.g_scheduled_once[g]:
            tid = st.g_tid[g]
            ns, _, _ = _try_remove_target(st, g, KIND_GROUP, mut, timer_id=tid)
            if ns.firing_id == tid:
                inc = 0 if mut == "M22_cancel_waiters_forgot_increment_or_decrement" else 1
                out.append((
                    _update_state(
                        ns,
                        g_cancel_phase=_set_tuple(ns.g_cancel_phase, g, "WAIT_CV"),
                        g_cancel_tid=_set_tuple(ns.g_cancel_tid, g, tid),
                        cancel_waiters=ns.cancel_waiters + inc,
                    ),
                    "group_cancel_waited_firing_id",
                ))
            else:
                out.append((
                    _update_state(
                        ns,
                        g_cancel_phase=_set_tuple(ns.g_cancel_phase, g, "DONE"),
                        g_cancel_tid=_set_tuple(ns.g_cancel_tid, g, tid),
                    ),
                    None,
                ))
        elif cphase == "WOKEN":
            tid = st.g_cancel_tid[g]
            if st.firing_id == tid:
                out.append((
                    _update_state(st, g_cancel_phase=_set_tuple(st.g_cancel_phase, g, "WAIT_CV")),
                    None,
                ))
            else:
                ns, _, _ = _try_remove_target(st, g, KIND_GROUP, mut, timer_id=tid)
                dec = 0 if mut == "M23_cancel_waiters_forgot_decrement" else 1
                out.append((
                    _update_state(
                        ns,
                        g_cancel_phase=_set_tuple(ns.g_cancel_phase, g, "DONE"),
                        cancel_waiters=ns.cancel_waiters - dec,
                    ),
                    None,
                ))

    # 2. Timer thread firing on_soft_timeout
    if st.t_phase == "T_IDLE":
        if st.stop:
            out.append((_update_state(st, t_phase="T_JOINED"), "shutdown_joined_cleanly"))
        elif st.heap:
            e = st.heap[0]
            heap = list(st.heap)
            back = list(st.back_idx)
            ge, _ = _remove_at(heap, back, st.group_entries, 0, mut)
            out.append((
                _update_state(
                    st,
                    heap=tuple(heap),
                    back_idx=tuple(back),
                    group_entries=ge,
                    firing_id=e.timer_id,
                    firing_target=e.target,
                    t_phase="T_IN_CB",
                    t_cur_target=e.target,
                    t_cur_tid=e.timer_id,
                    t_cur_kind=e.kind,
                ),
                "group_soft_timeout_fired",
            ))

    elif st.t_phase == "T_IN_CB":
        out.append((_update_state(st, t_phase="T_CLEAR_FIRING"), None))

    elif st.t_phase == "T_CLEAR_FIRING":
        new_gcp = list(st.g_cancel_phase)
        if st.cancel_waiters > 0:
            for g in (0, 1):
                if new_gcp[g] == "WAIT_CV" and st.g_cancel_tid[g] == st.firing_id:
                    new_gcp[g] = "WOKEN"
        out.append((
            _update_state(
                st,
                firing_id=0,
                firing_target=-1,
                t_phase="T_IDLE",
                t_cur_target=-1,
                t_cur_tid=0,
                g_cancel_phase=tuple(new_gcp),
            ),
            None,
        ))

    # 3. begin_closing() and shutdown()
    if (not st.did_begin_closing) and any(st.g_scheduled_once):
        ns = _clear_all(st, mut)
        out.append((
            _update_state(ns, closing=True, did_begin_closing=True),
            "begin_closing_cleared_heap",
        ))

    if st.did_begin_closing and (not st.stop):
        ns = _clear_all(st, mut)
        out.append((_update_state(ns, stop=True), None))

    return out


# ---------------------------------------------------------------------------
# SLUICE_1.7 TimerCore (UserTimer) & EngineCore::timer_arm_op (UserTimerOp)
# ---------------------------------------------------------------------------

@dataclass(**_DC_KW)
class UserTimerCbState:
    heap: Tuple[Entry, ...]
    back_idx: int
    reserved_slots: int
    firing_id: int
    firing_target: int
    heap_closing: bool
    live_children: int
    registered: bool
    engine_closing: bool
    create_phase: str  # "CR_INIT" | "CR_HANDLE" | "CR_SLOT" | "CR_REG" | "CR_LIVE"
    armed: bool
    closing: bool
    destroying: bool
    pending_close_dispatch: int
    callback_inflight: int
    arm_gen: int
    arms_left: int
    did_cancel: bool
    t_phase: str  # "T_IDLE" | "T_POPPED" | "T_AFTER_ON_FIRE" | "T_USER_CB" | "T_AFTER_CB" | "T_FORK_EXITED"
    t_cur_gen: int
    t_should_dispatch: bool
    t_did_self_rearm: bool
    t_did_self_destroy_check: bool
    t_saved_fork_gen: int
    close_phase: str  # "C_NONE" | "C_CLAIMED" | "C_IN_CB" | "C_DONE" | "C_FORK_EXITED"
    close_saved_fork_gen: int
    d_phase: str  # "D_INIT" | "D_WAIT_CV" | "D_WOKEN" | "D_FREED" | "D_FORK_POISONED"
    d_saw_busy_cb: bool
    d_saw_busy_close: bool
    freed: bool
    fork_gen: int
    fault: Optional[str]


@dataclass(**_DC_KW)
class UserTimerCqState:
    heap: Tuple[Entry, ...]
    back_idx: int
    reserved_slots: int
    firing_id: int
    firing_target: int
    heap_closing: bool
    live_children: int
    registered: bool
    engine_closing: bool
    armed: bool
    closing: bool
    destroying: bool
    pending_close_dispatch: int
    arm_gen: int
    arms_left: int
    did_cancel: bool
    cq_state: str  # "IDLE" | "ARMED" | "ENQUEUED"
    cq_bindings: int
    t_phase: str  # "T_IDLE" | "T_POPPED" | "T_AFTER_ON_FIRE" | "T_CQ_ENQUEUE"
    t_cur_gen: int
    t_should_dispatch: bool
    close_phase: str  # "C_NONE" | "C_CLAIMED" | "C_CQ_ENQUEUE" | "C_DONE"
    d_phase: str  # "D_INIT" | "D_WAIT_CV" | "D_WOKEN" | "D_FREED"
    d_saw_busy_cq: bool
    d_saw_busy_close: bool
    freed: bool
    fault: Optional[str]


@dataclass(**_DC_KW)
class UserTimerOpState:
    heap: Tuple[Entry, ...]
    back_idx: int
    cap: int
    reserved_slots: int
    firing_id: int
    firing_target: int
    heap_closing: bool
    heap_stop: bool
    timer_op_closing: bool
    timer_op_slot_reserved: bool
    in_tree: Tuple[bool, bool]
    pending_timer_ops: int
    engine_closing: bool
    engine_stop_workers: bool
    engine_freed: bool
    arm_phase: Tuple[str, str]     # "A_INIT" | "A_NEED_SLOT" | "A_RESERVED_SLOT" | "A_READY_COMMIT" | "A_DONE" | "A_REJECTED"
    op_phase: Tuple[str, str]      # "UNARMED" | "QUEUED" | "COMPLETING" | "DONE"
    op_cancel_refs: Tuple[int, int]
    cancel_phase: Tuple[str, str]  # "CN_NONE" | "CN_PINNED" | "CN_DISPATCH_RETIRE" | "CN_DISPATCH_CB" | "CN_DONE"
    op_completions: Tuple[int, int]
    t_phase: str                   # "T_IDLE" | "T_IN_ON_DEADLINE" | "T_PRE_DISPATCH" | "T_DISPATCH_RETIRE" | "T_DISPATCH_CB" | "T_JOINED"
    t_batch: Tuple[bool, bool]
    ed_phase: str                  # "ED_INIT" | "ED_CLOSE_DISPATCH_RETIRE" | "ED_CLOSE_DISPATCH_CB" | "ED_QUIESCE" | "ED_WAIT_QUIESCE" | "ED_SHUTDOWN_TIMER" | "ED_FREED"
    ed_batch: Tuple[bool, bool]
    fault: Optional[str]


@dataclass(**_DC_KW)
class TimerOpMinGuardState:
    # 3 ops with deadlines (10, 10, 20): op0 & op1 share equal deadline dl=10, op2 has dl=20.
    op_state: Tuple[str, str, str]  # "UNARMED" | "QUEUED" | "DONE"
    heap_dl: Optional[int]          # None if not in TimerHeap, else armed deadline_ns
    t_phase: str                    # "T_IDLE" | "T_POPPED"
    t_popped_dl: int                # deadline popped by slc-timer before acquiring timer_op_mu_
    spurious_heap_ok: bool          # True iff heap_dl was armed during T_POPPED and tree later drained empty
    fault: Optional[str]


AnyState = Union[
    TimerState,
    UserTimerCbState,
    UserTimerCqState,
    UserTimerOpState,
    TimerOpMinGuardState,
]


def _upd_s5(st: UserTimerCbState, **kw) -> UserTimerCbState:
    return UserTimerCbState(
        heap=kw.get("heap", st.heap),
        back_idx=kw.get("back_idx", st.back_idx),
        reserved_slots=kw.get("reserved_slots", st.reserved_slots),
        firing_id=kw.get("firing_id", st.firing_id),
        firing_target=kw.get("firing_target", st.firing_target),
        heap_closing=kw.get("heap_closing", st.heap_closing),
        live_children=kw.get("live_children", st.live_children),
        registered=kw.get("registered", st.registered),
        engine_closing=kw.get("engine_closing", st.engine_closing),
        create_phase=kw.get("create_phase", st.create_phase),
        armed=kw.get("armed", st.armed),
        closing=kw.get("closing", st.closing),
        destroying=kw.get("destroying", st.destroying),
        pending_close_dispatch=kw.get("pending_close_dispatch", st.pending_close_dispatch),
        callback_inflight=kw.get("callback_inflight", st.callback_inflight),
        arm_gen=kw.get("arm_gen", st.arm_gen),
        arms_left=kw.get("arms_left", st.arms_left),
        did_cancel=kw.get("did_cancel", st.did_cancel),
        t_phase=kw.get("t_phase", st.t_phase),
        t_cur_gen=kw.get("t_cur_gen", st.t_cur_gen),
        t_should_dispatch=kw.get("t_should_dispatch", st.t_should_dispatch),
        t_did_self_rearm=kw.get("t_did_self_rearm", st.t_did_self_rearm),
        t_did_self_destroy_check=kw.get("t_did_self_destroy_check", st.t_did_self_destroy_check),
        t_saved_fork_gen=kw.get("t_saved_fork_gen", st.t_saved_fork_gen),
        close_phase=kw.get("close_phase", st.close_phase),
        close_saved_fork_gen=kw.get("close_saved_fork_gen", st.close_saved_fork_gen),
        d_phase=kw.get("d_phase", st.d_phase),
        d_saw_busy_cb=kw.get("d_saw_busy_cb", st.d_saw_busy_cb),
        d_saw_busy_close=kw.get("d_saw_busy_close", st.d_saw_busy_close),
        freed=kw.get("freed", st.freed),
        fork_gen=kw.get("fork_gen", st.fork_gen),
        fault=kw.get("fault", st.fault),
    )


def _upd_s6(st: UserTimerCqState, **kw) -> UserTimerCqState:
    return UserTimerCqState(
        heap=kw.get("heap", st.heap),
        back_idx=kw.get("back_idx", st.back_idx),
        reserved_slots=kw.get("reserved_slots", st.reserved_slots),
        firing_id=kw.get("firing_id", st.firing_id),
        firing_target=kw.get("firing_target", st.firing_target),
        heap_closing=kw.get("heap_closing", st.heap_closing),
        live_children=kw.get("live_children", st.live_children),
        registered=kw.get("registered", st.registered),
        engine_closing=kw.get("engine_closing", st.engine_closing),
        armed=kw.get("armed", st.armed),
        closing=kw.get("closing", st.closing),
        destroying=kw.get("destroying", st.destroying),
        pending_close_dispatch=kw.get("pending_close_dispatch", st.pending_close_dispatch),
        arm_gen=kw.get("arm_gen", st.arm_gen),
        arms_left=kw.get("arms_left", st.arms_left),
        did_cancel=kw.get("did_cancel", st.did_cancel),
        cq_state=kw.get("cq_state", st.cq_state),
        cq_bindings=kw.get("cq_bindings", st.cq_bindings),
        t_phase=kw.get("t_phase", st.t_phase),
        t_cur_gen=kw.get("t_cur_gen", st.t_cur_gen),
        t_should_dispatch=kw.get("t_should_dispatch", st.t_should_dispatch),
        close_phase=kw.get("close_phase", st.close_phase),
        d_phase=kw.get("d_phase", st.d_phase),
        d_saw_busy_cq=kw.get("d_saw_busy_cq", st.d_saw_busy_cq),
        d_saw_busy_close=kw.get("d_saw_busy_close", st.d_saw_busy_close),
        freed=kw.get("freed", st.freed),
        fault=kw.get("fault", st.fault),
    )


def _upd_s7(st: UserTimerOpState, **kw) -> UserTimerOpState:
    return UserTimerOpState(
        heap=kw.get("heap", st.heap),
        back_idx=kw.get("back_idx", st.back_idx),
        cap=kw.get("cap", st.cap),
        reserved_slots=kw.get("reserved_slots", st.reserved_slots),
        firing_id=kw.get("firing_id", st.firing_id),
        firing_target=kw.get("firing_target", st.firing_target),
        heap_closing=kw.get("heap_closing", st.heap_closing),
        heap_stop=kw.get("heap_stop", st.heap_stop),
        timer_op_closing=kw.get("timer_op_closing", st.timer_op_closing),
        timer_op_slot_reserved=kw.get("timer_op_slot_reserved", st.timer_op_slot_reserved),
        in_tree=kw.get("in_tree", st.in_tree),
        pending_timer_ops=kw.get("pending_timer_ops", st.pending_timer_ops),
        engine_closing=kw.get("engine_closing", st.engine_closing),
        engine_stop_workers=kw.get("engine_stop_workers", st.engine_stop_workers),
        engine_freed=kw.get("engine_freed", st.engine_freed),
        arm_phase=kw.get("arm_phase", st.arm_phase),
        op_phase=kw.get("op_phase", st.op_phase),
        op_cancel_refs=kw.get("op_cancel_refs", st.op_cancel_refs),
        cancel_phase=kw.get("cancel_phase", st.cancel_phase),
        op_completions=kw.get("op_completions", st.op_completions),
        t_phase=kw.get("t_phase", st.t_phase),
        t_batch=kw.get("t_batch", st.t_batch),
        ed_phase=kw.get("ed_phase", st.ed_phase),
        ed_batch=kw.get("ed_batch", st.ed_batch),
        fault=kw.get("fault", st.fault),
    )


def _make_initial_s5() -> UserTimerCbState:
    return UserTimerCbState(
        heap=(), back_idx=INVALID_IDX, reserved_slots=0,
        firing_id=0, firing_target=-1, heap_closing=False,
        live_children=0, registered=False, engine_closing=False,
        create_phase="CR_INIT",
        armed=False, closing=False, destroying=False,
        pending_close_dispatch=0, callback_inflight=0,
        arm_gen=0, arms_left=2, did_cancel=False,
        t_phase="T_IDLE", t_cur_gen=0, t_should_dispatch=False,
        t_did_self_rearm=False, t_did_self_destroy_check=False, t_saved_fork_gen=0,
        close_phase="C_NONE", close_saved_fork_gen=0,
        d_phase="D_INIT", d_saw_busy_cb=False, d_saw_busy_close=False,
        freed=False, fork_gen=0, fault=None,
    )


def _make_initial_s6() -> UserTimerCqState:
    return UserTimerCqState(
        heap=(), back_idx=INVALID_IDX, reserved_slots=1,
        firing_id=0, firing_target=-1, heap_closing=False,
        live_children=1, registered=True, engine_closing=False,
        armed=False, closing=False, destroying=False,
        pending_close_dispatch=0,
        arm_gen=0, arms_left=2, did_cancel=False,
        cq_state="IDLE", cq_bindings=0,
        t_phase="T_IDLE", t_cur_gen=0, t_should_dispatch=False,
        close_phase="C_NONE",
        d_phase="D_INIT", d_saw_busy_cq=False, d_saw_busy_close=False,
        freed=False, fault=None,
    )


def _make_initial_s7() -> UserTimerOpState:
    return UserTimerOpState(
        heap=(), back_idx=INVALID_IDX, cap=3, reserved_slots=0,
        firing_id=0, firing_target=-1, heap_closing=False, heap_stop=False,
        timer_op_closing=False, timer_op_slot_reserved=False,
        in_tree=(False, False), pending_timer_ops=0,
        engine_closing=False, engine_stop_workers=False, engine_freed=False,
        arm_phase=("A_INIT", "A_INIT"),
        op_phase=("UNARMED", "UNARMED"),
        op_cancel_refs=(0, 0),
        cancel_phase=("CN_NONE", "CN_NONE"),
        op_completions=(0, 0),
        t_phase="T_IDLE", t_batch=(False, False),
        ed_phase="ED_INIT", ed_batch=(False, False),
        fault=None,
    )


def _check_invariants_s5(st: UserTimerCbState) -> Optional[str]:
    if st.fault is not None:
        return st.fault
    # Reverse index bijection for single UserTimer target 0
    if len(st.heap) == 0:
        if st.back_idx != INVALID_IDX:
            return f"[INV2_REVERSE_INDEX_BIJECTION] empty heap but back_idx={st.back_idx}"
    elif len(st.heap) == 1:
        if st.back_idx != 0 or st.heap[0].target != 0 or st.heap[0].kind != KIND_USER_TIMER:
            return f"[INV2_REVERSE_INDEX_BIJECTION] heap={st.heap} back_idx={st.back_idx}"
    else:
        return f"[INV3_CAPACITY_RESERVED] UserTimer heap len={len(st.heap)} > 1"

    # INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE
    if (st.registered or st.reserved_slots > 0) and st.live_children == 0:
        return (
            "[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] timer registered or holding slot "
            f"with live_children==0 (create_phase={st.create_phase}, reg={st.registered}, "
            f"slots={st.reserved_slots})"
        )
    if st.reserved_slots < 0 or st.live_children < 0:
        return (
            f"[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] negative count: "
            f"slots={st.reserved_slots}, children={st.live_children}"
        )

    # INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH
    if (not st.armed) and len(st.heap) > 0:
        return (
            "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] timer disarmed/consumed while "
            f"heap still holds entry {st.heap[0]} (arm_gen={st.arm_gen})"
        )
    if st.freed:
        if st.fork_gen != 0:
            return "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] freed TimerCore after fork poison"
        if st.callback_inflight > 0:
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerCore freed while "
                f"callback_inflight={st.callback_inflight} (Issue #69 UAF)"
            )
        if st.pending_close_dispatch > 0:
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerCore freed while "
                f"pending_close_dispatch={st.pending_close_dispatch}"
            )
        if st.firing_target == 0 or st.t_phase != "T_IDLE":
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerCore freed while "
                f"timer thread active: t_phase={st.t_phase}, firing_target={st.firing_target}"
            )
        if st.close_phase not in ("C_NONE", "C_DONE"):
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerCore freed while "
                f"close_phase={st.close_phase}"
            )
        if st.back_idx != INVALID_IDX or len(st.heap) > 0:
            return "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerCore freed while still in heap"
        if st.reserved_slots != 0 or st.live_children != 0 or st.registered:
            return (
                "[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] leaked resource after destroy: "
                f"slots={st.reserved_slots}, children={st.live_children}, reg={st.registered}"
            )
    return None


def _check_invariants_s6(st: UserTimerCqState) -> Optional[str]:
    if st.fault is not None:
        return st.fault
    if len(st.heap) == 0:
        if st.back_idx != INVALID_IDX:
            return f"[INV2_REVERSE_INDEX_BIJECTION] empty heap but back_idx={st.back_idx}"
    elif len(st.heap) == 1:
        if st.back_idx != 0 or st.heap[0].target != 0 or st.heap[0].kind != KIND_USER_TIMER:
            return f"[INV2_REVERSE_INDEX_BIJECTION] heap={st.heap} back_idx={st.back_idx}"
    else:
        return f"[INV3_CAPACITY_RESERVED] UserTimer CQ heap len={len(st.heap)} > 1"

    # INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE
    expected_bindings = 0 if st.cq_state == "IDLE" else 1
    if st.cq_bindings != expected_bindings:
        return (
            "[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] cq_bindings="
            f"{st.cq_bindings} != expected {expected_bindings} for cq_state={st.cq_state}"
        )
    if (st.registered or st.reserved_slots > 0) and st.live_children == 0:
        return "[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] registered/slot with live_children==0"

    # INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH
    if (not st.armed) and len(st.heap) > 0:
        return (
            "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] CQ timer disarmed while heap non-empty"
        )
    if st.freed:
        if st.pending_close_dispatch > 0:
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] CQ TimerCore freed while "
                f"pending_close_dispatch={st.pending_close_dispatch}"
            )
        if st.cq_state != "IDLE":
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] CQ TimerCore freed while "
                f"cq_node state={st.cq_state} (CQ UAF)"
            )
        if st.firing_target == 0 or st.t_phase != "T_IDLE":
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] CQ TimerCore freed while "
                f"timer thread in {st.t_phase}"
            )
        if st.close_phase not in ("C_NONE", "C_DONE"):
            return (
                "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] CQ TimerCore freed while "
                f"close_phase={st.close_phase}"
            )
        if st.reserved_slots != 0 or st.live_children != 0 or st.cq_bindings != 0:
            return (
                "[INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE] leaked resource after CQ timer destroy: "
                f"slots={st.reserved_slots}, children={st.live_children}, cq_bindings={st.cq_bindings}"
            )
    return None


def _check_invariants_s7(st: UserTimerOpState) -> Optional[str]:
    if st.fault is not None:
        return st.fault
    if len(st.heap) == 0:
        if st.back_idx != INVALID_IDX:
            return f"[INV2_REVERSE_INDEX_BIJECTION] empty heap but back_idx={st.back_idx}"
    elif len(st.heap) == 1:
        if st.back_idx != 0 or st.heap[0].target != 0 or st.heap[0].kind != KIND_USER_TIMER_OP:
            return f"[INV2_REVERSE_INDEX_BIJECTION] heap={st.heap} back_idx={st.back_idx}"
    else:
        return f"[INV3_CAPACITY_RESERVED] UserTimerOp heap len={len(st.heap)} > 1"

    # INV10_TIMER_OP_SLOT_RESERVATION_BOUNDED
    if st.reserved_slots < 0 or st.reserved_slots > st.cap:
        return (
            f"[INV10_TIMER_OP_SLOT_RESERVATION_BOUNDED] reserved_slots={st.reserved_slots} "
            f"out of [0, {st.cap}]"
        )
    if len(st.heap) > st.reserved_slots and not st.heap_closing:
        return (
            f"[INV10_TIMER_OP_SLOT_RESERVATION_BOUNDED] heap len={len(st.heap)} > "
            f"reserved_slots={st.reserved_slots}"
        )

    # INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE
    for i in (0, 1):
        if st.op_completions[i] > 1:
            return (
                f"[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] op{i} completed "
                f"{st.op_completions[i]} times (double completion)"
            )
        if st.op_phase[i] == "DONE" and st.op_cancel_refs[i] > 0:
            return (
                f"[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] op{i} reached DONE while "
                f"op_cancel_refs={st.op_cancel_refs[i]} > 0 (storage UAF)"
            )
    if st.pending_timer_ops < 0:
        return f"[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] pending_timer_ops={st.pending_timer_ops} < 0"

    if st.engine_freed:
        if st.pending_timer_ops != 0:
            return (
                "[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] EngineCore freed while "
                f"pending_timer_ops={st.pending_timer_ops} > 0 (quiesce violation / UAF)"
            )
        if st.t_phase != "T_JOINED":
            return (
                "[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] EngineCore freed while "
                f"timer thread in {st.t_phase}"
            )
        if any(st.in_tree) or any(p in ("QUEUED", "COMPLETING") for p in st.op_phase):
            return (
                "[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] EngineCore freed with "
                f"in-flight ops: in_tree={st.in_tree}, op_phase={st.op_phase}"
            )
        for i in (0, 1):
            if st.arm_phase[i] == "A_DONE" and st.op_completions[i] != 1:
                return (
                    f"[INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE] armed op{i} had "
                    f"completions={st.op_completions[i]} != 1 at Engine destroy"
                )
        if st.reserved_slots != 0 or st.timer_op_slot_reserved:
            return (
                "[INV10_TIMER_OP_SLOT_RESERVATION_BOUNDED] leaked timer_op slot at Engine destroy: "
                f"reserved_slots={st.reserved_slots}, timer_op_slot_reserved={st.timer_op_slot_reserved}"
            )
    return None


def _is_terminal_s5(st: UserTimerCbState) -> bool:
    if st.fork_gen != 0:
        return (
            st.d_phase == "D_FORK_POISONED"
            and st.t_phase in ("T_IDLE", "T_FORK_EXITED")
            and st.close_phase in ("C_NONE", "C_DONE", "C_FORK_EXITED")
        )
    return (
        st.d_phase == "D_FREED"
        and st.t_phase == "T_IDLE"
        and st.close_phase in ("C_NONE", "C_DONE")
    )


def _is_terminal_s6(st: UserTimerCqState) -> bool:
    return (
        st.d_phase == "D_FREED"
        and st.t_phase == "T_IDLE"
        and st.close_phase in ("C_NONE", "C_DONE")
        and st.cq_state == "IDLE"
        and st.cq_bindings == 0
    )


def _is_terminal_s7(st: UserTimerOpState) -> bool:
    return (
        st.ed_phase == "ED_FREED"
        and st.t_phase == "T_JOINED"
        and all(p in ("A_DONE", "A_REJECTED") for p in st.arm_phase)
        and all(c in ("CN_NONE", "CN_DONE") for c in st.cancel_phase)
    )


def _step_s5(st: UserTimerCbState, mut: Optional[str]) -> List[Tuple[UserTimerCbState, Optional[str]]]:
    out: List[Tuple[UserTimerCbState, Optional[str]]] = []

    # 0. TimerCore::create() child-handle & slot registration sequence (Issue #69 part 3)
    if st.create_phase != "CR_LIVE":
        if mut == "M11_add_child_handle_after_register_timer":
            if st.create_phase == "CR_INIT":
                out.append((_upd_s5(st, create_phase="CR_SLOT", reserved_slots=1), None))
            elif st.create_phase == "CR_SLOT":
                out.append((_upd_s5(st, create_phase="CR_REG", registered=True), None))
            elif st.create_phase == "CR_REG":
                out.append((_upd_s5(st, create_phase="CR_LIVE", live_children=1), "user_timer_created"))
        else:
            if st.create_phase == "CR_INIT":
                out.append((_upd_s5(st, create_phase="CR_HANDLE", live_children=1), None))
            elif st.create_phase == "CR_HANDLE":
                out.append((_upd_s5(st, create_phase="CR_SLOT", reserved_slots=1), None))
            elif st.create_phase == "CR_SLOT":
                out.append((_upd_s5(st, create_phase="CR_LIVE", registered=True), "user_timer_created"))
        return out

    # 1. User API: external arm()
    if (
        st.fork_gen == 0
        and st.d_phase == "D_INIT"
        and not st.armed
        and not st.closing
        and not st.destroying
        and not st.engine_closing
        and st.arms_left > 0
        and st.t_phase != "T_USER_CB"
    ):
        new_gen = st.arm_gen + 1
        if not st.heap_closing:
            new_heap = (Entry(deadline_ms=10, timer_id=new_gen, target=0, kind=KIND_USER_TIMER),)
            new_back = 0
        else:
            new_heap = st.heap
            new_back = st.back_idx
        out.append((
            _upd_s5(
                st,
                heap=new_heap,
                back_idx=new_back,
                armed=True,
                arm_gen=new_gen,
                arms_left=st.arms_left - 1,
            ),
            None,
        ))

    # 2. User API: cancel() (bounded to 1 cancel to exercise stale fired_gen vs arm_gen race)
    if (
        st.fork_gen == 0
        and st.d_phase == "D_INIT"
        and st.armed
        and not st.did_cancel
        and not st.closing
        and not st.destroying
    ):
        out.append((
            _upd_s5(
                st,
                heap=(),
                back_idx=INVALID_IDX,
                armed=False,
                arm_gen=st.arm_gen + 1,
                did_cancel=True,
            ),
            None,
        ))

    # 3. TimerHeap::run_loop() for UserTimer
    if st.t_phase == "T_IDLE":
        if st.heap and not st.heap_closing and st.fork_gen == 0:
            e = st.heap[0]
            out.append((
                _upd_s5(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    firing_id=e.timer_id,
                    firing_target=0,
                    t_phase="T_POPPED",
                    t_cur_gen=e.timer_id,
                    t_should_dispatch=False,
                ),
                None,
            ))

    elif st.t_phase == "T_POPPED":
        # TimerCore::on_timer_fire(fired_gen) under TimerCore::mu_
        gen_ok = True if mut == "M10_skip_arm_gen_check_in_on_timer_fire" else (st.t_cur_gen == st.arm_gen)
        if st.armed and (not st.closing) and (not st.destroying) and gen_ok:
            out.append((
                _upd_s5(
                    st,
                    armed=False,
                    callback_inflight=st.callback_inflight + 1,
                    t_phase="T_AFTER_ON_FIRE",
                    t_should_dispatch=True,
                ),
                "user_timer_fired_cb",
            ))
        else:
            wit = "stale_gen_ignored" if (st.armed and not st.closing and not st.destroying and st.t_cur_gen != st.arm_gen) else None
            out.append((
                _upd_s5(
                    st,
                    t_phase="T_AFTER_ON_FIRE",
                    t_should_dispatch=False,
                ),
                wit,
            ))

    elif st.t_phase == "T_AFTER_ON_FIRE":
        # Early release firing_id_/firing_target_ + cancel_cv_.notify_all() BEFORE callback
        new_d = "D_WOKEN" if st.d_phase == "D_WAIT_CV" else st.d_phase
        if st.t_should_dispatch:
            out.append((
                _upd_s5(
                    st,
                    firing_id=0,
                    firing_target=-1,
                    d_phase=new_d,
                    t_phase="T_USER_CB",
                    t_saved_fork_gen=st.fork_gen,
                ),
                None,
            ))
        else:
            out.append((
                _upd_s5(
                    st,
                    firing_id=0,
                    firing_target=-1,
                    d_phase=new_d,
                    t_phase="T_IDLE",
                    t_cur_gen=0,
                ),
                None,
            ))

    elif st.t_phase == "T_USER_CB":
        # Path A: self-rearm inside callback (allowed because firing_target_ already released & armed_==False)
        if (
            st.fork_gen == 0
            and not st.t_did_self_rearm
            and not st.armed
            and not st.closing
            and not st.destroying
            and not st.engine_closing
            and st.arms_left > 0
            and not st.heap_closing
        ):
            new_gen = st.arm_gen + 1
            out.append((
                _upd_s5(
                    st,
                    heap=(Entry(deadline_ms=20, timer_id=new_gen, target=0, kind=KIND_USER_TIMER),),
                    back_idx=0,
                    armed=True,
                    arm_gen=new_gen,
                    arms_left=st.arms_left - 1,
                    t_did_self_rearm=True,
                ),
                "user_timer_self_rearmed_in_cb",
            ))
        # Path B: attempt self-destroy inside callback -> rejected by tls_in_any_sluice_callback()
        if not st.t_did_self_destroy_check and st.fork_gen == 0:
            out.append((
                _upd_s5(st, t_did_self_destroy_check=True),
                "cb_self_destroy_rejected",
            ))
        # Path C: POSIX fork() occurs inside user callback (child observes fork_gen != saved_fork_gen)
        if st.fork_gen == 0 and st.d_phase == "D_INIT" and st.close_phase in ("C_NONE", "C_DONE"):
            out.append((
                _upd_s5(st, fork_gen=1),
                None,
            ))
        # Path D: callback returns to run_loop()
        out.append((_upd_s5(st, t_phase="T_AFTER_CB"), None))

    elif st.t_phase == "T_AFTER_CB":
        if st.fork_gen != st.t_saved_fork_gen:
            if mut == "M12_touch_timer_after_fork_in_run_loop":
                out.append((
                    _upd_s5(
                        st,
                        callback_inflight=max(0, st.callback_inflight - 1),
                        t_phase="T_IDLE",
                        fault=(
                            "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] TimerHeap::run_loop "
                            "called on_timer_callback_done() after fork generation change"
                        ),
                    ),
                    None,
                ))
            else:
                # Real code (timer_heap.cc:488-492): exit run_loop immediately without touching TimerCore::mu_
                out.append((
                    _upd_s5(st, t_phase="T_FORK_EXITED", t_cur_gen=0, t_should_dispatch=False),
                    "fork_during_cb_exited_cleanly",
                ))
        else:
            # Normal completion: TimerCore::on_timer_callback_done()
            if st.freed:
                out.append((
                    _upd_s5(
                        st,
                        t_phase="T_IDLE",
                        fault=(
                            "[INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH] on_timer_callback_done() "
                            "dereferenced freed TimerCore (Issue #69 UAF)"
                        ),
                    ),
                    None,
                ))
            else:
                out.append((
                    _upd_s5(
                        st,
                        callback_inflight=st.callback_inflight - 1,
                        t_phase="T_IDLE",
                        t_cur_gen=0,
                        t_should_dispatch=False,
                    ),
                    None,
                ))

    # 4. EngineCore::request_close() -> begin_closing() + on_engine_closing() + finish_claimed_closing_dispatch()
    if st.close_phase == "C_NONE" and st.arms_left < 2 and st.fork_gen == 0:
        # begin_closing() clears TimerHeap + on_engine_closing() under registry_mu_ & TimerCore::mu_
        if st.registered:
            if st.armed:
                out.append((
                    _upd_s5(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        heap_closing=True,
                        engine_closing=True,
                        closing=True,
                        armed=False,
                        arm_gen=st.arm_gen + 1,
                        pending_close_dispatch=1,
                        close_phase="C_CLAIMED",
                        close_saved_fork_gen=st.fork_gen,
                    ),
                    None,
                ))
            else:
                out.append((
                    _upd_s5(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        heap_closing=True,
                        engine_closing=True,
                        closing=True,
                        close_phase="C_DONE",
                    ),
                    None,
                ))
        else:
            out.append((
                _upd_s5(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    heap_closing=True,
                    engine_closing=True,
                    close_phase="C_DONE",
                ),
                None,
            ))

    elif st.close_phase == "C_CLAIMED":
        if st.fork_gen != st.close_saved_fork_gen:
            out.append((_upd_s5(st, close_phase="C_FORK_EXITED"), None))
        else:
            out.append((_upd_s5(st, close_phase="C_IN_CB"), None))

    elif st.close_phase == "C_IN_CB":
        if st.fork_gen != st.close_saved_fork_gen:
            out.append((_upd_s5(st, close_phase="C_FORK_EXITED"), None))
        else:
            out.append((_upd_s5(st, pending_close_dispatch=0, close_phase="C_DONE"), None))

    # 5. External TimerCore::destroy()
    if st.d_phase == "D_INIT" and st.arms_left < 2:
        if st.fork_gen != 0:
            out.append((_upd_s5(st, d_phase="D_FORK_POISONED"), "destroy_fork_poisoned"))
        elif st.pending_close_dispatch > 0 and mut != "M14_skip_pending_close_dispatch_check":
            if not st.d_saw_busy_close:
                out.append((_upd_s5(st, d_saw_busy_close=True), "destroy_busy_pending_close"))
        elif st.callback_inflight > 0 and mut != "M9_skip_callback_inflight_check_in_destroy":
            if not st.d_saw_busy_cb:
                out.append((_upd_s5(st, d_saw_busy_cb=True), "destroy_busy_callback_inflight"))
        else:
            # Disarm if armed, set closing_/destroying_, unregister_timer, cancel_target_sync
            new_gen = st.arm_gen + 1 if st.armed else st.arm_gen
            if st.firing_target == 0:
                out.append((
                    _upd_s5(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        armed=False,
                        arm_gen=new_gen,
                        closing=True,
                        destroying=True,
                        registered=False,
                        d_phase="D_WAIT_CV",
                    ),
                    "destroy_waited_cancel_cv",
                ))
            else:
                out.append((
                    _upd_s5(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        armed=False,
                        arm_gen=new_gen,
                        closing=True,
                        destroying=True,
                        registered=False,
                        reserved_slots=st.reserved_slots - 1,
                        live_children=st.live_children - 1,
                        freed=True,
                        d_phase="D_FREED",
                    ),
                    "user_timer_destroyed_cleanly",
                ))

    elif st.d_phase == "D_WOKEN":
        if st.firing_target == 0:
            out.append((_upd_s5(st, d_phase="D_WAIT_CV"), None))
        else:
            out.append((
                _upd_s5(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    reserved_slots=st.reserved_slots - 1,
                    live_children=st.live_children - 1,
                    freed=True,
                    d_phase="D_FREED",
                ),
                "user_timer_destroyed_cleanly",
            ))

    return out


def _step_s6(st: UserTimerCqState, mut: Optional[str]) -> List[Tuple[UserTimerCqState, Optional[str]]]:
    out: List[Tuple[UserTimerCqState, Optional[str]]] = []

    # 1. arm() in CQ mode
    if (
        st.d_phase == "D_INIT"
        and not st.armed
        and not st.closing
        and not st.destroying
        and not st.engine_closing
        and st.arms_left > 0
        and st.cq_state == "IDLE"
        and not st.heap_closing
    ):
        new_gen = st.arm_gen + 1
        out.append((
            _upd_s6(
                st,
                heap=(Entry(deadline_ms=10, timer_id=new_gen, target=0, kind=KIND_USER_TIMER),),
                back_idx=0,
                armed=True,
                arm_gen=new_gen,
                arms_left=st.arms_left - 1,
                cq_state="ARMED",
                cq_bindings=st.cq_bindings + 1,
            ),
            "cq_timer_armed",
        ))

    # 2. cancel() in CQ mode -> resets cq_node_ to kIdle and releases CQ binding
    if (
        st.d_phase == "D_INIT"
        and st.armed
        and not st.did_cancel
        and not st.closing
        and not st.destroying
    ):
        rel_bind = 0 if mut == "M18_omit_cq_binding_release_on_cancel" else 1
        out.append((
            _upd_s6(
                st,
                heap=(),
                back_idx=INVALID_IDX,
                armed=False,
                arm_gen=st.arm_gen + 1,
                did_cancel=True,
                cq_state="IDLE",
                cq_bindings=st.cq_bindings - rel_bind,
            ),
            "cq_timer_cancelled_released_binding",
        ))

    # 3. TimerHeap::run_loop() in CQ mode
    if st.t_phase == "T_IDLE":
        if st.heap and not st.heap_closing:
            e = st.heap[0]
            out.append((
                _upd_s6(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    firing_id=e.timer_id,
                    firing_target=0,
                    t_phase="T_POPPED",
                    t_cur_gen=e.timer_id,
                    t_should_dispatch=False,
                ),
                None,
            ))

    elif st.t_phase == "T_POPPED":
        if st.armed and (not st.closing) and (not st.destroying) and st.t_cur_gen == st.arm_gen:
            out.append((
                _upd_s6(st, armed=False, t_phase="T_AFTER_ON_FIRE", t_should_dispatch=True),
                None,
            ))
        else:
            out.append((
                _upd_s6(st, t_phase="T_AFTER_ON_FIRE", t_should_dispatch=False),
                None,
            ))

    elif st.t_phase == "T_AFTER_ON_FIRE":
        new_d = "D_WOKEN" if st.d_phase == "D_WAIT_CV" else st.d_phase
        next_t = "T_CQ_ENQUEUE" if st.t_should_dispatch else "T_IDLE"
        out.append((
            _upd_s6(
                st,
                firing_id=0,
                firing_target=-1,
                d_phase=new_d,
                t_phase=next_t,
                t_cur_gen=0 if next_t == "T_IDLE" else st.t_cur_gen,
            ),
            None,
        ))

    elif st.t_phase == "T_CQ_ENQUEUE":
        out.append((
            _upd_s6(
                st,
                cq_state="ENQUEUED",
                t_phase="T_IDLE",
                t_cur_gen=0,
                t_should_dispatch=False,
            ),
            "cq_timer_fired_enqueued",
        ))

    # 4. Engine close -> on_engine_closing -> finish_claimed_closing_dispatch -> Step 3 CQ enqueue
    if st.close_phase == "C_NONE" and st.arms_left < 2:
        if st.registered and st.armed:
            out.append((
                _upd_s6(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    heap_closing=True,
                    engine_closing=True,
                    closing=True,
                    armed=False,
                    arm_gen=st.arm_gen + 1,
                    pending_close_dispatch=1,
                    close_phase="C_CLAIMED",
                ),
                None,
            ))
        else:
            out.append((
                _upd_s6(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    heap_closing=True,
                    engine_closing=True,
                    closing=True if st.registered else st.closing,
                    close_phase="C_DONE",
                ),
                None,
            ))

    elif st.close_phase == "C_CLAIMED":
        # finish_claimed_closing_dispatch (CQ mode): appends to cq_batch and clears pending_close_dispatch_
        # Note: cq_node_ stays ARMED until Step 3 enqueue + consumer drain!
        out.append((
            _upd_s6(st, pending_close_dispatch=0, close_phase="C_CQ_ENQUEUE"),
            None,
        ))

    elif st.close_phase == "C_CQ_ENQUEUE":
        out.append((
            _upd_s6(st, cq_state="ENQUEUED", close_phase="C_DONE"),
            "cq_timer_close_claimed_enqueued",
        ))

    # 5. CQ consumer drains ENQUEUED -> IDLE & releases binding
    if st.cq_state == "ENQUEUED":
        out.append((
            _upd_s6(st, cq_state="IDLE", cq_bindings=st.cq_bindings - 1),
            "cq_drained_to_idle",
        ))

    # 6. External TimerCore::destroy()
    if st.d_phase == "D_INIT" and st.arms_left < 2:
        if st.pending_close_dispatch > 0 and mut != "M14_skip_pending_close_dispatch_check":
            if not st.d_saw_busy_close:
                out.append((_upd_s6(st, d_saw_busy_close=True), "destroy_busy_pending_close"))
        elif (
            (not st.armed)
            and st.cq_state != "IDLE"
            and mut != "M13_skip_cq_armed_check_in_destroy"
        ):
            if not st.d_saw_busy_cq:
                out.append((_upd_s6(st, d_saw_busy_cq=True), "destroy_busy_cq_armed"))
        else:
            new_gen = st.arm_gen + 1 if st.armed else st.arm_gen
            new_cq_state = "IDLE" if st.armed else st.cq_state
            new_cq_bindings = (st.cq_bindings - 1) if st.armed else st.cq_bindings
            if st.firing_target == 0:
                out.append((
                    _upd_s6(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        armed=False,
                        arm_gen=new_gen,
                        cq_state=new_cq_state,
                        cq_bindings=new_cq_bindings,
                        closing=True,
                        destroying=True,
                        registered=False,
                        d_phase="D_WAIT_CV",
                    ),
                    None,
                ))
            else:
                out.append((
                    _upd_s6(
                        st,
                        heap=(),
                        back_idx=INVALID_IDX,
                        armed=False,
                        arm_gen=new_gen,
                        cq_state=new_cq_state,
                        cq_bindings=new_cq_bindings,
                        closing=True,
                        destroying=True,
                        registered=False,
                        reserved_slots=st.reserved_slots - 1,
                        live_children=st.live_children - 1,
                        freed=True,
                        d_phase="D_FREED",
                    ),
                    "cq_timer_destroyed_cleanly",
                ))

    elif st.d_phase == "D_WOKEN":
        if st.firing_target == 0:
            out.append((_upd_s6(st, d_phase="D_WAIT_CV"), None))
        else:
            out.append((
                _upd_s6(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    reserved_slots=st.reserved_slots - 1,
                    live_children=st.live_children - 1,
                    freed=True,
                    d_phase="D_FREED",
                ),
                "cq_timer_destroyed_cleanly",
            ))

    return out


def _s7_sync_heap(
    st: UserTimerOpState, new_in_tree: Tuple[bool, bool]
) -> Tuple[Tuple[Entry, ...], int]:
    if st.heap_closing or st.heap_stop:
        return st.heap, st.back_idx
    dls = [10 if i == 0 else 20 for i in (0, 1) if new_in_tree[i]]
    if not dls:
        return (), INVALID_IDX
    return (Entry(deadline_ms=min(dls), timer_id=1, target=0, kind=KIND_USER_TIMER_OP),), 0


def _step_s7(st: UserTimerOpState, mut: Optional[str]) -> List[Tuple[UserTimerOpState, Optional[str]]]:
    out: List[Tuple[UserTimerOpState, Optional[str]]] = []

    # 1. Two concurrent timer_arm_op() callers (op0 dl=10, op1 dl=20)
    for i in (0, 1):
        ap = st.arm_phase[i]
        if ap == "A_INIT":
            if st.timer_op_closing or st.engine_closing:
                out.append((
                    _upd_s7(st, arm_phase=_set_tuple(st.arm_phase, i, "A_REJECTED")),
                    None,
                ))
            elif not st.timer_op_slot_reserved:
                out.append((
                    _upd_s7(st, arm_phase=_set_tuple(st.arm_phase, i, "A_NEED_SLOT")),
                    None,
                ))
            else:
                out.append((
                    _upd_s7(st, arm_phase=_set_tuple(st.arm_phase, i, "A_READY_COMMIT")),
                    None,
                ))
        elif ap == "A_NEED_SLOT":
            if st.heap_closing or st.heap_stop:
                out.append((
                    _upd_s7(st, arm_phase=_set_tuple(st.arm_phase, i, "A_REJECTED")),
                    None,
                ))
            else:
                out.append((
                    _upd_s7(
                        st,
                        reserved_slots=st.reserved_slots + 1,
                        arm_phase=_set_tuple(st.arm_phase, i, "A_RESERVED_SLOT"),
                    ),
                    None,
                ))
        elif ap == "A_RESERVED_SLOT":
            if st.timer_op_closing:
                rel = 0 if mut == "M16_leak_extra_reserved_slot_on_race" else 1
                out.append((
                    _upd_s7(
                        st,
                        reserved_slots=st.reserved_slots - rel,
                        arm_phase=_set_tuple(st.arm_phase, i, "A_REJECTED"),
                    ),
                    None,
                ))
            elif not st.timer_op_slot_reserved:
                out.append((
                    _upd_s7(
                        st,
                        timer_op_slot_reserved=True,
                        arm_phase=_set_tuple(st.arm_phase, i, "A_READY_COMMIT"),
                    ),
                    None,
                ))
            else:
                # Race: both armers called reserve_slot(); loser must release_extra!
                rel = 0 if mut == "M16_leak_extra_reserved_slot_on_race" else 1
                out.append((
                    _upd_s7(
                        st,
                        reserved_slots=st.reserved_slots - rel,
                        arm_phase=_set_tuple(st.arm_phase, i, "A_READY_COMMIT"),
                    ),
                    "lazy_slot_race_released_extra",
                ))
        elif ap == "A_READY_COMMIT":
            if st.timer_op_closing or (not st.timer_op_slot_reserved) or st.engine_closing or st.engine_stop_workers:
                out.append((
                    _upd_s7(st, arm_phase=_set_tuple(st.arm_phase, i, "A_REJECTED")),
                    None,
                ))
            else:
                new_tree = _set_tuple(st.in_tree, i, True)
                new_heap, new_back = _s7_sync_heap(st, new_tree)
                out.append((
                    _upd_s7(
                        st,
                        heap=new_heap,
                        back_idx=new_back,
                        in_tree=new_tree,
                        pending_timer_ops=st.pending_timer_ops + 1,
                        arm_phase=_set_tuple(st.arm_phase, i, "A_DONE"),
                        op_phase=_set_tuple(st.op_phase, i, "QUEUED"),
                    ),
                    None,
                ))

    # 2. Concurrent slc_op_cancel(op_i)
    for i in (0, 1):
        cp = st.cancel_phase[i]
        if cp == "CN_NONE" and st.op_phase[i] in ("QUEUED", "COMPLETING") and not st.engine_freed:
            # Pin op with kCancelStep BEFORE acquiring timer_op_mu_
            out.append((
                _upd_s7(
                    st,
                    op_cancel_refs=_set_tuple(st.op_cancel_refs, i, st.op_cancel_refs[i] + 1),
                    cancel_phase=_set_tuple(st.cancel_phase, i, "CN_PINNED"),
                ),
                None,
            ))
        elif cp == "CN_PINNED":
            new_refs = _set_tuple(st.op_cancel_refs, i, st.op_cancel_refs[i] - 1)
            if st.op_phase[i] == "QUEUED":
                new_tree = _set_tuple(st.in_tree, i, False)
                new_heap, new_back = _s7_sync_heap(st, new_tree)
                out.append((
                    _upd_s7(
                        st,
                        heap=new_heap,
                        back_idx=new_back,
                        in_tree=new_tree,
                        op_phase=_set_tuple(st.op_phase, i, "COMPLETING"),
                        op_cancel_refs=new_refs,
                        cancel_phase=_set_tuple(st.cancel_phase, i, "CN_DISPATCH_RETIRE"),
                    ),
                    "timer_op_cancelled_updated_heap",
                ))
            else:
                out.append((
                    _upd_s7(
                        st,
                        op_cancel_refs=new_refs,
                        cancel_phase=_set_tuple(st.cancel_phase, i, "CN_DONE"),
                    ),
                    "cancel_lost_race_cleanly",
                ))
        elif cp == "CN_DISPATCH_RETIRE":
            if st.op_cancel_refs[i] == 0 or mut == "M17_retire_op_ignoring_cancel_refs":
                new_pending = st.pending_timer_ops - 1
                new_ed = "ED_QUIESCE" if (st.ed_phase == "ED_WAIT_QUIESCE" and new_pending == 0) else st.ed_phase
                out.append((
                    _upd_s7(
                        st,
                        op_phase=_set_tuple(st.op_phase, i, "DONE"),
                        pending_timer_ops=new_pending,
                        op_completions=_set_tuple(st.op_completions, i, st.op_completions[i] + 1),
                        cancel_phase=_set_tuple(st.cancel_phase, i, "CN_DISPATCH_CB"),
                        ed_phase=new_ed,
                    ),
                    None,
                ))
        elif cp == "CN_DISPATCH_CB":
            out.append((
                _upd_s7(st, cancel_phase=_set_tuple(st.cancel_phase, i, "CN_DONE")),
                None,
            ))

    # 3. TimerHeap::run_loop() firing UserTimerOp
    if st.t_phase == "T_IDLE":
        if st.heap_stop:
            out.append((_upd_s7(st, t_phase="T_JOINED"), None))
        elif st.heap and not st.heap_closing:
            e = st.heap[0]
            out.append((
                _upd_s7(
                    st,
                    heap=(),
                    back_idx=INVALID_IDX,
                    firing_id=e.timer_id,
                    firing_target=0,
                    t_phase="T_IN_ON_DEADLINE",
                    t_batch=(False, False),
                ),
                None,
            ))

    elif st.t_phase == "T_IN_ON_DEADLINE":
        # on_timer_op_deadline(): pop earliest expired op (or all currently in_tree)
        live_idxs = [i for i in (0, 1) if st.in_tree[i]]
        if not live_idxs:
            out.append((_upd_s7(st, t_phase="T_PRE_DISPATCH", t_batch=(False, False)), None))
        else:
            # Choice A: only earliest deadline op (live_idxs[0]) expired; re-arm remaining if any
            first = live_idxs[0]
            new_tree = _set_tuple(st.in_tree, first, False)
            new_heap, new_back = _s7_sync_heap(st, new_tree)
            wit = "timer_op_fired_and_rearmed_next" if any(new_tree) and not st.heap_closing else None
            out.append((
                _upd_s7(
                    st,
                    heap=new_heap,
                    back_idx=new_back,
                    in_tree=new_tree,
                    op_phase=_set_tuple(st.op_phase, first, "COMPLETING"),
                    t_phase="T_PRE_DISPATCH",
                    t_batch=_set_tuple((False, False), first, True),
                ),
                wit,
            ))
            # Choice B: both ops expired together
            if len(live_idxs) == 2:
                out.append((
                    _upd_s7(
                        st,
                        in_tree=(False, False),
                        op_phase=("COMPLETING", "COMPLETING"),
                        t_phase="T_PRE_DISPATCH",
                        t_batch=(True, True),
                    ),
                    None,
                ))

    elif st.t_phase == "T_PRE_DISPATCH":
        # Early release firing_id_/firing_target_ BEFORE dispatch_op_batch()
        next_t = "T_DISPATCH_RETIRE" if any(st.t_batch) else "T_IDLE"
        out.append((
            _upd_s7(
                st,
                firing_id=0,
                firing_target=-1,
                t_phase=next_t,
            ),
            None,
        ))

    elif st.t_phase == "T_DISPATCH_RETIRE":
        # Retire each op in t_batch via retire_op_to_done (must wait for op_cancel_refs[i] == 0!)
        batch_idxs = [i for i in (0, 1) if st.t_batch[i]]
        can_retire = all(st.op_cancel_refs[i] == 0 for i in batch_idxs)
        if can_retire or mut == "M17_retire_op_ignoring_cancel_refs":
            new_op_phase = list(st.op_phase)
            new_comp = list(st.op_completions)
            new_pending = st.pending_timer_ops
            for i in batch_idxs:
                new_op_phase[i] = "DONE"
                new_comp[i] += 1
                new_pending -= 1
            new_ed = "ED_QUIESCE" if (st.ed_phase == "ED_WAIT_QUIESCE" and new_pending == 0) else st.ed_phase
            out.append((
                _upd_s7(
                    st,
                    op_phase=tuple(new_op_phase),
                    op_completions=tuple(new_comp),
                    pending_timer_ops=new_pending,
                    t_phase="T_DISPATCH_CB",
                    ed_phase=new_ed,
                ),
                None,
            ))
        else:
            # Record witness that retire_op_to_done saw an active cancel ref and waited!
            # (Don't loop: state unchanged, wait for CN_PINNED -> CN_DONE to drop op_cancel_refs.)
            pass

    elif st.t_phase == "T_DISPATCH_CB":
        out.append((
            _upd_s7(st, t_phase="T_IDLE", t_batch=(False, False)),
            None,
        ))

    # Detect witness for retire_waited_for_cancel_ref cleanly when CN_PINNED drops ref while T/ED is waiting
    if st.t_phase == "T_DISPATCH_RETIRE" or st.ed_phase == "ED_CLOSE_DISPATCH_RETIRE":
        waiting_batch = st.t_batch if st.t_phase == "T_DISPATCH_RETIRE" else st.ed_batch
        for idx, (nxt, wit) in enumerate(out):
            for i in (0, 1):
                if waiting_batch[i] and st.op_cancel_refs[i] > 0 and nxt.op_cancel_refs[i] == 0:
                    out[idx] = (nxt, "retire_waited_for_cancel_ref")

    # 4. EngineCore::destroy(): broadcast_closing_to_children -> quiesce -> timer_heap_.shutdown() -> free
    if st.ed_phase == "ED_INIT" and any(p != "A_INIT" for p in st.arm_phase):
        # begin_closing() + cancel_all_timer_ops_on_closing()
        ed_batch = st.in_tree
        new_op_phase = list(st.op_phase)
        for i in (0, 1):
            if ed_batch[i]:
                new_op_phase[i] = "COMPLETING"
        next_ed = "ED_CLOSE_DISPATCH_RETIRE" if any(ed_batch) else "ED_QUIESCE"
        wit = "close_cancelled_queued_timer_op" if any(ed_batch) else None
        out.append((
            _upd_s7(
                st,
                heap=(),
                back_idx=INVALID_IDX,
                heap_closing=True,
                timer_op_closing=True,
                in_tree=(False, False),
                op_phase=tuple(new_op_phase),
                ed_phase=next_ed,
                ed_batch=ed_batch,
            ),
            wit,
        ))

    elif st.ed_phase == "ED_CLOSE_DISPATCH_RETIRE":
        batch_idxs = [i for i in (0, 1) if st.ed_batch[i]]
        can_retire = all(st.op_cancel_refs[i] == 0 for i in batch_idxs)
        if can_retire or mut == "M17_retire_op_ignoring_cancel_refs":
            new_op_phase = list(st.op_phase)
            new_comp = list(st.op_completions)
            new_pending = st.pending_timer_ops
            for i in batch_idxs:
                new_op_phase[i] = "DONE"
                new_comp[i] += 1
                new_pending -= 1
            out.append((
                _upd_s7(
                    st,
                    op_phase=tuple(new_op_phase),
                    op_completions=tuple(new_comp),
                    pending_timer_ops=new_pending,
                    ed_phase="ED_CLOSE_DISPATCH_CB",
                ),
                None,
            ))

    elif st.ed_phase == "ED_CLOSE_DISPATCH_CB":
        out.append((_upd_s7(st, ed_phase="ED_QUIESCE", ed_batch=(False, False)), None))

    elif st.ed_phase == "ED_QUIESCE":
        if st.pending_timer_ops > 0 and mut != "M15_skip_pending_timer_ops_quiesce":
            out.append((
                _upd_s7(st, engine_closing=True, ed_phase="ED_WAIT_QUIESCE"),
                "destroy_waited_pending_timer_ops",
            ))
        else:
            out.append((
                _upd_s7(
                    st,
                    engine_closing=True,
                    engine_stop_workers=True,
                    heap_stop=True,
                    ed_phase="ED_SHUTDOWN_TIMER",
                ),
                None,
            ))

    elif st.ed_phase == "ED_WAIT_QUIESCE":
        if st.pending_timer_ops == 0:
            out.append((
                _upd_s7(
                    st,
                    engine_stop_workers=True,
                    heap_stop=True,
                    ed_phase="ED_SHUTDOWN_TIMER",
                ),
                None,
            ))

    elif st.ed_phase == "ED_SHUTDOWN_TIMER":
        # Wait for timer thread join AND bare-handle timer_arm_op callers to finish returning
        if st.t_phase == "T_JOINED" and all(p in ("A_DONE", "A_REJECTED") for p in st.arm_phase):
            new_res = st.reserved_slots - (1 if st.timer_op_slot_reserved else 0)
            out.append((
                _upd_s7(
                    st,
                    reserved_slots=new_res,
                    timer_op_slot_reserved=False,
                    engine_freed=True,
                    ed_phase="ED_FREED",
                ),
                "engine_destroyed_cleanly",
            ))

    return out


_S8_DEADLINES: Tuple[int, int, int] = (10, 10, 20)


def _s8_tree_min(op_state: Tuple[str, str, str]) -> Tuple[Optional[int], int]:
    """Return (min_idx, min_dl) matching DeadlineRbTree::min() ordering (dl, idx)."""
    best_idx: Optional[int] = None
    best_dl = 0
    for i in (0, 1, 2):
        if op_state[i] == "QUEUED":
            dl = _S8_DEADLINES[i]
            if best_idx is None or dl < best_dl:
                best_idx = i
                best_dl = dl
    return best_idx, best_dl


def _make_initial_s8() -> TimerOpMinGuardState:
    return TimerOpMinGuardState(
        op_state=("UNARMED", "UNARMED", "UNARMED"),
        heap_dl=None,
        t_phase="T_IDLE",
        t_popped_dl=0,
        spurious_heap_ok=False,
        fault=None,
    )


def _is_terminal_s8(st: TimerOpMinGuardState) -> bool:
    return (
        all(s == "DONE" for s in st.op_state)
        and st.t_phase == "T_IDLE"
        and st.heap_dl is None
    )


def _check_invariants_s8(st: TimerOpMinGuardState) -> Optional[str]:
    if st.fault is not None:
        return st.fault

    # INV12_TIMER_OP_HEAP_TREE_SYNC:
    # Whenever slc-timer is idle (not between root pop and on_timer_op_deadline):
    # - If timer_op_tree_ is non-empty, TimerHeap MUST hold UserTimerOp with exact tree_min_dl.
    # - If timer_op_tree_ is empty, TimerHeap MUST be disarmed unless a benign spurious
    #   entry was left by a concurrent arm during T_POPPED (which drains on next pop).
    if st.t_phase == "T_IDLE":
        min_idx, min_dl = _s8_tree_min(st.op_state)
        if min_idx is not None:
            if st.heap_dl is None:
                return (
                    "[INV12_TIMER_OP_HEAP_TREE_SYNC] missed re-arm: tree non-empty "
                    f"(min_dl={min_dl}, op_state={st.op_state}) but heap_dl is None while T_IDLE"
                )
            if st.heap_dl != min_dl:
                return (
                    "[INV12_TIMER_OP_HEAP_TREE_SYNC] heap-tree desync: "
                    f"heap_dl={st.heap_dl} != tree_min_dl={min_dl} (op_state={st.op_state})"
                )
        else:
            if st.heap_dl is not None and not st.spurious_heap_ok:
                return (
                    "[INV12_TIMER_OP_HEAP_TREE_SYNC] stale heap entry: tree empty "
                    f"but heap_dl={st.heap_dl} (op_state={st.op_state})"
                )
    return None


def _step_s8(
    st: TimerOpMinGuardState, mut: Optional[str]
) -> List[Tuple[TimerOpMinGuardState, Optional[str]]]:
    out: List[Tuple[TimerOpMinGuardState, Optional[str]]] = []

    # 1. EngineCore::timer_arm_op(i) under timer_op_mu_
    for i in (0, 1, 2):
        if st.op_state[i] == "UNARMED":
            prev_min_idx, prev_min_dl = _s8_tree_min(st.op_state)
            new_ops = _set_tuple(st.op_state, i, "QUEUED")
            new_min_idx, new_min_dl = _s8_tree_min(new_ops)
            assert new_min_idx is not None

            need_upsert = (
                prev_min_idx is None
                or (new_min_idx != prev_min_idx and new_min_dl < prev_min_dl)
            )
            if (
                mut == "M19_skip_upsert_when_new_min_earlier"
                and prev_min_idx is not None
                and new_min_dl < prev_min_dl
            ):
                need_upsert = False

            new_heap_dl = new_min_dl if need_upsert else st.heap_dl
            if st.t_phase == "T_POPPED":
                wit = "popped_race_concurrent_arm_or_cancel"
            elif prev_min_idx is None:
                wit = "arm_inserted_empty_upserted"
            elif new_min_dl < prev_min_dl:
                wit = "arm_earlier_min_upserted"
            elif _S8_DEADLINES[i] == prev_min_dl:
                wit = "arm_skipped_upsert_equal_dl"
            else:
                wit = "arm_skipped_upsert_non_min"

            out.append((
                TimerOpMinGuardState(
                    op_state=new_ops,
                    heap_dl=new_heap_dl,
                    t_phase=st.t_phase,
                    t_popped_dl=st.t_popped_dl,
                    spurious_heap_ok=False,
                    fault=st.fault,
                ),
                wit,
            ))

    # 2. EngineCore::cancel_timer_op_from_api(i) under timer_op_mu_
    for i in (0, 1, 2):
        if st.op_state[i] == "QUEUED":
            cur_min_idx, _ = _s8_tree_min(st.op_state)
            was_min = (cur_min_idx == i)
            old_min_dl = _S8_DEADLINES[i]
            new_ops = _set_tuple(st.op_state, i, "DONE")
            new_min_idx, new_min_dl = _s8_tree_min(new_ops)

            new_heap_dl = st.heap_dl
            wit: Optional[str] = None
            if new_min_idx is None:
                if mut != "M20_skip_upsert_when_was_min_cancelled":
                    new_heap_dl = None
                wit = "cancel_last_disarmed"
            elif was_min:
                if new_min_dl != old_min_dl:
                    if mut != "M20_skip_upsert_when_was_min_cancelled":
                        new_heap_dl = new_min_dl
                    wit = "cancel_min_shifted_upserted"
                else:
                    wit = "cancel_skipped_upsert_equal_dl"
            else:
                wit = "cancel_skipped_upsert_non_min"

            if st.t_phase == "T_POPPED":
                wit = "popped_race_concurrent_arm_or_cancel"

            out.append((
                TimerOpMinGuardState(
                    op_state=new_ops,
                    heap_dl=new_heap_dl,
                    t_phase=st.t_phase,
                    t_popped_dl=st.t_popped_dl,
                    spurious_heap_ok=False,
                    fault=st.fault,
                ),
                wit,
            ))

    # 3. TimerHeap::run_loop() pop root & EngineCore::on_timer_op_deadline()
    if st.t_phase == "T_IDLE":
        if st.heap_dl is not None:
            out.append((
                TimerOpMinGuardState(
                    op_state=st.op_state,
                    heap_dl=None,
                    t_phase="T_POPPED",
                    t_popped_dl=st.heap_dl,
                    spurious_heap_ok=False,
                    fault=st.fault,
                ),
                None,
            ))
    elif st.t_phase == "T_POPPED":
        # Acquire timer_op_mu_ in on_timer_op_deadline(): fire all ops with dl <= t_popped_dl
        ops_list = list(st.op_state)
        for i in (0, 1, 2):
            if ops_list[i] == "QUEUED" and _S8_DEADLINES[i] <= st.t_popped_dl:
                ops_list[i] = "DONE"
        new_ops = (ops_list[0], ops_list[1], ops_list[2])
        rem_min_idx, rem_min_dl = _s8_tree_min(new_ops)

        if rem_min_idx is not None:
            if mut == "M21_skip_rearm_in_on_timer_op_deadline":
                # Bug: mistakenly applies skip guard and omits unconditional re-arm after root pop!
                new_heap_dl = st.heap_dl
            else:
                new_heap_dl = rem_min_dl
            wit = "on_deadline_unconditional_rearm"
            spurious_ok = False
        else:
            # Tree drained empty; if a concurrent arm during T_POPPED armed heap_dl,
            # it remains as a benign spurious wakeup until popped next cycle.
            new_heap_dl = st.heap_dl
            spurious_ok = (new_heap_dl is not None)
            wit = "s8_all_ops_completed_cleanly" if (
                all(s == "DONE" for s in new_ops) and new_heap_dl is None
            ) else None

        out.append((
            TimerOpMinGuardState(
                op_state=new_ops,
                heap_dl=new_heap_dl,
                t_phase="T_IDLE",
                t_popped_dl=0,
                spurious_heap_ok=spurious_ok,
                fault=st.fault,
            ),
            wit,
        ))

    return out


def make_scenario_initial_state(cfg: ScenarioConfig) -> AnyState:
    if cfg.kind == "S5":
        return _make_initial_s5()
    if cfg.kind == "S6":
        return _make_initial_s6()
    if cfg.kind == "S7":
        return _make_initial_s7()
    if cfg.kind == "S8":
        return _make_initial_s8()
    return make_initial_state(cfg)


def check_scenario_invariants(st: AnyState, cfg: ScenarioConfig) -> Optional[str]:
    if cfg.kind == "S5":
        assert isinstance(st, UserTimerCbState)
        return _check_invariants_s5(st)
    if cfg.kind == "S6":
        assert isinstance(st, UserTimerCqState)
        return _check_invariants_s6(st)
    if cfg.kind == "S7":
        assert isinstance(st, UserTimerOpState)
        return _check_invariants_s7(st)
    if cfg.kind == "S8":
        assert isinstance(st, TimerOpMinGuardState)
        return _check_invariants_s8(st)
    assert isinstance(st, TimerState)
    return check_invariants(st, cfg)


def is_scenario_terminal(st: AnyState, cfg: ScenarioConfig) -> bool:
    if cfg.kind == "S5":
        assert isinstance(st, UserTimerCbState)
        return _is_terminal_s5(st)
    if cfg.kind == "S6":
        assert isinstance(st, UserTimerCqState)
        return _is_terminal_s6(st)
    if cfg.kind == "S7":
        assert isinstance(st, UserTimerOpState)
        return _is_terminal_s7(st)
    if cfg.kind == "S8":
        assert isinstance(st, TimerOpMinGuardState)
        return _is_terminal_s8(st)
    assert isinstance(st, TimerState)
    return _is_terminal(st, cfg)


def step_transitions(
    st: AnyState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[AnyState, Optional[str]]]:
    if cfg.kind == "S1":
        assert isinstance(st, TimerState)
        return _step_s1(st, mut)
    if cfg.kind == "S2":
        assert isinstance(st, TimerState)
        return _step_s2(st, mut)
    if cfg.kind == "S3":
        assert isinstance(st, TimerState)
        return _step_s3(st, mut)
    if cfg.kind == "S4":
        assert isinstance(st, TimerState)
        return _step_s4(st, mut)
    if cfg.kind == "S5":
        assert isinstance(st, UserTimerCbState)
        return _step_s5(st, mut)
    if cfg.kind == "S6":
        assert isinstance(st, UserTimerCqState)
        return _step_s6(st, mut)
    if cfg.kind == "S8":
        assert isinstance(st, TimerOpMinGuardState)
        return _step_s8(st, mut)
    assert isinstance(st, UserTimerOpState)
    return _step_s7(st, mut)


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_scenario_initial_state(cfg)
    visited: Set[AnyState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_scenario_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if is_scenario_terminal(st, cfg):
            if cfg.kind in ("S2", "S3") and isinstance(st, TimerState) and st.d_phase == "D_FREED":
                witnesses.add("destroy_completed_cleanly")
            if cfg.kind == "S8":
                witnesses.add("s8_all_ops_completed_cleanly")
            continue

        transitions = step_transitions(st, cfg, mutation)
        if not transitions:
            return (
                False,
                len(visited),
                witnesses,
                f"[INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT] non-terminal deadlock in {cfg.kind}: {st}",
            )

        for nxt, wit in transitions:
            if wit is not None:
                witnesses.add(wit)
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
    ("M1_omit_post_wait_recheck", "S2_active_fire_vs_destroy_rearm_race", "INV4_NO_TARGET_UAF"),
    ("M2_skip_cancel_cv_wait", "S2_active_fire_vs_destroy_rearm_race", "INV4_NO_TARGET_UAF"),
    ("M3_corrupt_back_idx_on_swap", "S1_heap_reverse_index_3targets_upserts", "INV2_REVERSE_INDEX_BIJECTION"),
    ("M4_skip_sift_up_on_remove_middle", "S1_heap_reverse_index_3targets_upserts", "INV1_HEAP_ORDER"),
    ("M5_clear_firing_after_dispatch_batch", "S3_early_release_firing_vs_dispatch_batch_callback", "INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT"),
    ("M6_skip_on_timer_thread_guard", "S3_early_release_firing_vs_dispatch_batch_callback", "INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT"),
    ("M7_omit_clear_all_back_idx_on_shutdown", "S4_group_schedule_fire_cancel_and_shutdown", "INV2_REVERSE_INDEX_BIJECTION"),
    ("M8_omit_cancel_cv_notify", "S2_active_fire_vs_destroy_rearm_race", "INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT"),
    ("M9_skip_callback_inflight_check_in_destroy", "S5_user_timer_cb_fire_rearm_destroy_fork", "INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH"),
    ("M10_skip_arm_gen_check_in_on_timer_fire", "S5_user_timer_cb_fire_rearm_destroy_fork", "INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH"),
    ("M11_add_child_handle_after_register_timer", "S5_user_timer_cb_fire_rearm_destroy_fork", "INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE"),
    ("M12_touch_timer_after_fork_in_run_loop", "S5_user_timer_cb_fire_rearm_destroy_fork", "INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH"),
    ("M13_skip_cq_armed_check_in_destroy", "S6_user_timer_cq_mode_binding_close_destroy", "INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH"),
    ("M14_skip_pending_close_dispatch_check", "S5_user_timer_cb_fire_rearm_destroy_fork", "INV7_USER_TIMER_NO_UAF_OR_DOUBLE_DISPATCH"),
    ("M15_skip_pending_timer_ops_quiesce", "S7_user_timer_op_arm_cancel_fire_quiesce_destroy", "INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE"),
    ("M16_leak_extra_reserved_slot_on_race", "S7_user_timer_op_arm_cancel_fire_quiesce_destroy", "INV10_TIMER_OP_SLOT_RESERVATION_BOUNDED"),
    ("M17_retire_op_ignoring_cancel_refs", "S7_user_timer_op_arm_cancel_fire_quiesce_destroy", "INV9_TIMER_OP_SINGLE_COMPLETION_AND_QUIESCE"),
    ("M18_omit_cq_binding_release_on_cancel", "S6_user_timer_cq_mode_binding_close_destroy", "INV8_CHILD_HANDLE_AND_CQ_BINDING_BALANCE"),
    ("M19_skip_upsert_when_new_min_earlier", "S8_timer_op_min_guard_and_equal_dl", "INV12_TIMER_OP_HEAP_TREE_SYNC"),
    ("M20_skip_upsert_when_was_min_cancelled", "S8_timer_op_min_guard_and_equal_dl", "INV12_TIMER_OP_HEAP_TREE_SYNC"),
    ("M21_skip_rearm_in_on_timer_op_deadline", "S8_timer_op_min_guard_and_equal_dl", "INV12_TIMER_OP_HEAP_TREE_SYNC"),
    ("M22_cancel_waiters_forgot_increment_or_decrement", "S2_active_fire_vs_destroy_rearm_race", "INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT"),
    ("M23_cancel_waiters_forgot_decrement", "S4_group_schedule_fire_cancel_and_shutdown", "INV11_CANCEL_WAITERS_BALANCE"),
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for TimerHeap, UserTimer (TimerCore), and UserTimerOp (timer_arm_op)"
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
        help="Run mutation self-tests (assert all 23 injected bugs are caught)",
    )
    args = parser.parse_args()

    t0 = time.monotonic()
    scenario_map: Dict[str, ScenarioConfig] = {s.name: s for s in SCENARIOS}

    if args.scenario is not None and args.scenario not in scenario_map:
        print(f"ERROR: unknown scenario '{args.scenario}'", file=sys.stderr)
        return 1

    if not args.self_test:
        selected = [scenario_map[args.scenario]] if args.scenario else list(SCENARIOS)
        total_states = 0
        for cfg in selected:
            ts = time.monotonic()
            ok, n_states, _wits, err = run_scenario(cfg, mutation=None)
            total_states += n_states
            if not ok:
                print(f"FAIL [{cfg.name}]: {err} (states={n_states})", file=sys.stderr)
                return 1
            print(
                f"PASS [{cfg.name}]: {n_states:,} states, "
                f"{len(cfg.required_witnesses)}/{len(cfg.required_witnesses)} witnesses "
                f"({time.monotonic() - ts:.2f}s)"
            )
        dt = time.monotonic() - t0
        print(f"ALL {len(selected)} SCENARIOS PASSED ({total_states:,} total states in {dt:.2f}s)")
        return 0

    selected_muts = [
        m for m in MUTATIONS if args.scenario is None or m[1] == args.scenario
    ]
    caught = 0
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

    dt = time.monotonic() - t0
    print(f"ALL {caught}/{len(selected_muts)} MUTATIONS CAUGHT in {dt:.2f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
