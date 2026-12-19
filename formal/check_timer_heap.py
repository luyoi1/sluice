#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for TimerHeap
(src/core/timer_heap.{h,cc}, src/core/byte_gate.cc:1371-1500,
src/core/group_core.cc:419-431):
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

4 mandatory scenarios, 6 invariants, 8 --self-test mutations.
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
INVALID_IDX = -1

KIND_GROUP = "GROUP"
KIND_GATE = "GATE"
KIND_LANE = "LANE"


@dataclass(**_DC_KW)
class Entry:
    deadline_ms: int
    timer_id: int
    target: int
    kind: str  # KIND_GROUP | KIND_GATE | KIND_LANE


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4"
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
            did_begin_closing=False, fault=None,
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
            did_begin_closing=False, fault=None,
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
        did_begin_closing=False, fault=None,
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
        # Acquire mu_, clear firing_id_/firing_target_, cancel_cv_.notify_all()
        new_d = st.d_phase
        if st.d_phase == "D_WAIT_CV" and mut != "M8_omit_cancel_cv_notify":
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
            out.append((
                _update_state(
                    ns,
                    target_closing=(True,),
                    d_phase="D_WAIT_CV",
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
                ),
                "destroy_completed_cleanly",
            ))
        else:
            # Second try_remove_locked() under the SAME mu_ acquisition
            ns, removed, _ = _try_remove_target(st, 0, KIND_GATE, mut)
            wit = "post_wait_recheck_removed_entry" if removed else "destroy_completed_cleanly"
            out.append((
                _update_state(
                    ns,
                    reserved_slots=max(0, ns.reserved_slots - 1),
                    target_freed=(True,),
                    d_phase="D_FREED",
                    d_post_wait_done=True,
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
            # Real code (timer_heap.cc:436-440): clear firing_* & notify BEFORE dispatch_op_batch()
            new_d = "D_WOKEN" if st.d_phase == "D_WAIT_CV" else st.d_phase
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
        new_d = "D_WOKEN" if st.d_phase == "D_WAIT_CV" else st.d_phase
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
                    _update_state(ns, target_closing=(True,), d_phase="D_WAIT_CV"),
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
                out.append((
                    _update_state(
                        ns,
                        g_cancel_phase=_set_tuple(ns.g_cancel_phase, g, "WAIT_CV"),
                        g_cancel_tid=_set_tuple(ns.g_cancel_tid, g, tid),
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
                out.append((
                    _update_state(ns, g_cancel_phase=_set_tuple(ns.g_cancel_phase, g, "DONE")),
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


def step_transitions(
    st: TimerState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[TimerState, Optional[str]]]:
    if cfg.kind == "S1":
        return _step_s1(st, mut)
    if cfg.kind == "S2":
        return _step_s2(st, mut)
    if cfg.kind == "S3":
        return _step_s3(st, mut)
    return _step_s4(st, mut)


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_initial_state(cfg)
    visited: Set[TimerState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if _is_terminal(st, cfg):
            if cfg.kind in ("S2", "S3") and st.d_phase == "D_FREED":
                witnesses.add("destroy_completed_cleanly")
            continue

        transitions = step_transitions(st, cfg, mutation)
        if not transitions:
            return (
                False,
                len(visited),
                witnesses,
                f"[INV6_NO_SELF_DEADLOCK_OR_STUCK_WAIT] non-terminal deadlock: "
                f"t_phase={st.t_phase}, d_phase={st.d_phase}, firing_id={st.firing_id}, "
                f"firing_target={st.firing_target}, pending={st.pending_ops}, "
                f"back_idx={st.back_idx}, heap_len={len(st.heap)}, "
                f"closing={st.closing}, stop={st.stop}",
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
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for TimerHeap reverse-index, destroy/re-arm, early firing release & shutdown"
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
        help="Run mutation self-tests (assert all 8 injected bugs are caught)",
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
