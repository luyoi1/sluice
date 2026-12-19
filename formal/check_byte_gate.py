#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for ByteGateCore
(src/core/byte_gate.{h,cc}) and GroupCancelSnapshotTable
(src/core/group_core.h:249-505):
  1. Fast-reserve isolation, sole-giant SLOW rule, strict intra-class FIFO,
     fast-skip throttling, slow-saturated bypass, slow throttling, shrink_lease
  2. try_resize_lease (grow, shrink, FAST<->SLOW, zero-mutation on reject),
     lease slot pool accounting, stale token rejection, try_acquire NO_MEM,
     and destroy() pending_ops_ fence
  3. GroupCancelSnapshotTable open-addressing hash + linear probe + intrusive
     overflow_head chain + same-gen reuse + end_drain_locked cleanup +
     drain_gen wraparound slot reset
  4. cancel_op_from_api and 2-pass group cancel (cancel_op_from_group setting
     group_drain_pending_ + drain_after_group_cancel) interleaved with release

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

CLS_FAST = 0
CLS_SLOW = 1
CLS_KEEP = 2

NO_GROUP = -1
NO_SLOT = -1
NO_OP = -1
NO_TOKEN = (-1, 0)  # (idx, gen)
UNCANCELLED_WM = 1_000_000  # sentinel for UINT64_MAX

SLC_OK = 0
SLC_ERR_CANCELLED = -1
SLC_ERR_BUSY = -2
SLC_ERR_OVER_BUDGET = -3
SLC_ERR_INVALID_ARG = -4
SLC_ERR_NO_MEM = -5


@dataclass(**_DC_KW)
class SlotState:
    active: bool
    is_slow: bool
    bytes: int
    gen: int
    next_free: int


@dataclass(**_DC_KW)
class OpModel:
    phase: str  # "INIT" | "QUEUED" | "HELD" | "COMPLETING" | "DONE"
    cls: int    # CLS_FAST | CLS_SLOW
    eff_bytes: int
    grp: int    # NO_GROUP or 0..G-1
    ord: int
    lease_tok: Tuple[int, int]  # (slot_idx, gen) or NO_TOKEN
    outcome: Optional[str]      # None | "GRANTED" | "CANCELLED"
    snap_next: int              # NO_OP or op_id in overflow chain
    snap_wm: int
    snap_reason: int


@dataclass(**_DC_KW)
class SnapSlot:
    gen: int
    grp: int
    watermark: int
    reason: int
    epoch: int  # ghost monotonic drain_seq when written (detects wraparound ABA)


@dataclass(**_DC_KW)
class GateState:
    # Scenario sub-profile (used by S1 to cover all fairness branches with 4 ops)
    profile: str
    # Budget & ledger
    total_bytes: int
    fast_reserve_bytes: int
    max_fast_skips: int
    max_slow_skips: int
    used_bytes: int
    used_slow_bytes: int
    fast_skip_count: int
    slow_skip_count: int
    closing: bool
    destroying: bool
    freed: bool
    group_drain_pending: bool
    pending_ops: int
    # Lease slot pool
    slots_cap: int
    slots: Tuple[SlotState, ...]
    free_head: int
    # Queues & ops
    fast_q: Tuple[int, ...]
    slow_q: Tuple[int, ...]
    ops: Tuple[OpModel, ...]
    # GroupCancelSnapshotTable
    table_cap: int
    max_gen: int
    table_slots: Tuple[SnapSlot, ...]
    drain_gen: int
    drain_seq: int  # ghost monotonic counter incremented per begin_drain_locked
    drain_active: bool
    overflow_head: int
    group_watermarks: Tuple[Tuple[int, int], ...]  # (wm, reason) per group
    # Scenario progress trackers
    shrink_done: bool
    resize_steps: int
    stale_tok: Tuple[int, int]
    stale_checked: bool
    nomem_checked: bool
    saw_destroy_busy: bool
    s3_mid_cancel_done: bool
    s3_api_cancel_done: bool
    s3_drain_count: int
    s3_drain_phase: str  # "IDLE" | "IN_DRAIN_ITER1" | "IN_DRAIN_MID" | "IN_DRAIN_END"
    s3_drain_reason: str  # "" | "SHRINK2" | "API_CANCEL" | "SHRINK1" | "RELEASE"
    s3_queued_initial: bool
    s4_pass1_done: bool
    s4_api_cancel_used: bool
    s4_group_cancel_used: bool
    # Fault latched by transition check
    fault: Optional[str]


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4"
    required_witnesses: Tuple[str, ...]


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="S1_fast_reserve_fifo_bypass_fairness",
        kind="S1",
        required_witnesses=(
            "fast_reserve_isolated",
            "sole_giant_slow_granted",
            "fast_skip_throttled_for_slow",
            "slow_saturated_bypass_fast_granted",
            "slow_throttled_for_fast",
            "shrink_woke_waiter",
            "all_ops_drained_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S2_try_resize_and_slot_accounting",
        kind="S2",
        required_witnesses=(
            "resize_grow_ok",
            "resize_fast_to_slow_ok",
            "resize_slow_to_fast_woke_slow",
            "resize_rejected_zero_mutate",
            "stale_lease_token_rejected",
            "destroy_busy_then_ok",
        ),
    ),
    ScenarioConfig(
        name="S3_cancel_table_hash_overflow_reuse",
        kind="S3",
        required_witnesses=(
            "hash_probe_collision",
            "hash_hit_reused",
            "overflow_chain_inserted",
            "overflow_chain_reused",
            "overflow_chain_cleaned_on_end_drain",
            "drain_gen_wrap_reset",
            "mid_drain_cancel_seen_next_gen",
        ),
    ),
    ScenarioConfig(
        name="S4_group_cancel_2pass_and_api_cancel_wakeup",
        kind="S4",
        required_witnesses=(
            "api_cancel_unblocked_successor",
            "group_cancel_pass1_set_pending",
            "group_cancel_pass2_drained_successor",
            "all_waiters_resolved_zero_leak",
        ),
    ),
)


# ---------------------------------------------------------------------------
# State update helpers
# ---------------------------------------------------------------------------

def _upd(st: GateState, **kw) -> GateState:
    return GateState(
        profile=kw.get("profile", st.profile),
        total_bytes=kw.get("total_bytes", st.total_bytes),
        fast_reserve_bytes=kw.get("fast_reserve_bytes", st.fast_reserve_bytes),
        max_fast_skips=kw.get("max_fast_skips", st.max_fast_skips),
        max_slow_skips=kw.get("max_slow_skips", st.max_slow_skips),
        used_bytes=kw.get("used_bytes", st.used_bytes),
        used_slow_bytes=kw.get("used_slow_bytes", st.used_slow_bytes),
        fast_skip_count=kw.get("fast_skip_count", st.fast_skip_count),
        slow_skip_count=kw.get("slow_skip_count", st.slow_skip_count),
        closing=kw.get("closing", st.closing),
        destroying=kw.get("destroying", st.destroying),
        freed=kw.get("freed", st.freed),
        group_drain_pending=kw.get("group_drain_pending", st.group_drain_pending),
        pending_ops=kw.get("pending_ops", st.pending_ops),
        slots_cap=kw.get("slots_cap", st.slots_cap),
        slots=kw.get("slots", st.slots),
        free_head=kw.get("free_head", st.free_head),
        fast_q=kw.get("fast_q", st.fast_q),
        slow_q=kw.get("slow_q", st.slow_q),
        ops=kw.get("ops", st.ops),
        table_cap=kw.get("table_cap", st.table_cap),
        max_gen=kw.get("max_gen", st.max_gen),
        table_slots=kw.get("table_slots", st.table_slots),
        drain_gen=kw.get("drain_gen", st.drain_gen),
        drain_seq=kw.get("drain_seq", st.drain_seq),
        drain_active=kw.get("drain_active", st.drain_active),
        overflow_head=kw.get("overflow_head", st.overflow_head),
        group_watermarks=kw.get("group_watermarks", st.group_watermarks),
        shrink_done=kw.get("shrink_done", st.shrink_done),
        resize_steps=kw.get("resize_steps", st.resize_steps),
        stale_tok=kw.get("stale_tok", st.stale_tok),
        stale_checked=kw.get("stale_checked", st.stale_checked),
        nomem_checked=kw.get("nomem_checked", st.nomem_checked),
        saw_destroy_busy=kw.get("saw_destroy_busy", st.saw_destroy_busy),
        s3_mid_cancel_done=kw.get("s3_mid_cancel_done", st.s3_mid_cancel_done),
        s3_api_cancel_done=kw.get("s3_api_cancel_done", st.s3_api_cancel_done),
        s3_drain_count=kw.get("s3_drain_count", st.s3_drain_count),
        s3_drain_phase=kw.get("s3_drain_phase", st.s3_drain_phase),
        s3_drain_reason=kw.get("s3_drain_reason", st.s3_drain_reason),
        s3_queued_initial=kw.get("s3_queued_initial", st.s3_queued_initial),
        s4_pass1_done=kw.get("s4_pass1_done", st.s4_pass1_done),
        s4_api_cancel_used=kw.get("s4_api_cancel_used", st.s4_api_cancel_used),
        s4_group_cancel_used=kw.get("s4_group_cancel_used", st.s4_group_cancel_used),
        fault=kw.get("fault", st.fault),
    )


def _set_op(ops: Tuple[OpModel, ...], oid: int, **kw) -> Tuple[OpModel, ...]:
    old = ops[oid]
    lst = list(ops)
    lst[oid] = OpModel(
        phase=kw.get("phase", old.phase),
        cls=kw.get("cls", old.cls),
        eff_bytes=kw.get("eff_bytes", old.eff_bytes),
        grp=kw.get("grp", old.grp),
        ord=kw.get("ord", old.ord),
        lease_tok=kw.get("lease_tok", old.lease_tok),
        outcome=kw.get("outcome", old.outcome),
        snap_next=kw.get("snap_next", old.snap_next),
        snap_wm=kw.get("snap_wm", old.snap_wm),
        snap_reason=kw.get("snap_reason", old.snap_reason),
    )
    return tuple(lst)


def _set_slot(slots: Tuple[SlotState, ...], idx: int, **kw) -> Tuple[SlotState, ...]:
    old = slots[idx]
    lst = list(slots)
    lst[idx] = SlotState(
        active=kw.get("active", old.active),
        is_slow=kw.get("is_slow", old.is_slow),
        bytes=kw.get("bytes", old.bytes),
        gen=kw.get("gen", old.gen),
        next_free=kw.get("next_free", old.next_free),
    )
    return tuple(lst)


def _make_empty_slots(cap: int) -> Tuple[SlotState, ...]:
    return tuple(
        SlotState(
            active=False,
            is_slow=False,
            bytes=0,
            gen=1,
            next_free=(i + 1) if (i + 1 < cap) else NO_SLOT,
        )
        for i in range(cap)
    )


def _make_empty_snap_slots(cap: int) -> Tuple[SnapSlot, ...]:
    return tuple(
        SnapSlot(gen=0, grp=NO_GROUP, watermark=UNCANCELLED_WM, reason=SLC_OK, epoch=0)
        for _ in range(cap)
    )


def _make_op(cls: int, eff_bytes: int, grp: int = NO_GROUP, ord_val: int = 0) -> OpModel:
    return OpModel(
        phase="INIT",
        cls=cls,
        eff_bytes=eff_bytes,
        grp=grp,
        ord=ord_val,
        lease_tok=NO_TOKEN,
        outcome=None,
        snap_next=NO_OP,
        snap_wm=0,
        snap_reason=0,
    )


# ---------------------------------------------------------------------------
# Exact C++ ByteGateCore predicates (src/core/byte_gate.cc:381-425, 576-638)
# ---------------------------------------------------------------------------

def can_grant_fast(st: GateState, eff_bytes: int) -> bool:
    if st.used_bytes > st.total_bytes:
        return False
    return eff_bytes <= (st.total_bytes - st.used_bytes)


def can_grant_slow(st: GateState, eff_bytes: int, mut: Optional[str] = None) -> bool:
    if st.used_bytes > st.total_bytes:
        return False
    free_bytes = st.total_bytes - st.used_bytes
    if mut == "M2_slow_ignores_fast_reserve":
        return eff_bytes <= free_bytes
    if free_bytes >= st.fast_reserve_bytes and eff_bytes <= (free_bytes - st.fast_reserve_bytes):
        return True
    if st.used_bytes == 0 and eff_bytes <= st.total_bytes:
        if (len(st.fast_q) == 0) or (st.fast_skip_count >= st.max_fast_skips):
            return True
    return False


def is_slow_head_blocked_by_slow(st: GateState, slow_head_bytes: int) -> bool:
    if st.used_slow_bytes <= 0:
        return False
    slow_cap = st.total_bytes - st.fast_reserve_bytes
    if st.used_slow_bytes > slow_cap:
        return True
    return (slow_cap - st.used_slow_bytes) < slow_head_bytes


def can_grant_fast_during_slow_bypass(
    st: GateState, eff_bytes: int, mut: Optional[str] = None
) -> bool:
    if not can_grant_fast(st, eff_bytes):
        return False
    if mut == "M3_bypass_ignores_fast_used_cap":
        return True
    used_fast_bytes = st.used_bytes - st.used_slow_bytes
    if used_fast_bytes > st.fast_reserve_bytes:
        return False
    return eff_bytes <= (st.fast_reserve_bytes - used_fast_bytes)


def _is_op_cancelled_uncached(st: GateState, oid: int) -> bool:
    op = st.ops[oid]
    if op.grp == NO_GROUP:
        return False
    wm, _reason = st.group_watermarks[op.grp]
    return op.ord >= wm


def _active_leases_count(st: GateState) -> int:
    return sum(1 for s in st.slots if s.active)


def _queued_ops_count(st: GateState) -> int:
    return len(st.fast_q) + len(st.slow_q)


def _alloc_lease(
    st: GateState, eff_bytes: int, cls: int
) -> Tuple[GateState, Tuple[int, int]]:
    idx = st.free_head
    assert idx != NO_SLOT
    slot = st.slots[idx]
    is_slow = (cls == CLS_SLOW)
    new_slots = _set_slot(
        st.slots, idx, active=True, is_slow=is_slow, bytes=eff_bytes, next_free=NO_SLOT
    )
    new_used = st.used_bytes + eff_bytes
    new_used_slow = st.used_slow_bytes + (eff_bytes if is_slow else 0)
    tok = (idx, slot.gen)
    ns = _upd(
        st,
        slots=new_slots,
        free_head=slot.next_free,
        used_bytes=new_used,
        used_slow_bytes=new_used_slow,
    )
    return ns, tok


def _free_lease(
    st: GateState, idx: int, mut: Optional[str]
) -> GateState:
    slot = st.slots[idx]
    new_used = st.used_bytes - slot.bytes
    new_used_slow = st.used_slow_bytes - (slot.bytes if slot.is_slow else 0)
    new_gen = slot.gen if mut == "M6_omit_gen_bump_on_release" else (slot.gen + 1)
    if new_gen == 0:
        new_gen = 1
    new_slots = _set_slot(
        st.slots,
        idx,
        active=False,
        is_slow=False,
        bytes=0,
        gen=new_gen,
        next_free=st.free_head,
    )
    return _upd(
        st,
        slots=new_slots,
        free_head=idx,
        used_bytes=new_used,
        used_slow_bytes=new_used_slow,
    )


def _check_grant_reserve_fault(
    st_before: GateState, st_after: GateState, cls: int, is_bypass_fast: bool
) -> Optional[str]:
    if st_after.used_bytes > st_after.total_bytes:
        return (
            f"[INV2_RESERVE_AND_BUDGET_SAFETY] used_bytes={st_after.used_bytes} > "
            f"total_bytes={st_after.total_bytes}"
        )
    if cls == CLS_SLOW and st_before.used_bytes > 0:
        slow_cap = st_after.total_bytes - st_after.fast_reserve_bytes
        if st_after.used_bytes > slow_cap:
            return (
                f"[INV2_RESERVE_AND_BUDGET_SAFETY] SLOW grant with used_before="
                f"{st_before.used_bytes} > 0 pushed used_after={st_after.used_bytes} > "
                f"total-reserve={slow_cap}"
            )
    if is_bypass_fast:
        used_fast = st_after.used_bytes - st_after.used_slow_bytes
        if used_fast > st_after.fast_reserve_bytes:
            return (
                f"[INV2_RESERVE_AND_BUDGET_SAFETY] bypass FAST grant pushed "
                f"used_fast={used_fast} > fast_reserve={st_after.fast_reserve_bytes}"
            )
    return None


# ---------------------------------------------------------------------------
# GroupCancelSnapshotTable primitives (src/core/group_core.h:312-504)
# ---------------------------------------------------------------------------

def _hash_group(grp: int, cap: int) -> int:
    # Deterministic collision-forcing hash: G0->0, G1->1, G2->0 (when cap=2)
    return grp & (cap - 1)


def _begin_drain(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> GateState:
    next_gen = st.drain_gen + 1
    new_slots = st.table_slots
    if next_gen > st.max_gen:
        witnesses.add("drain_gen_wrap_reset")
        if mut != "M8_omit_drain_gen_wrap_slot_reset":
            new_slots = tuple(
                SnapSlot(gen=0, grp=s.grp, watermark=s.watermark, reason=s.reason, epoch=s.epoch)
                for s in st.table_slots
            )
        next_gen = 1
    return _upd(
        st,
        table_slots=new_slots,
        drain_gen=next_gen,
        drain_seq=st.drain_seq + 1,
        drain_active=True,
    )


def _end_drain(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> GateState:
    if mut == "M7_omit_overflow_cleanup_on_end_drain":
        # Bug: clears drain_active without walking/clearing overflow_head and op snap_* fields
        return _upd(st, drain_active=False)
    cur = st.overflow_head
    ops = st.ops
    cleaned_any = False
    while cur != NO_OP:
        cleaned_any = True
        nxt = ops[cur].snap_next
        ops = _set_op(ops, cur, snap_next=NO_OP, snap_wm=0, snap_reason=0)
        cur = nxt
    if cleaned_any:
        witnesses.add("overflow_chain_cleaned_on_end_drain")
    return _upd(st, ops=ops, overflow_head=NO_OP, drain_active=False)


def _is_op_cancelled_table(
    st: GateState, oid: int, witnesses: Set[str]
) -> Tuple[GateState, bool, int]:
    op = st.ops[oid]
    if op.grp == NO_GROUP:
        return st, False, SLC_OK

    cap = st.table_cap
    cur_gen = st.drain_gen
    wm = UNCANCELLED_WM
    reason = SLC_ERR_CANCELLED
    resolved = False
    tslots = list(st.table_slots)
    ops = st.ops
    overflow_head = st.overflow_head

    if cap > 0:
        mask = cap - 1
        idx = _hash_group(op.grp, cap)
        for probe in range(cap):
            s = tslots[idx]
            if s.gen != cur_gen:
                wm, reason = st.group_watermarks[op.grp]
                tslots[idx] = SnapSlot(
                    gen=cur_gen, grp=op.grp, watermark=wm, reason=reason, epoch=st.drain_seq
                )
                resolved = True
                break
            if s.grp == op.grp:
                wm = s.watermark
                reason = s.reason
                resolved = True
                witnesses.add("hash_hit_reused")
                break
            witnesses.add("hash_probe_collision")
            idx = (idx + 1) & mask

    if not resolved:
        cur = overflow_head
        while cur != NO_OP:
            if ops[cur].grp == op.grp:
                wm = ops[cur].snap_wm
                reason = ops[cur].snap_reason
                resolved = True
                witnesses.add("overflow_chain_reused")
                break
            cur = ops[cur].snap_next
        if not resolved:
            wm, reason = st.group_watermarks[op.grp]
            ops = _set_op(
                ops, oid, snap_wm=wm, snap_reason=reason, snap_next=overflow_head
            )
            overflow_head = oid
            witnesses.add("overflow_chain_inserted")

    ns = _upd(st, table_slots=tuple(tslots), ops=ops, overflow_head=overflow_head)
    if op.ord >= wm:
        return ns, True, reason
    return ns, False, SLC_OK


# ---------------------------------------------------------------------------
# FIFO drain & grant / cancel operations
# ---------------------------------------------------------------------------

def _grant_queued_op(
    st: GateState, oid: int, mut: Optional[str], is_bypass_fast: bool
) -> GateState:
    op = st.ops[oid]
    st_before = st
    ns, tok = _alloc_lease(st, op.eff_bytes, op.cls)
    fault = _check_grant_reserve_fault(st_before, ns, op.cls, is_bypass_fast)
    new_ops = _set_op(ns.ops, oid, phase="COMPLETING", lease_tok=tok, outcome="GRANTED")
    return _upd(ns, ops=new_ops, fault=fault or ns.fault)


def _cancel_queued_op(st: GateState, oid: int, cls_remove: bool = True) -> GateState:
    op = st.ops[oid]
    fq = st.fast_q
    sq = st.slow_q
    fskip = st.fast_skip_count
    sskip = st.slow_skip_count
    if cls_remove:
        if op.cls == CLS_FAST:
            fq = tuple(x for x in fq if x != oid)
            if not fq:
                sskip = 0
        else:
            sq = tuple(x for x in sq if x != oid)
            if not sq:
                fskip = 0
    new_ops = _set_op(st.ops, oid, phase="COMPLETING", lease_tok=NO_TOKEN, outcome="CANCELLED")
    return _upd(st, fast_q=fq, slow_q=sq, fast_skip_count=fskip, slow_skip_count=sskip, ops=new_ops)


def _drain_step_once(
    st: GateState,
    mut: Optional[str],
    witnesses: Set[str],
) -> Tuple[GateState, bool, bool]:
    """Execute exactly one loop iteration of drain_fifo_with_gen_locked().
    Returns (new_state, progressed, woke_one)."""
    if (_queued_ops_count(st) == 0) or st.closing:
        return st, False, False
    ns = st
    if ns.fast_q:
        fhead = ns.fast_q[0]
        ns, cancelled, _r = _is_op_cancelled_table(ns, fhead, witnesses)
        if cancelled:
            ns = _cancel_queued_op(ns, fhead, cls_remove=True)
            return ns, True, False
    if ns.slow_q:
        shead = ns.slow_q[0]
        ns, cancelled, _r = _is_op_cancelled_table(ns, shead, witnesses)
        if cancelled:
            ns = _cancel_queued_op(ns, shead, cls_remove=True)
            return ns, True, False

    slow_throttled = (
        bool(ns.fast_q) and ns.used_bytes > 0 and ns.slow_skip_count >= ns.max_slow_skips
    )
    slow_saturated_bypass = (
        bool(ns.slow_q)
        and ns.fast_skip_count >= ns.max_fast_skips
        and is_slow_head_blocked_by_slow(ns, ns.ops[ns.slow_q[0]].eff_bytes)
    )

    if ns.slow_q and ns.fast_skip_count >= ns.max_fast_skips:
        shead = ns.slow_q[0]
        if (not slow_throttled) and can_grant_slow(ns, ns.ops[shead].eff_bytes, mut):
            if ns.fast_q:
                witnesses.add("fast_skip_throttled_for_slow")
            ns = _upd(ns, slow_q=ns.slow_q[1:])
            ns = _grant_queued_op(ns, shead, mut, is_bypass_fast=False)
            ns = _upd(
                ns,
                fast_skip_count=0,
                slow_skip_count=(ns.slow_skip_count + 1) if ns.fast_q else 0,
            )
            return ns, True, True
        if not slow_saturated_bypass:
            return ns, False, False

    can_f = False
    if ns.fast_q:
        fhead = ns.fast_q[0]
        fbytes = ns.ops[fhead].eff_bytes
        can_f = (
            can_grant_fast_during_slow_bypass(ns, fbytes, mut)
            if slow_saturated_bypass
            else can_grant_fast(ns, fbytes)
        )
    if can_f:
        fhead = ns.fast_q[0]
        if slow_saturated_bypass:
            witnesses.add("slow_saturated_bypass_fast_granted")
        ns = _upd(ns, fast_q=ns.fast_q[1:])
        ns = _grant_queued_op(ns, fhead, mut, is_bypass_fast=slow_saturated_bypass)
        ns = _upd(
            ns,
            slow_skip_count=0,
            fast_skip_count=(ns.fast_skip_count + 1) if ns.slow_q else 0,
        )
        return ns, True, True

    if ns.slow_q and slow_throttled and can_grant_slow(ns, ns.ops[ns.slow_q[0]].eff_bytes, mut):
        witnesses.add("slow_throttled_for_fast")

    if ns.slow_q and (not slow_throttled) and can_grant_slow(ns, ns.ops[ns.slow_q[0]].eff_bytes, mut):
        shead = ns.slow_q[0]
        ns = _upd(ns, slow_q=ns.slow_q[1:])
        ns = _grant_queued_op(ns, shead, mut, is_bypass_fast=False)
        ns = _upd(
            ns,
            fast_skip_count=0,
            slow_skip_count=(ns.slow_skip_count + 1) if ns.fast_q else 0,
        )
        return ns, True, True

    return ns, False, False


def _drain_fifo_with_gen(
    st: GateState,
    mut: Optional[str],
    witnesses: Set[str],
    from_shrink_or_resize: bool = False,
) -> Tuple[GateState, bool]:
    """Run drain_fifo_with_gen_locked loop; returns (new_state, woke_any)."""
    if (_queued_ops_count(st) == 0) or st.closing:
        return st, False
    ns = st
    woke_any = False
    while True:
        ns, progressed, woke_one = _drain_step_once(ns, mut, witnesses)
        if woke_one:
            woke_any = True
        if not progressed:
            break

    if woke_any and from_shrink_or_resize:
        witnesses.add("shrink_woke_waiter")
    return ns, woke_any


def _drain_fifo_locked(
    st: GateState,
    mut: Optional[str],
    witnesses: Set[str],
    from_shrink_or_resize: bool = False,
) -> Tuple[GateState, bool]:
    if (_queued_ops_count(st) == 0) or st.closing:
        return st, False
    ns = _begin_drain(st, mut, witnesses)
    ns, woke = _drain_fifo_with_gen(ns, mut, witnesses, from_shrink_or_resize)
    ns = _end_drain(ns, mut, witnesses)
    return ns, woke


def _try_fast_path(
    st: GateState, oid: int, mut: Optional[str], witnesses: Set[str]
) -> Tuple[bool, bool]:
    """Return (can_fast_path, is_bypass_fast) without mutating skip counters."""
    op = st.ops[oid]
    if _queued_ops_count(st) == 0:
        if op.cls == CLS_FAST:
            return can_grant_fast(st, op.eff_bytes), False
        return can_grant_slow(st, op.eff_bytes, mut), False
    if op.cls == CLS_FAST:
        bypass = (
            bool(st.slow_q)
            and st.fast_skip_count >= st.max_fast_skips
            and is_slow_head_blocked_by_slow(st, st.ops[st.slow_q[0]].eff_bytes)
        )
        throttled = bool(st.slow_q) and st.fast_skip_count >= st.max_fast_skips and (not bypass)
        fits = (
            can_grant_fast_during_slow_bypass(st, op.eff_bytes, mut)
            if bypass
            else can_grant_fast(st, op.eff_bytes)
        )
        if (not st.fast_q) and (not throttled) and fits:
            return True, bypass
        return False, False
    slow_throttled = (
        bool(st.fast_q) and st.used_bytes > 0 and st.slow_skip_count >= st.max_slow_skips
    )
    if (not st.slow_q) and (not slow_throttled) and can_grant_slow(st, op.eff_bytes, mut):
        return True, False
    return False, False


def _acquire_op(
    st: GateState, oid: int, mut: Optional[str], witnesses: Set[str]
) -> GateState:
    op = st.ops[oid]
    fast_ok, is_bypass = _try_fast_path(st, oid, mut, witnesses)
    if fast_ok:
        st_before = st
        ns, tok = _alloc_lease(st, op.eff_bytes, op.cls)
        fault = _check_grant_reserve_fault(st_before, ns, op.cls, is_bypass)
        if op.cls == CLS_SLOW and st_before.used_bytes == 0 and op.eff_bytes > (st.total_bytes - st.fast_reserve_bytes):
            witnesses.add("sole_giant_slow_granted")
        if is_bypass:
            witnesses.add("slow_saturated_bypass_fast_granted")
        fskip = ns.fast_skip_count
        sskip = ns.slow_skip_count
        if _queued_ops_count(st) > 0:
            if op.cls == CLS_FAST:
                sskip = 0
                fskip = (fskip + 1) if ns.slow_q else 0
            else:
                fskip = 0
                sskip = (sskip + 1) if ns.fast_q else 0
        new_ops = _set_op(ns.ops, oid, phase="HELD", lease_tok=tok, outcome="GRANTED")
        return _upd(ns, ops=new_ops, fast_skip_count=fskip, slow_skip_count=sskip, fault=fault or ns.fault)

    # Slow path: record reserve isolation if SLOW op fits raw free_bytes but not slow quota
    if op.cls == CLS_SLOW and st.used_bytes > 0:
        free_b = st.total_bytes - st.used_bytes
        if op.eff_bytes <= free_b and op.eff_bytes > (free_b - st.fast_reserve_bytes):
            witnesses.add("fast_reserve_isolated")
    if op.cls == CLS_SLOW and st.fast_q and st.used_bytes > 0 and st.slow_skip_count >= st.max_slow_skips:
        if can_grant_slow(st, op.eff_bytes, mut):
            witnesses.add("slow_throttled_for_fast")
    if op.cls == CLS_FAST and st.slow_q and st.fast_skip_count >= st.max_fast_skips:
        bypass = is_slow_head_blocked_by_slow(st, st.ops[st.slow_q[0]].eff_bytes)
        if not bypass and can_grant_fast(st, op.eff_bytes):
            witnesses.add("fast_skip_throttled_for_slow")

    fq = st.fast_q + (oid,) if op.cls == CLS_FAST else st.fast_q
    sq = st.slow_q + (oid,) if op.cls == CLS_SLOW else st.slow_q
    new_ops = _set_op(st.ops, oid, phase="QUEUED")
    return _upd(st, fast_q=fq, slow_q=sq, ops=new_ops, pending_ops=st.pending_ops + 1)


def _try_resize_lease(
    st: GateState,
    oid: int,
    new_cls: int,
    new_bytes: int,
    mut: Optional[str],
    witnesses: Set[str],
) -> Tuple[GateState, int, bool]:
    """Exact parity with ByteGateCore::try_resize_lease (byte_gate.cc:1493-1631).
    Returns (new_state, rc, woke_any)."""
    op = st.ops[oid]
    idx, gen = op.lease_tok
    slot = st.slots[idx]
    if (not slot.active) or slot.gen != gen:
        return st, SLC_ERR_INVALID_ARG, False

    old_is_slow = slot.is_slow
    dst_is_slow = old_is_slow if (new_cls == CLS_KEEP) else (new_cls == CLS_SLOW)
    old_bytes = slot.bytes
    if dst_is_slow == old_is_slow and new_bytes == old_bytes:
        return st, SLC_OK, False

    other_used = st.used_bytes - old_bytes
    other_slow = st.used_slow_bytes - (old_bytes if old_is_slow else 0)
    expanding_bytes = (new_bytes > old_bytes)
    claims_new_slow = ((not old_is_slow) and dst_is_slow and new_bytes > 0)
    needs_new_quota = expanding_bytes or claims_new_slow

    if needs_new_quota:
        reject_rc: Optional[int] = None
        if new_bytes > st.total_bytes:
            reject_rc = SLC_ERR_OVER_BUDGET
        elif not dst_is_slow:
            if st.fast_q:
                reject_rc = SLC_ERR_BUSY
            elif other_used > st.total_bytes or new_bytes > (st.total_bytes - other_used):
                reject_rc = SLC_ERR_BUSY
            elif st.slow_q and st.fast_skip_count >= st.max_fast_skips:
                slow_head_bytes = st.ops[st.slow_q[0]].eff_bytes
                slow_cap = st.total_bytes - st.fast_reserve_bytes
                bypass_after = other_slow > 0 and (
                    other_slow > slow_cap or (slow_cap - other_slow) < slow_head_bytes
                )
                if not bypass_after:
                    reject_rc = SLC_ERR_BUSY
                else:
                    other_fast = other_used - other_slow
                    if other_fast > st.fast_reserve_bytes or new_bytes > (st.fast_reserve_bytes - other_fast):
                        reject_rc = SLC_ERR_BUSY
        else:
            if st.slow_q:
                reject_rc = SLC_ERR_BUSY
            elif st.fast_q and st.used_bytes > 0 and st.slow_skip_count >= st.max_slow_skips:
                reject_rc = SLC_ERR_BUSY
            else:
                slow_limit = st.total_bytes - st.fast_reserve_bytes
                fits_slow_quota = (other_used <= slow_limit) and (new_bytes <= (slow_limit - other_used))
                sole_giant_exempt = (
                    (other_used == 0)
                    and (_active_leases_count(st) == 1)
                    and (new_bytes <= st.total_bytes)
                    and (not st.fast_q)
                )
                if (not fits_slow_quota) and (not sole_giant_exempt):
                    reject_rc = SLC_ERR_BUSY

        if reject_rc is not None:
            witnesses.add("resize_rejected_zero_mutate")
            if mut == "M5_resize_mutate_skip_on_reject":
                # Bug: mutates fast_skip_count before returning error on rejected resize!
                # Detected generically by _checked_try_resize_lease zero-mutation check.
                return _upd(st, fast_skip_count=st.fast_skip_count + 1), reject_rc, False
            return st, reject_rc, False

    prev_used = st.used_bytes
    prev_slow = st.used_slow_bytes
    fskip = st.fast_skip_count
    sskip = st.slow_skip_count
    if needs_new_quota:
        if not dst_is_slow:
            sskip = 0
            fskip = (fskip + 1) if st.slow_q else 0
        else:
            fskip = 0
            sskip = (sskip + 1) if st.fast_q else 0

    new_slots = _set_slot(st.slots, idx, bytes=new_bytes, is_slow=dst_is_slow)
    new_used = other_used + new_bytes
    new_used_slow = other_slow + (new_bytes if dst_is_slow else 0)
    ns = _upd(
        st,
        slots=new_slots,
        used_bytes=new_used,
        used_slow_bytes=new_used_slow,
        fast_skip_count=fskip,
        slow_skip_count=sskip,
    )
    if expanding_bytes:
        witnesses.add("resize_grow_ok")
    if (not old_is_slow) and dst_is_slow:
        witnesses.add("resize_fast_to_slow_ok")

    woke = False
    should_drain = (
        new_used < prev_used
        or new_used_slow < prev_slow
        or (dst_is_slow != old_is_slow and _queued_ops_count(ns) > 0)
    )
    if should_drain:
        if old_is_slow and (not dst_is_slow) and mut == "M4_resize_skip_drain_on_slow_to_fast":
            pass  # Bug: omit drain_fifo_locked() after SLOW->FAST resize!
        else:
            ns, woke = _drain_fifo_locked(ns, mut, witnesses, from_shrink_or_resize=True)
            if old_is_slow and (not dst_is_slow) and woke:
                witnesses.add("resize_slow_to_fast_woke_slow")
    return ns, SLC_OK, woke


def _checked_try_resize_lease(
    st: GateState,
    oid: int,
    new_cls: int,
    new_bytes: int,
    mut: Optional[str],
    witnesses: Set[str],
) -> Tuple[GateState, int, bool]:
    """Generic caller-side zero-mutation assertion for failed try_resize_lease()."""
    ns, rc, woke = _try_resize_lease(st, oid, new_cls, new_bytes, mut, witnesses)
    if rc != SLC_OK and ns != st:
        ns = _upd(
            ns,
            fault=(
                f"[INV7_FIFO_AND_RESIZE_SAFETY] failed try_resize_lease(rc={rc}) mutated state: "
                f"fskip {st.fast_skip_count}->{ns.fast_skip_count}, "
                f"sskip {st.slow_skip_count}->{ns.slow_skip_count}, "
                f"used {st.used_bytes}->{ns.used_bytes}"
            ),
        )
    return ns, rc, woke


def _try_acquire_slot_cap_check(st: GateState) -> Tuple[GateState, int]:
    """Model try_acquire() zero-alloc slot-cap guard (byte_gate.cc:796)."""
    if _active_leases_count(st) + _queued_ops_count(st) + 1 > st.slots_cap:
        return st, SLC_ERR_NO_MEM
    return st, SLC_OK


# ---------------------------------------------------------------------------
# Initial states for S1..S4
# ---------------------------------------------------------------------------

def make_initial_state(cfg: ScenarioConfig) -> GateState:
    if cfg.kind == "S1":
        # Initial selector state branches into 3 compact 4-op profiles covering every fairness branch
        return GateState(
            profile="CHOOSE",
            total_bytes=4,
            fast_reserve_bytes=1,
            max_fast_skips=1,
            max_slow_skips=1,
            used_bytes=0,
            used_slow_bytes=0,
            fast_skip_count=0,
            slow_skip_count=0,
            closing=False,
            destroying=False,
            freed=False,
            group_drain_pending=False,
            pending_ops=0,
            slots_cap=4,
            slots=_make_empty_slots(4),
            free_head=0,
            fast_q=(),
            slow_q=(),
            ops=(),
            table_cap=2,
            max_gen=2,
            table_slots=_make_empty_snap_slots(2),
            drain_gen=0,
            drain_seq=0,
            drain_active=False,
            overflow_head=NO_OP,
            group_watermarks=(),
            shrink_done=False,
            resize_steps=0,
            stale_tok=NO_TOKEN,
            stale_checked=False,
            nomem_checked=False,
            saw_destroy_busy=False,
            s3_mid_cancel_done=False,
            s3_api_cancel_done=False,
            s3_drain_count=0,
            s3_drain_phase="IDLE",
            s3_drain_reason="",
            s3_queued_initial=False,
            s4_pass1_done=False,
            s4_api_cancel_used=False,
            s4_group_cancel_used=False,
            fault=None,
        )

    if cfg.kind == "S2":
        # total=4, reserve=1, slots_cap=3, 3 ops + try_resize + stale token + NO_MEM + destroy BUSY->OK
        ops = (
            _make_op(CLS_SLOW, 2),  # Op0: resize SLOW 2 -> FAST 1 (wakes Op1), grow, FAST->SLOW, rejects
            _make_op(CLS_SLOW, 2),  # Op1: queued behind Op0 (free-reserve=1 < 2), woken on SLOW->FAST
            _make_op(CLS_FAST, 1),  # Op2: acquires slot & used for stale token / slot cap checks
        )
        return GateState(
            profile="S2",
            total_bytes=4,
            fast_reserve_bytes=1,
            max_fast_skips=1,
            max_slow_skips=1,
            used_bytes=0,
            used_slow_bytes=0,
            fast_skip_count=0,
            slow_skip_count=0,
            closing=False,
            destroying=False,
            freed=False,
            group_drain_pending=False,
            pending_ops=0,
            slots_cap=3,
            slots=_make_empty_slots(3),
            free_head=0,
            fast_q=(),
            slow_q=(),
            ops=ops,
            table_cap=2,
            max_gen=2,
            table_slots=_make_empty_snap_slots(2),
            drain_gen=0,
            drain_seq=0,
            drain_active=False,
            overflow_head=NO_OP,
            group_watermarks=(),
            shrink_done=False,
            resize_steps=0,
            stale_tok=NO_TOKEN,
            stale_checked=False,
            nomem_checked=False,
            saw_destroy_busy=False,
            s3_mid_cancel_done=False,
            s3_api_cancel_done=False,
            s3_drain_count=0,
            s3_drain_phase="IDLE",
            s3_drain_reason="",
            s3_queued_initial=False,
            s4_pass1_done=False,
            s4_api_cancel_used=False,
            s4_group_cancel_used=False,
            fault=None,
        )

    if cfg.kind == "S3":
        # total=4, reserve=0, table_cap=2, max_gen=2, max_fast_skips=4 (matches ByteGateCore::kMaxFastSkips),
        # 3 groups (G0, G1, G2), 1 held + 4 queued ops
        ops = (
            _make_op(CLS_FAST, 4, NO_GROUP, 0),  # Op0: holder (shrinks 4->2, releases)
            _make_op(CLS_FAST, 1, 0, 0),         # Op1: G0:0 (table slot 0)
            _make_op(CLS_SLOW, 1, 1, 0),         # Op2: G1:0 (table slot 1, checked in slow_q)
            _make_op(CLS_FAST, 1, 2, 0),         # Op3: G2:0 (collides -> overflow insert)
            _make_op(CLS_FAST, 2, 2, 1),         # Op4: G2:1 (overflow reuse; next gen cancelled)
        )
        return GateState(
            profile="S3",
            total_bytes=4,
            fast_reserve_bytes=0,
            max_fast_skips=4,
            max_slow_skips=1,
            used_bytes=0,
            used_slow_bytes=0,
            fast_skip_count=0,
            slow_skip_count=0,
            closing=False,
            destroying=False,
            freed=False,
            group_drain_pending=False,
            pending_ops=0,
            slots_cap=5,
            slots=_make_empty_slots(5),
            free_head=0,
            fast_q=(),
            slow_q=(),
            ops=ops,
            table_cap=2,
            max_gen=2,
            table_slots=_make_empty_snap_slots(2),
            drain_gen=0,
            drain_seq=0,
            drain_active=False,
            overflow_head=NO_OP,
            group_watermarks=((UNCANCELLED_WM, SLC_OK), (UNCANCELLED_WM, SLC_OK), (UNCANCELLED_WM, SLC_OK)),
            shrink_done=False,
            resize_steps=0,
            stale_tok=NO_TOKEN,
            stale_checked=False,
            nomem_checked=False,
            saw_destroy_busy=False,
            s3_mid_cancel_done=False,
            s3_api_cancel_done=False,
            s3_drain_count=0,
            s3_drain_phase="IDLE",
            s3_drain_reason="",
            s3_queued_initial=False,
            s4_pass1_done=False,
            s4_api_cancel_used=False,
            s4_group_cancel_used=False,
            fault=None,
        )

    # S4: total=3, reserve=1, 1 held lease + 3 queued ops (G0:1 blocking head, G1:0, ungrouped)
    ops = (
        _make_op(CLS_FAST, 2, NO_GROUP, 0),  # Op0: holds 2 bytes (free=1)
        _make_op(CLS_FAST, 2, 0, 1),         # Op1: G0:1 blocking head (needs 2 > free=1)
        _make_op(CLS_FAST, 1, 1, 0),         # Op2: G1:0 successor (fits free=1 once Op1 cancelled!)
        _make_op(CLS_FAST, 1, NO_GROUP, 0),  # Op3: ungrouped
    )
    return GateState(
        profile="S4",
        total_bytes=3,
        fast_reserve_bytes=1,
        max_fast_skips=1,
        max_slow_skips=1,
        used_bytes=0,
        used_slow_bytes=0,
        fast_skip_count=0,
        slow_skip_count=0,
        closing=False,
        destroying=False,
        freed=False,
        group_drain_pending=False,
        pending_ops=0,
        slots_cap=4,
        slots=_make_empty_slots(4),
        free_head=0,
        fast_q=(),
        slow_q=(),
        ops=ops,
        table_cap=4,
        max_gen=4,
        table_slots=_make_empty_snap_slots(4),
        drain_gen=0,
        drain_seq=0,
        drain_active=False,
        overflow_head=NO_OP,
        group_watermarks=((UNCANCELLED_WM, SLC_OK), (UNCANCELLED_WM, SLC_OK)),
        shrink_done=False,
        resize_steps=0,
        stale_tok=NO_TOKEN,
        stale_checked=False,
        nomem_checked=False,
        saw_destroy_busy=False,
        s3_mid_cancel_done=False,
        s3_api_cancel_done=False,
        s3_drain_count=0,
        s3_drain_phase="IDLE",
        s3_drain_reason="",
        s3_queued_initial=False,
        s4_pass1_done=False,
        s4_api_cancel_used=False,
        s4_group_cancel_used=False,
        fault=None,
    )


def _is_terminal(st: GateState, cfg: ScenarioConfig) -> bool:
    if cfg.kind == "S2":
        return st.freed
    if st.profile == "CHOOSE":
        return False
    return (
        all(op.phase == "DONE" for op in st.ops)
        and (not st.drain_active)
        and (not st.group_drain_pending)
    )


# ---------------------------------------------------------------------------
# 7 Invariants
# ---------------------------------------------------------------------------

def check_invariants(st: GateState, cfg: ScenarioConfig) -> Optional[str]:
    if st.fault is not None:
        return st.fault
    if st.profile == "CHOOSE":
        return None

    # INV1_BYTE_ACCOUNTING
    active_bytes = sum(s.bytes for s in st.slots if s.active)
    active_slow = sum(s.bytes for s in st.slots if s.active and s.is_slow)
    active_count = sum(1 for s in st.slots if s.active)
    q_count = len(st.fast_q) + len(st.slow_q)
    if st.used_bytes != active_bytes or st.used_slow_bytes != active_slow:
        return (
            f"[INV1_BYTE_ACCOUNTING] used={st.used_bytes} (actual {active_bytes}), "
            f"used_slow={st.used_slow_bytes} (actual {active_slow})"
        )
    if not (0 <= st.used_slow_bytes <= st.used_bytes):
        return f"[INV1_BYTE_ACCOUNTING] invalid slow/used relation: {st.used_slow_bytes}/{st.used_bytes}"
    if active_count + q_count > st.slots_cap:
        return f"[INV1_BYTE_ACCOUNTING] active({active_count}) + queued({q_count}) > slots_cap({st.slots_cap})"
    queued_op_ids = {i for i, op in enumerate(st.ops) if op.phase == "QUEUED"}
    if set(st.fast_q) | set(st.slow_q) != queued_op_ids or len(set(st.fast_q) & set(st.slow_q)) > 0:
        return f"[INV1_BYTE_ACCOUNTING] queue membership mismatch: fq={st.fast_q}, sq={st.slow_q}, ops={queued_op_ids}"
    if q_count != len(st.fast_q) + len(st.slow_q):
        return "[INV1_BYTE_ACCOUNTING] duplicate op in queues"

    # INV2_RESERVE_AND_BUDGET_SAFETY
    if st.used_bytes > st.total_bytes:
        return f"[INV2_RESERVE_AND_BUDGET_SAFETY] used_bytes={st.used_bytes} > total_bytes={st.total_bytes}"

    # INV3_NO_MISSED_WAKEUP
    if (not st.drain_active) and (not st.group_drain_pending) and (not st.closing):
        slow_throttled = (
            bool(st.fast_q) and st.used_bytes > 0 and st.slow_skip_count >= st.max_slow_skips
        )
        slow_saturated_bypass = (
            bool(st.slow_q)
            and st.fast_skip_count >= st.max_fast_skips
            and is_slow_head_blocked_by_slow(st, st.ops[st.slow_q[0]].eff_bytes)
        )
        if st.fast_q:
            fhead = st.fast_q[0]
            if not _is_op_cancelled_uncached(st, fhead):
                throttled_f = (
                    bool(st.slow_q)
                    and st.fast_skip_count >= st.max_fast_skips
                    and (not slow_saturated_bypass)
                )
                fbytes = st.ops[fhead].eff_bytes
                can_f = (
                    can_grant_fast_during_slow_bypass(st, fbytes)
                    if slow_saturated_bypass
                    else can_grant_fast(st, fbytes)
                )
                if (not throttled_f) and can_f:
                    return (
                        f"[INV3_NO_MISSED_WAKEUP] fast_q[0]=op{fhead} grantable outside drain: "
                        f"used={st.used_bytes}, used_slow={st.used_slow_bytes}, "
                        f"fskip={st.fast_skip_count}, sskip={st.slow_skip_count}"
                    )
        if st.slow_q:
            shead = st.slow_q[0]
            if (not _is_op_cancelled_uncached(st, shead)) and (not slow_throttled):
                if can_grant_slow(st, st.ops[shead].eff_bytes):
                    return (
                        f"[INV3_NO_MISSED_WAKEUP] slow_q[0]=op{shead} grantable outside drain: "
                        f"used={st.used_bytes}, used_slow={st.used_slow_bytes}, "
                        f"fskip={st.fast_skip_count}, sskip={st.slow_skip_count}"
                    )

    # INV4_SLOT_TOKEN_UNIQUENESS
    seen_toks: Set[Tuple[int, int]] = set()
    for idx, s in enumerate(st.slots):
        if s.gen < 1:
            return f"[INV4_SLOT_TOKEN_UNIQUENESS] slot {idx} has invalid gen={s.gen}"
        if s.active:
            tok = (idx, s.gen)
            if tok in seen_toks:
                return f"[INV4_SLOT_TOKEN_UNIQUENESS] duplicate active token {tok}"
            seen_toks.add(tok)
    free_seen: Set[int] = set()
    cur_f = st.free_head
    while cur_f != NO_SLOT:
        if cur_f < 0 or cur_f >= st.slots_cap or cur_f in free_seen:
            return f"[INV4_SLOT_TOKEN_UNIQUENESS] corrupt/cyclic freelist at {cur_f}"
        if st.slots[cur_f].active:
            return f"[INV4_SLOT_TOKEN_UNIQUENESS] active slot {cur_f} present on freelist"
        free_seen.add(cur_f)
        cur_f = st.slots[cur_f].next_free
    if len(free_seen) + active_count != st.slots_cap:
        return (
            f"[INV4_SLOT_TOKEN_UNIQUENESS] free({len(free_seen)}) + active({active_count}) "
            f"!= slots_cap({st.slots_cap})"
        )

    # INV5_CANCEL_TABLE_HYGIENE
    if not st.drain_active:
        if st.overflow_head != NO_OP:
            return f"[INV5_CANCEL_TABLE_HYGIENE] overflow_head={st.overflow_head} != NO_OP outside DrainScope"
        for oid, op in enumerate(st.ops):
            if op.snap_next != NO_OP or op.snap_wm != 0 or op.snap_reason != 0:
                return (
                    f"[INV5_CANCEL_TABLE_HYGIENE] op{oid} leaked snap fields outside DrainScope: "
                    f"next={op.snap_next}, wm={op.snap_wm}, reason={op.snap_reason}"
                )
    else:
        seen_groups: Set[int] = set()
        for idx, s in enumerate(st.table_slots):
            if s.gen == st.drain_gen:
                if s.epoch != st.drain_seq:
                    return (
                        f"[INV5_CANCEL_TABLE_HYGIENE] stale pre-wrap slot[{idx}] with "
                        f"gen={s.gen} from epoch={s.epoch} != current drain_seq={st.drain_seq}"
                    )
                if s.grp in seen_groups:
                    return f"[INV5_CANCEL_TABLE_HYGIENE] duplicate group G{s.grp} in table_slots"
                seen_groups.add(s.grp)
        cur_o = st.overflow_head
        visited_o: Set[int] = set()
        while cur_o != NO_OP:
            if cur_o in visited_o:
                return f"[INV5_CANCEL_TABLE_HYGIENE] cycle in overflow_head at op{cur_o}"
            visited_o.add(cur_o)
            og = st.ops[cur_o].grp
            if og in seen_groups:
                return f"[INV5_CANCEL_TABLE_HYGIENE] duplicate group G{og} across table + overflow"
            seen_groups.add(og)
            cur_o = st.ops[cur_o].snap_next

    # INV6_ZERO_LEAK_ON_TERMINAL
    if st.freed or _is_terminal(st, cfg):
        if (
            st.used_bytes != 0
            or st.used_slow_bytes != 0
            or active_count != 0
            or q_count != 0
            or st.pending_ops != 0
        ):
            return (
                f"[INV6_ZERO_LEAK_ON_TERMINAL] leaked state at terminal/freed: "
                f"used={st.used_bytes}, used_slow={st.used_slow_bytes}, active={active_count}, "
                f"queued={q_count}, pending_ops={st.pending_ops}"
            )
        if any(op.phase != "DONE" or op.outcome is None for op in st.ops):
            return f"[INV6_ZERO_LEAK_ON_TERMINAL] unresolved op at terminal: {st.ops}"

    # INV7_FIFO_AND_RESIZE_SAFETY (strict intra-class FIFO: no duplicate entries & valid queued ops)
    for oid in st.fast_q:
        if st.ops[oid].cls != CLS_FAST or st.ops[oid].phase != "QUEUED":
            return f"[INV7_FIFO_AND_RESIZE_SAFETY] invalid fast_q entry op{oid}"
    for oid in st.slow_q:
        if st.ops[oid].cls != CLS_SLOW or st.ops[oid].phase != "QUEUED":
            return f"[INV7_FIFO_AND_RESIZE_SAFETY] invalid slow_q entry op{oid}"

    return None


# ---------------------------------------------------------------------------
# Generic retire / release helpers
# ---------------------------------------------------------------------------

def _retire_completing_op(st: GateState, oid: int) -> GateState:
    op = st.ops[oid]
    if op.outcome == "GRANTED":
        new_ops = _set_op(st.ops, oid, phase="HELD")
    else:
        new_ops = _set_op(st.ops, oid, phase="DONE")
    return _upd(st, ops=new_ops, pending_ops=st.pending_ops - 1)


def _release_held_op(
    st: GateState,
    oid: int,
    mut: Optional[str],
    witnesses: Set[str],
    do_drain: bool = True,
) -> GateState:
    op = st.ops[oid]
    idx, _gen = op.lease_tok
    ns = _free_lease(st, idx, mut)
    new_ops = _set_op(ns.ops, oid, phase="DONE", lease_tok=NO_TOKEN)
    ns = _upd(ns, ops=new_ops)
    if do_drain and mut != "M1_skip_drain_on_release":
        ns, _woke = _drain_fifo_locked(ns, mut, witnesses)
    return ns


# ---------------------------------------------------------------------------
# Scenario transition functions
# ---------------------------------------------------------------------------

def _step_s1(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> List[GateState]:
    out: List[GateState] = []

    if st.profile == "CHOOSE":
        # Profile A: sole-giant SLOW(4), shrink 4->2, FAST(1) x 2, SLOW(2) -> bypass + M1/M2/M3
        ops_a = (
            _make_op(CLS_SLOW, 4),  # Op0
            _make_op(CLS_SLOW, 2),  # Op1
            _make_op(CLS_FAST, 1),  # Op2
            _make_op(CLS_FAST, 1),  # Op3
        )
        # Profile B: SLOW(2), SLOW(1), SLOW(1), FAST(3) -> slow_throttled_for_fast
        ops_b = (
            _make_op(CLS_SLOW, 2),  # Op0
            _make_op(CLS_SLOW, 1),  # Op1
            _make_op(CLS_SLOW, 1),  # Op2
            _make_op(CLS_FAST, 3),  # Op3
        )
        # Profile C: FAST(2), SLOW(2), FAST(1), FAST(1) -> fast_skip_throttled_for_slow
        ops_c = (
            _make_op(CLS_FAST, 2),  # Op0
            _make_op(CLS_SLOW, 2),  # Op1
            _make_op(CLS_FAST, 1),  # Op2
            _make_op(CLS_FAST, 1),  # Op3
        )
        out.append(_upd(st, profile="A_BYPASS", ops=ops_a))
        out.append(_upd(st, profile="B_SLOW_THROTTLE", ops=ops_b))
        out.append(_upd(st, profile="C_FAST_THROTTLE", ops=ops_c))
        return out

    # 1. Retire any COMPLETING ops
    for oid, op in enumerate(st.ops):
        if op.phase == "COMPLETING":
            out.append(_retire_completing_op(st, oid))
            return out

    # 2. Controlled arrival order per profile (tiny branching, complete coverage)
    if st.profile == "A_BYPASS":
        if st.ops[0].phase == "INIT":
            out.append(_acquire_op(st, 0, mut, witnesses))
            return out
        # Allow free arrival interleaving for Op1, Op2, Op3 once Op0 holds 4
        if st.ops[1].phase == "INIT":
            out.append(_acquire_op(st, 1, mut, witnesses))
        if st.ops[2].phase == "INIT":
            out.append(_acquire_op(st, 2, mut, witnesses))
        if st.ops[3].phase == "INIT":
            out.append(_acquire_op(st, 3, mut, witnesses))
        if st.ops[0].phase == "HELD" and (not st.shrink_done):
            # Shrink Op0 from 4 -> 2 and drain waiters
            idx, _gen = st.ops[0].lease_tok
            ns = _upd(
                st,
                slots=_set_slot(st.slots, idx, bytes=2),
                used_bytes=st.used_bytes - 2,
                used_slow_bytes=st.used_slow_bytes - 2,
                shrink_done=True,
            )
            ns, _woke = _drain_fifo_locked(ns, mut, witnesses, from_shrink_or_resize=True)
            out.append(ns)
    elif st.profile == "B_SLOW_THROTTLE":
        for oid in (0, 3, 1, 2):
            if st.ops[oid].phase == "INIT":
                out.append(_acquire_op(st, oid, mut, witnesses))
                return out
    elif st.profile == "C_FAST_THROTTLE":
        for oid in (0, 1, 2, 3):
            if st.ops[oid].phase == "INIT":
                out.append(_acquire_op(st, oid, mut, witnesses))
                return out

    # 3. Release any HELD op
    for oid, op in enumerate(st.ops):
        if op.phase == "HELD":
            out.append(_release_held_op(st, oid, mut, witnesses))

    return out


def _step_s2(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> List[GateState]:
    """Explore concurrent interleavings of Op0..Op2 arrivals, try_resize_lease
    (over-budget/busy rejects, SLOW->FAST, grow, FAST->SLOW), slot-cap NO_MEM
    probe, API cancel, stale-token release, and destroy() BUSY->OK."""
    out: List[GateState] = []

    if st.freed:
        return out

    # 1. Retire any COMPLETING op
    for oid, op in enumerate(st.ops):
        if op.phase == "COMPLETING":
            out.append(_retire_completing_op(st, oid))

    # 2. Free arrival interleaving for Op0, Op1, Op2
    for oid in (0, 1, 2):
        if st.ops[oid].phase == "INIT":
            out.append(_acquire_op(st, oid, mut, witnesses))

    # 3. Actual try_acquire() zero-alloc slot-cap NO_MEM guard check
    if (not st.nomem_checked) and (_active_leases_count(st) + _queued_ops_count(st) + 1 > st.slots_cap):
        ns, rc = _try_acquire_slot_cap_check(st)
        if rc == SLC_ERR_NO_MEM and ns == st:
            out.append(_upd(ns, nomem_checked=True))
        else:
            out.append(
                _upd(ns, fault=f"[INV4_SLOT_TOKEN_UNIQUENESS] slot-cap try_acquire returned rc={rc}")
            )

    # 4. Non-deterministic try_resize_lease actions on Op0 (bitmask in resize_steps)
    #    bit 0 (1): reject tests (over-budget 5 & busy FAST 4)
    #    bit 1 (2): SLOW 2 -> FAST 1 (wakes queued SLOW Op1!)
    #    bit 2 (4): grow FAST 1 -> FAST 2
    #    bit 3 (8): FAST 2 -> SLOW 2
    if st.ops[0].phase == "HELD":
        rm = st.resize_steps
        slot0 = st.slots[st.ops[0].lease_tok[0]]
        if (rm & 1) == 0:
            ns_ob, rc_ob, _w = _checked_try_resize_lease(st, 0, CLS_SLOW, 5, mut, witnesses)
            if ns_ob.fault is not None:
                out.append(ns_ob)
            elif rc_ob == SLC_ERR_OVER_BUDGET:
                if _active_leases_count(ns_ob) > 1:
                    ns_b, rc_b, _w2 = _checked_try_resize_lease(ns_ob, 0, CLS_FAST, 4, mut, witnesses)
                    if ns_b.fault is not None:
                        out.append(ns_b)
                    elif rc_b == SLC_ERR_BUSY:
                        out.append(_upd(ns_b, resize_steps=rm | 1))
                else:
                    out.append(_upd(ns_ob, resize_steps=rm | 1))
        if (rm & 2) == 0 and slot0.is_slow and slot0.bytes == 2:
            ns, _rc, _w = _checked_try_resize_lease(st, 0, CLS_FAST, 1, mut, witnesses)
            out.append(_upd(ns, resize_steps=rm | 2))
        if (rm & 4) == 0 and (not slot0.is_slow) and slot0.bytes == 1:
            ns, _rc, _w = _checked_try_resize_lease(st, 0, CLS_FAST, 2, mut, witnesses)
            out.append(_upd(ns, resize_steps=rm | 4))
        if (rm & 8) == 0 and (not slot0.is_slow) and slot0.bytes == 2:
            ns, _rc, _w = _checked_try_resize_lease(st, 0, CLS_SLOW, 2, mut, witnesses)
            out.append(_upd(ns, resize_steps=rm | 8))

    # 5. API cancel on queued Op1 (exercises active==0 && queued==0 && pending_ops==1 for M10)
    if st.ops[1].phase == "QUEUED":
        out.append(_cancel_queued_op(st, 1, cls_remove=True))

    # 6. Release any HELD op (capture first released token as stale_tok)
    for oid, op in enumerate(st.ops):
        if op.phase == "HELD":
            tok = op.lease_tok
            ns = _release_held_op(st, oid, mut, witnesses)
            if st.stale_tok == NO_TOKEN:
                ns = _upd(ns, stale_tok=tok)
            out.append(ns)

    # 7. Check stale_tok rejection whenever an active slot is held (catches M6 generically)
    if st.stale_tok != NO_TOKEN and (not st.stale_checked):
        sidx, sgen = st.stale_tok
        cur_slot = st.slots[sidx]
        if cur_slot.active:
            if cur_slot.gen == sgen:
                out.append(
                    _upd(
                        st,
                        stale_checked=True,
                        fault=(
                            f"[INV4_SLOT_TOKEN_UNIQUENESS] stale lease token {st.stale_tok} "
                            f"matched reused active slot {sidx} with gen={cur_slot.gen}"
                        ),
                    )
                )
            else:
                witnesses.add("stale_lease_token_rejected")
                out.append(_upd(st, stale_checked=True))

    # 8. destroy() check (including BUSY when active_leases > 0 || queued_ops > 0 || pending_ops > 0)
    active_c = _active_leases_count(st)
    q_c = _queued_ops_count(st)
    if active_c > 0 or q_c > 0 or st.pending_ops > 0:
        if mut == "M10_destroy_ignores_pending_ops" and active_c == 0 and q_c == 0 and st.pending_ops > 0:
            out.append(_upd(st, closing=True, destroying=True, freed=True))
        elif not st.saw_destroy_busy:
            witnesses.add("destroy_busy_then_ok")
            out.append(_upd(st, saw_destroy_busy=True))
    else:
        if all(op.phase == "DONE" for op in st.ops):
            witnesses.add("destroy_busy_then_ok")
            out.append(_upd(st, closing=True, destroying=True, freed=True))

    return out


def _step_s3(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> List[GateState]:
    """Explore real step-by-step DrainScope execution with concurrent GroupCore
    G2 watermark tightening, hash collision + linear probe, overflow_head insert
    & reuse, end_drain cleanup, and drain_gen wraparound slot reset."""
    out: List[GateState] = []

    # 1. Setup: Op0 holds 4, then queue Op1(G0:0,1), Op2(G1:0,1 SLOW), Op3(G2:0,1), Op4(G2:1,2)
    if not st.s3_queued_initial:
        if st.ops[0].phase == "INIT":
            out.append(_acquire_op(st, 0, mut, witnesses))
            return out
        for oid in (1, 2, 3, 4):
            if st.ops[oid].phase == "INIT":
                out.append(_acquire_op(st, oid, mut, witnesses))
                return out
        out.append(_upd(st, s3_queued_initial=True))
        return out

    # 2. Inside active DrainScope: step the REAL drain_fifo_with_gen_locked() one iteration
    #    at a time, AND allow concurrent GroupCore G2 watermark tightening between ANY steps!
    if st.s3_drain_phase == "IN_DRAIN":
        if not st.s3_mid_cancel_done:
            wm = list(st.group_watermarks)
            wm[2] = (1, SLC_ERR_CANCELLED)
            out.append(_upd(st, group_watermarks=tuple(wm), s3_mid_cancel_done=True))

        if st.s3_drain_reason == "WRAP_PROBE":
            # Drain #3 after gen wrap: perform a REAL _is_op_cancelled_table() lookup on Op2(G1)!
            ns, _, _ = _is_op_cancelled_table(st, 2, witnesses)
            out.append(_upd(ns, s3_drain_phase="IN_DRAIN_END"))
            return out

        pre_op4_outcome = st.ops[4].outcome
        ns, progressed, _woke = _drain_step_once(st, mut, witnesses)
        if pre_op4_outcome is None and ns.ops[4].outcome == "CANCELLED":
            witnesses.add("mid_drain_cancel_seen_next_gen")
        if progressed:
            out.append(_upd(ns, s3_drain_phase="IN_DRAIN"))
        else:
            out.append(_upd(ns, s3_drain_phase="IN_DRAIN_END"))
        return out

    if st.s3_drain_phase == "IN_DRAIN_END":
        ns = _end_drain(st, mut, witnesses)
        out.append(_upd(ns, s3_drain_phase="IDLE", s3_drain_count=ns.s3_drain_count + 1, s3_drain_reason=""))
        return out

    # 3. Outside DrainScope: retire any COMPLETING ops
    for oid, op in enumerate(st.ops):
        if op.phase == "COMPLETING":
            out.append(_retire_completing_op(st, oid))

    # 4. Concurrent GroupCore G2 watermark tightening outside DrainScope as well
    if not st.s3_mid_cancel_done:
        wm = list(st.group_watermarks)
        wm[2] = (1, SLC_ERR_CANCELLED)
        out.append(_upd(st, group_watermarks=tuple(wm), s3_mid_cancel_done=True))

    # 5. Trigger Drain #1: Op0 shrinks 4 -> 2 (runs real step-by-step DrainScope)
    if st.s3_drain_count == 0 and st.ops[0].phase == "HELD" and st.slots[st.ops[0].lease_tok[0]].bytes == 4:
        idx, _gen = st.ops[0].lease_tok
        ns = _upd(
            st,
            slots=_set_slot(st.slots, idx, bytes=2),
            used_bytes=st.used_bytes - 2,
        )
        ns = _begin_drain(ns, mut, witnesses)
        out.append(_upd(ns, s3_drain_phase="IN_DRAIN", s3_drain_reason="SHRINK"))

    # 6. Trigger Drain #2: cancel_op_from_api(Op2) -> leaves slot[1] stamped with gen=1 if slow_q empties!
    if st.s3_drain_count == 1 and (not st.s3_api_cancel_done) and st.ops[2].phase == "QUEUED":
        ns = _cancel_queued_op(st, 2, cls_remove=True)
        ns = _begin_drain(ns, mut, witnesses)
        out.append(_upd(ns, s3_api_cancel_done=True, s3_drain_phase="IN_DRAIN", s3_drain_reason="API_CANCEL"))

    # 7. Trigger Drain #3 (gen wraps 2 -> 0 -> 1!): models set_budget() opening DrainScope
    #    and looking up G1 via _is_op_cancelled_table() after gen wrap (catches M8 cleanly!)
    if st.s3_drain_count == 2 and st.ops[0].phase == "HELD":
        if _queued_ops_count(st) == 0:
            ns = _release_held_op(st, 0, mut, witnesses, do_drain=False)
            ns = _begin_drain(ns, mut, witnesses)
            out.append(_upd(ns, s3_drain_phase="IN_DRAIN", s3_drain_reason="WRAP_PROBE"))
        else:
            ns = _release_held_op(st, 0, mut, witnesses, do_drain=True)
            out.append(_upd(ns, s3_drain_count=ns.s3_drain_count + 1))

    # 8. Release any remaining held ops (after Drain #3 or on other interleavings)
    if st.s3_drain_count >= 2 or st.s3_drain_count == 1:
        for oid, op in enumerate(st.ops):
            if op.phase == "HELD":
                if oid == 0 and st.s3_drain_count < 3:
                    continue
                out.append(_release_held_op(st, oid, mut, witnesses))

    # Avoid self-loop if no progress is possible while only ops remain held before Drain #3
    if not out:
        for oid, op in enumerate(st.ops):
            if op.phase == "HELD":
                out.append(_release_held_op(st, oid, mut, witnesses))

    return out


def _step_s4(
    st: GateState, mut: Optional[str], witnesses: Set[str]
) -> List[GateState]:
    out: List[GateState] = []

    # 1. Retire any COMPLETING ops
    for oid, op in enumerate(st.ops):
        if op.phase == "COMPLETING":
            out.append(_retire_completing_op(st, oid))
            return out

    # 2. Initial setup: Op0 holds 2 (free=1), Op1(G0:1,2), Op2(G1:0,1), Op3(ungrouped,1) queue
    for oid in (0, 1, 2, 3):
        if st.ops[oid].phase == "INIT":
            out.append(_acquire_op(st, oid, mut, witnesses))
            return out

    # 3. Op1(G0:1) is blocking head. Branch into BOTH:
    #    (a) cancel_op_from_api(Op1)
    #    (b) 2-pass cancel_op_from_group(Op1) -> Pass 1 sets group_drain_pending=True
    if st.ops[1].phase == "QUEUED" and (not st.s4_pass1_done):
        # (a) API cancel
        ns_api = _cancel_queued_op(st, 1, cls_remove=True)
        ns_api, woke = _drain_fifo_locked(ns_api, mut, witnesses)
        if woke:
            witnesses.add("api_cancel_unblocked_successor")
        out.append(_upd(ns_api, s4_api_cancel_used=True))

        # (b) Group cancel Pass 1 (sets group_drain_pending=True without draining)
        ns_grp = _cancel_queued_op(st, 1, cls_remove=True)
        witnesses.add("group_cancel_pass1_set_pending")
        out.append(_upd(ns_grp, group_drain_pending=True, s4_pass1_done=True, s4_group_cancel_used=True))
        return out

    # 4. Group cancel Pass 2 (interleaved with release(Op0)!)
    if st.group_drain_pending:
        # Pass 2: drain_after_group_cancel
        ns_p2 = _upd(st, group_drain_pending=False)
        if mut != "M9_skip_drain_after_group_cancel":
            ns_p2, woke = _drain_fifo_locked(ns_p2, mut, witnesses)
            if woke:
                witnesses.add("group_cancel_pass2_drained_successor")
        out.append(ns_p2)

        # Interleaved release(Op0) between Pass 1 and Pass 2!
        if st.ops[0].phase == "HELD":
            out.append(_release_held_op(st, 0, mut, witnesses))
        return out

    # 5. Release any held ops
    for oid, op in enumerate(st.ops):
        if op.phase == "HELD":
            out.append(_release_held_op(st, oid, mut, witnesses))

    return out


def step_transitions(
    st: GateState, cfg: ScenarioConfig, mut: Optional[str], witnesses: Set[str]
) -> List[GateState]:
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
    visited: Set[GateState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if _is_terminal(st, cfg):
            if cfg.kind == "S1":
                witnesses.add("all_ops_drained_cleanly")
            elif cfg.kind == "S4":
                witnesses.add("all_waiters_resolved_zero_leak")
            continue

        next_states = step_transitions(st, cfg, mutation, witnesses)
        if not next_states:
            return (
                False,
                len(visited),
                witnesses,
                f"[DEADLOCK] non-terminal deadlock: profile={st.profile}, used={st.used_bytes}, "
                f"used_slow={st.used_slow_bytes}, fq={st.fast_q}, sq={st.slow_q}, "
                f"pending_ops={st.pending_ops}, drain_active={st.drain_active}, "
                f"gdp={st.group_drain_pending}, freed={st.freed}",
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
    ("M1_skip_drain_on_release", "S1_fast_reserve_fifo_bypass_fairness", "INV3_NO_MISSED_WAKEUP"),
    ("M2_slow_ignores_fast_reserve", "S1_fast_reserve_fifo_bypass_fairness", "INV2_RESERVE_AND_BUDGET_SAFETY"),
    ("M3_bypass_ignores_fast_used_cap", "S1_fast_reserve_fifo_bypass_fairness", "INV2_RESERVE_AND_BUDGET_SAFETY"),
    ("M4_resize_skip_drain_on_slow_to_fast", "S2_try_resize_and_slot_accounting", "INV3_NO_MISSED_WAKEUP"),
    ("M5_resize_mutate_skip_on_reject", "S2_try_resize_and_slot_accounting", "INV7_FIFO_AND_RESIZE_SAFETY"),
    ("M6_omit_gen_bump_on_release", "S2_try_resize_and_slot_accounting", "INV4_SLOT_TOKEN_UNIQUENESS"),
    ("M7_omit_overflow_cleanup_on_end_drain", "S3_cancel_table_hash_overflow_reuse", "INV5_CANCEL_TABLE_HYGIENE"),
    ("M8_omit_drain_gen_wrap_slot_reset", "S3_cancel_table_hash_overflow_reuse", "INV5_CANCEL_TABLE_HYGIENE"),
    ("M9_skip_drain_after_group_cancel", "S4_group_cancel_2pass_and_api_cancel_wakeup", "INV3_NO_MISSED_WAKEUP"),
    ("M10_destroy_ignores_pending_ops", "S2_try_resize_and_slot_accounting", "INV6_ZERO_LEAK_ON_TERMINAL"),
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for ByteGateCore and GroupCancelSnapshotTable"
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
        help="Run mutation self-tests (assert all 10 injected bugs are caught)",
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
