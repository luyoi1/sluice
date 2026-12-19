#!/usr/bin/env python3
"""
Exhaustive BFS formal model checker for Sluice::micro BoundedChaseLevDeque +
private LIFO slot + 64-bit unsigned index wraparound.

Supports:
  - Default mode: runs all 4 scenarios under strict invariant & deadlock checks.
  - --self-test: runs all 6 mandatory mutations and asserts exact [ERR_*] tags.
  - --run-self-test: runs both normal exhaustive BFS and --self-test.
"""

from __future__ import annotations

if not __debug__:
    import sys

    print("ERROR: check_micro_deque.py must not be run with python -O", file=sys.stderr)
    sys.exit(2)

import argparse
from collections import deque
from dataclasses import dataclass
import os
import sys
import time
from typing import Optional, Tuple

MASK64 = (1 << 64) - 1
SIGN64 = 1 << 63
TORN = -2
UNINIT = -1

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}


class InvariantViolation(Exception):
    def __init__(self, tag: str, message: str) -> None:
        super().__init__(f"[{tag}] {message}")
        self.tag = tag


@dataclass(**_DC_KW)
class Scenario:
    name: str
    cap: int
    n_tasks: int
    start_idx: int
    n_thieves: int
    use_lifo: bool
    lifo_cap: int


@dataclass(**_DC_KW)
class ThiefState:
    pc: str  # "IDLE", "LOADED_TOP", "LOADED_BOT", "READ_SLOT"
    t_snap: int
    b_snap: int
    val: int
    val2: int
    steal_n: int


IDLE_THIEF = ThiefState("IDLE", 0, 0, UNINIT, UNINIT, 1)


@dataclass(**_DC_KW)
class DequeState:
    top: int
    bottom: int
    cached_top: int
    owner_sb_bottom: Optional[int]
    slots: Tuple[int, ...]
    slot_visible: Tuple[bool, ...]
    lifo_slot: Optional[int]
    lifo_streak: int
    next_task: int
    owner_pc: str  # "IDLE", "PUSH_WROTE_SLOT", "PUSH_PUB_EARLY", "POP_DEC", "POP_RACE"
    owner_tmp_task: int
    owner_old_b: int
    owner_t_snap: int
    thieves: Tuple[ThiefState, ...]
    exec_counts: Tuple[int, ...]
    bad_exec: bool
    overwrite_live: bool


def canon_thieves(thieves: Tuple[ThiefState, ...]) -> Tuple[ThiefState, ...]:
    if len(thieves) <= 1:
        return thieves
    return tuple(sorted(thieves, key=lambda t: (t.pc, t.t_snap, t.b_snap, t.val, t.val2, t.steal_n)))


def make_initial(sc: Scenario) -> DequeState:
    return DequeState(
        top=sc.start_idx,
        bottom=sc.start_idx,
        cached_top=sc.start_idx,
        owner_sb_bottom=None,
        slots=(UNINIT,) * sc.cap,
        slot_visible=(True,) * sc.cap,
        lifo_slot=None,
        lifo_streak=0,
        next_task=0,
        owner_pc="IDLE",
        owner_tmp_task=UNINIT,
        owner_old_b=0,
        owner_t_snap=0,
        thieves=(IDLE_THIEF,) * sc.n_thieves,
        exec_counts=(0,) * sc.n_tasks,
        bad_exec=False,
        overwrite_live=False,
    )


def effective_bottom(s: DequeState) -> int:
    return s.owner_sb_bottom if s.owner_sb_bottom is not None else s.bottom


def is_terminal(s: DequeState, sc: Scenario) -> bool:
    return (
        s.next_task == sc.n_tasks
        and s.owner_pc == "IDLE"
        and all(t.pc == "IDLE" for t in s.thieves)
        and s.lifo_slot is None
        and s.top == s.bottom
        and s.owner_sb_bottom is None
    )


def check_invariants(s: DequeState, sc: Scenario) -> None:
    if s.overwrite_live:
        raise InvariantViolation("ERR_DEQUE_OVERWRITE_LIVE", f"{sc.name}: push overwrote live slot {s}")
    if s.bad_exec:
        raise InvariantViolation("ERR_DEQUE_TORN_OR_STALE_READ", f"{sc.name}: executed torn/uninit slot {s}")
    for tid, cnt in enumerate(s.exec_counts):
        if cnt > 1:
            raise InvariantViolation("ERR_DEQUE_DUP_EXEC", f"{sc.name}: task {tid} executed {cnt} times")

    dist = (effective_bottom(s) - s.top) & MASK64
    if s.owner_pc in ("POP_DEC", "POP_RACE", "POP_SB_FLUSH"):
        if not (dist <= sc.cap or dist == MASK64):
            raise InvariantViolation("ERR_DEQUE_INDEX_INVARIANT", f"{sc.name}: bad POP dist={dist} in {s}")
    else:
        if dist > sc.cap:
            raise InvariantViolation("ERR_DEQUE_OVERWRITE_LIVE", f"{sc.name}: dist={dist} > cap={sc.cap}")

    if is_terminal(s, sc):
        if not all(c == 1 for c in s.exec_counts):
            raise InvariantViolation("ERR_DEQUE_LOST_TASK", f"{sc.name}: terminal exec_counts={s.exec_counts}")


def inc_exec(counts: Tuple[int, ...], tid: int) -> Tuple[int, ...]:
    lst = list(counts)
    lst[tid] += 1
    return tuple(lst)


def successors(s: DequeState, sc: Scenario, mutation: Optional[str]) -> list[DequeState]:
    out: list[DequeState] = []
    cap = sc.cap

    # ---------------- Owner transitions ----------------
    if s.owner_pc == "IDLE":
        # 1. Owner push
        if s.next_task < sc.n_tasks:
            if sc.use_lifo and s.lifo_slot is None:
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=s.bottom,
                        cached_top=s.cached_top,
                        owner_sb_bottom=None,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.next_task,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task + 1,
                        owner_pc="IDLE",
                        owner_tmp_task=UNINIT,
                        owner_old_b=0,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=s.exec_counts,
                        bad_exec=s.bad_exec,
                        overwrite_live=s.overwrite_live,
                    )
                )
            else:
                if sc.use_lifo and s.lifo_slot is not None:
                    push_tid = s.lifo_slot
                    new_lifo = s.next_task
                else:
                    push_tid = s.next_task
                    new_lifo = s.lifo_slot
                b = s.bottom
                ct = s.cached_top
                used = (b - ct) & MASK64
                if used >= cap:
                    ct = s.top
                    used = (b - ct) & MASK64
                if used < cap:
                    live_used = (b - s.top) & MASK64
                    ow = s.overwrite_live or (live_used >= cap)
                    idx = b % cap
                    new_slots = list(s.slots)
                    new_slots[idx] = push_tid
                    if mutation == "mut_push_relaxed_publish":
                        # Publish bottom BEFORE slot payload is visible
                        new_vis = list(s.slot_visible)
                        new_vis[idx] = False
                        out.append(
                            DequeState(
                                top=s.top,
                                bottom=(b + 1) & MASK64,
                                cached_top=ct,
                                owner_sb_bottom=None,
                                slots=tuple(new_slots),
                                slot_visible=tuple(new_vis),
                                lifo_slot=new_lifo,
                                lifo_streak=s.lifo_streak,
                                next_task=s.next_task + 1,
                                owner_pc="PUSH_PUB_EARLY",
                                owner_tmp_task=idx,
                                owner_old_b=0,
                                owner_t_snap=0,
                                thieves=s.thieves,
                                exec_counts=s.exec_counts,
                                bad_exec=s.bad_exec,
                                overwrite_live=ow,
                            )
                        )
                    else:
                        out.append(
                            DequeState(
                                top=s.top,
                                bottom=b,
                                cached_top=ct,
                                owner_sb_bottom=None,
                                slots=tuple(new_slots),
                                slot_visible=s.slot_visible,
                                lifo_slot=new_lifo,
                                lifo_streak=s.lifo_streak,
                                next_task=s.next_task + 1,
                                owner_pc="PUSH_WROTE_SLOT",
                                owner_tmp_task=UNINIT,
                                owner_old_b=0,
                                owner_t_snap=0,
                                thieves=s.thieves,
                                exec_counts=s.exec_counts,
                                bad_exec=s.bad_exec,
                                overwrite_live=ow,
                            )
                        )

        # 2. Owner pop (LIFO first if allowed)
        forbid_lifo_drain = mutation == "mut_lifo_skip_drain_on_quiesce" and s.next_task == sc.n_tasks
        if sc.use_lifo and s.lifo_slot is not None and s.lifo_streak < sc.lifo_cap and not forbid_lifo_drain:
            out.append(
                DequeState(
                    top=s.top,
                    bottom=s.bottom,
                    cached_top=s.cached_top,
                    owner_sb_bottom=None,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=None,
                    lifo_streak=s.lifo_streak + 1,
                    next_task=s.next_task,
                    owner_pc="IDLE",
                    owner_tmp_task=UNINIT,
                    owner_old_b=0,
                    owner_t_snap=0,
                    thieves=s.thieves,
                    exec_counts=inc_exec(s.exec_counts, s.lifo_slot),
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )
        elif not (forbid_lifo_drain and s.lifo_slot is not None and s.top == s.bottom and s.owner_sb_bottom is None):
            # Start deque try_pop()
            old_b = s.bottom
            b = (old_b - 1) & MASK64
            new_streak = 0 if (sc.use_lifo and s.lifo_streak >= sc.lifo_cap) else s.lifo_streak
            if mutation == "mut_pop_missing_fence":
                # Keep stale visible bottom = old_b while buffering b
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=old_b,
                        cached_top=s.cached_top,
                        owner_sb_bottom=b,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=new_streak,
                        next_task=s.next_task,
                        owner_pc="POP_DEC",
                        owner_tmp_task=UNINIT,
                        owner_old_b=old_b,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=s.exec_counts,
                        bad_exec=s.bad_exec,
                        overwrite_live=s.overwrite_live,
                    )
                )
            else:
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=b,
                        cached_top=s.cached_top,
                        owner_sb_bottom=None,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=new_streak,
                        next_task=s.next_task,
                        owner_pc="POP_DEC",
                        owner_tmp_task=UNINIT,
                        owner_old_b=old_b,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=s.exec_counts,
                        bad_exec=s.bad_exec,
                        overwrite_live=s.overwrite_live,
                    )
                )

    elif s.owner_pc == "PUSH_WROTE_SLOT":
        out.append(
            DequeState(
                top=s.top,
                bottom=(s.bottom + 1) & MASK64,
                cached_top=s.cached_top,
                owner_sb_bottom=None,
                slots=s.slots,
                slot_visible=(True,) * cap,
                lifo_slot=s.lifo_slot,
                lifo_streak=s.lifo_streak,
                next_task=s.next_task,
                owner_pc="IDLE",
                owner_tmp_task=UNINIT,
                owner_old_b=0,
                owner_t_snap=0,
                thieves=s.thieves,
                exec_counts=s.exec_counts,
                bad_exec=s.bad_exec,
                overwrite_live=s.overwrite_live,
            )
        )

    elif s.owner_pc == "PUSH_PUB_EARLY":
        new_vis = list(s.slot_visible)
        new_vis[s.owner_tmp_task] = True
        out.append(
            DequeState(
                top=s.top,
                bottom=s.bottom,
                cached_top=s.cached_top,
                owner_sb_bottom=None,
                slots=s.slots,
                slot_visible=tuple(new_vis),
                lifo_slot=s.lifo_slot,
                lifo_streak=s.lifo_streak,
                next_task=s.next_task,
                owner_pc="IDLE",
                owner_tmp_task=UNINIT,
                owner_old_b=0,
                owner_t_snap=0,
                thieves=s.thieves,
                exec_counts=s.exec_counts,
                bad_exec=s.bad_exec,
                overwrite_live=s.overwrite_live,
            )
        )

    elif s.owner_pc == "POP_DEC":
        old_b = s.owner_old_b
        b = (old_b - 1) & MASK64
        t = s.top
        avail = (old_b - t) & MASK64
        if avail == 0 or avail > cap:
            # Empty: restore bottom = old_b; fallback to LIFO slot if cap just reset & queue empty
            out.append(
                DequeState(
                    top=s.top,
                    bottom=old_b,
                    cached_top=s.cached_top,
                    owner_sb_bottom=None,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc="IDLE",
                    owner_tmp_task=UNINIT,
                    owner_old_b=0,
                    owner_t_snap=0,
                    thieves=s.thieves,
                    exec_counts=s.exec_counts,
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )
        elif avail > 1:
            tid = s.slots[b % cap]
            new_bad = s.bad_exec or (tid < 0)
            new_exec = s.exec_counts if tid < 0 else inc_exec(s.exec_counts, tid)
            new_ct = ((s.cached_top + 1) & MASK64) if mutation == "mut_stale_cached_top_overwrite" else s.cached_top
            if mutation == "mut_pop_missing_fence" and s.owner_sb_bottom is not None:
                # Keep buffered bottom store invisible past owner execution (models missing fence/store buffer drain)
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=old_b,
                        cached_top=new_ct,
                        owner_sb_bottom=b,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc="POP_SB_FLUSH",
                        owner_tmp_task=UNINIT,
                        owner_old_b=old_b,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=new_exec,
                        bad_exec=new_bad,
                        overwrite_live=s.overwrite_live,
                    )
                )
            else:
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=b,
                        cached_top=new_ct,
                        owner_sb_bottom=None,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc="IDLE",
                        owner_tmp_task=UNINIT,
                        owner_old_b=0,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=new_exec,
                        bad_exec=new_bad,
                        overwrite_live=s.overwrite_live,
                    )
                )
        else:
            tid = s.slots[b % cap]
            out.append(
                DequeState(
                    top=s.top,
                    bottom=s.bottom,
                    cached_top=s.cached_top,
                    owner_sb_bottom=s.owner_sb_bottom,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc="POP_RACE",
                    owner_tmp_task=tid,
                    owner_old_b=old_b,
                    owner_t_snap=t,
                    thieves=s.thieves,
                    exec_counts=s.exec_counts,
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )

    elif s.owner_pc == "POP_SB_FLUSH":
        # Store buffer finally drains buffered bottom = s.owner_sb_bottom to memory
        out.append(
            DequeState(
                top=s.top,
                bottom=s.owner_sb_bottom if s.owner_sb_bottom is not None else s.bottom,
                cached_top=s.cached_top,
                owner_sb_bottom=None,
                slots=s.slots,
                slot_visible=s.slot_visible,
                lifo_slot=s.lifo_slot,
                lifo_streak=s.lifo_streak,
                next_task=s.next_task,
                owner_pc="IDLE",
                owner_tmp_task=UNINIT,
                owner_old_b=0,
                owner_t_snap=0,
                thieves=s.thieves,
                exec_counts=s.exec_counts,
                bad_exec=s.bad_exec,
                overwrite_live=s.overwrite_live,
            )
        )

    elif s.owner_pc == "POP_RACE":
        old_b = s.owner_old_b
        if mutation == "mut_pop_skip_last_cas":
            tid = s.owner_tmp_task
            new_bad = s.bad_exec or (tid < 0)
            new_exec = s.exec_counts if tid < 0 else inc_exec(s.exec_counts, tid)
            out.append(
                DequeState(
                    top=s.top,
                    bottom=old_b,
                    cached_top=s.cached_top,
                    owner_sb_bottom=None,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc="IDLE",
                    owner_tmp_task=UNINIT,
                    owner_old_b=0,
                    owner_t_snap=0,
                    thieves=s.thieves,
                    exec_counts=new_exec,
                    bad_exec=new_bad,
                    overwrite_live=s.overwrite_live,
                )
            )
        else:
            if s.top == s.owner_t_snap:
                tid = s.owner_tmp_task
                new_bad = s.bad_exec or (tid < 0)
                new_exec = s.exec_counts if tid < 0 else inc_exec(s.exec_counts, tid)
                out.append(
                    DequeState(
                        top=(s.owner_t_snap + 1) & MASK64,
                        bottom=old_b,
                        cached_top=old_b,
                        owner_sb_bottom=None,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc="IDLE",
                        owner_tmp_task=UNINIT,
                        owner_old_b=0,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=new_exec,
                        bad_exec=new_bad,
                        overwrite_live=s.overwrite_live,
                    )
                )
            else:
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=old_b,
                        cached_top=s.cached_top,
                        owner_sb_bottom=None,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc="IDLE",
                        owner_tmp_task=UNINIT,
                        owner_old_b=0,
                        owner_t_snap=0,
                        thieves=s.thieves,
                        exec_counts=s.exec_counts,
                        bad_exec=s.bad_exec,
                        overwrite_live=s.overwrite_live,
                    )
                )

    # ---------------- Thief transitions ----------------
    seen_thief_sig = set()
    for i, th in enumerate(s.thieves):
        if th in seen_thief_sig:
            continue
        seen_thief_sig.add(th)

        def with_thief(new_th: ThiefState) -> Tuple[ThiefState, ...]:
            lst = list(s.thieves)
            lst[i] = new_th
            return canon_thieves(tuple(lst))

        if th.pc == "IDLE":
            # Skip starting new steals once everything is completely drained and owner idle
            if s.next_task == sc.n_tasks and s.owner_pc == "IDLE" and s.top == s.bottom and s.owner_sb_bottom is None:
                continue
            out.append(
                DequeState(
                    top=s.top,
                    bottom=s.bottom,
                    cached_top=s.cached_top,
                    owner_sb_bottom=s.owner_sb_bottom,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc=s.owner_pc,
                    owner_tmp_task=s.owner_tmp_task,
                    owner_old_b=s.owner_old_b,
                    owner_t_snap=s.owner_t_snap,
                    thieves=with_thief(ThiefState("LOADED_TOP", s.top, 0, UNINIT, UNINIT, 1)),
                    exec_counts=s.exec_counts,
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )
        elif th.pc == "LOADED_TOP":
            b_snap = s.bottom
            diff = (b_snap - th.t_snap) & MASK64
            if diff == 0 or (diff & SIGN64) != 0 or diff > cap:
                nxt_th = IDLE_THIEF
            else:
                steal_n = 2 if (mutation == "mut_naive_multi_steal_half" and diff >= 2) else 1
                nxt_th = ThiefState("LOADED_BOT", th.t_snap, b_snap, UNINIT, UNINIT, steal_n)
            out.append(
                DequeState(
                    top=s.top,
                    bottom=s.bottom,
                    cached_top=s.cached_top,
                    owner_sb_bottom=s.owner_sb_bottom,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc=s.owner_pc,
                    owner_tmp_task=s.owner_tmp_task,
                    owner_old_b=s.owner_old_b,
                    owner_t_snap=s.owner_t_snap,
                    thieves=with_thief(nxt_th),
                    exec_counts=s.exec_counts,
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )
        elif th.pc == "LOADED_BOT":
            idx = th.t_snap % cap
            val = TORN if not s.slot_visible[idx] else s.slots[idx]
            val2 = UNINIT
            if th.steal_n == 2:
                idx2 = (th.t_snap + 1) % cap
                val2 = TORN if not s.slot_visible[idx2] else s.slots[idx2]
            out.append(
                DequeState(
                    top=s.top,
                    bottom=s.bottom,
                    cached_top=s.cached_top,
                    owner_sb_bottom=s.owner_sb_bottom,
                    slots=s.slots,
                    slot_visible=s.slot_visible,
                    lifo_slot=s.lifo_slot,
                    lifo_streak=s.lifo_streak,
                    next_task=s.next_task,
                    owner_pc=s.owner_pc,
                    owner_tmp_task=s.owner_tmp_task,
                    owner_old_b=s.owner_old_b,
                    owner_t_snap=s.owner_t_snap,
                    thieves=with_thief(ThiefState("READ_SLOT", th.t_snap, 0, val, val2, th.steal_n)),
                    exec_counts=s.exec_counts,
                    bad_exec=s.bad_exec,
                    overwrite_live=s.overwrite_live,
                )
            )
        elif th.pc == "READ_SLOT":
            if s.top == th.t_snap:
                new_top = (th.t_snap + th.steal_n) & MASK64
                new_bad = s.bad_exec or (th.val < 0)
                new_exec = s.exec_counts if th.val < 0 else inc_exec(s.exec_counts, th.val)
                if th.steal_n == 2:
                    new_bad = new_bad or (th.val2 < 0)
                    if th.val2 >= 0:
                        new_exec = inc_exec(new_exec, th.val2)
                out.append(
                    DequeState(
                        top=new_top,
                        bottom=s.bottom,
                        cached_top=s.cached_top,
                        owner_sb_bottom=s.owner_sb_bottom,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc=s.owner_pc,
                        owner_tmp_task=s.owner_tmp_task,
                        owner_old_b=s.owner_old_b,
                        owner_t_snap=s.owner_t_snap,
                        thieves=with_thief(IDLE_THIEF),
                        exec_counts=new_exec,
                        bad_exec=new_bad,
                        overwrite_live=s.overwrite_live,
                    )
                )
            else:
                out.append(
                    DequeState(
                        top=s.top,
                        bottom=s.bottom,
                        cached_top=s.cached_top,
                        owner_sb_bottom=s.owner_sb_bottom,
                        slots=s.slots,
                        slot_visible=s.slot_visible,
                        lifo_slot=s.lifo_slot,
                        lifo_streak=s.lifo_streak,
                        next_task=s.next_task,
                        owner_pc=s.owner_pc,
                        owner_tmp_task=s.owner_tmp_task,
                        owner_old_b=s.owner_old_b,
                        owner_t_snap=s.owner_t_snap,
                        thieves=with_thief(IDLE_THIEF),
                        exec_counts=s.exec_counts,
                        bad_exec=s.bad_exec,
                        overwrite_live=s.overwrite_live,
                    )
                )

    return out


def explore(sc: Scenario, mutation: Optional[str], max_states: int, max_seconds: float) -> Tuple[int, int]:
    t0 = time.monotonic()
    init = make_initial(sc)
    visited = {init}
    q = deque([init])
    terminals = 0

    while q:
        if len(visited) > max_states:
            raise RuntimeError(f"{sc.name}: exceeded state budget {max_states}")
        if (time.monotonic() - t0) > max_seconds:
            raise RuntimeError(f"{sc.name}: exceeded time budget {max_seconds:.1f}s")
        s = q.popleft()
        check_invariants(s, sc)
        if is_terminal(s, sc):
            terminals += 1
            continue
        nxts = successors(s, sc, mutation)
        if not nxts:
            raise InvariantViolation("ERR_DEQUE_LOST_TASK", f"{sc.name}: deadlock at non-terminal {s}")
        for ns in nxts:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)
    return len(visited), terminals


SCENARIOS = [
    Scenario("deque_wraparound_2thieves", cap=2, n_tasks=4, start_idx=0, n_thieves=2, use_lifo=False, lifo_cap=0),
    Scenario("deque_u64_overflow_wrap", cap=2, n_tasks=4, start_idx=(1 << 64) - 2, n_thieves=2, use_lifo=False, lifo_cap=0),
    Scenario("deque_lifo_cap_and_drain", cap=2, n_tasks=4, start_idx=0, n_thieves=1, use_lifo=True, lifo_cap=2),
    Scenario("deque_c4_steal_batch", cap=4, n_tasks=5, start_idx=0, n_thieves=1, use_lifo=False, lifo_cap=0),
]

MUTATIONS = [
    ("mut_pop_missing_fence", "ERR_DEQUE_DUP_EXEC", SCENARIOS[0]),
    ("mut_push_relaxed_publish", "ERR_DEQUE_TORN_OR_STALE_READ", SCENARIOS[0]),
    ("mut_naive_multi_steal_half", "ERR_DEQUE_DUP_EXEC", SCENARIOS[3]),
    ("mut_pop_skip_last_cas", "ERR_DEQUE_DUP_EXEC", SCENARIOS[0]),
    ("mut_stale_cached_top_overwrite", "ERR_DEQUE_OVERWRITE_LIVE", SCENARIOS[0]),
    ("mut_lifo_skip_drain_on_quiesce", "ERR_DEQUE_LOST_TASK", SCENARIOS[2]),
]


def run_normal(max_states: int, max_seconds: float) -> bool:
    total_states = 0
    t0 = time.monotonic()
    for sc in SCENARIOS:
        ts = time.monotonic()
        rem = max(0.5, max_seconds - (ts - t0))
        states, terminals = explore(sc, None, max_states, rem)
        dt = time.monotonic() - ts
        total_states += states
        print(f"PASS {sc.name}: states={states}, terminals={terminals}, time={dt:.3f}s")
    print(f"ALL SCENARIOS PASS: total_states={total_states}, elapsed={time.monotonic() - t0:.3f}s")
    return True


def run_self_test(max_states: int, max_seconds: float) -> bool:
    t0 = time.monotonic()
    for mut_name, expected_tag, sc in MUTATIONS:
        ts = time.monotonic()
        caught_tag: Optional[str] = None
        try:
            explore(sc, mut_name, max_states, max_seconds)
        except InvariantViolation as exc:
            caught_tag = exc.tag
        dt = time.monotonic() - ts
        if caught_tag != expected_tag:
            print(
                f"FAIL self-test {mut_name}: expected [{expected_tag}], got [{caught_tag}] ({dt:.3f}s)",
                file=sys.stderr,
            )
            return False
        print(f"PASS self-test {mut_name} -> [{caught_tag}] ({dt:.3f}s)")
    print(f"ALL 6/6 MUTATIONS CAUGHT: elapsed={time.monotonic() - t0:.3f}s")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="Exhaustive BFS checker for BoundedChaseLevDeque")
    parser.add_argument("--self-test", action="store_true", help="Run mandatory mutation self-tests")
    parser.add_argument("--run-self-test", action="store_true", help="Run both normal BFS and self-tests")
    parser.add_argument("--max-states", type=int, default=300000)
    args = parser.parse_args()

    max_seconds = float(os.environ.get("SLUICE_FORMAL_MAX_SECONDS", "10.0"))

    if args.self_test:
        return 0 if run_self_test(args.max_states, max_seconds) else 1

    ok = run_normal(args.max_states, max_seconds)
    if not ok:
        return 1
    if args.run_self_test:
        return 0 if run_self_test(args.max_states, max_seconds) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
