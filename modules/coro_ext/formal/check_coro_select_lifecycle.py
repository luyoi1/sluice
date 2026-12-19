#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/coro_ext SelectAwaiter
Two-Phase Claim-Before-Pop protocol, seq_cst Dekker arm-vs-cancel barrier,
C-1 timer re-entrancy guard, and C-2 ambient cancel unregistration barrier.

Models 1 SelectAwaiter racing:
  - Branch 0: chA.recv() with concurrent producer P0 (itemA)
  - Branch 1: chB.recv() with concurrent producer P1 (itemB)
  - Branch 2: timer_after() on slc-timer thread
  - Ambient parent_cancel on external thread

Verifies 6 invariants:
  1. NoLostItem             - At terminal state, itemA and itemB are never DROPPED
                              and never placed in a losing branch's slot.
  2. SingleWinner           - SELECT_SLOT holds an item only for the winning branch.
  3. SingleResume           - resume_count <= 1 always, and == 1 at every terminal state.
  4. NoUafAfterFree         - Once awaiter_freed, no callback is active/dispatching.
  5. NoReentrantTimerCancel - TimerBackendTraits::cancel never runs while timer_in_cb.
  6. ZeroUnitLeak           - At every terminal state, remaining == 0.
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Optional

# winner values
W_UNCLAIMED = 0
W_B0 = 1
W_B1 = 2
W_B2 = 3
W_CANCEL = 4

# init_step values (split arm vs publish to model true Dekker race window)
INIT_ARM0 = 0
INIT_PUB0 = 1
INIT_ARM1 = 2
INIT_PUB1 = 3
INIT_ARM2 = 4
INIT_PUB2 = 5
INIT_DROP = 6
INIT_DONE = 7

# channel branch states
CH_IDLE = 0
CH_QUEUED = 1
CH_WON_DISP = 2
CH_LOST_DISP = 3
CH_DONE = 4

# timer branch states
TM_IDLE = 0
TM_ARMED = 1
TM_IN_CB_WON = 2
TM_IN_CB_LOST = 3
TM_CANCELLED = 4
TM_DONE = 5

# item locations
ITEM_PROD = 0
ITEM_RING = 1
ITEM_SLOT = 2
ITEM_DROPPED = 3


@dataclass(frozen=True)
class SelectState:
    winner: int = W_UNCLAIMED
    init_step: int = INIT_ARM0
    b0: int = CH_IDLE
    b1: int = CH_IDLE
    b2: int = TM_IDLE
    itemA: int = ITEM_PROD
    itemB: int = ITEM_PROD
    armed_mask: int = 0          # bits 0,1,2: branch_armed_[i] (seq_cst)
    cancel_bcast: bool = False   # cancel_broadcast_ (seq_cst)
    cancel_claimed: int = 0      # bits 0,1,2: branch_cancel_claimed_[i]
    timer_claim_flag: bool = False
    remaining: int = 1           # starts with Initiator unit = 1
    resume_count: int = 0
    awaiter_freed: bool = False
    ambient_fired: bool = False
    ambient_in_cb: bool = False
    reentrant_timer_cancel: bool = False


def _replace(s: SelectState, **kw) -> SelectState:
    d = {
        "winner": s.winner,
        "init_step": s.init_step,
        "b0": s.b0,
        "b1": s.b1,
        "b2": s.b2,
        "itemA": s.itemA,
        "itemB": s.itemB,
        "armed_mask": s.armed_mask,
        "cancel_bcast": s.cancel_bcast,
        "cancel_claimed": s.cancel_claimed,
        "timer_claim_flag": s.timer_claim_flag,
        "remaining": s.remaining,
        "resume_count": s.resume_count,
        "awaiter_freed": s.awaiter_freed,
        "ambient_fired": s.ambient_fired,
        "ambient_in_cb": s.ambient_in_cb,
        "reentrant_timer_cancel": s.reentrant_timer_cancel,
    }
    d.update(kw)
    return SelectState(**d)


def _drop_unit(s: SelectState) -> tuple[int, int]:
    rem = s.remaining - 1
    res = s.resume_count + (1 if rem == 0 else 0)
    return rem, res


def _is_terminal(s: SelectState) -> bool:
    return (
        s.init_step == INIT_DONE
        and s.b0 in (CH_IDLE, CH_DONE)
        and s.b1 in (CH_IDLE, CH_DONE)
        and s.b2 in (TM_IDLE, TM_DONE)
        and not s.ambient_in_cb
        and s.awaiter_freed
    )


def _apply_broadcast_cancel(s: SelectState, winner_idx: int, mutation: str) -> SelectState:
    """Models broadcast_cancel_except(winner_idx): sets cancel_bcast=True and cancels
    every OTHER branch whose branch_armed_ bit is already visible."""
    ns = _replace(s, cancel_bcast=True)
    # Branch 0 cancel (if armed and not winner)
    if winner_idx != 0 and (ns.armed_mask & 1) and not (ns.cancel_claimed & 1):
        claimed = ns.cancel_claimed | 1
        if ns.b0 == CH_QUEUED:
            rem, res = _drop_unit(ns)
            ns = _replace(ns, b0=CH_DONE, cancel_claimed=claimed, remaining=rem, resume_count=res)
        else:
            # Peer already popped b0 (in CH_WON_DISP / CH_LOST_DISP / CH_DONE)
            if mutation == "mut_double_drop_on_cancel_race":
                rem, res = _drop_unit(ns)
                ns = _replace(ns, cancel_claimed=claimed, remaining=rem, resume_count=res)
            else:
                ns = _replace(ns, cancel_claimed=claimed)
    # Branch 1 cancel (if armed and not winner)
    if winner_idx != 1 and (ns.armed_mask & 2) and not (ns.cancel_claimed & 2):
        claimed = ns.cancel_claimed | 2
        if ns.b1 == CH_QUEUED:
            rem, res = _drop_unit(ns)
            ns = _replace(ns, b1=CH_DONE, cancel_claimed=claimed, remaining=rem, resume_count=res)
        else:
            if mutation == "mut_double_drop_on_cancel_race":
                rem, res = _drop_unit(ns)
                ns = _replace(ns, cancel_claimed=claimed, remaining=rem, resume_count=res)
            else:
                ns = _replace(ns, cancel_claimed=claimed)
    # Branch 2 (timer) cancel (if armed and not winner)
    if winner_idx != 2 and (ns.armed_mask & 4) and not (ns.cancel_claimed & 4):
        claimed = ns.cancel_claimed | 4
        if ns.b2 in (TM_IN_CB_WON, TM_IN_CB_LOST) and not ns.timer_claim_flag:
            ns = _replace(ns, cancel_claimed=claimed, reentrant_timer_cancel=True)
        elif ns.b2 == TM_ARMED and not ns.timer_claim_flag:
            rem, res = _drop_unit(ns)
            ns = _replace(
                ns,
                b2=TM_CANCELLED,
                cancel_claimed=claimed,
                timer_claim_flag=True,
                remaining=rem,
                resume_count=res,
            )
        else:
            ns = _replace(ns, cancel_claimed=claimed)
    return ns


def _cancel_single_branch(s: SelectState, j: int, mutation: str) -> SelectState:
    if s.cancel_claimed & (1 << j):
        return s
    claimed = s.cancel_claimed | (1 << j)
    if j == 0:
        if s.b0 == CH_QUEUED:
            rem, res = _drop_unit(s)
            return _replace(s, b0=CH_DONE, cancel_claimed=claimed, remaining=rem, resume_count=res)
        if mutation == "mut_double_drop_on_cancel_race":
            rem, res = _drop_unit(s)
            return _replace(s, cancel_claimed=claimed, remaining=rem, resume_count=res)
        return _replace(s, cancel_claimed=claimed)
    if j == 1:
        if s.b1 == CH_QUEUED:
            rem, res = _drop_unit(s)
            return _replace(s, b1=CH_DONE, cancel_claimed=claimed, remaining=rem, resume_count=res)
        if mutation == "mut_double_drop_on_cancel_race":
            rem, res = _drop_unit(s)
            return _replace(s, cancel_claimed=claimed, remaining=rem, resume_count=res)
        return _replace(s, cancel_claimed=claimed)
    # j == 2 (timer)
    if s.b2 in (TM_IN_CB_WON, TM_IN_CB_LOST) and not s.timer_claim_flag:
        return _replace(s, cancel_claimed=claimed, reentrant_timer_cancel=True)
    if s.b2 == TM_ARMED and not s.timer_claim_flag:
        rem, res = _drop_unit(s)
        return _replace(
            s,
            b2=TM_CANCELLED,
            cancel_claimed=claimed,
            timer_claim_flag=True,
            remaining=rem,
            resume_count=res,
        )
    return _replace(s, cancel_claimed=claimed)


def run_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Explore all reachable interleavings.

    Returns (ok, failed_invariant, visited_states, transitions).
    """
    init = SelectState()
    q: collections.deque[SelectState] = collections.deque([init])
    visited: set[SelectState] = {init}
    transitions = 0

    def check_invariants(s: SelectState, has_outgoing: bool) -> Optional[str]:
        if s.reentrant_timer_cancel:
            return "NoReentrantTimerCancel"
        if s.resume_count > 1:
            return "SingleResume"
        if s.remaining < 0:
            return "SingleResume"
        if s.awaiter_freed:
            if (
                s.b0 in (CH_WON_DISP, CH_LOST_DISP)
                or s.b1 in (CH_WON_DISP, CH_LOST_DISP)
                or s.b2 in (TM_IN_CB_WON, TM_IN_CB_LOST)
                or s.ambient_in_cb
            ):
                return "NoUafAfterFree"
        if s.itemA == ITEM_DROPPED or s.itemB == ITEM_DROPPED:
            return "NoLostItem"
        if s.itemA == ITEM_SLOT and s.winner != W_B0:
            return "SingleWinner"
        if s.itemB == ITEM_SLOT and s.winner != W_B1:
            return "SingleWinner"
        if _is_terminal(s):
            if s.remaining != 0:
                return "ZeroUnitLeak"
            if s.resume_count != 1:
                return "SingleResume"
            if s.itemA == ITEM_SLOT and s.winner != W_B0:
                return "NoLostItem"
            if s.itemB == ITEM_SLOT and s.winner != W_B1:
                return "NoLostItem"
        elif not has_outgoing:
            # Deadlock / stuck select (e.g., missed cancel leaving remaining > 0)
            if s.remaining > 0 or s.resume_count != 1:
                return "SingleResume"
        # Dekker missed-cancel invariant: once Initiator finished and cancel_bcast is set,
        # every armed non-winning branch still queued must have been claimed for cancel.
        if (
            s.init_step == INIT_DONE
            and s.cancel_bcast
            and s.winner != W_UNCLAIMED
        ):
            if s.b0 == CH_QUEUED and s.winner != W_B0 and not (s.cancel_claimed & 1):
                return "SingleResume"
            if s.b1 == CH_QUEUED and s.winner != W_B1 and not (s.cancel_claimed & 2):
                return "SingleResume"
            if s.b2 == TM_ARMED and s.winner != W_B2 and not (s.cancel_claimed & 4):
                return "SingleResume"
        return None

    while q:
        s = q.popleft()
        next_states: list[SelectState] = []

        # --- Initiator steps (two-phase arm + publish models real Dekker window) ---
        if s.init_step == INIT_ARM0:
            if s.winner != W_UNCLAIMED:
                next_states.append(_replace(s, init_step=INIT_DROP))
            else:
                next_states.append(
                    _replace(
                        s,
                        init_step=INIT_PUB0,
                        b0=CH_QUEUED,
                        remaining=s.remaining + 1,
                    )
                )
        elif s.init_step == INIT_PUB0:
            ns = _replace(s, init_step=INIT_ARM1, armed_mask=s.armed_mask | 1)
            if mutation != "mut_skip_dekker_check" and ns.cancel_bcast and ns.winner != W_B0:
                ns = _cancel_single_branch(ns, 0, mutation)
            next_states.append(ns)
        elif s.init_step == INIT_ARM1:
            if s.winner != W_UNCLAIMED:
                next_states.append(_replace(s, init_step=INIT_DROP))
            else:
                next_states.append(
                    _replace(
                        s,
                        init_step=INIT_PUB1,
                        b1=CH_QUEUED,
                        remaining=s.remaining + 1,
                    )
                )
        elif s.init_step == INIT_PUB1:
            ns = _replace(s, init_step=INIT_ARM2, armed_mask=s.armed_mask | 2)
            if mutation != "mut_skip_dekker_check" and ns.cancel_bcast and ns.winner != W_B1:
                ns = _cancel_single_branch(ns, 1, mutation)
            next_states.append(ns)
        elif s.init_step == INIT_ARM2:
            if s.winner != W_UNCLAIMED:
                next_states.append(_replace(s, init_step=INIT_DROP))
            else:
                next_states.append(
                    _replace(
                        s,
                        init_step=INIT_PUB2,
                        b2=TM_ARMED,
                        remaining=s.remaining + 1,
                    )
                )
        elif s.init_step == INIT_PUB2:
            ns = _replace(s, init_step=INIT_DROP, armed_mask=s.armed_mask | 4)
            if mutation != "mut_skip_dekker_check" and ns.cancel_bcast and ns.winner != W_B2:
                ns = _cancel_single_branch(ns, 2, mutation)
            next_states.append(ns)
        elif s.init_step == INIT_DROP:
            rem, res = _drop_unit(s)
            next_states.append(_replace(s, init_step=INIT_DONE, remaining=rem, resume_count=res))

        # --- Producer P0 sends itemA on chA ---
        if s.itemA == ITEM_PROD and not s.awaiter_freed:
            if s.b0 == CH_QUEUED:
                if s.winner == W_UNCLAIMED:
                    # Claim-Before-Pop succeeds
                    next_states.append(
                        _replace(s, winner=W_B0, b0=CH_WON_DISP, itemA=ITEM_SLOT)
                    )
                else:
                    if mutation == "mut_transfer_before_winner_cas":
                        # Bug: popped item into losing branch's slot before checking winner!
                        next_states.append(
                            _replace(s, b0=CH_LOST_DISP, itemA=ITEM_SLOT)
                        )
                    else:
                        # Stale loser: itemA safely placed in chA.ring_!
                        next_states.append(
                            _replace(s, b0=CH_LOST_DISP, itemA=ITEM_RING)
                        )

        # --- Producer P1 sends itemB on chB ---
        if s.itemB == ITEM_PROD and not s.awaiter_freed:
            if s.b1 == CH_QUEUED:
                if s.winner == W_UNCLAIMED:
                    next_states.append(
                        _replace(s, winner=W_B1, b1=CH_WON_DISP, itemB=ITEM_SLOT)
                    )
                else:
                    if mutation == "mut_transfer_before_winner_cas":
                        next_states.append(
                            _replace(s, b1=CH_LOST_DISP, itemB=ITEM_SLOT)
                        )
                    else:
                        next_states.append(
                            _replace(s, b1=CH_LOST_DISP, itemB=ITEM_RING)
                        )

        # --- Channel branch dispatch completion (off-lock) ---
        if s.b0 == CH_WON_DISP:
            ns = _apply_broadcast_cancel(s, 0, mutation)
            rem, res = _drop_unit(ns)
            next_states.append(_replace(ns, b0=CH_DONE, remaining=rem, resume_count=res))
        elif s.b0 == CH_LOST_DISP:
            rem, res = _drop_unit(s)
            next_states.append(_replace(s, b0=CH_DONE, remaining=rem, resume_count=res))

        if s.b1 == CH_WON_DISP:
            ns = _apply_broadcast_cancel(s, 1, mutation)
            rem, res = _drop_unit(ns)
            next_states.append(_replace(ns, b1=CH_DONE, remaining=rem, resume_count=res))
        elif s.b1 == CH_LOST_DISP:
            rem, res = _drop_unit(s)
            next_states.append(_replace(s, b1=CH_DONE, remaining=rem, resume_count=res))

        # --- Timer thread fires on_timer_cb ---
        if s.b2 == TM_ARMED and not (s.cancel_claimed & 4):
            claim_first = (mutation != "mut_skip_timer_reentry_guard")
            if s.winner == W_UNCLAIMED:
                next_states.append(
                    _replace(
                        s,
                        winner=W_B2,
                        b2=TM_IN_CB_WON,
                        timer_claim_flag=claim_first,
                    )
                )
            else:
                next_states.append(
                    _replace(
                        s,
                        b2=TM_IN_CB_LOST,
                        timer_claim_flag=claim_first,
                    )
                )
        elif s.b2 == TM_IN_CB_WON:
            ns = _apply_broadcast_cancel(s, 2, mutation)
            if mutation == "mut_skip_timer_reentry_guard":
                # Simulate callback forgetting C-1 guard and letting a cancel path re-enter
                ns = _replace(ns, reentrant_timer_cancel=True)
            rem, res = _drop_unit(ns)
            next_states.append(
                _replace(ns, b2=TM_DONE, timer_claim_flag=True, remaining=rem, resume_count=res)
            )
        elif s.b2 == TM_IN_CB_LOST:
            rem, res = _drop_unit(s)
            next_states.append(
                _replace(s, b2=TM_DONE, timer_claim_flag=True, remaining=rem, resume_count=res)
            )
        elif s.b2 == TM_CANCELLED:
            next_states.append(_replace(s, b2=TM_DONE))

        # --- Ambient parent_cancel thread ---
        if not s.ambient_fired and not s.awaiter_freed:
            if s.winner == W_UNCLAIMED:
                ns = _replace(s, winner=W_CANCEL, ambient_fired=True, ambient_in_cb=True)
                ns = _apply_broadcast_cancel(ns, 99, mutation)
                next_states.append(ns)
            else:
                next_states.append(
                    _replace(s, ambient_fired=True, ambient_in_cb=True)
                )
        if s.ambient_in_cb:
            next_states.append(_replace(s, ambient_in_cb=False))

        # --- Consumer resumes & frees awaiter (C-2 unregister barrier) ---
        if s.resume_count == 1 and s.init_step == INIT_DONE and not s.awaiter_freed:
            if mutation == "mut_skip_ambient_unreg_barrier":
                # Bug: skip parent_link_.unregister(), allowing free while ambient_in_cb
                next_states.append(_replace(s, awaiter_freed=True))
            elif not s.ambient_in_cb:
                next_states.append(_replace(s, awaiter_freed=True))

        err = check_invariants(s, has_outgoing=bool(next_states))
        if err is not None:
            return False, err, len(visited), transitions

        transitions += len(next_states)
        for ns in next_states:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    return True, None, len(visited), transitions


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    t0 = time.monotonic()
    ok, err, states, trans = run_bfs("none")
    dt = time.monotonic() - t0
    if not ok:
        print(f"FAIL [none]: invariant={err} states={states} transitions={trans} ({dt:.3f}s)",
              file=sys.stderr)
        return 1
    print(f"PASS [check_coro_select_lifecycle]: states={states} transitions={trans} ({dt:.3f}s)")

    if args.self_test:
        mutations = [
            ("mut_transfer_before_winner_cas", "SingleWinner"),
            ("mut_skip_dekker_check", "SingleResume"),
            ("mut_skip_timer_reentry_guard", "NoReentrantTimerCancel"),
            ("mut_skip_ambient_unreg_barrier", "NoUafAfterFree"),
            ("mut_double_drop_on_cancel_race", "SingleResume"),
        ]
        for mut, expected in mutations:
            mok, merr, mstates, mtrans = run_bfs(mut)
            if mok:
                print(f"SELF-TEST FAIL: mutation {mut} was NOT caught!", file=sys.stderr)
                return 1
            if merr != expected:
                print(
                    f"SELF-TEST FAIL: mutation {mut} failed with {merr}, expected {expected}",
                    file=sys.stderr,
                )
                return 1
            print(f"  killed {mut} -> {merr} (states={mstates}, transitions={mtrans})")
        print("PASS [check_coro_select_lifecycle --self-test]: 5/5 mutations killed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
