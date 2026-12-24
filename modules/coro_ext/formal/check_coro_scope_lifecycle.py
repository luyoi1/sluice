#!/usr/bin/env python3
"""Exhaustive BFS formal model checker for modules/coro_ext AsyncScope
(single 64-bit atomic state_ word: active_count[0..61] | kJoiningBit | kClosedBit,
join_claimed_ mutual exclusion, child frame destroy-before-decrement ordering,
request_stop/close/spawn/join interleavings).

Models 1 AsyncScope with:
  - 2 concurrent spawners (S0, S1) attempting spawn() -> run -> frame_destroy -> fetch_sub(1)
  - 1 external close() / request_stop() caller
  - 2 concurrent join() callers (J0, J1) racing to claim join_claimed_ and set kJoiningBit
  - Scope destructor running once primary join completes

Verifies 6 invariants:
  1. NoLostWakeup           - At every terminal/deadlocked state where join entered suspend,
                              resume_count == 1 (never stuck with active_count == 0).
  2. NoDoubleResume         - resume_count <= 1 always, and active_count >= 0 always.
  3. NoOrphanCountLeak      - At every terminal state, active_count == 0 and every accepted
                              spawn has destroyed its frame and decremented active_count.
  4. NoSpawnAfterClose      - Once kClosedBit or kJoiningBit is set, no spawn is accepted.
  5. NoDoubleJoinClaim      - At most one joiner can enter suspended/joined state.
  6. NoUafOnDestroy         - Scope destruction never occurs while any child frame is still
                              live/undestroyed or active_count != 0.
"""

from __future__ import annotations

import argparse
import collections
import sys
import time
from dataclasses import dataclass
from typing import Optional

# Child lifecycle states
C_INIT = 0        # Not yet attempted spawn()
C_RUNNING = 1     # Spawn accepted (active_count++), frame live
C_DESTROYED = 2   # Child frame destroyed, about to fetch_sub(1)
C_DONE = 3        # fetch_sub(1) completed (or spawn rejected)

# Joiner lifecycle states
J_INIT = 0        # Not yet called join()
J_CLAIMED = 1     # Won join_claimed_, about to publish joiner_ & CAS kJoiningBit
J_SUSPENDED = 2   # Suspended waiting for last child to dispatch resume
J_RESUMED = 3     # Resumed / completed with SLC_OK
J_REJECTED = 4    # Rejected with SLC_ERR_BUSY (lost join_claimed_)


@dataclass(frozen=True)
class ScopeState:
    active_count: int = 0
    joining_bit: bool = False
    closed_bit: bool = False
    stop_requested: bool = False
    join_claimed: bool = False
    joiner_published: bool = False
    c0: int = C_INIT
    c1: int = C_INIT
    j0: int = J_INIT
    j1: int = J_INIT
    c0_frame_live: bool = False
    c1_frame_live: bool = False
    accepted_spawns: int = 0
    destroyed_frames: int = 0
    resume_count: int = 0
    scope_destroyed: bool = False
    uaf_detected: bool = False
    spawn_after_close: bool = False
    double_join_claim: bool = False


def _replace(s: ScopeState, **kw) -> ScopeState:
    d = {
        "active_count": s.active_count,
        "joining_bit": s.joining_bit,
        "closed_bit": s.closed_bit,
        "stop_requested": s.stop_requested,
        "join_claimed": s.join_claimed,
        "joiner_published": s.joiner_published,
        "c0": s.c0,
        "c1": s.c1,
        "j0": s.j0,
        "j1": s.j1,
        "c0_frame_live": s.c0_frame_live,
        "c1_frame_live": s.c1_frame_live,
        "accepted_spawns": s.accepted_spawns,
        "destroyed_frames": s.destroyed_frames,
        "resume_count": s.resume_count,
        "scope_destroyed": s.scope_destroyed,
        "uaf_detected": s.uaf_detected,
        "spawn_after_close": s.spawn_after_close,
        "double_join_claim": s.double_join_claim,
    }
    d.update(kw)
    return ScopeState(**d)


def _is_terminal(s: ScopeState) -> bool:
    return (
        s.c0 == C_DONE
        and s.c1 == C_DONE
        and s.j0 in (J_RESUMED, J_REJECTED)
        and s.j1 in (J_RESUMED, J_REJECTED)
        and s.scope_destroyed
    )


def _child_step(s: ScopeState, idx: int, mutation: str) -> list[ScopeState]:
    out: list[ScopeState] = []
    c = s.c0 if idx == 0 else s.c1
    c_key = "c0" if idx == 0 else "c1"
    f_key = "c0_frame_live" if idx == 0 else "c1_frame_live"

    if c == C_INIT and not s.scope_destroyed:
        # Attempt spawn()
        if s.closed_bit or s.joining_bit:
            if mutation == "mut_allow_spawn_after_close":
                out.append(
                    _replace(
                        s,
                        active_count=s.active_count + 1,
                        accepted_spawns=s.accepted_spawns + 1,
                        spawn_after_close=True,
                        **{c_key: C_RUNNING, f_key: True},
                    )
                )
            else:
                # Rejected with engine_closing, frame destroyed immediately.
                out.append(_replace(s, **{c_key: C_DONE}))
        else:
            out.append(
                _replace(
                    s,
                    active_count=s.active_count + 1,
                    accepted_spawns=s.accepted_spawns + 1,
                    **{c_key: C_RUNNING, f_key: True},
                )
            )
    elif c == C_RUNNING:
        if mutation == "mut_decrement_before_frame_destroy":
            # Bug: decrement active_count BEFORE destroying child frame!
            new_cnt = s.active_count - 1
            woke = (new_cnt == 0 and s.joining_bit)
            j0 = J_RESUMED if (woke and s.j0 == J_SUSPENDED) else s.j0
            j1 = J_RESUMED if (woke and s.j1 == J_SUSPENDED) else s.j1
            out.append(
                _replace(
                    s,
                    active_count=new_cnt,
                    resume_count=s.resume_count + (1 if woke else 0),
                    j0=j0,
                    j1=j1,
                    **{c_key: C_DESTROYED},
                )
            )
        else:
            # Correct order: destroy child frame FIRST, then fetch_sub(1).
            out.append(
                _replace(
                    s,
                    destroyed_frames=s.destroyed_frames + 1,
                    **{c_key: C_DESTROYED, f_key: False},
                )
            )
    elif c == C_DESTROYED:
        if mutation == "mut_decrement_before_frame_destroy":
            # Frame is destroyed after decrement (may race with scope_destroyed!).
            uaf = s.uaf_detected or s.scope_destroyed
            out.append(
                _replace(
                    s,
                    destroyed_frames=s.destroyed_frames + 1,
                    uaf_detected=uaf,
                    **{c_key: C_DONE, f_key: False},
                )
            )
        else:
            new_cnt = s.active_count - 1
            if mutation == "mut_forget_joining_bit_check":
                # Bug: forgets to check kJoiningBit and wake suspended joiner!
                out.append(
                    _replace(
                        s,
                        active_count=new_cnt,
                        **{c_key: C_DONE},
                    )
                )
            else:
                woke = (new_cnt == 0 and s.joining_bit)
                uaf = s.uaf_detected or (woke and not s.joiner_published)
                j0 = J_RESUMED if (woke and s.j0 == J_SUSPENDED) else s.j0
                j1 = J_RESUMED if (woke and s.j1 == J_SUSPENDED) else s.j1
                out.append(
                    _replace(
                        s,
                        active_count=new_cnt,
                        resume_count=s.resume_count + (1 if woke else 0),
                        j0=j0,
                        j1=j1,
                        uaf_detected=uaf,
                        **{c_key: C_DONE},
                    )
                )
    return out


def _join_step(s: ScopeState, idx: int, mutation: str) -> list[ScopeState]:
    out: list[ScopeState] = []
    j = s.j0 if idx == 0 else s.j1
    j_key = "j0" if idx == 0 else "j1"

    if j == J_INIT and not s.scope_destroyed:
        # Enter await_ready(): claim join_claimed_
        if s.join_claimed:
            if mutation == "mut_skip_join_claimed_guard":
                out.append(
                    _replace(
                        s,
                        double_join_claim=True,
                        **{j_key: J_CLAIMED},
                    )
                )
            else:
                out.append(_replace(s, **{j_key: J_REJECTED}))
        else:
            if s.active_count == 0:
                # Fast path in await_ready(): CAS 0 -> kClosedBit | kJoiningBit
                out.append(
                    _replace(
                        s,
                        join_claimed=True,
                        closed_bit=True,
                        joining_bit=True,
                        resume_count=s.resume_count + 1,
                        **{j_key: J_RESUMED},
                    )
                )
            else:
                out.append(_replace(s, join_claimed=True, **{j_key: J_CLAIMED}))
    elif j == J_CLAIMED:
        # Enter await_suspend(): publish joiner_, then CAS kClosedBit | kJoiningBit
        if s.active_count == 0:
            # All children finished between await_ready and await_suspend!
            if mutation == "mut_double_resume_on_zero_race":
                # Bug: suspends anyway OR increments resume_count twice!
                out.append(
                    _replace(
                        s,
                        closed_bit=True,
                        joining_bit=True,
                        joiner_published=True,
                        resume_count=s.resume_count + 2,
                        **{j_key: J_RESUMED},
                    )
                )
            else:
                out.append(
                    _replace(
                        s,
                        closed_bit=True,
                        joining_bit=True,
                        joiner_published=False,
                        resume_count=s.resume_count + 1,
                        **{j_key: J_RESUMED},
                    )
                )
        else:
            out.append(
                _replace(
                    s,
                    closed_bit=True,
                    joining_bit=True,
                    joiner_published=True,
                    **{j_key: J_SUSPENDED},
                )
            )
    return out


def run_bfs(mutation: str = "none") -> tuple[bool, Optional[str], int, int]:
    """Explore all reachable interleavings.

    Returns (ok, failed_invariant, visited_states, transitions).
    """
    init = ScopeState()
    q: collections.deque[ScopeState] = collections.deque([init])
    visited: set[ScopeState] = {init}
    transitions = 0

    def check_invariants(s: ScopeState, has_outgoing: bool) -> Optional[str]:
        if s.uaf_detected:
            return "NoUafOnDestroy"
        if s.spawn_after_close:
            return "NoSpawnAfterClose"
        if s.double_join_claim:
            return "NoDoubleJoinClaim"
        if s.resume_count > 1:
            return "NoDoubleResume"
        if s.active_count < 0:
            return "NoOrphanCountLeak"
        if s.scope_destroyed:
            if s.active_count != 0 or s.c0_frame_live or s.c1_frame_live:
                return "NoUafOnDestroy"
        if _is_terminal(s):
            if s.active_count != 0 or s.destroyed_frames != s.accepted_spawns:
                return "NoOrphanCountLeak"
            if s.resume_count != 1:
                return "NoLostWakeup"
        elif not has_outgoing:
            # Deadlocked before terminal state (e.g., lost wakeup!)
            if s.j0 == J_SUSPENDED or s.j1 == J_SUSPENDED:
                return "NoLostWakeup"
            if s.active_count != 0:
                return "NoOrphanCountLeak"
        return None

    while q:
        s = q.popleft()
        next_states: list[ScopeState] = []

        # Child 0 & Child 1 transitions
        next_states.extend(_child_step(s, 0, mutation))
        next_states.extend(_child_step(s, 1, mutation))

        # Joiner 0 & Joiner 1 transitions
        next_states.extend(_join_step(s, 0, mutation))
        next_states.extend(_join_step(s, 1, mutation))

        # External close() & request_stop()
        if not s.closed_bit and not s.scope_destroyed:
            next_states.append(_replace(s, closed_bit=True))
        if not s.stop_requested and not s.scope_destroyed:
            next_states.append(_replace(s, stop_requested=True))

        # Scope destruction once primary joiner has resumed and all spawners/joiners
        # have finished their attempts (models caller exiting lexical scope after co_await join()).
        if (
            not s.scope_destroyed
            and s.resume_count >= 1
            and s.j0 in (J_RESUMED, J_REJECTED)
            and s.j1 in (J_RESUMED, J_REJECTED)
            and s.c0 in (C_DONE, C_DESTROYED)
            and s.c1 in (C_DONE, C_DESTROYED)
        ):
            # In correct protocol, when resume_count >= 1, active_count == 0 and c0/c1 == C_DONE.
            # Under mut_decrement_before_frame_destroy, c0/c1 may still be C_DESTROYED with live frame!
            if s.active_count == 0:
                uaf = s.uaf_detected or s.c0_frame_live or s.c1_frame_live
                next_states.append(_replace(s, scope_destroyed=True, uaf_detected=uaf))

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
        print(
            f"FAIL [none]: invariant={err} states={states} transitions={trans} ({dt:.3f}s)",
            file=sys.stderr,
        )
        return 1
    print(f"PASS [check_coro_scope_lifecycle]: states={states} transitions={trans} ({dt:.3f}s)")

    if args.self_test:
        mutations = [
            ("mut_forget_joining_bit_check", "NoLostWakeup"),
            ("mut_allow_spawn_after_close", "NoSpawnAfterClose"),
            ("mut_decrement_before_frame_destroy", "NoUafOnDestroy"),
            ("mut_double_resume_on_zero_race", "NoDoubleResume"),
            ("mut_skip_join_claimed_guard", "NoDoubleJoinClaim"),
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
        print("PASS [check_coro_scope_lifecycle --self-test]: 5/5 mutations killed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
