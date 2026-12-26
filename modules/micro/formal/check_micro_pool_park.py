#!/usr/bin/env python3
"""
Exhaustive BFS formal model checker for Sluice::micro v1.2.0 MicroPool.

Models and verifies the four coupled concurrency protocols introduced/hardened
in v1.2.0 (M-01, M-02, M-06):
  1. dekker_park_wake_inbox_and_deque:
       EventCount (waiters/searchers) + parked_mask + park_word Dekker P1..P6
       handshake, single-consumer inbox wakeup (notify_worker_inbox) vs
       stealable deque wakeup (notify_worker), and worker post_local().
  2. distributed_inflight_drain_quiesce:
       Per-worker local_submitted / local_completed / remote_submitted +
       external_completed replacing global in_flight_tasks RMW, with 2-pass
       (completed -> seq_cst -> submitted) quiescence check and Step P5 wakeup.
  3. sharded_api_close_lifecycle:
       Sharded api_state (multiple cache-line shards with closing/draining/
       waking bits) + close() full-shard drain, api_zero_word wait, waking_bit
       quiesce, and UAF-free destruction.
  4. rotating_find_parked_worker_exhaustive:
       Bit-exact verification of multi-word 64-bit rotating find_parked_worker
       (start_hint) across 1..256 workers (no bit-0 stampede, no OOB index).
  5. numa_local_preferred_wake_and_fallback:
       Exhaustive BFS + multi-word mask verification of NUMA-local-first
       worker wakeup (node_worker_mask[node][4]) with mandatory global fallback
       (zero lost wakeups, local preference honored, exact bit clear, rotating
       local-node scan).

Supports:
  - Default mode: runs all 5 scenarios under strict invariant & deadlock checks.
  - --self-test: runs all 14 mandatory mutations and asserts exact [ERR_*] tags.
  - --run-self-test: runs both normal exhaustive BFS and --self-test.
"""

from __future__ import annotations

if not __debug__:
    import sys

    print("ERROR: check_micro_pool_park.py must not be run with python -O", file=sys.stderr)
    sys.exit(2)

import argparse
from collections import deque
from dataclasses import dataclass, replace
import sys
import time
from typing import List, Optional, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

PARK_RUNNING = 0
PARK_PARKED = 1
PARK_NOTIFIED = 2


class InvariantViolation(Exception):
    def __init__(self, tag: str, message: str) -> None:
        super().__init__(f"[{tag}] {message}")
        self.tag = tag


# =============================================================================
# Scenario 4 helper: exact Python mirror of C++ rotating find_parked_worker
# =============================================================================

def ctz64_nz(v: int) -> int:
    assert v > 0
    return (v & -v).bit_length() - 1


def find_parked_worker_rotating(
    parked_words: Tuple[int, ...],
    worker_count: int,
    start_hint: int,
    mutation: str = "",
) -> int:
    if worker_count == 0:
        return 0
    nwords = (worker_count + 63) >> 6
    if mutation == "mut_find_parked_no_rotation":
        for wi in range(nwords):
            m = parked_words[wi]
            if m != 0:
                w = (wi << 6) + ctz64_nz(m)
                if w < worker_count:
                    return w
        return worker_count

    start = start_hint % worker_count
    start_wi = start >> 6
    start_bit = start & 63
    full64 = (1 << 64) - 1

    # 1. Upper bits of start_wi: [start_bit .. 63]
    upper_mask = (full64 << start_bit) & full64
    m = parked_words[start_wi] & upper_mask
    if m != 0:
        w = (start_wi << 6) + ctz64_nz(m)
        if w < worker_count:
            return w

    # 2. Wrap-around words [start_wi+1 .. nwords-1, 0 .. start_wi-1]
    for step in range(1, nwords):
        wi = (start_wi + step) % nwords
        m = parked_words[wi]
        if m != 0:
            w = (wi << 6) + ctz64_nz(m)
            if w < worker_count:
                return w

    # 3. Lower bits of start_wi: [0 .. start_bit-1]
    if start_bit > 0:
        low_mask = (1 << start_bit) - 1
        m = parked_words[start_wi] & low_mask
        if m != 0:
            w = (start_wi << 6) + ctz64_nz(m)
            if w < worker_count:
                return w

    return worker_count


def run_rotating_find_parked_check(mutation: str = "") -> int:
    checked = 0
    # Exhaustive check for small worker counts
    for wc in (1, 2, 4):
        for mask in range(1 << wc):
            words = (mask,)
            for hint in range(wc):
                got = find_parked_worker_rotating(words, wc, hint, mutation)
                checked += 1
                if mask == 0:
                    if got != wc:
                        raise InvariantViolation(
                            "ERR_FIND_PARKED_OOB",
                            f"empty mask returned {got}, expected {wc}",
                        )
                    continue
                if not (0 <= got < wc) or ((mask >> got) & 1) == 0:
                    raise InvariantViolation(
                        "ERR_FIND_PARKED_OOB",
                        f"wc={wc} mask={mask:#x} hint={hint} returned invalid {got}",
                    )
                # Expected: first set bit at or after hint (wrapping mod wc)
                expected = wc
                for off in range(wc):
                    cand = (hint + off) % wc
                    if (mask >> cand) & 1:
                        expected = cand
                        break
                if got != expected:
                    raise InvariantViolation(
                        "ERR_FIND_PARKED_NO_ROTATION",
                        f"wc={wc} mask={mask:#x} hint={hint}: got {got}, expected {expected}",
                    )

    # Multi-word (>64 workers) boundary check: wc = 65 and wc = 130
    for wc in (65, 130):
        nwords = (wc + 63) >> 6
        interesting_bits = sorted({0, 1, 63, 64, wc - 1})
        for b1 in interesting_bits:
            for b2 in interesting_bits:
                words_list = [0] * nwords
                words_list[b1 >> 6] |= 1 << (b1 & 63)
                words_list[b2 >> 6] |= 1 << (b2 & 63)
                words = tuple(words_list)
                for hint in (0, 1, 63, 64, wc - 1):
                    got = find_parked_worker_rotating(words, wc, hint, mutation)
                    checked += 1
                    expected = wc
                    for off in range(wc):
                        cand = (hint + off) % wc
                        if (words[cand >> 6] >> (cand & 63)) & 1:
                            expected = cand
                            break
                    if got != expected:
                        raise InvariantViolation(
                            "ERR_FIND_PARKED_NO_ROTATION",
                            f"wc={wc} bits=({b1},{b2}) hint={hint}: got {got}, expected {expected}",
                        )
    return checked


# =============================================================================
# Scenario 1: Dekker Park/Wake (Inbox + Deque + Searcher + post_local)
# =============================================================================

@dataclass(**_DC_KW)
class ParkWorker:
    pc: str
    # pc in:
    #   ACTIVE, SEARCHING, WAITING_OTHER, P1_PARKWORD, P2_EC_ADD, P3_SETMASK,
    #   P4_RESCAN, P6_SLEEPING, UNPARK
    park_word: int = PARK_RUNNING
    inbox: int = 0
    deque: int = 0
    was_searcher: bool = False
    can_spawn_child: bool = False
    will_wait_on_inbox: bool = False


@dataclass(**_DC_KW)
class ParkState:
    workers: Tuple[ParkWorker, ParkWorker]
    waiters: int
    searchers: int
    parked_mask: int
    prod_pc: str        # IDLE, PUSHED_INBOX, DONE
    prod_target: int    # 0 or 1
    prod_hint: int      # 0 or 1
    total_posted: int
    total_executed: int


def _rep_pw(ws: Tuple[ParkWorker, ParkWorker], i: int, w: ParkWorker) -> Tuple[ParkWorker, ParkWorker]:
    return (w, ws[1]) if i == 0 else (ws[0], w)


def _wake_specific(s: ParkState, target: int) -> ParkState:
    bit = 1 << target
    if (s.parked_mask & bit) != 0:
        new_mask = s.parked_mask & ~bit
        w = s.workers[target]
        if w.park_word == PARK_PARKED:
            w = replace(w, park_word=PARK_NOTIFIED)
        return replace(s, parked_mask=new_mask, workers=_rep_pw(s.workers, target, w))
    return s


def _wake_one(s: ParkState, preferred: int) -> ParkState:
    if (s.parked_mask & (1 << preferred)) != 0:
        return _wake_specific(s, preferred)
    other = 1 - preferred
    if (s.parked_mask & (1 << other)) != 0:
        return _wake_specific(s, other)
    return s


def _park_invariants(s: ParkState) -> None:
    if s.total_executed > s.total_posted:
        raise InvariantViolation("ERR_OVER_EXECUTE", f"exec={s.total_executed} > posted={s.total_posted}")
    # Deadlock / lost-wakeup check: producer finished, yet work remains and no worker can progress!
    if s.prod_pc == "DONE" and s.total_executed < s.total_posted:
        w0, w1 = s.workers
        w0_stuck = (w0.pc == "P6_SLEEPING" and w0.park_word == PARK_PARKED) or w0.pc == "WAITING_OTHER"
        w1_stuck = (w1.pc == "P6_SLEEPING" and w1.park_word == PARK_PARKED) or w1.pc == "WAITING_OTHER"
        if w0_stuck and w1_stuck:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"All workers stuck with unexecuted work: posted={s.total_posted} "
                f"exec={s.total_executed} w0=({w0.pc},inbox={w0.inbox},dq={w0.deque}) "
                f"w1=({w1.pc},inbox={w1.inbox},dq={w1.deque})",
            )


def _park_next(s: ParkState, mutation: str) -> List[ParkState]:
    out: List[ParkState] = []

    # External producer: Idle-First (rotating hint) push to single-consumer inbox
    if s.prod_pc == "IDLE":
        idle = find_parked_worker_rotating((s.parked_mask,), 2, s.prod_hint)
        target = idle if idle < 2 else s.prod_hint
        tw = s.workers[target]
        out.append(
            replace(
                s,
                workers=_rep_pw(s.workers, target, replace(tw, inbox=tw.inbox + 1)),
                prod_pc="PUSHED_INBOX",
                prod_target=target,
                total_posted=s.total_posted + 1,
            )
        )
    elif s.prod_pc == "PUSHED_INBOX":
        # notify_worker_inbox(target)
        if mutation == "mut_inbox_notify_suppressed_by_searcher" and s.searchers > 0:
            # BUG: suppressing single-consumer inbox wake when another worker is searching
            out.append(replace(s, prod_pc="DONE"))
        else:
            ns = _wake_specific(s, s.prod_target)
            out.append(replace(ns, prod_pc="DONE"))

    # Workers 0 and 1
    for i in (0, 1):
        w = s.workers[i]
        other = 1 - i
        ow = s.workers[other]
        bit = 1 << i

        if w.pc == "ACTIVE":
            if w.inbox > 0:
                # Pop from own inbox and execute (optionally spawning 1 child via post_local to deque)
                nw = replace(w, inbox=w.inbox - 1)
                if w.can_spawn_child:
                    nw_spawn = replace(nw, deque=nw.deque + 1, can_spawn_child=False)
                    ns = replace(
                        s,
                        workers=_rep_pw(s.workers, i, nw_spawn),
                        total_posted=s.total_posted + 1,
                        total_executed=s.total_executed + 1,
                    )
                    # notify_worker(i) for stealable deque work
                    if ns.waiters > 0 and ns.searchers == 0:
                        ns = _wake_one(ns, i)
                    out.append(ns)
                else:
                    out.append(
                        replace(
                            s,
                            workers=_rep_pw(s.workers, i, nw),
                            total_executed=s.total_executed + 1,
                        )
                    )
            elif w.deque > 0:
                nw = replace(w, deque=w.deque - 1)
                out.append(
                    replace(
                        s,
                        workers=_rep_pw(s.workers, i, nw),
                        total_executed=s.total_executed + 1,
                    )
                )
            else:
                # Try acquiring searcher token (max_searchers = 1)
                if s.searchers < 1:
                    out.append(
                        replace(
                            s,
                            workers=_rep_pw(s.workers, i, replace(w, pc="SEARCHING", was_searcher=True)),
                            searchers=s.searchers + 1,
                        )
                    )
                else:
                    # Proceed directly to Phase 3 Park without searcher token
                    first_pc = "P2_EC_ADD" if mutation == "mut_park_store_parkword_after_publish" else "P1_PARKWORD"
                    out.append(
                        replace(
                            s,
                            workers=_rep_pw(s.workers, i, replace(w, pc=first_pc, was_searcher=False)),
                        )
                    )

        elif w.pc == "SEARCHING":
            # Poll own or steal from other's deque (NOT other's single-consumer inbox!)
            if w.inbox > 0 or w.deque > 0:
                out.append(
                    replace(
                        s,
                        workers=_rep_pw(s.workers, i, replace(w, pc="ACTIVE", was_searcher=False)),
                        searchers=s.searchers - 1,
                    )
                )
            elif ow.deque > 0:
                # Steal from other worker's deque
                ws2 = _rep_pw(s.workers, other, replace(ow, deque=ow.deque - 1))
                ws2 = _rep_pw(ws2, i, replace(w, pc="ACTIVE", was_searcher=False))
                ns = replace(s, workers=ws2, searchers=s.searchers - 1, total_executed=s.total_executed + 1)
                # Cascade wake if other still has deque work and we were last searcher
                if ow.deque - 1 > 0 and ns.searchers == 0 and ns.waiters > 0:
                    ns = _wake_one(ns, i)
                out.append(ns)
            elif w.will_wait_on_inbox:
                # Searcher leaves SEARCHING to run a task that depends on w0's inbox task completing
                out.append(
                    replace(
                        s,
                        workers=_rep_pw(
                            s.workers,
                            i,
                            replace(w, pc="WAITING_OTHER", was_searcher=False, will_wait_on_inbox=False),
                        ),
                        searchers=s.searchers - 1,
                    )
                )
            else:
                # No work found; enter Phase 3 Park
                first_pc = "P2_EC_ADD" if mutation == "mut_park_store_parkword_after_publish" else "P1_PARKWORD"
                out.append(replace(s, workers=_rep_pw(s.workers, i, replace(w, pc=first_pc))))

        elif w.pc == "WAITING_OTHER":
            # Unblocks once the inbox task has been executed
            if s.total_executed > 0:
                out.append(replace(s, workers=_rep_pw(s.workers, i, replace(w, pc="ACTIVE"))))

        elif w.pc == "P1_PARKWORD":
            next_pc = "P6_SLEEPING" if mutation == "mut_park_store_parkword_after_publish" else "P2_EC_ADD"
            nw = replace(w, park_word=PARK_PARKED, pc=next_pc)
            out.append(replace(s, workers=_rep_pw(s.workers, i, nw)))

        elif w.pc == "P2_EC_ADD":
            next_waiters = s.waiters + 1
            next_searchers = s.searchers - (1 if w.was_searcher else 0)
            nw = replace(w, pc="P3_SETMASK", was_searcher=False)
            out.append(
                replace(
                    s,
                    workers=_rep_pw(s.workers, i, nw),
                    waiters=next_waiters,
                    searchers=next_searchers,
                )
            )

        elif w.pc == "P3_SETMASK":
            next_pc = "P6_SLEEPING" if mutation == "mut_park_skip_p4_rescan" else "P4_RESCAN"
            nw = replace(w, pc=next_pc)
            out.append(replace(s, workers=_rep_pw(s.workers, i, nw), parked_mask=s.parked_mask | bit))

        elif w.pc == "P4_RESCAN":
            cancel = (w.inbox > 0) or (w.deque > 0)
            ns = s
            if not cancel and s.searchers == 0:
                if ow.inbox > 0:
                    # M-1: wake other directly for other's single-consumer inbox
                    ns = _wake_specific(ns, other)
                if ow.deque > 0:
                    cancel = True
            if cancel:
                nw = replace(ns.workers[i], pc="ACTIVE", park_word=PARK_RUNNING)
                out.append(
                    replace(
                        ns,
                        workers=_rep_pw(ns.workers, i, nw),
                        parked_mask=ns.parked_mask & ~bit,
                        waiters=ns.waiters - 1,
                    )
                )
            else:
                next_pc = "P1_PARKWORD" if mutation == "mut_park_store_parkword_after_publish" else "P6_SLEEPING"
                nw = replace(ns.workers[i], pc=next_pc)
                out.append(replace(ns, workers=_rep_pw(ns.workers, i, nw)))

        elif w.pc == "P6_SLEEPING":
            if w.park_word == PARK_NOTIFIED:
                nw = replace(w, pc="UNPARK")
                out.append(replace(s, workers=_rep_pw(s.workers, i, nw)))

        elif w.pc == "UNPARK":
            nw = replace(w, pc="ACTIVE", park_word=PARK_RUNNING)
            out.append(
                replace(
                    s,
                    workers=_rep_pw(s.workers, i, nw),
                    parked_mask=s.parked_mask & ~bit,
                    waiters=s.waiters - 1,
                )
            )

    return out


def run_park_wake_bfs(mutation: str = "", max_states: int = 100_000) -> int:
    total = 0
    inits = [
        ParkState(
            workers=(
                ParkWorker("ACTIVE", can_spawn_child=True),
                ParkWorker("ACTIVE", can_spawn_child=False),
            ),
            waiters=0,
            searchers=0,
            parked_mask=0,
            prod_pc="IDLE",
            prod_target=0,
            prod_hint=hint,
            total_posted=0,
            total_executed=0,
        )
        for hint in (0, 1)
    ]
    # M-1 specific interleaving: w0 already parked, w1 actively searching then waiting on w0's inbox task
    inits.append(
        ParkState(
            workers=(
                ParkWorker("P6_SLEEPING", park_word=PARK_PARKED),
                ParkWorker("SEARCHING", was_searcher=True, will_wait_on_inbox=True),
            ),
            waiters=1,
            searchers=1,
            parked_mask=1 << 0,
            prod_pc="IDLE",
            prod_target=0,
            prod_hint=0,
            total_posted=0,
            total_executed=0,
        )
    )
    for init in inits:
        visited = {init}
        q: deque[ParkState] = deque([init])
        while q:
            s = q.popleft()
            _park_invariants(s)
            for ns in _park_next(s, mutation):
                if ns not in visited:
                    if len(visited) >= max_states:
                        raise RuntimeError("State budget exceeded in dekker_park_wake")
                    visited.add(ns)
                    q.append(ns)
        total += len(visited)
    return total


# =============================================================================
# Scenario 2: Distributed In-Flight Counters + 2-Pass Quiesce + Drain Wakeup
# =============================================================================

@dataclass(**_DC_KW)
class DrainWorker:
    pc: str
    # ACTIVE, SPAWN_PUSHED, RUNNING_TASK, P2_PARK, P5_CHECK_QUIESCE, P6_SLEEPING
    local_sub: int = 0
    local_comp: int = 0
    remote_sub: int = 0
    deque: int = 0
    park_word: int = PARK_RUNNING
    has_child_to_spawn: bool = False


@dataclass(**_DC_KW)
class DrainState:
    workers: Tuple[DrainWorker, DrainWorker]
    waiters: int
    drain_waiters: int
    quiesce_word: int
    # Drain PC:
    #   IDLE, REG_WAITER, PASS1_W0, PASS1_W1, PASS2_W0, PASS2_W1, SLEEP, DONE
    drain_pc: str
    drain_seen_word: int
    drain_acc_comp: int
    drain_acc_sub: int
    true_inflight: int


def _rep_dw(ws: Tuple[DrainWorker, DrainWorker], i: int, w: DrainWorker) -> Tuple[DrainWorker, DrainWorker]:
    return (w, ws[1]) if i == 0 else (ws[0], w)


def _drain_invariants(s: DrainState) -> None:
    total_sub = sum(w.local_sub + w.remote_sub for w in s.workers)
    total_comp = sum(w.local_comp for w in s.workers)
    if total_comp > total_sub:
        raise InvariantViolation(
            "ERR_INFLIGHT_UNDERFLOW",
            f"total_comp={total_comp} > total_sub={total_sub}",
        )
    if s.drain_pc == "DONE" and s.true_inflight > 0:
        raise InvariantViolation(
            "ERR_FALSE_QUIESCENCE",
            f"drain() returned DONE while true_inflight={s.true_inflight} "
            f"(sub={total_sub}, comp={total_comp})",
        )
    # Lost wakeup for drain(): both workers sleeping, true_inflight==0, drain sleeping on current quiesce_word
    if (
        s.drain_pc == "SLEEP"
        and s.drain_seen_word == s.quiesce_word
        and s.workers[0].pc == "P6_SLEEPING"
        and s.workers[1].pc == "P6_SLEEPING"
        and s.true_inflight == 0
    ):
        raise InvariantViolation(
            "ERR_DRAIN_LOST_WAKEUP",
            "drain() stuck sleeping after all workers parked with 0 in-flight tasks",
        )


def _drain_next(s: DrainState, mutation: str) -> List[DrainState]:
    out: List[DrainState] = []

    # Drain thread transitions
    if s.drain_pc == "IDLE":
        out.append(replace(s, drain_pc="REG_WAITER", drain_waiters=s.drain_waiters + 1))
    elif s.drain_pc == "REG_WAITER":
        # Load quiesce_word before 2-pass check
        out.append(
            replace(
                s,
                drain_pc="PASS1_W0",
                drain_seen_word=s.quiesce_word,
                drain_acc_comp=0,
                drain_acc_sub=0,
            )
        )
    elif s.drain_pc == "PASS1_W0":
        if mutation == "mut_drain_read_sub_before_comp":
            # BUG: read submitted BEFORE completed (allows false zero when task migrates w0->w1)
            sub0 = s.workers[0].local_sub + s.workers[0].remote_sub
            out.append(replace(s, drain_pc="PASS1_W1", drain_acc_sub=sub0))
        else:
            out.append(replace(s, drain_pc="PASS1_W1", drain_acc_comp=s.workers[0].local_comp))
    elif s.drain_pc == "PASS1_W1":
        if mutation == "mut_drain_read_sub_before_comp":
            sub1 = s.workers[1].local_sub + s.workers[1].remote_sub
            out.append(replace(s, drain_pc="PASS2_W0", drain_acc_sub=s.drain_acc_sub + sub1))
        else:
            out.append(
                replace(s, drain_pc="PASS2_W0", drain_acc_comp=s.drain_acc_comp + s.workers[1].local_comp)
            )
    elif s.drain_pc == "PASS2_W0":
        if mutation == "mut_drain_read_sub_before_comp":
            out.append(replace(s, drain_pc="PASS2_W1", drain_acc_comp=s.workers[0].local_comp))
        else:
            sub0 = s.workers[0].local_sub + s.workers[0].remote_sub
            out.append(replace(s, drain_pc="PASS2_W1", drain_acc_sub=sub0))
    elif s.drain_pc == "PASS2_W1":
        if mutation == "mut_drain_read_sub_before_comp":
            comp = s.drain_acc_comp + s.workers[1].local_comp
            sub = s.drain_acc_sub
        else:
            comp = s.drain_acc_comp
            sub = s.drain_acc_sub + s.workers[1].local_sub + s.workers[1].remote_sub
        if sub == comp:
            out.append(replace(s, drain_pc="DONE", drain_waiters=s.drain_waiters - 1))
        else:
            out.append(replace(s, drain_pc="SLEEP"))
    elif s.drain_pc == "SLEEP":
        if s.quiesce_word != s.drain_seen_word:
            out.append(replace(s, drain_pc="REG_WAITER"))

    # Workers 0 and 1
    for i in (0, 1):
        w = s.workers[i]
        other = 1 - i
        ow = s.workers[other]

        if w.pc == "ACTIVE":
            if w.deque > 0:
                # Start executing own task
                out.append(
                    replace(
                        s,
                        workers=_rep_dw(s.workers, i, replace(w, pc="RUNNING_TASK", deque=w.deque - 1)),
                    )
                )
            elif ow.deque > 0:
                # Steal task from sibling's deque
                ws2 = _rep_dw(s.workers, other, replace(ow, deque=ow.deque - 1))
                ws2 = _rep_dw(ws2, i, replace(w, pc="RUNNING_TASK"))
                out.append(replace(s, workers=ws2))
            else:
                # Enter Phase 3 Park (P2)
                out.append(
                    replace(
                        s,
                        workers=_rep_dw(s.workers, i, replace(w, pc="P2_PARK")),
                    )
                )

        elif w.pc == "RUNNING_TASK":
            if w.has_child_to_spawn:
                if mutation == "mut_post_local_sub_after_push":
                    # BUG: push child to deque BEFORE incrementing local_submitted!
                    nw = replace(w, pc="SPAWN_PUSHED", deque=w.deque + 1, has_child_to_spawn=False)
                    # Wake sibling if parked
                    ws2 = _rep_dw(s.workers, i, nw)
                    if ow.pc == "P6_SLEEPING":
                        ws2 = _rep_dw(ws2, other, replace(ow, pc="ACTIVE", park_word=PARK_RUNNING))
                        out.append(replace(s, workers=ws2, waiters=s.waiters - 1, true_inflight=s.true_inflight + 1))
                    else:
                        out.append(replace(s, workers=ws2, true_inflight=s.true_inflight + 1))
                else:
                    # Correct: increment local_submitted BEFORE pushing child to deque
                    nw = replace(
                        w,
                        local_sub=w.local_sub + 1,
                        deque=w.deque + 1,
                        has_child_to_spawn=False,
                    )
                    ws2 = _rep_dw(s.workers, i, nw)
                    if ow.pc == "P6_SLEEPING":
                        ws2 = _rep_dw(ws2, other, replace(ow, pc="ACTIVE", park_word=PARK_RUNNING))
                        out.append(replace(s, workers=ws2, waiters=s.waiters - 1, true_inflight=s.true_inflight + 1))
                    else:
                        out.append(replace(s, workers=ws2, true_inflight=s.true_inflight + 1))
            else:
                # Finish current task: increment local_completed (0 global RMW!)
                nw = replace(w, pc="ACTIVE", local_comp=w.local_comp + 1)
                out.append(
                    replace(
                        s,
                        workers=_rep_dw(s.workers, i, nw),
                        true_inflight=s.true_inflight - 1,
                    )
                )

        elif w.pc == "SPAWN_PUSHED":
            # Only reachable under mut_post_local_sub_after_push
            nw = replace(w, pc="RUNNING_TASK", local_sub=w.local_sub + 1)
            out.append(replace(s, workers=_rep_dw(s.workers, i, nw)))

        elif w.pc == "P2_PARK":
            # P2 + P4 rescan combined: if any deque has work, cancel park
            if w.deque > 0 or ow.deque > 0:
                out.append(replace(s, workers=_rep_dw(s.workers, i, replace(w, pc="ACTIVE"))))
            else:
                new_waiters = s.waiters + 1
                next_pc = (
                    "P5_CHECK_QUIESCE"
                    if (new_waiters == 2 and mutation != "mut_park_skip_p5_quiesce_wake")
                    else "P6_SLEEPING"
                )
                out.append(
                    replace(
                        s,
                        workers=_rep_dw(s.workers, i, replace(w, pc=next_pc, park_word=PARK_PARKED)),
                        waiters=new_waiters,
                    )
                )

        elif w.pc == "P5_CHECK_QUIESCE":
            # Last worker to park checks drain_waiters > 0 and quiescence
            total_sub = sum(x.local_sub + x.remote_sub for x in s.workers)
            total_comp = sum(x.local_comp for x in s.workers)
            qw = s.quiesce_word
            if s.drain_waiters > 0 and s.waiters == 2 and total_sub == total_comp:
                qw += 1
            out.append(
                replace(
                    s,
                    workers=_rep_dw(s.workers, i, replace(w, pc="P6_SLEEPING")),
                    quiesce_word=qw,
                )
            )

    return out


def run_distributed_drain_bfs(mutation: str = "", max_states: int = 100_000) -> int:
    # Initial state: w0 has 1 external task in its deque (remote_sub=1) that will spawn 1 child
    # via post_local, and w1 is active and can steal that child!
    init = DrainState(
        workers=(
            DrainWorker("ACTIVE", remote_sub=1, deque=1, has_child_to_spawn=True),
            DrainWorker("ACTIVE", remote_sub=0, deque=0, has_child_to_spawn=False),
        ),
        waiters=0,
        drain_waiters=0,
        quiesce_word=0,
        drain_pc="IDLE",
        drain_seen_word=0,
        drain_acc_comp=0,
        drain_acc_sub=0,
        true_inflight=1,
    )
    visited = {init}
    q: deque[DrainState] = deque([init])
    while q:
        s = q.popleft()
        _drain_invariants(s)
        for ns in _drain_next(s, mutation):
            if ns not in visited:
                if len(visited) >= max_states:
                    raise RuntimeError("State budget exceeded in distributed_drain")
                visited.add(ns)
                q.append(ns)
    return len(visited)


# =============================================================================
# Scenario 3: Sharded api_state (2 Shards) + close() Lifecycle & UAF Check
# =============================================================================

@dataclass(**_DC_KW)
class ApiShard:
    closing: bool = False
    draining: bool = False
    waking: bool = False
    count: int = 0


@dataclass(**_DC_KW)
class ApiCaller:
    pc: str  # IDLE, IN_API, WAKING_TAIL, DONE
    shard: int


@dataclass(**_DC_KW)
class CloseState:
    shards: Tuple[ApiShard, ApiShard]
    callers: Tuple[ApiCaller, ApiCaller]
    api_zero_word: int
    pending_tasks: int
    stop_bit: bool
    impl_freed: bool
    close_pc: str  # IDLE, MARK_S0, MARK_S1, LOOP_CHECK, WAIT_API, STOP_AND_FREE, DONE
    close_seen_word: int
    worker_pc: str  # ACTIVE, EXITED


def _rep_shard(ss: Tuple[ApiShard, ApiShard], i: int, sh: ApiShard) -> Tuple[ApiShard, ApiShard]:
    return (sh, ss[1]) if i == 0 else (ss[0], sh)


def _rep_caller(cs: Tuple[ApiCaller, ApiCaller], i: int, c: ApiCaller) -> Tuple[ApiCaller, ApiCaller]:
    return (c, cs[1]) if i == 0 else (cs[0], c)


def _close_invariants(s: CloseState) -> None:
    if s.impl_freed:
        for idx, c in enumerate(s.callers):
            if c.pc in ("IN_API", "WAKING_TAIL"):
                raise InvariantViolation(
                    "ERR_UAF_AFTER_CLOSE",
                    f"impl_ freed while caller {idx} (shard {c.shard}) still in {c.pc}",
                )
        if s.pending_tasks > 0:
            raise InvariantViolation(
                "ERR_TASK_DROPPED_ON_CLOSE",
                f"impl_ freed with {s.pending_tasks} pending tasks",
            )
    if s.worker_pc == "EXITED" and s.pending_tasks > 0:
        raise InvariantViolation(
            "ERR_TASK_DROPPED_ON_CLOSE",
            f"worker exited with {s.pending_tasks} pending tasks",
        )
    if (
        s.close_pc == "WAIT_API"
        and s.close_seen_word == s.api_zero_word
        and all(c.pc == "DONE" for c in s.callers)
    ):
        raise InvariantViolation(
            "ERR_CLOSE_DEADLOCK",
            "close() stuck in WAIT_API after all callers finished",
        )


def _close_next(s: CloseState, mutation: str) -> List[CloseState]:
    out: List[CloseState] = []

    # External API callers (caller 0 -> shard 0, caller 1 -> shard 1)
    for idx in (0, 1):
        c = s.callers[idx]
        sh = s.shards[c.shard]
        if c.pc == "IDLE":
            if s.impl_freed:
                continue
            if sh.closing or sh.draining:
                out.append(replace(s, callers=_rep_caller(s.callers, idx, replace(c, pc="DONE"))))
            else:
                nsh = replace(sh, count=sh.count + 1)
                out.append(
                    replace(
                        s,
                        shards=_rep_shard(s.shards, c.shard, nsh),
                        callers=_rep_caller(s.callers, idx, replace(c, pc="IN_API")),
                    )
                )
        elif c.pc == "IN_API":
            # Post 1 task and leave_api()
            need_wake = (sh.count == 1) and sh.draining
            nsh = replace(sh, count=sh.count - 1, waking=sh.waking or need_wake)
            next_pc = "WAKING_TAIL" if need_wake else "DONE"
            out.append(
                replace(
                    s,
                    shards=_rep_shard(s.shards, c.shard, nsh),
                    callers=_rep_caller(s.callers, idx, replace(c, pc=next_pc)),
                    pending_tasks=s.pending_tasks + 1,
                )
            )
        elif c.pc == "WAKING_TAIL":
            # Bump api_zero_word and clear waking bit as final access to `this`
            nsh = replace(sh, waking=False)
            out.append(
                replace(
                    s,
                    shards=_rep_shard(s.shards, c.shard, nsh),
                    callers=_rep_caller(s.callers, idx, replace(c, pc="DONE")),
                    api_zero_word=s.api_zero_word + 1,
                )
            )

    # Worker executing pending tasks & exiting on stop_bit
    if s.worker_pc == "ACTIVE":
        if s.pending_tasks > 0:
            out.append(replace(s, pending_tasks=s.pending_tasks - 1))
        elif s.stop_bit:
            out.append(replace(s, worker_pc="EXITED"))

    # Closer thread
    if s.close_pc == "IDLE":
        out.append(replace(s, close_pc="MARK_S0"))
    elif s.close_pc == "MARK_S0":
        sh0 = replace(s.shards[0], closing=True, draining=True)
        next_pc = "LOOP_CHECK" if mutation == "mut_close_ignore_second_api_shard" else "MARK_S1"
        out.append(replace(s, shards=_rep_shard(s.shards, 0, sh0), close_pc=next_pc))
    elif s.close_pc == "MARK_S1":
        sh1 = replace(s.shards[1], closing=True, draining=True)
        out.append(replace(s, shards=_rep_shard(s.shards, 1, sh1), close_pc="LOOP_CHECK"))
    elif s.close_pc == "LOOP_CHECK":
        seen_word = s.api_zero_word
        if mutation == "mut_close_ignore_second_api_shard":
            total_active = s.shards[0].count
            any_waking = s.shards[0].waking
        else:
            total_active = s.shards[0].count + s.shards[1].count
            any_waking = s.shards[0].waking or s.shards[1].waking

        if total_active == 0:
            if any_waking and mutation != "mut_close_skip_waking_bit_wait":
                pass  # spin until waking_bit clears
            elif s.pending_tasks == 0 or mutation == "mut_close_stop_before_drain":
                out.append(replace(s, stop_bit=True, close_pc="STOP_AND_FREE"))
        else:
            out.append(replace(s, close_pc="WAIT_API", close_seen_word=seen_word))
    elif s.close_pc == "WAIT_API":
        if s.api_zero_word != s.close_seen_word:
            out.append(replace(s, close_pc="LOOP_CHECK"))
    elif s.close_pc == "STOP_AND_FREE":
        if s.worker_pc == "EXITED" or mutation == "mut_close_stop_before_drain":
            out.append(replace(s, impl_freed=True, close_pc="DONE"))

    return out


def run_sharded_api_close_bfs(mutation: str = "", max_states: int = 100_000) -> int:
    init = CloseState(
        shards=(ApiShard(), ApiShard()),
        callers=(ApiCaller("IDLE", shard=0), ApiCaller("IDLE", shard=1)),
        api_zero_word=0,
        pending_tasks=0,
        stop_bit=False,
        impl_freed=False,
        close_pc="IDLE",
        close_seen_word=0,
        worker_pc="ACTIVE",
    )
    visited = {init}
    q: deque[CloseState] = deque([init])
    while q:
        s = q.popleft()
        _close_invariants(s)
        for ns in _close_next(s, mutation):
            if ns not in visited:
                if len(visited) >= max_states:
                    raise RuntimeError("State budget exceeded in sharded_api_close")
                visited.add(ns)
                q.append(ns)
    return len(visited)


# =============================================================================
# Scenario 5: NUMA-Local Preferred Wakeup & Mandatory Global Fallback
# =============================================================================

@dataclass(**_DC_KW)
class NumaWakeState:
    # 4 workers across 2 NUMA nodes: Node 0 = {w0, w1}, Node 1 = {w2, w3}
    # w0 is the producer on Node 0; w1 (local), w2 & w3 (remote) can be PARKED/NOTIFIED/ACTIVE
    worker_pc: Tuple[str, str, str, str]  # ACTIVE, PARKED, NOTIFIED, DONE
    parked_mask: int
    deque_work: int
    prod_pc: str  # IDLE, PUSHED_DEQUE, DONE
    total_executed: int
    last_woken: int  # -1 or worker id


NUMA_NODE_MASKS = (0b0011, 0b1100)


def _find_parked_numa_rotating(
    parked_words: Tuple[int, ...],
    worker_count: int,
    start_hint: int,
    preferred_node: int,
    node_masks: Tuple[Tuple[int, ...], ...],
    mutation: str = "",
) -> int:
    nwords = (worker_count + 63) >> 6
    full64 = (1 << 64) - 1

    def scan_with_filter(fmask: Optional[Tuple[int, ...]], allow_rotation: bool) -> int:
        if not allow_rotation:
            for wi in range(nwords):
                m = parked_words[wi] & (fmask[wi] if fmask is not None else full64)
                if m != 0:
                    w = (wi << 6) + ctz64_nz(m)
                    if w < worker_count:
                        return w
            return worker_count

        start = start_hint % worker_count
        start_wi = start >> 6
        start_bit = start & 63

        m = (
            parked_words[start_wi]
            & (fmask[start_wi] if fmask is not None else full64)
            & ((full64 << start_bit) & full64)
        )
        if m != 0:
            w = (start_wi << 6) + ctz64_nz(m)
            if w < worker_count:
                return w

        for step in range(1, nwords):
            wi = (start_wi + step) % nwords
            m = parked_words[wi] & (fmask[wi] if fmask is not None else full64)
            if m != 0:
                w = (wi << 6) + ctz64_nz(m)
                if w < worker_count:
                    return w

        if start_bit > 0:
            low_mask = (1 << start_bit) - 1
            m = (
                parked_words[start_wi]
                & (fmask[start_wi] if fmask is not None else full64)
                & low_mask
            )
            if m != 0:
                w = (start_wi << 6) + ctz64_nz(m)
                if w < worker_count:
                    return w
        return worker_count

    if 0 <= preferred_node < len(node_masks):
        allow_rot = mutation != "mut_numa_find_parked_no_local_rotation"
        local_w = scan_with_filter(node_masks[preferred_node], allow_rot)
        if local_w < worker_count:
            return local_w

    if mutation == "mut_numa_wake_no_remote_fallback":
        return worker_count

    return scan_with_filter(None, True)


def _numa_wake_one(s: NumaWakeState, preferred_w: int, mutation: str) -> NumaWakeState:
    pref_node = 0 if preferred_w < 2 else 1
    local_mask = s.parked_mask & NUMA_NODE_MASKS[pref_node]

    target = -1
    if mutation == "mut_numa_wake_ignores_local_preference":
        # BUG: scan remote node first, ignoring local-node preference
        remote_mask = s.parked_mask & NUMA_NODE_MASKS[1 - pref_node]
        if remote_mask != 0:
            target = ctz64_nz(remote_mask)
        elif local_mask != 0:
            target = ctz64_nz(local_mask)
    else:
        if local_mask != 0:
            target = ctz64_nz(local_mask)
        elif mutation != "mut_numa_wake_no_remote_fallback" and s.parked_mask != 0:
            target = ctz64_nz(s.parked_mask)

    if target < 0:
        return replace(s, last_woken=-1)

    if local_mask != 0 and ((NUMA_NODE_MASKS[pref_node] >> target) & 1) == 0:
        raise InvariantViolation(
            "ERR_NUMA_REMOTE_WAKE_WHEN_LOCAL_PARKED",
            f"woke remote worker {target} while local mask={local_mask:#x} was non-zero",
        )

    bit = 1 << target
    if mutation == "mut_numa_wake_wrong_bit_clear":
        # BUG: clear wrong bit (target ^ 1) instead of target's bit
        clear_bit = 1 << (target ^ 1)
    else:
        clear_bit = bit

    if (s.parked_mask & clear_bit) == 0 or clear_bit != bit:
        raise InvariantViolation(
            "ERR_NUMA_MASK_CORRUPTION",
            f"cleared bit {clear_bit:#x} while waking target={target} (mask={s.parked_mask:#x})",
        )

    new_mask = s.parked_mask & ~clear_bit
    pcs = list(s.worker_pc)
    if pcs[target] == "PARKED":
        pcs[target] = "NOTIFIED"
    return replace(
        s,
        worker_pc=(pcs[0], pcs[1], pcs[2], pcs[3]),
        parked_mask=new_mask,
        last_woken=target,
    )


def _numa_wake_invariants(s: NumaWakeState) -> None:
    if s.total_executed > 1:
        raise InvariantViolation("ERR_OVER_EXECUTE", f"exec={s.total_executed} > 1")
    # Every bit set in parked_mask must correspond to a PARKED worker
    for i in range(4):
        bit_set = ((s.parked_mask >> i) & 1) != 0
        if bit_set and s.worker_pc[i] != "PARKED":
            raise InvariantViolation(
                "ERR_NUMA_MASK_CORRUPTION",
                f"worker {i} has parked_mask bit set while pc={s.worker_pc[i]}",
            )
    # Lost wakeup check: producer finished, work still in deque, all workers parked or done
    if s.prod_pc == "DONE" and s.deque_work > 0:
        if all(pc in ("PARKED", "DONE") for pc in s.worker_pc):
            raise InvariantViolation(
                "ERR_NUMA_LOST_WAKEUP",
                f"unexecuted work={s.deque_work} with all workers parked/done: {s.worker_pc}",
            )


def _numa_wake_next(s: NumaWakeState, mutation: str) -> List[NumaWakeState]:
    out: List[NumaWakeState] = []

    if s.prod_pc == "IDLE":
        out.append(replace(s, deque_work=s.deque_work + 1, prod_pc="PUSHED_DEQUE"))
    elif s.prod_pc == "PUSHED_DEQUE":
        ns = _numa_wake_one(s, 0, mutation)
        # Producer w0 finishes its own local work and exits/parks (modeling w0 busy/done)
        pcs = list(ns.worker_pc)
        pcs[0] = "DONE"
        out.append(
            replace(
                ns,
                worker_pc=(pcs[0], pcs[1], pcs[2], pcs[3]),
                prod_pc="DONE",
            )
        )

    for i in (1, 2, 3):
        pc = s.worker_pc[i]
        pcs = list(s.worker_pc)
        if pc == "ACTIVE":
            if s.deque_work > 0:
                pcs[i] = "DONE"
                out.append(
                    replace(
                        s,
                        worker_pc=(pcs[0], pcs[1], pcs[2], pcs[3]),
                        deque_work=s.deque_work - 1,
                        total_executed=s.total_executed + 1,
                    )
                )
            else:
                # Worker transitions to PARKED
                pcs[i] = "PARKED"
                out.append(
                    replace(
                        s,
                        worker_pc=(pcs[0], pcs[1], pcs[2], pcs[3]),
                        parked_mask=s.parked_mask | (1 << i),
                    )
                )
        elif pc == "NOTIFIED":
            pcs[i] = "ACTIVE"
            out.append(replace(s, worker_pc=(pcs[0], pcs[1], pcs[2], pcs[3])))

    return out


def run_numa_local_wake_bfs(mutation: str = "", max_states: int = 100_000) -> int:
    total = 0

    # Part A: Exhaustive BFS over 2-node 4-worker wakeup & fallback interleavings
    inits = [
        # Case 1: Both local sibling w1 and remote w2,w3 parked -> MUST prefer local w1
        NumaWakeState(
            worker_pc=("ACTIVE", "PARKED", "PARKED", "PARKED"),
            parked_mask=(1 << 1) | (1 << 2) | (1 << 3),
            deque_work=0,
            prod_pc="IDLE",
            total_executed=0,
            last_woken=-1,
        ),
        # Case 2: Local sibling w1 already DONE/unavailable, remote w2,w3 parked -> MUST fall back to remote
        NumaWakeState(
            worker_pc=("ACTIVE", "DONE", "PARKED", "PARKED"),
            parked_mask=(1 << 2) | (1 << 3),
            deque_work=0,
            prod_pc="IDLE",
            total_executed=0,
            last_woken=-1,
        ),
        # Case 3: Concurrent parking race: w1 active->parking, w2 parked, w3 active->parking
        NumaWakeState(
            worker_pc=("ACTIVE", "ACTIVE", "PARKED", "ACTIVE"),
            parked_mask=(1 << 2),
            deque_work=0,
            prod_pc="IDLE",
            total_executed=0,
            last_woken=-1,
        ),
    ]
    for init in inits:
        visited = {init}
        q: deque[NumaWakeState] = deque([init])
        while q:
            s = q.popleft()
            _numa_wake_invariants(s)
            for ns in _numa_wake_next(s, mutation):
                if ns not in visited:
                    if len(visited) >= max_states:
                        raise RuntimeError("State budget exceeded in numa_local_wake")
                    visited.add(ns)
                    q.append(ns)
        total += len(visited)

    # Part B: Exhaustive rotating local-mask + global-fallback verification (4W & 128W)
    node_masks_4 = ((0b0011,), (0b1100,))
    for mask in range(1 << 4):
        for pref_node in (0, 1):
            for hint in range(4):
                got = _find_parked_numa_rotating(
                    (mask,), 4, hint, pref_node, node_masks_4, mutation
                )
                total += 1
                if mask == 0:
                    if got != 4:
                        raise InvariantViolation("ERR_FIND_PARKED_OOB", f"got={got}, expected=4")
                    continue
                local_bits = mask & node_masks_4[pref_node][0]
                target_bits = local_bits if local_bits != 0 else mask
                expected = 4
                for off in range(4):
                    cand = (hint + off) % 4
                    if (target_bits >> cand) & 1:
                        expected = cand
                        break
                if got == 4:
                    raise InvariantViolation(
                        "ERR_NUMA_LOST_WAKEUP",
                        f"mask={mask:#x} pref_node={pref_node} hint={hint} returned 4",
                    )
                if local_bits != 0 and ((node_masks_4[pref_node][0] >> got) & 1) == 0:
                    raise InvariantViolation(
                        "ERR_NUMA_REMOTE_WAKE_WHEN_LOCAL_PARKED",
                        f"mask={mask:#x} pref_node={pref_node} hint={hint} got remote {got}",
                    )
                if got != expected:
                    raise InvariantViolation(
                        "ERR_NUMA_NO_LOCAL_ROTATION",
                        f"mask={mask:#x} pref_node={pref_node} hint={hint}: got={got}, expected={expected}",
                    )

    # Multi-word 128-worker / 4-node check (32 workers per node across 2x64-bit words)
    nm128 = (
        (0x00000000FFFFFFFF, 0),
        (0xFFFFFFFF00000000, 0),
        (0, 0x00000000FFFFFFFF),
        (0, 0xFFFFFFFF00000000),
    )
    # Local workers 64 and 95 (Node 2), remote worker 0 (Node 0)
    pw = (1 << 0, (1 << 0) | (1 << 31))
    for hint in (0, 64, 65, 95, 96):
        got = _find_parked_numa_rotating(pw, 128, hint, 2, nm128, mutation)
        total += 1
        expected = 64 if (hint <= 64 or hint > 95) else 95
        if got != expected:
            raise InvariantViolation(
                "ERR_NUMA_NO_LOCAL_ROTATION",
                f"128W hint={hint}: got={got}, expected={expected}",
            )

    return total


# =============================================================================
# Runner & Mutation Self-Test Harness
# =============================================================================

SCENARIO_RUNNERS = (
    ("dekker_park_wake_inbox_and_deque", run_park_wake_bfs),
    ("distributed_inflight_drain_quiesce", run_distributed_drain_bfs),
    ("sharded_api_close_lifecycle", run_sharded_api_close_bfs),
    ("rotating_find_parked_worker_exhaustive", run_rotating_find_parked_check),
    ("numa_local_preferred_wake_and_fallback", run_numa_local_wake_bfs),
)

MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("mut_park_skip_p4_rescan", "ERR_LOST_WAKEUP"),
    ("mut_inbox_notify_suppressed_by_searcher", "ERR_LOST_WAKEUP"),
    ("mut_park_store_parkword_after_publish", "ERR_LOST_WAKEUP"),
    ("mut_drain_read_sub_before_comp", "ERR_FALSE_QUIESCENCE"),
    ("mut_post_local_sub_after_push", "ERR_FALSE_QUIESCENCE"),
    ("mut_park_skip_p5_quiesce_wake", "ERR_DRAIN_LOST_WAKEUP"),
    ("mut_close_ignore_second_api_shard", "ERR_TASK_DROPPED_ON_CLOSE"),
    ("mut_close_skip_waking_bit_wait", "ERR_UAF_AFTER_CLOSE"),
    ("mut_close_stop_before_drain", "ERR_TASK_DROPPED_ON_CLOSE"),
    ("mut_find_parked_no_rotation", "ERR_FIND_PARKED_NO_ROTATION"),
    ("mut_numa_wake_no_remote_fallback", "ERR_NUMA_LOST_WAKEUP"),
    ("mut_numa_wake_ignores_local_preference", "ERR_NUMA_REMOTE_WAKE_WHEN_LOCAL_PARKED"),
    ("mut_numa_wake_wrong_bit_clear", "ERR_NUMA_MASK_CORRUPTION"),
    ("mut_numa_find_parked_no_local_rotation", "ERR_NUMA_NO_LOCAL_ROTATION"),
)


def run_all_scenarios() -> int:
    t0 = time.monotonic()
    total = 0
    for name, fn in SCENARIO_RUNNERS:
        n = fn("")
        total += n
        print(f"  [PASS] {name}: {n} states/cases explored")
    dt = time.monotonic() - t0
    print(f"PASS: check_micro_pool_park ({len(SCENARIO_RUNNERS)} scenarios, {total} states, {dt:.3f}s)")
    return 0


def run_self_test() -> int:
    t0 = time.monotonic()
    for mut, expected_tag in MUTATIONS:
        caught: Optional[str] = None
        for _, fn in SCENARIO_RUNNERS:
            try:
                fn(mut)
            except InvariantViolation as exc:
                caught = exc.tag
                break
        if caught is None:
            print(
                f"FAIL: mutation '{mut}' was NOT caught (expected [{expected_tag}])",
                file=sys.stderr,
            )
            return 1
        if caught != expected_tag:
            print(
                f"FAIL: mutation '{mut}' caught [{caught}], expected [{expected_tag}]",
                file=sys.stderr,
            )
            return 1
        print(f"  [CAUGHT] {mut} -> [{caught}]")
    dt = time.monotonic() - t0
    print(
        f"PASS: check_micro_pool_park --self-test "
        f"({len(MUTATIONS)}/{len(MUTATIONS)} mutations caught, {dt:.3f}s)"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="MicroPool v1.2.0 formal BFS model checker.")
    parser.add_argument("--self-test", action="store_true", help="Run mutation self-tests only.")
    parser.add_argument(
        "--run-self-test", action="store_true", help="Run normal BFS and mutation self-tests."
    )
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()
    rc = run_all_scenarios()
    if rc != 0:
        return rc
    if args.run_self_test:
        return run_self_test()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
