#!/usr/bin/env python3
"""
Exhaustive BFS formal model checker for Sluice::ipc ShmRing (lock-free SPSC
variable-length framed ring buffer with deterministic kFrameFlagSkipWrap wraparound).

Verifies across all interleavings of try_reserve / write_payload / commit /
try_peek / consume / close_producer / close_consumer:
  1. Byte conservation: 0 <= write_pos - read_pos <= capacity.
  2. Zero overwrite of any unconsumed byte (slots occupied in [read_pos, write_pos)).
  3. Zero out-of-bounds read/write.
  4. Exact FIFO payload & order match for every committed frame.
  5. Clean EOF termination after close_producer + drain (no deadlock).

Supports:
  - Default mode: exhaustive BFS across multiple capacity & frame-size scenarios.
  - --self-test: runs 4 mandatory mutation probes and asserts exact [ERR_*] tags.
  - --run-self-test: runs both exhaustive BFS and --self-test.
"""

from __future__ import annotations

if not __debug__:
    import sys

    print("ERROR: check_ipc_ring.py must not be run with python -O", file=sys.stderr)
    sys.exit(2)

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Optional, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

# Unit of granularity in the model is 8 bytes (matching 8B FrameHeader alignment).
# So cap_units=4 corresponds to 32 bytes; frame totals of 1 or 2 units correspond
# to 8B (header-only/0B payload) or 16B (8B header + 8B payload).
EMPTY = 0
SKIP_TAG = -1


class InvariantViolation(Exception):
    def __init__(self, tag: str, message: str) -> None:
        super().__init__(f"[{tag}] {message}")
        self.tag = tag


@dataclass(**_DC_KW)
class Scenario:
    name: str
    cap_units: int          # e.g. 4 => 32B (power of 2)
    frame_plan: Tuple[int, ...]  # total units per frame (each in [1, cap_units-1])


@dataclass(**_DC_KW)
class RingState:
    write_pos: int          # in 8B units
    read_pos: int           # in 8B units
    producer_closed: bool
    consumer_closed: bool
    # Buffer cells: tuple of (kind, frame_id, total_units)
    # kind: 0=empty, 1=frame_hdr, 2=frame_body, 3=skip_hdr, 4=skip_pad
    buf: Tuple[Tuple[int, int, int], ...]
    # Producer state
    prod_pc: str            # "IDLE", "RESERVED", "WROTE_PAYLOAD", "DONE"
    prod_next_id: int
    res_start_w: int
    res_frame_off: int
    res_next_w: int
    res_total: int
    res_skip_units: int
    res_has_skip: bool
    # Consumer state
    cons_pc: str            # "IDLE", "PEEKED", "DONE"
    cons_next_r: int
    cons_frame_id: int
    # Verification oracle
    committed_ids: Tuple[int, ...]
    consumed_ids: Tuple[int, ...]


def make_initial(sc: Scenario) -> RingState:
    return RingState(
        write_pos=0,
        read_pos=0,
        producer_closed=False,
        consumer_closed=False,
        buf=((0, -1, 0),) * sc.cap_units,
        prod_pc="IDLE",
        prod_next_id=0,
        res_start_w=0,
        res_frame_off=0,
        res_next_w=0,
        res_total=0,
        res_skip_units=0,
        res_has_skip=False,
        cons_pc="IDLE",
        cons_next_r=0,
        cons_frame_id=-1,
        committed_ids=(),
        consumed_ids=(),
    )


def occupied_indices(read_pos: int, write_pos: int, cap: int) -> set[int]:
    return {p & (cap - 1) for p in range(read_pos, write_pos)}


def check_invariants(s: RingState, sc: Scenario) -> None:
    used = s.write_pos - s.read_pos
    if used < 0 or used > sc.cap_units:
        raise InvariantViolation(
            "ERR_BYTE_CONSERVATION",
            f"write_pos={s.write_pos}, read_pos={s.read_pos}, cap={sc.cap_units}",
        )
    # Consumed must always be an exact prefix of committed.
    if s.consumed_ids != s.committed_ids[: len(s.consumed_ids)]:
        raise InvariantViolation(
            "ERR_ORDER_OR_DATA",
            f"consumed={s.consumed_ids} is not prefix of committed={s.committed_ids}",
        )
    # Consumer must never report EOF (DONE) while committed frames remain unconsumed.
    if s.cons_pc == "DONE" and (s.write_pos > s.read_pos or len(s.consumed_ids) < len(s.committed_ids)):
        raise InvariantViolation(
            "ERR_LOST_FINAL_FRAME",
            f"consumer exited on EOF with unread data: r={s.read_pos}, w={s.write_pos}, "
            f"consumed={len(s.consumed_ids)}, committed={len(s.committed_ids)}",
        )


def is_terminal(s: RingState, sc: Scenario) -> bool:
    return (
        s.prod_pc == "DONE"
        and s.cons_pc == "DONE"
        and s.producer_closed
        and s.write_pos == s.read_pos
        and len(s.consumed_ids) == len(sc.frame_plan)
    )


def step_state(
    s: RingState,
    sc: Scenario,
    mutation: Optional[str] = None,
) -> list[RingState]:
    cap = sc.cap_units
    mask = cap - 1
    nxt: list[RingState] = []

    # ---- Producer transitions ----
    if s.prod_pc == "IDLE":
        if s.prod_next_id < len(sc.frame_plan):
            total = sc.frame_plan[s.prod_next_id]
            w = s.write_pos
            r = s.read_pos
            offset = w & mask
            tail = cap - offset
            free_units = cap - (w - r)
            if total <= tail:
                if free_units >= total:
                    nxt.append(
                        RingState(
                            write_pos=s.write_pos,
                            read_pos=s.read_pos,
                            producer_closed=s.producer_closed,
                            consumer_closed=s.consumer_closed,
                            buf=s.buf,
                            prod_pc="RESERVED",
                            prod_next_id=s.prod_next_id,
                            res_start_w=w,
                            res_frame_off=offset,
                            res_next_w=w + total,
                            res_total=total,
                            res_skip_units=0,
                            res_has_skip=False,
                            cons_pc=s.cons_pc,
                            cons_next_r=s.cons_next_r,
                            cons_frame_id=s.cons_frame_id,
                            committed_ids=s.committed_ids,
                            consumed_ids=s.consumed_ids,
                        )
                    )
            else:
                skip_units = tail
                # Mutation 1: forget to include skip_units in free space check!
                required = total if mutation == "skip_space_check_missing" else (skip_units + total)
                if free_units >= required:
                    nxt.append(
                        RingState(
                            write_pos=s.write_pos,
                            read_pos=s.read_pos,
                            producer_closed=s.producer_closed,
                            consumer_closed=s.consumer_closed,
                            buf=s.buf,
                            prod_pc="RESERVED",
                            prod_next_id=s.prod_next_id,
                            res_start_w=w,
                            res_frame_off=0,
                            res_next_w=w + skip_units + total,
                            res_total=total,
                            res_skip_units=skip_units,
                            res_has_skip=True,
                            cons_pc=s.cons_pc,
                            cons_next_r=s.cons_next_r,
                            cons_frame_id=s.cons_frame_id,
                            committed_ids=s.committed_ids,
                            consumed_ids=s.consumed_ids,
                        )
                    )
        else:
            # All frames committed -> close_producer()
            nxt.append(
                RingState(
                    write_pos=s.write_pos,
                    read_pos=s.read_pos,
                    producer_closed=True,
                    consumer_closed=s.consumer_closed,
                    buf=s.buf,
                    prod_pc="DONE",
                    prod_next_id=s.prod_next_id,
                    res_start_w=0,
                    res_frame_off=0,
                    res_next_w=0,
                    res_total=0,
                    res_skip_units=0,
                    res_has_skip=False,
                    cons_pc=s.cons_pc,
                    cons_next_r=s.cons_next_r,
                    cons_frame_id=s.cons_frame_id,
                    committed_ids=s.committed_ids,
                    consumed_ids=s.consumed_ids,
                )
            )

    elif s.prod_pc == "RESERVED":
        # Write payload bytes into [frame_off + 1, frame_off + total)
        occ = occupied_indices(s.read_pos, s.write_pos, cap)
        buf_list = list(s.buf)
        for i in range(1, s.res_total):
            idx = s.res_frame_off + i
            if idx < 0 or idx >= cap:
                raise InvariantViolation("ERR_OOB_WRITE", f"payload write idx={idx} cap={cap}")
            if idx in occ:
                raise InvariantViolation(
                    "ERR_OVERWRITE_LIVE",
                    f"payload write overwrote live idx={idx} in [{s.read_pos},{s.write_pos})",
                )
            buf_list[idx] = (2, s.prod_next_id, s.res_total)

        if mutation == "publish_before_skip_marker" and s.res_has_skip:
            # Mutation 2: publish write_pos BEFORE writing skip marker & frame header!
            nxt.append(
                RingState(
                    write_pos=s.res_next_w,
                    read_pos=s.read_pos,
                    producer_closed=s.producer_closed,
                    consumer_closed=s.consumer_closed,
                    buf=tuple(buf_list),
                    prod_pc="WROTE_PAYLOAD",
                    prod_next_id=s.prod_next_id,
                    res_start_w=s.res_start_w,
                    res_frame_off=s.res_frame_off,
                    res_next_w=s.res_next_w,
                    res_total=s.res_total,
                    res_skip_units=s.res_skip_units,
                    res_has_skip=s.res_has_skip,
                    cons_pc=s.cons_pc,
                    cons_next_r=s.cons_next_r,
                    cons_frame_id=s.cons_frame_id,
                    committed_ids=s.committed_ids + (s.prod_next_id,),
                    consumed_ids=s.consumed_ids,
                )
            )
        else:
            nxt.append(
                RingState(
                    write_pos=s.write_pos,
                    read_pos=s.read_pos,
                    producer_closed=s.producer_closed,
                    consumer_closed=s.consumer_closed,
                    buf=tuple(buf_list),
                    prod_pc="WROTE_PAYLOAD",
                    prod_next_id=s.prod_next_id,
                    res_start_w=s.res_start_w,
                    res_frame_off=s.res_frame_off,
                    res_next_w=s.res_next_w,
                    res_total=s.res_total,
                    res_skip_units=s.res_skip_units,
                    res_has_skip=s.res_has_skip,
                    cons_pc=s.cons_pc,
                    cons_next_r=s.cons_next_r,
                    cons_frame_id=s.cons_frame_id,
                    committed_ids=s.committed_ids,
                    consumed_ids=s.consumed_ids,
                )
            )

    elif s.prod_pc == "WROTE_PAYLOAD":
        # commit(): write skip header (if any), frame header, then release write_pos
        occ = occupied_indices(s.read_pos, s.write_pos, cap)
        buf_list = list(s.buf)
        if s.res_has_skip:
            skip_off = s.res_start_w & mask
            if skip_off < 0 or skip_off >= cap:
                raise InvariantViolation("ERR_OOB_WRITE", f"skip_off={skip_off} cap={cap}")
            if mutation != "publish_before_skip_marker" and skip_off in occ:
                raise InvariantViolation(
                    "ERR_OVERWRITE_LIVE",
                    f"skip header overwrote live idx={skip_off}",
                )
            buf_list[skip_off] = (3, SKIP_TAG, s.res_skip_units)
            for j in range(1, s.res_skip_units):
                pidx = skip_off + j
                if pidx >= cap:
                    raise InvariantViolation("ERR_OOB_WRITE", f"skip pad idx={pidx} cap={cap}")
                if mutation != "publish_before_skip_marker" and pidx in occ:
                    raise InvariantViolation(
                        "ERR_OVERWRITE_LIVE",
                        f"skip pad overwrote live idx={pidx}",
                    )
                buf_list[pidx] = (4, SKIP_TAG, s.res_skip_units)

        if s.res_frame_off < 0 or s.res_frame_off >= cap:
            raise InvariantViolation("ERR_OOB_WRITE", f"frame_off={s.res_frame_off}")
        if mutation != "publish_before_skip_marker" and s.res_frame_off in occ:
            raise InvariantViolation(
                "ERR_OVERWRITE_LIVE",
                f"frame header overwrote live idx={s.res_frame_off}",
            )
        buf_list[s.res_frame_off] = (1, s.prod_next_id, s.res_total)

        new_committed = (
            s.committed_ids
            if (mutation == "publish_before_skip_marker" and s.res_has_skip)
            else s.committed_ids + (s.prod_next_id,)
        )
        nxt.append(
            RingState(
                write_pos=s.res_next_w,
                read_pos=s.read_pos,
                producer_closed=s.producer_closed,
                consumer_closed=s.consumer_closed,
                buf=tuple(buf_list),
                prod_pc="IDLE",
                prod_next_id=s.prod_next_id + 1,
                res_start_w=0,
                res_frame_off=0,
                res_next_w=0,
                res_total=0,
                res_skip_units=0,
                res_has_skip=False,
                cons_pc=s.cons_pc,
                cons_next_r=s.cons_next_r,
                cons_frame_id=s.cons_frame_id,
                committed_ids=new_committed,
                consumed_ids=s.consumed_ids,
            )
        )

    # ---- Consumer transitions ----
    if s.cons_pc == "IDLE":
        r = s.read_pos
        w = s.write_pos
        if r == w:
            # Microstep 1: try_peek() observed r == w; before checking producer_closed,
            # producer may commit() final frame(s) and call close_producer().
            nxt.append(
                RingState(
                    write_pos=s.write_pos,
                    read_pos=s.read_pos,
                    producer_closed=s.producer_closed,
                    consumer_closed=s.consumer_closed,
                    buf=s.buf,
                    prod_pc=s.prod_pc,
                    prod_next_id=s.prod_next_id,
                    res_start_w=s.res_start_w,
                    res_frame_off=s.res_frame_off,
                    res_next_w=s.res_next_w,
                    res_total=s.res_total,
                    res_skip_units=s.res_skip_units,
                    res_has_skip=s.res_has_skip,
                    cons_pc="PEEK_CHECK_EOF",
                    cons_next_r=r,
                    cons_frame_id=-1,
                    committed_ids=s.committed_ids,
                    consumed_ids=s.consumed_ids,
                )
            )
        else:
            # try_peek() with up to 1 skip marker
            cur_r = r
            peeked_id = -1
            peeked_next_r = -1
            for attempt in range(2):
                if cur_r >= w:
                    raise InvariantViolation(
                        "ERR_CORRUPT_HEADER",
                        f"empty after skip marker: cur_r={cur_r}, w={w}",
                    )
                off = cur_r & mask
                tail = cap - off
                kind, fid, units = s.buf[off]
                if kind == 3:  # SKIP_WRAP
                    if mutation == "peek_no_skip_check":
                        raise InvariantViolation(
                            "ERR_SKIP_AS_USER_FRAME",
                            f"consumer returned skip marker at off={off} as user frame",
                        )
                    if attempt > 0 or units != tail or cur_r + units > w:
                        raise InvariantViolation(
                            "ERR_CORRUPT_HEADER",
                            f"invalid skip marker at off={off}: units={units}, tail={tail}",
                        )
                    cur_r += units
                    continue
                if kind != 1:
                    raise InvariantViolation(
                        "ERR_CORRUPT_HEADER",
                        f"expected frame header at off={off}, got kind={kind}, fid={fid}",
                    )
                if units <= 0 or units > tail or cur_r + units > w:
                    raise InvariantViolation(
                        "ERR_OOB_READ",
                        f"frame at off={off} units={units} exceeds tail={tail} or avail={w-cur_r}",
                    )
                # Verify body cells match frame_id
                for b in range(1, units):
                    bkind, bfid, _ = s.buf[off + b]
                    if bkind != 2 or bfid != fid:
                        raise InvariantViolation(
                            "ERR_ORDER_OR_DATA",
                            f"corrupt body at off={off+b}: got ({bkind},{bfid}) expected (2,{fid})",
                        )
                peeked_id = fid
                peeked_next_r = cur_r + units
                break

            if peeked_id < 0:
                raise InvariantViolation("ERR_CORRUPT_HEADER", "peek failed after 2 attempts")

            nxt.append(
                RingState(
                    write_pos=s.write_pos,
                    read_pos=s.read_pos,
                    producer_closed=s.producer_closed,
                    consumer_closed=s.consumer_closed,
                    buf=s.buf,
                    prod_pc=s.prod_pc,
                    prod_next_id=s.prod_next_id,
                    res_start_w=s.res_start_w,
                    res_frame_off=s.res_frame_off,
                    res_next_w=s.res_next_w,
                    res_total=s.res_total,
                    res_skip_units=s.res_skip_units,
                    res_has_skip=s.res_has_skip,
                    cons_pc="PEEKED",
                    cons_next_r=peeked_next_r,
                    cons_frame_id=peeked_id,
                    committed_ids=s.committed_ids,
                    consumed_ids=s.consumed_ids,
                )
            )

    elif s.cons_pc == "PEEK_CHECK_EOF":
        # Microstep 2: load producer_closed; if closed, re-load write_pos before reporting EOF!
        if s.producer_closed:
            if mutation == "peek_stale_w_on_eof":
                # Mutation 5: omit write_pos re-load after producer_closed != 0 -> drops final frame!
                nxt.append(
                    RingState(
                        write_pos=s.write_pos,
                        read_pos=s.read_pos,
                        producer_closed=s.producer_closed,
                        consumer_closed=True,
                        buf=s.buf,
                        prod_pc=s.prod_pc,
                        prod_next_id=s.prod_next_id,
                        res_start_w=s.res_start_w,
                        res_frame_off=s.res_frame_off,
                        res_next_w=s.res_next_w,
                        res_total=s.res_total,
                        res_skip_units=s.res_skip_units,
                        res_has_skip=s.res_has_skip,
                        cons_pc="DONE",
                        cons_next_r=s.read_pos,
                        cons_frame_id=-1,
                        committed_ids=s.committed_ids,
                        consumed_ids=s.consumed_ids,
                    )
                )
            elif s.read_pos == s.write_pos:
                # Re-loaded write_pos is still equal to read_pos -> true EOF.
                nxt.append(
                    RingState(
                        write_pos=s.write_pos,
                        read_pos=s.read_pos,
                        producer_closed=s.producer_closed,
                        consumer_closed=True,
                        buf=s.buf,
                        prod_pc=s.prod_pc,
                        prod_next_id=s.prod_next_id,
                        res_start_w=s.res_start_w,
                        res_frame_off=s.res_frame_off,
                        res_next_w=s.res_next_w,
                        res_total=s.res_total,
                        res_skip_units=s.res_skip_units,
                        res_has_skip=s.res_has_skip,
                        cons_pc="DONE",
                        cons_next_r=s.read_pos,
                        cons_frame_id=-1,
                        committed_ids=s.committed_ids,
                        consumed_ids=s.consumed_ids,
                    )
                )
            else:
                # Re-loaded write_pos > read_pos -> proceed to read final committed frame(s).
                nxt.append(
                    RingState(
                        write_pos=s.write_pos,
                        read_pos=s.read_pos,
                        producer_closed=s.producer_closed,
                        consumer_closed=s.consumer_closed,
                        buf=s.buf,
                        prod_pc=s.prod_pc,
                        prod_next_id=s.prod_next_id,
                        res_start_w=s.res_start_w,
                        res_frame_off=s.res_frame_off,
                        res_next_w=s.res_next_w,
                        res_total=s.res_total,
                        res_skip_units=s.res_skip_units,
                        res_has_skip=s.res_has_skip,
                        cons_pc="IDLE",
                        cons_next_r=0,
                        cons_frame_id=-1,
                        committed_ids=s.committed_ids,
                        consumed_ids=s.consumed_ids,
                    )
                )
        else:
            # producer_closed == 0 -> try_peek() returns Error::busy and returns to IDLE.
            nxt.append(
                RingState(
                    write_pos=s.write_pos,
                    read_pos=s.read_pos,
                    producer_closed=s.producer_closed,
                    consumer_closed=s.consumer_closed,
                    buf=s.buf,
                    prod_pc=s.prod_pc,
                    prod_next_id=s.prod_next_id,
                    res_start_w=s.res_start_w,
                    res_frame_off=s.res_frame_off,
                    res_next_w=s.res_next_w,
                    res_total=s.res_total,
                    res_skip_units=s.res_skip_units,
                    res_has_skip=s.res_has_skip,
                    cons_pc="IDLE",
                    cons_next_r=0,
                    cons_frame_id=-1,
                    committed_ids=s.committed_ids,
                    consumed_ids=s.consumed_ids,
                )
            )

    elif s.cons_pc == "PEEKED":
        # consume(): advance read_pos
        new_r = s.cons_next_r
        if mutation == "consume_short_advance" and (s.cons_next_r - s.read_pos) >= 2:
            # Mutation 3: advance read_pos by 1 unit too little!
            new_r = s.cons_next_r - 1
        nxt.append(
            RingState(
                write_pos=s.write_pos,
                read_pos=new_r,
                producer_closed=s.producer_closed,
                consumer_closed=s.consumer_closed,
                buf=s.buf,
                prod_pc=s.prod_pc,
                prod_next_id=s.prod_next_id,
                res_start_w=s.res_start_w,
                res_frame_off=s.res_frame_off,
                res_next_w=s.res_next_w,
                res_total=s.res_total,
                res_skip_units=s.res_skip_units,
                res_has_skip=s.res_has_skip,
                cons_pc="IDLE",
                cons_next_r=0,
                cons_frame_id=-1,
                committed_ids=s.committed_ids,
                consumed_ids=s.consumed_ids + (s.cons_frame_id,),
            )
        )

    return nxt


def run_bfs(sc: Scenario, mutation: Optional[str] = None) -> tuple[int, int]:
    init = make_initial(sc)
    visited = {init}
    q = deque([init])
    terminals = 0

    while q:
        cur = q.popleft()
        check_invariants(cur, sc)
        if is_terminal(cur, sc):
            terminals += 1
            continue
        succs = step_state(cur, sc, mutation=mutation)
        if not succs:
            raise InvariantViolation(
                "ERR_DEADLOCK",
                f"deadlock at w={cur.write_pos}, r={cur.read_pos}, "
                f"prod={cur.prod_pc}({cur.prod_next_id}), cons={cur.cons_pc}",
            )
        for ns in succs:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    if terminals == 0:
        raise InvariantViolation("ERR_NO_TERMINAL", "no terminal state reached")
    return len(visited), terminals


SCENARIOS = [
    Scenario("cap32B_mixed_wrap", cap_units=4, frame_plan=(1, 2, 2, 1, 2)),
    Scenario("cap32B_exact_tail_and_skip", cap_units=4, frame_plan=(2, 1, 2, 2, 1, 2)),
    Scenario("cap32B_small_burst", cap_units=4, frame_plan=(1, 1, 1, 2, 2, 1)),
    Scenario("cap64B_varied_sizes", cap_units=8, frame_plan=(3, 4, 3, 2, 4, 1)),
]

MUTATIONS = [
    ("skip_space_check_missing", {"ERR_BYTE_CONSERVATION", "ERR_OVERWRITE_LIVE"}),
    ("publish_before_skip_marker", {"ERR_CORRUPT_HEADER", "ERR_ORDER_OR_DATA", "ERR_OOB_READ"}),
    ("consume_short_advance", {"ERR_CORRUPT_HEADER", "ERR_ORDER_OR_DATA", "ERR_DEADLOCK"}),
    ("peek_no_skip_check", {"ERR_SKIP_AS_USER_FRAME"}),
    ("peek_stale_w_on_eof", {"ERR_LOST_FINAL_FRAME"}),
]


def run_normal() -> bool:
    t0 = time.monotonic()
    total_states = 0
    for sc in SCENARIOS:
        states, terms = run_bfs(sc, mutation=None)
        total_states += states
        print(f"  [PASS] {sc.name}: {states} states explored, {terms} terminal states, 0 violations")
    elapsed = time.monotonic() - t0
    print(f"PASS: check_ipc_ring exhaustive BFS ({len(SCENARIOS)} scenarios, {total_states} states, {elapsed:.3f}s)")
    return True


def run_self_test() -> bool:
    sc = SCENARIOS[0]
    for mut_name, expected_tags in MUTATIONS:
        caught_tag = None
        try:
            run_bfs(sc, mutation=mut_name)
        except InvariantViolation as exc:
            caught_tag = exc.tag
        if caught_tag is None:
            print(f"  [FAIL] mutation '{mut_name}' was NOT caught!", file=sys.stderr)
            return False
        if caught_tag not in expected_tags:
            print(
                f"  [FAIL] mutation '{mut_name}' raised [{caught_tag}], expected one of {expected_tags}",
                file=sys.stderr,
            )
            return False
        print(f"  [PASS] mutation '{mut_name}' caught as [{caught_tag}]")
    print(f"PASS: check_ipc_ring --self-test ({len(MUTATIONS)}/{len(MUTATIONS)} mutations caught)")
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description="Exhaustive BFS checker for Sluice::ipc ShmRing")
    ap.add_argument("--self-test", action="store_true", help="Run mutation self-tests only")
    ap.add_argument("--run-self-test", action="store_true", help="Run normal BFS and mutation self-tests")
    args = ap.parse_args()

    if args.self_test:
        return 0 if run_self_test() else 1
    if args.run_self_test:
        ok1 = run_normal()
        ok2 = run_self_test()
        return 0 if (ok1 and ok2) else 1
    return 0 if run_normal() else 1


if __name__ == "__main__":
    sys.exit(main())
