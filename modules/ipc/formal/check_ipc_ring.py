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
  6. Cross-process Linux futex Dekker wakeup handshake under ARMv8.3 LDAPR weak memory.
  7. Untrusted-peer SHM header/pointer corruption bounds (0 OOB, 0 u64 wrap, 0 hang).
  8. Linux 6.7+ IORING_OP_FUTEX_WAIT cross-process wakeup (Model E: non-private futex, Dekker, -EAGAIN, cancel, bidirectional arm_writable_wait).
  9. ShmSlabPool + ShmCreditLedger crash reclaim, ByteGate credit conservation & ABA guard (Model F).
 10. Win32 cross-process named auto-reset CreateEventW + Dekker waiter-bit interleaving (Model G: stale signal, commit-before/during-wait, EOF close).

Supports:
  - Default mode: exhaustive BFS across ring, futex Dekker, untrusted-header, epoch, uring_futex, uring_writable, win32_event, and slab models.
  - --self-test: runs 29 mandatory mutation probes and asserts exact [ERR_*] tags.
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


# =============================================================================
# Model 2: Cross-process Linux futex Dekker handshake (ARMv8.3 LDAPR weak model)
# =============================================================================
# Models ShmRing::commit()/close_producer() vs ShmRing::wait_readable()
# (and symmetrically consume()/close_consumer() vs wait_writable()):
#
#   Notifier:
#     N_STORE_DATA : write_pos.store(1, release)   [enters notifier store buffer]
#     N_FENCE      : atomic_thread_fence(seq_cst)  [drains notifier store buffer]
#     N_LOAD_WAKE  : seq = wake_seq.load(relaxed)  [if odd -> N_WAKE else N_DONE]
#     N_WAKE       : wake_seq_word() CAS odd->even + futex_wake
#     N_DONE
#
#   Waiter:
#     W_ARM_CAS    : arm_waiter_bit() CAS even->odd (or observes pre-armed odd)
#                    [under ARMv8.3 LDAPR, following acquire load in is_ready()
#                     may speculatively reorder before CASAL unless fenced!]
#     W_FENCE      : trailing atomic_thread_fence(seq_cst) [orders LDAPR after CASAL]
#     W_RECHECK    : is_ready() acquire load of write_pos
#                    [if True -> W_DONE; if False -> W_FUTEX_WAIT]
#     W_FUTEX_WAIT : kernel futex(FUTEX_WAIT, &wake_seq, armed_seq)
#                    [atomic check: if wake_seq != armed_seq -> EAGAIN -> W_DONE,
#                     else -> W_SLEEPING]
#     W_SLEEPING   : blocked in kernel until N_WAKE
#     W_DONE       : waiter observed data or was woken


@dataclass(**_DC_KW)
class DekkerState:
    notifier_pc: str        # N_STORE_DATA, N_FENCE, N_LOAD_WAKE, N_WAKE, N_DONE
    waiter_pc: str          # W_ARM_CAS, W_FENCE, W_RECHECK, W_FUTEX_WAIT, W_SLEEPING, W_DONE
    data_published: bool
    n_sb_pending: bool      # Notifier store buffer not yet globally visible
    wake_seq: int           # Actual coherent wake_seq (odd = armed, even = disarmed)
    wake_seq_vis: int       # wake_seq visible to notifier before waiter's trailing fence
    w_ldapr_reorder: bool   # True between W_ARM_CAS and W_FENCE (ARMv8.3 LDAPR window)
    armed_seq: int          # Value captured by arm_waiter_bit() for FUTEX_WAIT


def make_dekker_initial(pre_armed: bool) -> DekkerState:
    init_seq = 1 if pre_armed else 0
    return DekkerState(
        notifier_pc="N_STORE_DATA",
        waiter_pc="W_ARM_CAS",
        data_published=False,
        n_sb_pending=False,
        wake_seq=init_seq,
        wake_seq_vis=init_seq,
        w_ldapr_reorder=False,
        armed_seq=0,
    )


def check_dekker_invariants(s: DekkerState) -> None:
    if s.notifier_pc == "N_DONE" and s.waiter_pc == "W_SLEEPING":
        raise InvariantViolation(
            "ERR_LOST_WAKEUP",
            f"waiter permanently asleep in futex_wait after notifier finished: "
            f"wake_seq={s.wake_seq}, armed_seq={s.armed_seq}, data={s.data_published}",
        )


def is_dekker_terminal(s: DekkerState) -> bool:
    return s.notifier_pc == "N_DONE" and s.waiter_pc == "W_DONE"


def step_dekker(s: DekkerState, mutation: Optional[str] = None) -> list[DekkerState]:
    nxt: list[DekkerState] = []

    # Spontaneous hardware store-buffer drain / cache propagation
    if s.n_sb_pending:
        nxt.append(
            DekkerState(
                notifier_pc=s.notifier_pc,
                waiter_pc=s.waiter_pc,
                data_published=s.data_published,
                n_sb_pending=False,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq_vis,
                w_ldapr_reorder=s.w_ldapr_reorder,
                armed_seq=s.armed_seq,
            )
        )
    if s.wake_seq_vis != s.wake_seq:
        nxt.append(
            DekkerState(
                notifier_pc=s.notifier_pc,
                waiter_pc=s.waiter_pc,
                data_published=s.data_published,
                n_sb_pending=s.n_sb_pending,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq,
                w_ldapr_reorder=s.w_ldapr_reorder,
                armed_seq=s.armed_seq,
            )
        )

    # ---- Notifier transitions ----
    if s.notifier_pc == "N_STORE_DATA":
        # write_pos.store(1, release)
        next_pc = "N_LOAD_WAKE" if mutation == "dekker_omit_notifier_fence" else "N_FENCE"
        nxt.append(
            DekkerState(
                notifier_pc=next_pc,
                waiter_pc=s.waiter_pc,
                data_published=True,
                n_sb_pending=True,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq_vis,
                w_ldapr_reorder=s.w_ldapr_reorder,
                armed_seq=s.armed_seq,
            )
        )
    elif s.notifier_pc == "N_FENCE":
        # std::atomic_thread_fence(seq_cst): drains notifier store buffer
        nxt.append(
            DekkerState(
                notifier_pc="N_LOAD_WAKE",
                waiter_pc=s.waiter_pc,
                data_published=s.data_published,
                n_sb_pending=False,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq_vis,
                w_ldapr_reorder=s.w_ldapr_reorder,
                armed_seq=s.armed_seq,
            )
        )
    elif s.notifier_pc == "N_LOAD_WAKE":
        # wake_seq.load(relaxed): observes wake_seq_vis (may lag if waiter hasn't fenced)
        observed_seq = s.wake_seq_vis
        next_pc = "N_WAKE" if (observed_seq & 1) != 0 else "N_DONE"
        nxt.append(
            DekkerState(
                notifier_pc=next_pc,
                waiter_pc=s.waiter_pc,
                data_published=s.data_published,
                n_sb_pending=s.n_sb_pending,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq_vis,
                w_ldapr_reorder=s.w_ldapr_reorder,
                armed_seq=s.armed_seq,
            )
        )
    elif s.notifier_pc == "N_WAKE":
        # wake_seq_word(): CAS odd -> even + futex_wake
        if mutation == "dekker_wake_no_seq_bump":
            # Mutation: futex_wake without incrementing wake_seq!
            # If waiter is already sleeping, it wakes; if waiter hasn't called
            # futex_wait yet, wake_seq remains == armed_seq and waiter sleeps forever!
            new_w_pc = "W_DONE" if s.waiter_pc == "W_SLEEPING" else s.waiter_pc
            nxt.append(
                DekkerState(
                    notifier_pc="N_DONE",
                    waiter_pc=new_w_pc,
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq,
                    w_ldapr_reorder=s.w_ldapr_reorder,
                    armed_seq=s.armed_seq,
                )
            )
        else:
            new_seq = s.wake_seq + 1 if (s.wake_seq & 1) != 0 else s.wake_seq
            new_w_pc = "W_DONE" if s.waiter_pc == "W_SLEEPING" else s.waiter_pc
            nxt.append(
                DekkerState(
                    notifier_pc="N_DONE",
                    waiter_pc=new_w_pc,
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=new_seq,
                    wake_seq_vis=new_seq,
                    w_ldapr_reorder=s.w_ldapr_reorder,
                    armed_seq=s.armed_seq,
                )
            )

    # ---- Waiter transitions ----
    if s.waiter_pc == "W_ARM_CAS":
        # arm_waiter_bit(): if even, CAS even -> odd; if already odd, keep odd.
        if (s.wake_seq & 1) == 0:
            armed = s.wake_seq + 1
            new_vis = s.wake_seq_vis  # Not yet forced visible before trailing fence
        else:
            armed = s.wake_seq
            new_vis = s.wake_seq_vis
        if mutation == "dekker_omit_waiter_trailing_fence":
            # RB-2 / ARMv8.3 LDAPR mutation: skip trailing fence(seq_cst) after CAS!
            next_w_pc = "W_RECHECK"
        elif mutation == "dekker_omit_recheck_after_arm":
            next_w_pc = "W_FUTEX_WAIT"
        else:
            next_w_pc = "W_FENCE"
        nxt.append(
            DekkerState(
                notifier_pc=s.notifier_pc,
                waiter_pc=next_w_pc,
                data_published=s.data_published,
                n_sb_pending=s.n_sb_pending,
                wake_seq=armed,
                wake_seq_vis=new_vis,
                w_ldapr_reorder=True,
                armed_seq=armed,
            )
        )
    elif s.waiter_pc == "W_FENCE":
        # Portable trailing fence(seq_cst): closes ARMv8.3 LDAPR reordering window
        # and makes wake_seq globally visible before W_RECHECK.
        nxt.append(
            DekkerState(
                notifier_pc=s.notifier_pc,
                waiter_pc="W_RECHECK",
                data_published=s.data_published,
                n_sb_pending=s.n_sb_pending,
                wake_seq=s.wake_seq,
                wake_seq_vis=s.wake_seq,
                w_ldapr_reorder=False,
                armed_seq=s.armed_seq,
            )
        )
    elif s.waiter_pc == "W_RECHECK":
        # is_ready(): acquire load of write_pos
        if not s.data_published:
            can_see_true, can_see_false = False, True
        elif s.n_sb_pending or s.w_ldapr_reorder:
            # Weak memory: store buffer not drained or ARMv8.3 LDAPR reordered before CAS
            can_see_true, can_see_false = True, True
        else:
            # Fence-to-fence seq_cst total order guarantees visibility of data_published
            can_see_true, can_see_false = True, False

        if can_see_true:
            nxt.append(
                DekkerState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc="W_DONE",
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    w_ldapr_reorder=False,
                    armed_seq=s.armed_seq,
                )
            )
        if can_see_false:
            nxt.append(
                DekkerState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc="W_FUTEX_WAIT",
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    w_ldapr_reorder=s.w_ldapr_reorder,
                    armed_seq=s.armed_seq,
                )
            )
    elif s.waiter_pc == "W_FUTEX_WAIT":
        # Kernel syscall implies full barrier and atomically compares wake_seq == armed_seq
        if s.wake_seq != s.armed_seq:
            # EAGAIN: wake_seq already bumped by notifier -> re-check & complete
            nxt.append(
                DekkerState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc="W_DONE",
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq,
                    w_ldapr_reorder=False,
                    armed_seq=s.armed_seq,
                )
            )
        else:
            nxt.append(
                DekkerState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc="W_SLEEPING",
                    data_published=s.data_published,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq,
                    w_ldapr_reorder=False,
                    armed_seq=s.armed_seq,
                )
            )

    return nxt


def run_dekker_bfs(pre_armed: bool, mutation: Optional[str] = None) -> tuple[int, int]:
    init = make_dekker_initial(pre_armed=pre_armed)
    visited = {init}
    q = deque([init])
    terminals = 0

    while q:
        cur = q.popleft()
        check_dekker_invariants(cur)
        if is_dekker_terminal(cur):
            terminals += 1
            continue
        succs = step_dekker(cur, mutation=mutation)
        if not succs:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"deadlock/lost-wakeup at notifier={cur.notifier_pc}, waiter={cur.waiter_pc}",
            )
        for ns in succs:
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    if terminals == 0:
        raise InvariantViolation("ERR_NO_TERMINAL", "no dekker terminal state reached")
    return len(visited), terminals


# =============================================================================
# Model 3: Untrusted-peer corrupted SHM header & pointer boundary model
# =============================================================================
# Exhaustively validates ShmRing::try_reserve() and ShmRing::try_peek() against
# adversarial shared-memory pointer & frame header corruption:
#   - write_pos < read_pos, (write_pos - read_pos) > capacity
#   - non-8B-aligned write_pos or read_pos
#   - near-UINT64_MAX wraparound (w > UINT64_MAX - capacity)
#   - invalid kFrameFlagSkipWrap length (!= tail or > avail)
#   - double consecutive skip markers or trailing skip without frame
#   - regular frame exceeding tail or avail (including 32-bit max payload_len)

U64_MAX = (1 << 64) - 1
U32_MAX = (1 << 32) - 1
FRAME_HDR_BYTES = 8
FLAG_SKIP_WRAP = 1


def aligned_frame_total_bytes(payload_len: int) -> int:
    return FRAME_HDR_BYTES + ((payload_len + 7) & ~7)


@dataclass(**_DC_KW)
class UntrustedCase:
    name: str
    op: str                  # "reserve" or "peek"
    cap: int                 # power-of-two bytes (e.g. 64)
    w: int
    r: int
    req_len: int = 0
    # For peek: tuple of up to 3 (frame_flags, payload_len) headers seen on successive attempts
    hdrs: Tuple[Tuple[int, int], ...] = ()
    must_reject: bool = True


def eval_untrusted_reserve(case: UntrustedCase, mutation: Optional[str] = None) -> str:
    cap = case.cap
    mask = cap - 1
    w, r = case.w, case.r
    total = aligned_frame_total_bytes(case.req_len)
    if total > cap // 2:
        return "INVALID_ARG"

    bad_order = w < r or (w - r) > cap
    bad_align = ((w & 7) != 0 or (r & 7) != 0) if mutation != "untrusted_omit_align_check" else False
    bad_wrap = (w > (U64_MAX - cap)) if mutation != "untrusted_omit_u64_wrap_guard" else False

    if bad_order or bad_align or bad_wrap:
        return "INTERNAL"

    offset = w & mask
    tail = cap - offset
    free_bytes = cap - (w - r)
    if total <= tail:
        if free_bytes < total:
            return "BUSY"
        frame_off = offset
        next_w = w + total
        payload_off = frame_off + FRAME_HDR_BYTES
    else:
        skip_bytes = tail
        if free_bytes < skip_bytes + total:
            return "BUSY"
        frame_off = 0
        next_w = w + skip_bytes + total
        payload_off = FRAME_HDR_BYTES

    if next_w > U64_MAX:
        raise InvariantViolation(
            "ERR_U64_OVERFLOW",
            f"case '{case.name}': next_write_pos={next_w} overflows uint64_t",
        )
    if payload_off < 0 or payload_off + case.req_len > cap:
        raise InvariantViolation(
            "ERR_OOB_ACCESS",
            f"case '{case.name}': payload [{payload_off}, {payload_off + case.req_len}) OOB cap={cap}",
        )
    if case.must_reject:
        raise InvariantViolation(
            "ERR_CORRUPT_ACCEPTED",
            f"case '{case.name}': corrupted reserve state accepted as OK",
        )
    return "OK"


def eval_untrusted_peek(case: UntrustedCase, mutation: Optional[str] = None) -> str:
    cap = case.cap
    mask = cap - 1
    w, r = case.w, case.r

    bad_order = w < r or (w - r) > cap
    bad_align = ((w & 7) != 0 or (r & 7) != 0) if mutation != "untrusted_omit_align_check" else False
    if bad_order or bad_align:
        return "INTERNAL"

    cur_r = r
    for attempt in range(2):
        if cur_r == w:
            if attempt > 0 and mutation != "untrusted_omit_trailing_skip_check":
                return "INTERNAL"
            return "BUSY"
        avail = w - cur_r
        if avail < FRAME_HDR_BYTES:
            return "INTERNAL"
        off = cur_r & mask
        tail = cap - off
        if off + FRAME_HDR_BYTES > cap:
            raise InvariantViolation(
                "ERR_OOB_ACCESS",
                f"case '{case.name}': FrameHeader read [{off}, {off + FRAME_HDR_BYTES}) OOB cap={cap}",
            )
        fh_flags, fh_len = case.hdrs[min(attempt, len(case.hdrs) - 1)] if case.hdrs else (0, 0)
        if (fh_flags & FLAG_SKIP_WRAP) != 0:
            if attempt > 0:
                return "INTERNAL"
            skip_total = FRAME_HDR_BYTES + fh_len
            bad_skip_tail = (skip_total != tail) if mutation != "untrusted_omit_skip_tail_check" else False
            if bad_skip_tail or skip_total > avail:
                return "INTERNAL"
            cur_r += skip_total
            continue

        total = aligned_frame_total_bytes(fh_len)
        if total > tail or total > avail:
            return "INTERNAL"
        payload_off = off + FRAME_HDR_BYTES
        if payload_off + fh_len > cap:
            raise InvariantViolation(
                "ERR_OOB_ACCESS",
                f"case '{case.name}': peek payload [{payload_off}, {payload_off + fh_len}) OOB cap={cap}",
            )
        if cur_r + total > U64_MAX:
            raise InvariantViolation(
                "ERR_U64_OVERFLOW",
                f"case '{case.name}': next_read_pos overflows uint64_t",
            )
        if case.must_reject:
            raise InvariantViolation(
                "ERR_CORRUPT_ACCEPTED",
                f"case '{case.name}': corrupted peek state accepted as OK",
            )
        return "OK"
    return "INTERNAL"


def build_untrusted_cases() -> list[UntrustedCase]:
    cap = 64
    return [
        # Pointer corruption on reserve & peek
        UntrustedCase("res_w_lt_r", "reserve", cap, w=16, r=32, req_len=8),
        UntrustedCase("res_diff_gt_cap", "reserve", cap, w=cap + 8, r=0, req_len=8),
        UntrustedCase("res_unaligned_w", "reserve", cap, w=13, r=8, req_len=8),
        UntrustedCase("res_unaligned_r", "reserve", cap, w=16, r=5, req_len=8),
        UntrustedCase("res_near_u64_max_exact", "reserve", cap, w=U64_MAX - 7, r=U64_MAX - 7, req_len=8),
        UntrustedCase("res_near_u64_max_wrap_skip", "reserve", cap, w=U64_MAX - cap + 8, r=U64_MAX - cap + 8, req_len=16),
        UntrustedCase("peek_w_lt_r", "peek", cap, w=8, r=24, hdrs=((0, 0),)),
        UntrustedCase("peek_diff_gt_cap", "peek", cap, w=cap + 16, r=0, hdrs=((0, 0),)),
        UntrustedCase("peek_unaligned_w", "peek", cap, w=21, r=8, hdrs=((0, 0),)),
        UntrustedCase("peek_unaligned_r_tail_oob", "peek", cap, w=64, r=61, hdrs=((0, 0),)),
        # Frame / skip-marker corruption on peek
        UntrustedCase("peek_skip_too_short", "peek", cap, w=64, r=40, hdrs=((FLAG_SKIP_WRAP, 8), (0, 0))),
        UntrustedCase("peek_skip_too_long", "peek", cap, w=64, r=40, hdrs=((FLAG_SKIP_WRAP, 32), (0, 0))),
        UntrustedCase("peek_skip_gt_avail", "peek", cap, w=56, r=40, hdrs=((FLAG_SKIP_WRAP, 16), (0, 0))),
        UntrustedCase("peek_skip_trailing_empty", "peek", cap, w=64, r=48, hdrs=((FLAG_SKIP_WRAP, 8),)),
        UntrustedCase("peek_double_skip", "peek", cap, w=112, r=56, hdrs=((FLAG_SKIP_WRAP, 0), (FLAG_SKIP_WRAP, 56))),
        UntrustedCase("peek_frame_gt_tail", "peek", cap, w=80, r=48, hdrs=((0, 24),)),
        UntrustedCase("peek_frame_gt_avail", "peek", cap, w=24, r=8, hdrs=((0, 24),)),
        UntrustedCase("peek_frame_u32_max", "peek", cap, w=32, r=0, hdrs=((0, U32_MAX),)),
        # Valid boundary controls (must succeed cleanly, 0 violations)
        UntrustedCase("valid_reserve_wrap", "reserve", cap, w=56, r=32, req_len=16, must_reject=False),
        UntrustedCase("valid_peek_skip_then_frame", "peek", cap, w=80, r=48, hdrs=((FLAG_SKIP_WRAP, 8), (0, 8)), must_reject=False),
    ]


def run_untrusted_model(mutation: Optional[str] = None) -> int:
    cases = build_untrusted_cases()
    for c in cases:
        res = eval_untrusted_reserve(c, mutation=mutation) if c.op == "reserve" else eval_untrusted_peek(c, mutation=mutation)
        if c.must_reject and res != "INTERNAL":
            raise InvariantViolation(
                "ERR_CORRUPT_ACCEPTED",
                f"case '{c.name}': expected INTERNAL, got {res}",
            )
        if not c.must_reject and res != "OK":
            raise InvariantViolation(
                "ERR_VALID_REJECTED",
                f"case '{c.name}': expected OK, got {res}",
            )
    return len(cases)


SCENARIOS = [
    Scenario("cap32B_mixed_wrap", cap_units=4, frame_plan=(1, 2, 2, 1, 2)),
    Scenario("cap32B_exact_tail_and_skip", cap_units=4, frame_plan=(2, 1, 2, 2, 1, 2)),
    Scenario("cap32B_small_burst", cap_units=4, frame_plan=(1, 1, 1, 2, 2, 1)),
    Scenario("cap64B_varied_sizes", cap_units=8, frame_plan=(3, 4, 3, 2, 4, 1)),
]

MUTATIONS = [
    ("ring", "skip_space_check_missing", {"ERR_BYTE_CONSERVATION", "ERR_OVERWRITE_LIVE"}),
    ("ring", "publish_before_skip_marker", {"ERR_CORRUPT_HEADER", "ERR_ORDER_OR_DATA", "ERR_OOB_READ"}),
    ("ring", "consume_short_advance", {"ERR_CORRUPT_HEADER", "ERR_ORDER_OR_DATA", "ERR_DEADLOCK"}),
    ("ring", "peek_no_skip_check", {"ERR_SKIP_AS_USER_FRAME"}),
    ("ring", "peek_stale_w_on_eof", {"ERR_LOST_FINAL_FRAME"}),
    ("dekker", "dekker_omit_waiter_trailing_fence", {"ERR_LOST_WAKEUP"}),
    ("dekker", "dekker_omit_notifier_fence", {"ERR_LOST_WAKEUP"}),
    ("dekker", "dekker_omit_recheck_after_arm", {"ERR_LOST_WAKEUP"}),
    ("dekker", "dekker_wake_no_seq_bump", {"ERR_LOST_WAKEUP"}),
    ("untrusted", "untrusted_omit_u64_wrap_guard", {"ERR_U64_OVERFLOW", "ERR_CORRUPT_ACCEPTED"}),
    ("untrusted", "untrusted_omit_align_check", {"ERR_OOB_ACCESS", "ERR_CORRUPT_ACCEPTED"}),
    ("untrusted", "untrusted_omit_skip_tail_check", {"ERR_OOB_ACCESS", "ERR_CORRUPT_ACCEPTED"}),
    ("untrusted", "untrusted_omit_trailing_skip_check", {"ERR_CORRUPT_ACCEPTED"}),
    ("epoch", "epoch_reset_omit_clear_liveness", {"ERR_STALE_LIVENESS_AFTER_RESET"}),
    ("epoch", "epoch_reset_no_gen_bump", {"ERR_EPOCH_ABA"}),
    ("uring_futex", "uring_futex_private_flag", {"ERR_FUTEX2_PRIVATE_FORBIDDEN"}),
    ("uring_futex", "uring_futex_omit_eagain_recheck", {"ERR_EAGAIN_LOST_WAKEUP"}),
    ("uring_futex", "uring_futex_omit_dekker_fence", {"ERR_LOST_WAKEUP"}),
    ("uring_futex", "uring_futex_cancel_leak", {"ERR_CANCEL_INFLIGHT_LEAK"}),
    ("slab", "slab_reclaim_no_gen_bump", {"ERR_SLAB_ABA_UAF"}),
    ("slab", "slab_reclaim_leak_credit", {"ERR_CREDIT_LEAK"}),
    ("slab", "slab_release_double_free", {"ERR_DOUBLE_FREE"}),
    ("slab", "slab_resolve_ignore_gen", {"ERR_SLAB_ABA_UAF"}),
    ("slab", "slab_reclaim_wrong_owner", {"ERR_LIVE_OWNER_CLOBBERED"}),
    ("slab", "slab_broadcast_ref_leak", {"ERR_REFCOUNT_LEAK"}),
    ("uring_writable", "uring_writable_private_flag", {"ERR_FUTEX2_PRIVATE_FORBIDDEN"}),
    ("uring_writable", "uring_writable_omit_eagain_recheck", {"ERR_EAGAIN_LOST_WAKEUP"}),
    ("win32_event", "win32_event_omit_post_arm_recheck", {"ERR_LOST_WAKEUP"}),
    ("win32_event", "win32_event_omit_notifier_fence", {"ERR_LOST_WAKEUP"}),
]


@dataclass(**_DC_KW)
class EpochLivenessState:
    epoch: int
    reset_gen: int
    prod_pid: int
    cons_pid: int
    liveness_flags: int  # bit0=prod_reg, bit1=cons_reg, bit2=prod_dead, bit3=cons_dead
    prod_closed: bool
    cons_closed: bool
    has_unread: bool
    phase: int  # 0=init, 1=active, 2=crashed_marked, 3=reset_done, 4=reused_done


def run_epoch_liveness_bfs(mutation: Optional[str] = None) -> Tuple[int, int]:
    init = EpochLivenessState(
        epoch=1,
        reset_gen=0,
        prod_pid=0,
        cons_pid=0,
        liveness_flags=0,
        prod_closed=False,
        cons_closed=False,
        has_unread=False,
        phase=0,
    )
    q: deque[EpochLivenessState] = deque([init])
    seen: set[EpochLivenessState] = {init}
    terminals = 0

    while q:
        s = q.popleft()
        if s.phase == 3:
            if s.liveness_flags != 0 or s.prod_pid != 0 or s.cons_pid != 0:
                raise InvariantViolation(
                    "ERR_STALE_LIVENESS_AFTER_RESET",
                    f"stale Line 3 metadata after reset_epoch: flags={s.liveness_flags}, pids=({s.prod_pid},{s.cons_pid})",
                )
            if s.epoch < 2 or s.reset_gen < 1:
                raise InvariantViolation(
                    "ERR_EPOCH_ABA",
                    f"epoch/reset_gen did not advance: epoch={s.epoch}, reset_gen={s.reset_gen}",
                )
            if s.prod_closed or s.cons_closed or s.has_unread:
                raise InvariantViolation(
                    "ERR_STALE_RING_AFTER_RESET",
                    "ring pointers or closed flags not cleared on reset_epoch",
                )

        if s.phase == 4:
            terminals += 1
            continue

        nxt: list[EpochLivenessState] = []
        if s.phase == 0:
            # Register producer & consumer peers, commit optional frame
            for unread in (False, True):
                nxt.append(
                    EpochLivenessState(
                        epoch=s.epoch,
                        reset_gen=s.reset_gen,
                        prod_pid=101,
                        cons_pid=202,
                        liveness_flags=0x3,
                        prod_closed=False,
                        cons_closed=False,
                        has_unread=unread,
                        phase=1,
                    )
                )
        elif s.phase == 1:
            # Either producer or consumer crashes -> mark_peer_dead sets dead bit + closed bit
            nxt.append(
                EpochLivenessState(
                    epoch=s.epoch,
                    reset_gen=s.reset_gen,
                    prod_pid=s.prod_pid,
                    cons_pid=s.cons_pid,
                    liveness_flags=s.liveness_flags | 0x4,
                    prod_closed=True,
                    cons_closed=s.cons_closed,
                    has_unread=s.has_unread,
                    phase=2,
                )
            )
            nxt.append(
                EpochLivenessState(
                    epoch=s.epoch,
                    reset_gen=s.reset_gen,
                    prod_pid=s.prod_pid,
                    cons_pid=s.cons_pid,
                    liveness_flags=s.liveness_flags | 0x8,
                    prod_closed=s.prod_closed,
                    cons_closed=True,
                    has_unread=s.has_unread,
                    phase=2,
                )
            )
        elif s.phase == 2:
            # Quiesced reset_epoch()
            new_flags = s.liveness_flags if mutation == "epoch_reset_omit_clear_liveness" else 0
            new_ppid = s.prod_pid if mutation == "epoch_reset_omit_clear_liveness" else 0
            new_cpid = s.cons_pid if mutation == "epoch_reset_omit_clear_liveness" else 0
            new_ep = s.epoch if mutation == "epoch_reset_no_gen_bump" else (s.epoch + 1)
            new_rg = s.reset_gen if mutation == "epoch_reset_no_gen_bump" else (s.reset_gen + 1)
            nxt.append(
                EpochLivenessState(
                    epoch=new_ep,
                    reset_gen=new_rg,
                    prod_pid=new_ppid,
                    cons_pid=new_cpid,
                    liveness_flags=new_flags,
                    prod_closed=False,
                    cons_closed=False,
                    has_unread=False,
                    phase=3,
                )
            )
        elif s.phase == 3:
            # New epoch reuse with fresh PIDs
            nxt.append(
                EpochLivenessState(
                    epoch=s.epoch,
                    reset_gen=s.reset_gen,
                    prod_pid=303,
                    cons_pid=404,
                    liveness_flags=0x3,
                    prod_closed=False,
                    cons_closed=False,
                    has_unread=False,
                    phase=4,
                )
            )

        for ns in nxt:
            if ns not in seen:
                seen.add(ns)
                q.append(ns)

    if terminals == 0:
        raise InvariantViolation("ERR_DEADLOCK", "epoch liveness BFS reached 0 terminals")
    return len(seen), terminals


# =============================================================================
# Model E: Contract A — Linux 6.7+ IORING_OP_FUTEX_WAIT Cross-Process Wakeup
# =============================================================================

FUTEX2_SIZE_U32 = 0x02
FUTEX2_PRIVATE = 0x80


@dataclass(**_DC_KW)
class UringFutexState:
    # Shared ring & futex word
    has_data: bool
    prod_closed: bool
    wake_seq: int            # even = idle, odd = waiter armed
    # Waiter (NetLoop / io_uring SQE) state
    # "IDLE", "ARMED", "RECHECKED", "SQE_SUBMITTED", "WOKEN", "CANCELLED"
    waiter_pc: str
    armed_val: int
    sqe_flags: int
    sqe_inflight: bool
    # Producer state: "IDLE", "PUBLISHED", "DONE"
    prod_pc: str
    # Cancel requested by NetLoop teardown
    cancel_req: bool


def run_uring_futex_bfs(mutation: Optional[str] = None) -> Tuple[int, int]:
    init = UringFutexState(
        has_data=False,
        prod_closed=False,
        wake_seq=0,
        waiter_pc="IDLE",
        armed_val=0,
        sqe_flags=0,
        sqe_inflight=False,
        prod_pc="IDLE",
        cancel_req=False,
    )
    q: deque[UringFutexState] = deque([init])
    seen: set[UringFutexState] = {init}
    terminals = 0

    while q:
        s = q.popleft()

        # Invariant E1: Cross-process shared memory MUST NEVER use FUTEX2_PRIVATE
        if s.sqe_inflight and (s.sqe_flags & FUTEX2_PRIVATE) != 0:
            raise InvariantViolation(
                "ERR_FUTEX2_PRIVATE_FORBIDDEN",
                f"IORING_OP_FUTEX_WAIT submitted with FUTEX2_PRIVATE (flags=0x{s.sqe_flags:x})",
            )

        # Invariant E1b: Producer already finished publish + wake check while SQE sleeps
        if s.prod_pc == "DONE" and s.waiter_pc == "SQE_SUBMITTED" and s.sqe_inflight:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"SQE blocked after producer DONE (data={s.has_data}, closed={s.prod_closed}, "
                f"seq={s.wake_seq}, armed={s.armed_val})",
            )

        # Invariant E2: Terminal / deadlock detection
        is_term = (
            s.waiter_pc in ("WOKEN", "CANCELLED")
            and not s.sqe_inflight
            and (s.prod_pc == "DONE" or s.waiter_pc == "CANCELLED")
        )
        if is_term:
            terminals += 1
            continue

        nxt: list[UringFutexState] = []

        # ---- Waiter transitions ----
        if s.waiter_pc == "IDLE":
            # Arm odd waiter bit on producer_wake_seq
            new_seq = s.wake_seq if (s.wake_seq & 1) else (s.wake_seq + 1)
            nxt.append(
                UringFutexState(
                    has_data=s.has_data,
                    prod_closed=s.prod_closed,
                    wake_seq=new_seq,
                    waiter_pc="ARMED",
                    armed_val=new_seq,
                    sqe_flags=0,
                    sqe_inflight=False,
                    prod_pc=s.prod_pc,
                    cancel_req=s.cancel_req,
                )
            )

        elif s.waiter_pc == "ARMED":
            # Dekker recheck after seq_cst fence
            if mutation == "uring_futex_omit_dekker_fence":
                # Weak memory: misses already-published data and submits SQE blindly
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc="RECHECKED",
                        armed_val=s.armed_val,
                        sqe_flags=0,
                        sqe_inflight=False,
                        prod_pc=s.prod_pc,
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                if s.has_data or s.prod_closed:
                    nxt.append(
                        UringFutexState(
                            has_data=s.has_data,
                            prod_closed=s.prod_closed,
                            wake_seq=s.wake_seq,
                            waiter_pc="WOKEN",
                            armed_val=s.armed_val,
                            sqe_flags=0,
                            sqe_inflight=False,
                            prod_pc=s.prod_pc,
                            cancel_req=s.cancel_req,
                        )
                    )
                else:
                    nxt.append(
                        UringFutexState(
                            has_data=s.has_data,
                            prod_closed=s.prod_closed,
                            wake_seq=s.wake_seq,
                            waiter_pc="RECHECKED",
                            armed_val=s.armed_val,
                            sqe_flags=0,
                            sqe_inflight=False,
                            prod_pc=s.prod_pc,
                            cancel_req=s.cancel_req,
                        )
                    )

        elif s.waiter_pc == "RECHECKED":
            flags = (
                (FUTEX2_SIZE_U32 | FUTEX2_PRIVATE)
                if mutation == "uring_futex_private_flag"
                else FUTEX2_SIZE_U32
            )
            # Kernel evaluates futex_word == armed_val atomically
            if s.wake_seq != s.armed_val:
                # Kernel returns -EAGAIN immediately!
                if mutation == "uring_futex_omit_eagain_recheck":
                    raise InvariantViolation(
                        "ERR_EAGAIN_LOST_WAKEUP",
                        "SQE returned -EAGAIN without re-checking ring readiness",
                    )
                # Proper handler re-checks ring and wakes immediately
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc="WOKEN",
                        armed_val=s.armed_val,
                        sqe_flags=flags,
                        sqe_inflight=False,
                        prod_pc=s.prod_pc,
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc="SQE_SUBMITTED",
                        armed_val=s.armed_val,
                        sqe_flags=flags,
                        sqe_inflight=True,
                        prod_pc=s.prod_pc,
                        cancel_req=s.cancel_req,
                    )
                )

        elif s.waiter_pc == "SQE_SUBMITTED":
            # Optional NetLoop async cancel path
            if not s.cancel_req:
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc="CANCELLED",
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=(mutation == "uring_futex_cancel_leak"),
                        prod_pc=s.prod_pc,
                        cancel_req=True,
                    )
                )

        # ---- Producer transitions ----
        if s.prod_pc == "IDLE":
            # Producer commits a frame or closes
            for do_close in (False, True):
                nxt.append(
                    UringFutexState(
                        has_data=(not do_close) or s.has_data,
                        prod_closed=do_close or s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc=s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=s.sqe_inflight,
                        prod_pc="PUBLISHED",
                        cancel_req=s.cancel_req,
                    )
                )
        elif s.prod_pc == "PUBLISHED":
            # Producer checks wake_seq & 1 after seq_cst fence and issues FUTEX_WAKE
            if (s.wake_seq & 1) != 0:
                new_seq = s.wake_seq + 1
                woke = s.waiter_pc == "SQE_SUBMITTED"
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=new_seq,
                        waiter_pc="WOKEN" if woke else s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=False if woke else s.sqe_inflight,
                        prod_pc="DONE",
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                nxt.append(
                    UringFutexState(
                        has_data=s.has_data,
                        prod_closed=s.prod_closed,
                        wake_seq=s.wake_seq,
                        waiter_pc=s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=s.sqe_inflight,
                        prod_pc="DONE",
                        cancel_req=s.cancel_req,
                    )
                )

        if not nxt:
            if s.sqe_inflight:
                if s.waiter_pc == "CANCELLED":
                    raise InvariantViolation(
                        "ERR_CANCEL_INFLIGHT_LEAK",
                        "Cancelled IORING_OP_FUTEX_WAIT left sqe_inflight=True",
                    )
                raise InvariantViolation(
                    "ERR_LOST_WAKEUP",
                    f"Deadlock: producer DONE (data={s.has_data}, closed={s.prod_closed}) "
                    f"while SQE remains blocked (seq={s.wake_seq}, armed={s.armed_val})",
                )
            raise InvariantViolation("ERR_STUCK", f"No transitions from {s}")

        for ns in nxt:
            if ns not in seen:
                seen.add(ns)
                q.append(ns)

    return len(seen), terminals


# =============================================================================
# Model E2: Bidirectional ShmRingNetBridge::arm_writable_wait (consumer_wake_seq)
# =============================================================================


@dataclass(**_DC_KW)
class UringWritableState:
    has_space: bool
    cons_closed: bool
    cons_wake_seq: int       # even = idle, odd = producer waiter armed
    waiter_pc: str           # "IDLE", "ARMED", "RECHECKED", "SQE_SUBMITTED", "WOKEN", "CANCELLED"
    armed_val: int
    sqe_flags: int
    sqe_inflight: bool
    cons_pc: str             # "IDLE", "CONSUMED_OR_CLOSED", "DONE"
    cancel_req: bool


def run_uring_writable_bfs(mutation: Optional[str] = None) -> Tuple[int, int]:
    init = UringWritableState(
        has_space=False,
        cons_closed=False,
        cons_wake_seq=0,
        waiter_pc="IDLE",
        armed_val=0,
        sqe_flags=0,
        sqe_inflight=False,
        cons_pc="IDLE",
        cancel_req=False,
    )
    q: deque[UringWritableState] = deque([init])
    seen: set[UringWritableState] = {init}
    terminals = 0

    while q:
        s = q.popleft()

        if s.sqe_inflight and (s.sqe_flags & FUTEX2_PRIVATE) != 0:
            raise InvariantViolation(
                "ERR_FUTEX2_PRIVATE_FORBIDDEN",
                f"arm_writable_wait submitted with FUTEX2_PRIVATE (flags=0x{s.sqe_flags:x})",
            )

        if s.cons_pc == "DONE" and s.waiter_pc == "SQE_SUBMITTED" and s.sqe_inflight:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"arm_writable_wait SQE blocked after consumer DONE (space={s.has_space}, "
                f"closed={s.cons_closed}, seq={s.cons_wake_seq}, armed={s.armed_val})",
            )

        is_term = (
            s.waiter_pc in ("WOKEN", "CANCELLED")
            and not s.sqe_inflight
            and (s.cons_pc == "DONE" or s.waiter_pc == "CANCELLED")
        )
        if is_term:
            terminals += 1
            continue

        nxt: list[UringWritableState] = []

        if s.waiter_pc == "IDLE":
            new_seq = s.cons_wake_seq if (s.cons_wake_seq & 1) else (s.cons_wake_seq + 1)
            nxt.append(
                UringWritableState(
                    has_space=s.has_space,
                    cons_closed=s.cons_closed,
                    cons_wake_seq=new_seq,
                    waiter_pc="ARMED",
                    armed_val=new_seq,
                    sqe_flags=0,
                    sqe_inflight=False,
                    cons_pc=s.cons_pc,
                    cancel_req=s.cancel_req,
                )
            )
        elif s.waiter_pc == "ARMED":
            if s.has_space or s.cons_closed:
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc="WOKEN",
                        armed_val=s.armed_val,
                        sqe_flags=0,
                        sqe_inflight=False,
                        cons_pc=s.cons_pc,
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc="RECHECKED",
                        armed_val=s.armed_val,
                        sqe_flags=0,
                        sqe_inflight=False,
                        cons_pc=s.cons_pc,
                        cancel_req=s.cancel_req,
                    )
                )
        elif s.waiter_pc == "RECHECKED":
            flags = (
                (FUTEX2_SIZE_U32 | FUTEX2_PRIVATE)
                if mutation == "uring_writable_private_flag"
                else FUTEX2_SIZE_U32
            )
            if s.cons_wake_seq != s.armed_val:
                if mutation == "uring_writable_omit_eagain_recheck":
                    raise InvariantViolation(
                        "ERR_EAGAIN_LOST_WAKEUP",
                        "arm_writable_wait SQE returned -EAGAIN without re-checking is_writable_or_closed",
                    )
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc="WOKEN",
                        armed_val=s.armed_val,
                        sqe_flags=flags,
                        sqe_inflight=False,
                        cons_pc=s.cons_pc,
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc="SQE_SUBMITTED",
                        armed_val=s.armed_val,
                        sqe_flags=flags,
                        sqe_inflight=True,
                        cons_pc=s.cons_pc,
                        cancel_req=s.cancel_req,
                    )
                )
        elif s.waiter_pc == "SQE_SUBMITTED":
            if not s.cancel_req:
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc="CANCELLED",
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=False,
                        cons_pc=s.cons_pc,
                        cancel_req=True,
                    )
                )

        if s.cons_pc == "IDLE":
            for do_close in (False, True):
                nxt.append(
                    UringWritableState(
                        has_space=(not do_close) or s.has_space,
                        cons_closed=do_close or s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc=s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=s.sqe_inflight,
                        cons_pc="CONSUMED_OR_CLOSED",
                        cancel_req=s.cancel_req,
                    )
                )
        elif s.cons_pc == "CONSUMED_OR_CLOSED":
            if (s.cons_wake_seq & 1) != 0:
                new_seq = s.cons_wake_seq + 1
                woke = s.waiter_pc == "SQE_SUBMITTED"
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=new_seq,
                        waiter_pc="WOKEN" if woke else s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=False if woke else s.sqe_inflight,
                        cons_pc="DONE",
                        cancel_req=s.cancel_req,
                    )
                )
            else:
                nxt.append(
                    UringWritableState(
                        has_space=s.has_space,
                        cons_closed=s.cons_closed,
                        cons_wake_seq=s.cons_wake_seq,
                        waiter_pc=s.waiter_pc,
                        armed_val=s.armed_val,
                        sqe_flags=s.sqe_flags,
                        sqe_inflight=s.sqe_inflight,
                        cons_pc="DONE",
                        cancel_req=s.cancel_req,
                    )
                )

        if not nxt:
            raise InvariantViolation("ERR_STUCK", f"No transitions from {s}")

        for ns in nxt:
            if ns not in seen:
                seen.add(ns)
                q.append(ns)

    return len(seen), terminals


# =============================================================================
# Model G: Win32 Auto-Reset Named CreateEventW + Dekker Waiter-Bit Interleaving
# =============================================================================
# Covers Section 2.2: stale pre-signaled auto-reset event, commit/close before
# wait, commit/close during wait, Dekker SeqCst fence, and mandatory post-arm
# recheck before WaitForSingleObject.


@dataclass(**_DC_KW)
class Win32EventState:
    notifier_pc: str        # "N_STORE", "N_FENCE", "N_LOAD_WAKE", "N_SET_EVENT", "N_DONE"
    waiter_pc: str          # "W_ARM_CAS", "W_FENCE", "W_RECHECK", "W_WAIT_OBJ", "W_SLEEPING", "W_POST_WAIT", "W_DONE"
    ready: bool             # frame committed or peer closed (EOF)
    n_sb_pending: bool      # notifier store buffer not yet globally visible
    wake_seq: int           # coherent wake_seq (odd = armed, even = disarmed)
    wake_seq_vis: int       # wake_seq visible to notifier before waiter fence
    event_signaled: bool    # Win32 auto-reset CreateEventW kernel signaled state


def run_win32_event_bfs(
    stale_signal: bool,
    pre_armed: bool,
    mutation: Optional[str] = None,
) -> Tuple[int, int]:
    init_seq = 1 if pre_armed else 0
    init = Win32EventState(
        notifier_pc="N_STORE",
        waiter_pc="W_ARM_CAS",
        ready=False,
        n_sb_pending=False,
        wake_seq=init_seq,
        wake_seq_vis=init_seq,
        event_signaled=stale_signal,
    )
    q: deque[Win32EventState] = deque([init])
    seen: set[Win32EventState] = {init}
    terminals = 0

    while q:
        s = q.popleft()

        if s.notifier_pc == "N_DONE" and s.waiter_pc == "W_SLEEPING" and not s.event_signaled:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"Win32 WaitForSingleObject permanently asleep after notifier DONE "
                f"(ready={s.ready}, wake_seq={s.wake_seq}, event_signaled={s.event_signaled})",
            )

        if s.notifier_pc == "N_DONE" and s.waiter_pc == "W_DONE":
            terminals += 1
            continue

        nxt: list[Win32EventState] = []

        # Spontaneous store buffer drain / cache propagation
        if s.n_sb_pending:
            nxt.append(
                Win32EventState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc=s.waiter_pc,
                    ready=s.ready,
                    n_sb_pending=False,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    event_signaled=s.event_signaled,
                )
            )
        if s.wake_seq_vis != s.wake_seq:
            nxt.append(
                Win32EventState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc=s.waiter_pc,
                    ready=s.ready,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq,
                    event_signaled=s.event_signaled,
                )
            )

        # ---- Notifier transitions (commit / close_producer / consume / close_consumer) ----
        if s.notifier_pc == "N_STORE":
            next_n = "N_LOAD_WAKE" if mutation == "win32_event_omit_notifier_fence" else "N_FENCE"
            nxt.append(
                Win32EventState(
                    notifier_pc=next_n,
                    waiter_pc=s.waiter_pc,
                    ready=True,
                    n_sb_pending=True,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    event_signaled=s.event_signaled,
                )
            )
        elif s.notifier_pc == "N_FENCE":
            nxt.append(
                Win32EventState(
                    notifier_pc="N_LOAD_WAKE",
                    waiter_pc=s.waiter_pc,
                    ready=s.ready,
                    n_sb_pending=False,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    event_signaled=s.event_signaled,
                )
            )
        elif s.notifier_pc == "N_LOAD_WAKE":
            next_n = "N_SET_EVENT" if (s.wake_seq_vis & 1) != 0 else "N_DONE"
            nxt.append(
                Win32EventState(
                    notifier_pc=next_n,
                    waiter_pc=s.waiter_pc,
                    ready=s.ready,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq_vis,
                    event_signaled=s.event_signaled,
                )
            )
        elif s.notifier_pc == "N_SET_EVENT":
            # CAS odd -> even; winner calls SetEvent(ev_handle)
            if (s.wake_seq & 1) != 0:
                new_seq = s.wake_seq + 1
                if s.waiter_pc == "W_SLEEPING":
                    # Auto-reset event wakes sleeping waiter and resets to unsignaled
                    nxt.append(
                        Win32EventState(
                            notifier_pc="N_DONE",
                            waiter_pc="W_POST_WAIT",
                            ready=s.ready,
                            n_sb_pending=s.n_sb_pending,
                            wake_seq=new_seq,
                            wake_seq_vis=new_seq,
                            event_signaled=False,
                        )
                    )
                else:
                    nxt.append(
                        Win32EventState(
                            notifier_pc="N_DONE",
                            waiter_pc=s.waiter_pc,
                            ready=s.ready,
                            n_sb_pending=s.n_sb_pending,
                            wake_seq=new_seq,
                            wake_seq_vis=new_seq,
                            event_signaled=True,
                        )
                    )
            else:
                nxt.append(
                    Win32EventState(
                        notifier_pc="N_DONE",
                        waiter_pc=s.waiter_pc,
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq,
                        event_signaled=s.event_signaled,
                    )
                )

        # ---- Waiter transitions (wait_readable / wait_writable with CreateEventW) ----
        if s.waiter_pc == "W_ARM_CAS":
            armed = s.wake_seq if (s.wake_seq & 1) != 0 else (s.wake_seq + 1)
            next_w = "W_WAIT_OBJ" if mutation == "win32_event_omit_post_arm_recheck" else "W_FENCE"
            nxt.append(
                Win32EventState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc=next_w,
                    ready=s.ready,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=armed,
                    wake_seq_vis=s.wake_seq_vis,
                    event_signaled=s.event_signaled,
                )
            )
        elif s.waiter_pc == "W_FENCE":
            nxt.append(
                Win32EventState(
                    notifier_pc=s.notifier_pc,
                    waiter_pc="W_RECHECK",
                    ready=s.ready,
                    n_sb_pending=s.n_sb_pending,
                    wake_seq=s.wake_seq,
                    wake_seq_vis=s.wake_seq,
                    event_signaled=s.event_signaled,
                )
            )
        elif s.waiter_pc == "W_RECHECK":
            if not s.ready:
                can_true, can_false = False, True
            elif s.n_sb_pending:
                can_true, can_false = True, True
            else:
                can_true, can_false = True, False

            if can_true:
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_DONE",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq_vis,
                        event_signaled=s.event_signaled,
                    )
                )
            if can_false:
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_WAIT_OBJ",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq_vis,
                        event_signaled=s.event_signaled,
                    )
                )
        elif s.waiter_pc == "W_WAIT_OBJ":
            # WaitForSingleObject on auto-reset event
            if s.event_signaled:
                # Immediately consumes the auto-reset signal and proceeds to post-wait recheck
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_POST_WAIT",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq,
                        event_signaled=False,
                    )
                )
            else:
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_SLEEPING",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq,
                        event_signaled=False,
                    )
                )
        elif s.waiter_pc == "W_POST_WAIT":
            # Re-check is_ready(); if not ready (e.g. stale pre-signaled wakeup), loop to W_ARM_CAS!
            if s.ready and not s.n_sb_pending:
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_DONE",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq_vis,
                        event_signaled=s.event_signaled,
                    )
                )
            else:
                if s.ready:
                    nxt.append(
                        Win32EventState(
                            notifier_pc=s.notifier_pc,
                            waiter_pc="W_DONE",
                            ready=s.ready,
                            n_sb_pending=s.n_sb_pending,
                            wake_seq=s.wake_seq,
                            wake_seq_vis=s.wake_seq_vis,
                            event_signaled=s.event_signaled,
                        )
                    )
                nxt.append(
                    Win32EventState(
                        notifier_pc=s.notifier_pc,
                        waiter_pc="W_ARM_CAS",
                        ready=s.ready,
                        n_sb_pending=s.n_sb_pending,
                        wake_seq=s.wake_seq,
                        wake_seq_vis=s.wake_seq_vis,
                        event_signaled=s.event_signaled,
                    )
                )

        if not nxt:
            raise InvariantViolation(
                "ERR_LOST_WAKEUP",
                f"Win32 event deadlock at notifier={s.notifier_pc}, waiter={s.waiter_pc}",
            )

        for ns in nxt:
            if ns not in seen:
                seen.add(ns)
                q.append(ns)

    if terminals == 0:
        raise InvariantViolation("ERR_NO_TERMINAL", "no win32_event terminal state reached")
    return len(seen), terminals


# =============================================================================
# Model F: Contract B — ShmSlabPool Multi-Owner (8-bit owner_id) +
#          ShmCreditLedger Crash Reclaim + ShmBroadcastHub Refcount Conservation
# =============================================================================


@dataclass(**_DC_KW)
class SlabState:
    s0_gen: int
    s0_state: int        # 0=free, 1=allocated
    s0_owner: int        # 8-bit owner_id in {0, 1, 2, 3}
    s0_refcnt: int
    s0_lease: int        # Core ByteGate active lease for slot 0
    s0_holders: int      # Legitimate reference holders (publisher + delivered subscribers)
    s1_gen: int
    s1_state: int        # 0=free, 1=allocated (live peer slot owned by owner 1 or 3)
    s1_owner: int        # 8-bit owner_id in {0, 1, 3}
    s1_refcnt: int
    s1_lease: int        # Core ByteGate active lease for slot 1
    stale_desc_gen: int  # Old slot-0 descriptor retained by a buggy/delayed peer
    phase: int           # 0=init, 1=active, 2=broadcast_drain, 3=s0_freed_s1_live, 4=reused, 5=done


def run_slab_pool_bfs(mutation: Optional[str] = None) -> Tuple[int, int]:
    init = SlabState(
        s0_gen=1,
        s0_state=0,
        s0_owner=0,
        s0_refcnt=0,
        s0_lease=0,
        s0_holders=0,
        s1_gen=1,
        s1_state=0,
        s1_owner=0,
        s1_refcnt=0,
        s1_lease=0,
        stale_desc_gen=0,
        phase=0,
    )
    q: deque[SlabState] = deque([init])
    seen: set[SlabState] = {init}
    terminals = 0

    while q:
        s = q.popleft()

        # Invariant F1: Credit conservation — free slot must have 0 ByteGate leases
        if (s.s0_state == 0 and s.s0_lease != 0) or (s.s1_state == 0 and s.s1_lease != 0):
            raise InvariantViolation(
                "ERR_CREDIT_LEAK",
                f"Slot freed/reclaimed with leaked leases: s0=({s.s0_state},{s.s0_lease}) s1=({s.s1_state},{s.s1_lease})",
            )
        # Invariant F2: No refcount underflow / double-free
        if s.s0_refcnt < 0 or s.s1_refcnt < 0:
            raise InvariantViolation(
                "ERR_DOUBLE_FREE",
                f"Slot refcount underflowed: s0_refcnt={s.s0_refcnt}, s1_refcnt={s.s1_refcnt}",
            )
        # Invariant F3: Broadcast refcount conservation — when all legitimate holders have released,
        # slot must be free with refcount == 0 (catches retain-before-reserve leak).
        if s.phase == 2 and s.s0_holders == 0 and (s.s0_refcnt > 0 or s.s0_state != 0):
            raise InvariantViolation(
                "ERR_REFCOUNT_LEAK",
                f"All broadcast holders released but s0_refcnt={s.s0_refcnt}, s0_state={s.s0_state}",
            )
        # Invariant F4: Multi-owner isolation — reclaiming owner 2 must NEVER clobber live owner 1/3 slot.
        if s.phase in (1, 2, 3, 4) and (s.s1_state != 1 or s.s1_owner not in (1, 3)):
            raise InvariantViolation(
                "ERR_LIVE_OWNER_CLOBBERED",
                f"Live peer slot 1 (expected owner in {{1,3}}) clobbered: state={s.s1_state}, owner={s.s1_owner}",
            )

        if s.phase == 5:
            terminals += 1
            continue

        nxt: list[SlabState] = []
        if s.phase == 0:
            # Allocate slot 0 for owner_id=2 and slot 1 for live peer owner_id in {1, 3}
            for peer_owner in (1, 3):
                nxt.append(
                    SlabState(
                        s0_gen=s.s0_gen + 1,
                        s0_state=1,
                        s0_owner=2,
                        s0_refcnt=1,
                        s0_lease=1,
                        s0_holders=1,
                        s1_gen=s.s1_gen + 1,
                        s1_state=1,
                        s1_owner=peer_owner,
                        s1_refcnt=1,
                        s1_lease=1,
                        stale_desc_gen=s.s0_gen + 1,
                        phase=1,
                    )
                )
        elif s.phase == 1:
            # Branch A1: ShmBroadcastHub skip_busy to 2 subscribers (sub1 may be busy or ok)
            for sub1_busy in (False, True):
                delivered = 1 if sub1_busy else 2
                # Under slab_broadcast_ref_leak, retain() is called before try_reserve() fails
                # on busy sub1 without rolling back, leaking +1 refcount.
                leaked_ref = 1 if (sub1_busy and mutation == "slab_broadcast_ref_leak") else 0
                nxt.append(
                    SlabState(
                        s0_gen=s.s0_gen,
                        s0_state=1,
                        s0_owner=s.s0_owner,
                        s0_refcnt=1 + delivered + leaked_ref,
                        s0_lease=1,
                        s0_holders=1 + delivered,
                        s1_gen=s.s1_gen,
                        s1_state=s.s1_state,
                        s1_owner=s.s1_owner,
                        s1_refcnt=s.s1_refcnt,
                        s1_lease=s.s1_lease,
                        stale_desc_gen=s.stale_desc_gen,
                        phase=2,
                    )
                )
            # Branch A2: ShmBroadcastHub all_or_nothing with busy sub1 -> 0 delivered, 0 retain
            leaked_aon = 1 if mutation == "slab_broadcast_ref_leak" else 0
            nxt.append(
                SlabState(
                    s0_gen=s.s0_gen,
                    s0_state=1,
                    s0_owner=s.s0_owner,
                    s0_refcnt=1 + leaked_aon,
                    s0_lease=1,
                    s0_holders=1,
                    s1_gen=s.s1_gen,
                    s1_state=s.s1_state,
                    s1_owner=s.s1_owner,
                    s1_refcnt=s.s1_refcnt,
                    s1_lease=s.s1_lease,
                    stale_desc_gen=s.stale_desc_gen,
                    phase=2,
                )
            )
            # Branch B: owner_id=2 SIGKILL -> reclaim_owner_slots(2) + ByteGate credit return
            new_s0_gen = s.s0_gen if mutation == "slab_reclaim_no_gen_bump" else (s.s0_gen + 1)
            new_s0_lease = s.s0_lease if mutation == "slab_reclaim_leak_credit" else 0
            if mutation == "slab_reclaim_wrong_owner":
                # Buggy reclaim: forgets to filter by owner_id and clobbers live slot 1!
                nxt.append(
                    SlabState(
                        s0_gen=new_s0_gen,
                        s0_state=0,
                        s0_owner=0,
                        s0_refcnt=0,
                        s0_lease=new_s0_lease,
                        s0_holders=0,
                        s1_gen=s.s1_gen + 1,
                        s1_state=0,
                        s1_owner=0,
                        s1_refcnt=0,
                        s1_lease=0,
                        stale_desc_gen=s.stale_desc_gen,
                        phase=3,
                    )
                )
            else:
                nxt.append(
                    SlabState(
                        s0_gen=new_s0_gen,
                        s0_state=0,
                        s0_owner=0,
                        s0_refcnt=0,
                        s0_lease=new_s0_lease,
                        s0_holders=0,
                        s1_gen=s.s1_gen,
                        s1_state=s.s1_state,
                        s1_owner=s.s1_owner,
                        s1_refcnt=s.s1_refcnt,
                        s1_lease=s.s1_lease,
                        stale_desc_gen=s.stale_desc_gen,
                        phase=3,
                    )
                )
        elif s.phase == 2:
            # Release one legitimate holder (publisher or delivered subscriber) at a time
            if s.s0_holders > 1:
                nxt.append(
                    SlabState(
                        s0_gen=s.s0_gen,
                        s0_state=1,
                        s0_owner=s.s0_owner,
                        s0_refcnt=s.s0_refcnt - 1,
                        s0_lease=s.s0_lease,
                        s0_holders=s.s0_holders - 1,
                        s1_gen=s.s1_gen,
                        s1_state=s.s1_state,
                        s1_owner=s.s1_owner,
                        s1_refcnt=s.s1_refcnt,
                        s1_lease=s.s1_lease,
                        stale_desc_gen=s.stale_desc_gen,
                        phase=2,
                    )
                )
            else:
                # Final legitimate holder releases
                if s.s0_refcnt > 1:
                    # Leaked refcount prevents slot from freeing -> caught by Invariant F3
                    nxt.append(
                        SlabState(
                            s0_gen=s.s0_gen,
                            s0_state=1,
                            s0_owner=s.s0_owner,
                            s0_refcnt=s.s0_refcnt - 1,
                            s0_lease=s.s0_lease,
                            s0_holders=0,
                            s1_gen=s.s1_gen,
                            s1_state=s.s1_state,
                            s1_owner=s.s1_owner,
                            s1_refcnt=s.s1_refcnt,
                            s1_lease=s.s1_lease,
                            stale_desc_gen=s.stale_desc_gen,
                            phase=2,
                        )
                    )
                else:
                    # Final release -> free + gen bump + ByteGate lease release
                    nxt.append(
                        SlabState(
                            s0_gen=s.s0_gen + 1,
                            s0_state=0,
                            s0_owner=0,
                            s0_refcnt=-1 if mutation == "slab_release_double_free" else 0,
                            s0_lease=0,
                            s0_holders=0,
                            s1_gen=s.s1_gen,
                            s1_state=s.s1_state,
                            s1_owner=s.s1_owner,
                            s1_refcnt=s.s1_refcnt,
                            s1_lease=s.s1_lease,
                            stale_desc_gen=s.stale_desc_gen,
                            phase=3,
                        )
                    )
        elif s.phase == 3:
            # Re-allocate slot 0 for owner_id=3 while slot 1 remains live
            nxt.append(
                SlabState(
                    s0_gen=s.s0_gen + 1,
                    s0_state=1,
                    s0_owner=3,
                    s0_refcnt=1,
                    s0_lease=1,
                    s0_holders=1,
                    s1_gen=s.s1_gen,
                    s1_state=s.s1_state,
                    s1_owner=s.s1_owner,
                    s1_refcnt=s.s1_refcnt,
                    s1_lease=s.s1_lease,
                    stale_desc_gen=s.stale_desc_gen,
                    phase=4,
                )
            )
        elif s.phase == 4:
            # Delayed peer attempts resolve(stale_desc_gen) against reallocated slot 0
            if mutation == "slab_resolve_ignore_gen":
                accepted = s.s0_state == 1
            else:
                accepted = (s.s0_state == 1) and (s.stale_desc_gen == s.s0_gen)
            if accepted:
                raise InvariantViolation(
                    "ERR_SLAB_ABA_UAF",
                    f"Stale descriptor gen={s.stale_desc_gen} accepted on live slot gen={s.s0_gen}",
                )
            # Cleanly release both slot 0 and slot 1 -> terminal state
            nxt.append(
                SlabState(
                    s0_gen=s.s0_gen + 1,
                    s0_state=0,
                    s0_owner=0,
                    s0_refcnt=0,
                    s0_lease=0,
                    s0_holders=0,
                    s1_gen=s.s1_gen + 1,
                    s1_state=0,
                    s1_owner=0,
                    s1_refcnt=0,
                    s1_lease=0,
                    stale_desc_gen=s.stale_desc_gen,
                    phase=5,
                )
            )

        # Check stale descriptor immediately at phase 3 (when slot 0 is free, gen must differ)
        if s.phase == 3 and s.s0_gen == s.stale_desc_gen:
            raise InvariantViolation(
                "ERR_SLAB_ABA_UAF",
                f"Reclaim/release did not bump generation (gen remained {s.s0_gen})",
            )

        for ns in nxt:
            if ns not in seen:
                seen.add(ns)
                q.append(ns)

    return len(seen), terminals


def run_normal() -> bool:
    t0 = time.monotonic()
    total_states = 0
    for sc in SCENARIOS:
        states, terms = run_bfs(sc, mutation=None)
        total_states += states
        print(f"  [PASS] {sc.name}: {states} states explored, {terms} terminal states, 0 violations")

    for pre_armed, label in ((False, "dekker_futex_even_init"), (True, "dekker_futex_pre_armed")):
        states, terms = run_dekker_bfs(pre_armed=pre_armed, mutation=None)
        total_states += states
        print(f"  [PASS] {label}: {states} states explored, {terms} terminal states, 0 violations")

    untrusted_n = run_untrusted_model(mutation=None)
    total_states += untrusted_n
    print(f"  [PASS] untrusted_shm_header_bounds: {untrusted_n} adversarial cases verified, 0 violations")

    ep_states, ep_terms = run_epoch_liveness_bfs(mutation=None)
    total_states += ep_states
    print(f"  [PASS] epoch_liveness_reset: {ep_states} states explored, {ep_terms} terminal states, 0 violations")

    uf_states, uf_terms = run_uring_futex_bfs(mutation=None)
    total_states += uf_states
    print(f"  [PASS] uring_futex_wait: {uf_states} states explored, {uf_terms} terminal states, 0 violations")

    uw_states, uw_terms = run_uring_writable_bfs(mutation=None)
    total_states += uw_states
    print(f"  [PASS] uring_writable_wait: {uw_states} states explored, {uw_terms} terminal states, 0 violations")

    for stale_sig, pre_arm, label in (
        (False, False, "win32_event_clean_init"),
        (True, False, "win32_event_stale_signal"),
        (False, True, "win32_event_pre_armed"),
        (True, True, "win32_event_stale_and_pre_armed"),
    ):
        we_states, we_terms = run_win32_event_bfs(
            stale_signal=stale_sig, pre_armed=pre_arm, mutation=None
        )
        total_states += we_states
        print(f"  [PASS] {label}: {we_states} states explored, {we_terms} terminal states, 0 violations")

    sl_states, sl_terms = run_slab_pool_bfs(mutation=None)
    total_states += sl_states
    print(f"  [PASS] shm_slab_credit_ledger: {sl_states} states explored, {sl_terms} terminal states, 0 violations")

    elapsed = time.monotonic() - t0
    print(
        f"PASS: check_ipc_ring exhaustive BFS ({len(SCENARIOS)} ring + 2 dekker + 1 untrusted + "
        f"1 epoch + 1 uring_futex + 1 uring_writable + 4 win32_event + 1 slab, "
        f"{total_states} states/cases, {elapsed:.3f}s)"
    )
    return True


def run_self_test() -> bool:
    sc = SCENARIOS[0]
    for model_kind, mut_name, expected_tags in MUTATIONS:
        caught_tag = None
        try:
            if model_kind == "ring":
                run_bfs(sc, mutation=mut_name)
            elif model_kind == "dekker":
                run_dekker_bfs(pre_armed=False, mutation=mut_name)
            elif model_kind == "untrusted":
                run_untrusted_model(mutation=mut_name)
            elif model_kind == "epoch":
                run_epoch_liveness_bfs(mutation=mut_name)
            elif model_kind == "uring_futex":
                run_uring_futex_bfs(mutation=mut_name)
            elif model_kind == "uring_writable":
                run_uring_writable_bfs(mutation=mut_name)
            elif model_kind == "win32_event":
                run_win32_event_bfs(stale_signal=False, pre_armed=False, mutation=mut_name)
            elif model_kind == "slab":
                run_slab_pool_bfs(mutation=mut_name)
            else:
                raise RuntimeError(f"unknown model_kind: {model_kind}")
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
