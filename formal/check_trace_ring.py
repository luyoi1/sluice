#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for SLUICE_1.6 TraceRing (lock-free Vyukov MPSC):
  1. Multi-producer wrap-around + drop-newest overflow + exact dropped_events conservation
  2. Split CAS(enqueue_pos) / payload write / slot.seq.store(release) -> TRANSIENT_GAP & bounded wait
  3. Concurrent drain_trace() single-consumer mutual exclusion (SLC_ERR_BUSY) + dynamic trace_mask toggle
  4. POSIX fork() poison zero-write / SLC_ERR_FORK_POISONED + Phase 2 quiesce/join safe destroy

4 mandatory scenarios, 6 invariants, 9 --self-test mutation probes.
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
PAYLOAD_BASE = 1000
SLC_OK = 0
SLC_ERR_BUSY = -1
SLC_ERR_FORK_POISONED = -2


def expected_payload(event_seq: int) -> int:
    return PAYLOAD_BASE + event_seq


@dataclass(**_DC_KW)
class SlotState:
    seq: int
    ev_seq: int
    ev_payload: int
    ev_valid: bool
    ev_torn: bool


def init_slots(cap: int) -> Tuple[SlotState, ...]:
    return tuple(
        SlotState(seq=i, ev_seq=0, ev_payload=0, ev_valid=False, ev_torn=False)
        for i in range(cap)
    )


def replace_slot(slots: Tuple[SlotState, ...], idx: int, new_slot: SlotState) -> Tuple[SlotState, ...]:
    lst = list(slots)
    lst[idx] = new_slot
    return tuple(lst)


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4"
    cap: int
    num_producers: int
    producer_attempts: Tuple[int, ...]
    num_consumers: int
    max_spin: int
    max_toggles: int
    allow_fork: bool
    required_witnesses: Tuple[str, ...]


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="S1_mpsc_wrap_full",
        kind="S1",
        cap=2,
        num_producers=2,
        producer_attempts=(2, 2),
        num_consumers=1,
        max_spin=2,
        max_toggles=0,
        allow_fork=False,
        required_witnesses=(
            "ring_wrapped",
            "drop_newest_triggered",
            "cas_retry_diff_gt_0",
            "consumer_wrapped",
            "drain_completed_all",
        ),
    ),
    ScenarioConfig(
        name="S2_transient_gap_and_drain",
        kind="S2",
        cap=2,
        num_producers=2,
        producer_attempts=(2, 1),
        num_consumers=1,
        max_spin=2,
        max_toggles=0,
        allow_fork=False,
        required_witnesses=(
            "transient_gap_detected",
            "transient_gap_spin_bounded",
            "out_of_order_publish_observed",
            "payload_written_before_seq_publish",
            "clean_drain_after_gap",
        ),
    ),
    ScenarioConfig(
        name="S3_concurrent_drain_busy_and_toggle",
        kind="S3",
        cap=2,
        num_producers=1,
        producer_attempts=(3,),
        num_consumers=2,
        max_spin=2,
        max_toggles=2,
        allow_fork=False,
        required_witnesses=(
            "concurrent_drain_busy",
            "drain_stats_only_ok",
            "emit_skipped_mask_off",
            "mask_toggled_off_then_on",
            "drain_completed_after_toggle",
        ),
    ),
    ScenarioConfig(
        name="S4_fork_and_quiesce_destroy",
        kind="S4",
        cap=2,
        num_producers=2,
        producer_attempts=(1, 1),
        num_consumers=1,
        max_spin=2,
        max_toggles=0,
        allow_fork=True,
        required_witnesses=(
            "fork_from_inflight_producer",
            "child_emit_noop",
            "child_drain_fork_poisoned",
            "child_set_mask_fork_poisoned",
            "destroy_waited_quiesce",
            "destroy_completed_cleanly",
        ),
    ),
)


# Producer tuple: (phase, rem, pos)
#   "IDLE"     - ready to emit (if rem > 0) or retire/join
#   "SAMPLED"  - loaded enqueue_pos == pos, about to inspect slot.seq and CAS / drop / retry
#   "CLAIMED"  - CAS(enqueue_pos) succeeded for pos; payload NOT yet written, slot.seq still pos
#   "PAYLOAD"  - wrote slot.ev for pos; slot.seq NOT yet updated to pos + 1
#   "SEQ_ONLY" - (mutation only) updated slot.seq = pos + 1 BEFORE writing payload
#   "JOINED"   - done & joined (quiesced)
#
# Consumer tuple: (phase, pos, spins_used, last_rc)
#   "IDLE"      - outside drain_trace()
#   "HOLDING"   - inside drain_trace(max_events > 0), holds drain_active_ (unless mutated)
#   "READING"   - (mutation only) released slot.seq BEFORE copying slot.ev at pos
#   "STATS"     - inside drain_trace(max_events == 0), holds drain_active_


@dataclass(**_DC_KW)
class RingSnapshot:
    slots: Tuple[SlotState, ...]
    enqueue_pos: int
    dropped_events: int
    dequeue_pos: int
    drain_active: bool
    trace_mask: bool
    drained_count: int


@dataclass(**_DC_KW)
class RingState:
    slots: Tuple[SlotState, ...]
    enqueue_pos: int
    dequeue_pos: int
    dropped_events: int
    actual_drops: int
    attempted_events: int
    drained_count: int
    last_event_seq: int
    drain_active: bool
    trace_mask: bool
    toggles_done: int
    saw_mask_off: bool
    saw_gap: bool
    producers: Tuple[Tuple[str, int, int], ...]
    consumers: Tuple[Tuple[str, int, int, int], ...]
    # Fork / destroy lifecycle
    create_fork_gen: int
    cur_fork_gen: int
    fork_snapshot: Optional[RingSnapshot]
    child_ops_done: Tuple[bool, bool, bool]  # (emit, drain, set_mask)
    destroyer: str  # "INIT" | "QUIESCING" | "FREED"
    # Transient error latched by a transition (checked in check_invariants)
    fault: Optional[str]


def make_snapshot(st: RingState) -> RingSnapshot:
    return RingSnapshot(
        slots=st.slots,
        enqueue_pos=st.enqueue_pos,
        dropped_events=st.dropped_events,
        dequeue_pos=st.dequeue_pos,
        drain_active=st.drain_active,
        trace_mask=st.trace_mask,
        drained_count=st.drained_count,
    )


def make_initial_state(cfg: ScenarioConfig) -> RingState:
    producers = tuple(sorted(("IDLE", att, -1) for att in cfg.producer_attempts))
    consumers = tuple(sorted(("IDLE", -1, 0, SLC_OK) for _ in range(cfg.num_consumers)))
    return RingState(
        slots=init_slots(cfg.cap),
        enqueue_pos=0,
        dequeue_pos=0,
        dropped_events=0,
        actual_drops=0,
        attempted_events=0,
        drained_count=0,
        last_event_seq=0,
        drain_active=False,
        trace_mask=True,
        toggles_done=0,
        saw_mask_off=False,
        saw_gap=False,
        producers=producers,
        consumers=consumers,
        create_fork_gen=0,
        cur_fork_gen=0,
        fork_snapshot=None,
        child_ops_done=(False, False, False),
        destroyer="INIT",
        fault=None,
    )


def make_state(
    *,
    slots: Tuple[SlotState, ...],
    enqueue_pos: int,
    dequeue_pos: int,
    dropped_events: int,
    actual_drops: int,
    attempted_events: int,
    drained_count: int,
    last_event_seq: int,
    drain_active: bool,
    trace_mask: bool,
    toggles_done: int,
    saw_mask_off: bool,
    saw_gap: bool,
    producers: List[Tuple[str, int, int]],
    consumers: List[Tuple[str, int, int, int]],
    create_fork_gen: int,
    cur_fork_gen: int,
    fork_snapshot: Optional[RingSnapshot],
    child_ops_done: Tuple[bool, bool, bool],
    destroyer: str,
    fault: Optional[str] = None,
) -> RingState:
    return RingState(
        slots=slots,
        enqueue_pos=enqueue_pos,
        dequeue_pos=dequeue_pos,
        dropped_events=dropped_events,
        actual_drops=actual_drops,
        attempted_events=attempted_events,
        drained_count=drained_count,
        last_event_seq=last_event_seq,
        drain_active=drain_active,
        trace_mask=trace_mask,
        toggles_done=toggles_done,
        saw_mask_off=saw_mask_off,
        saw_gap=saw_gap,
        producers=tuple(sorted(producers)),
        consumers=tuple(sorted(consumers)),
        create_fork_gen=create_fork_gen,
        cur_fork_gen=cur_fork_gen,
        fork_snapshot=fork_snapshot,
        child_ops_done=child_ops_done,
        destroyer=destroyer,
        fault=fault,
    )


def check_invariants(st: RingState, cfg: ScenarioConfig) -> Optional[str]:
    if st.fault is not None:
        return st.fault

    # INV-6: Fork poison zero-write invariant
    if st.cur_fork_gen != st.create_fork_gen:
        snap = st.fork_snapshot
        assert snap is not None
        if (
            st.slots != snap.slots
            or st.enqueue_pos != snap.enqueue_pos
            or st.dropped_events != snap.dropped_events
            or st.dequeue_pos != snap.dequeue_pos
            or st.drain_active != snap.drain_active
            or st.trace_mask != snap.trace_mask
            or st.drained_count != snap.drained_count
        ):
            return (
                "[ERR_FORK_POISON] child process mutated TraceRing after fork(): "
                f"enq {snap.enqueue_pos}->{st.enqueue_pos}, "
                f"deq {snap.dequeue_pos}->{st.dequeue_pos}, "
                f"drop {snap.dropped_events}->{st.dropped_events}, "
                f"drain_active {snap.drain_active}->{st.drain_active}, "
                f"mask {snap.trace_mask}->{st.trace_mask}"
            )
        return None

    # INV-6: Safe destroy after Phase 2 quiesce/join
    if st.destroyer == "FREED":
        if any(p[0] != "JOINED" for p in st.producers):
            return f"[ERR_DESTROY_UNSAFE] freed while producers still active: {st.producers}"
        if any(c[0] != "IDLE" for c in st.consumers) or st.drain_active:
            return (
                f"[ERR_DESTROY_UNSAFE] freed while consumer active: "
                f"consumers={st.consumers}, drain_active={st.drain_active}"
            )

    # INV-4: Bounded occupancy (0 <= in_ring <= cap)
    in_ring_pos = st.enqueue_pos - st.dequeue_pos
    if in_ring_pos < 0 or in_ring_pos > cfg.cap:
        return (
            f"[ERR_BOUNDED_OCCUPANCY] enqueue_pos({st.enqueue_pos}) - "
            f"dequeue_pos({st.dequeue_pos}) = {in_ring_pos} outside [0, {cfg.cap}]"
        )

    # INV-5: Single-consumer mutual exclusion
    active_consumers = sum(1 for c in st.consumers if c[0] in ("HOLDING", "READING", "STATS"))
    if active_consumers > 1:
        return (
            f"[ERR_DRAIN_MUTEX] {active_consumers} consumers concurrently inside drain_trace(): "
            f"{st.consumers}"
        )

    # INV-2: Slot payload matches published sequence (no torn slot when diff == 0)
    for idx, sl in enumerate(st.slots):
        if sl.ev_torn:
            return f"[ERR_TORN_READ] slot[{idx}] marked torn: {sl}"
        if sl.seq > idx and sl.seq < st.dequeue_pos + cfg.cap:
            # Slot seq == expected publish sequence for an unconsumed item in [dequeue_pos, enqueue_pos)
            pub_pos = sl.seq - 1
            if (pub_pos & (cfg.cap - 1)) == idx and st.dequeue_pos <= pub_pos < st.enqueue_pos:
                if (not sl.ev_valid) or sl.ev_seq != sl.seq or sl.ev_payload != expected_payload(sl.seq):
                    return (
                        f"[ERR_TORN_READ] slot[{idx}] published seq={sl.seq} "
                        f"with mismatched payload: {sl}"
                    )

    # INV-1: Event conservation: drained + in_ring + dropped == attempted
    # Note: PAYLOAD has already set slot.ev_valid = True (before slot.seq store), so
    # only CLAIMED / SEQ_ONLY represent un-counted in-flight slots.
    in_flight_claims = sum(
        1 for p in st.producers if p[0] in ("CLAIMED", "SEQ_ONLY")
    )
    published_live = sum(1 for sl in st.slots if sl.ev_valid)
    early_released_reads = sum(1 for c in st.consumers if c[0] == "READING")
    in_ring_items = in_flight_claims + published_live + early_released_reads
    if st.dropped_events != st.actual_drops:
        return (
            f"[ERR_CONSERVATION] dropped_events={st.dropped_events} != "
            f"actual_drops={st.actual_drops}"
        )
    if st.drained_count + in_ring_items + st.dropped_events != st.attempted_events:
        return (
            f"[ERR_CONSERVATION] drained({st.drained_count}) + in_ring({in_ring_items}) + "
            f"dropped({st.dropped_events}) != attempted({st.attempted_events})"
        )

    # INV-3: Strictly monotonic event_seq tracking matches drained_count
    if st.last_event_seq != st.drained_count:
        return (
            f"[ERR_EVENT_SEQ_MONO] last_event_seq={st.last_event_seq} != "
            f"drained_count={st.drained_count}"
        )

    return None


def _is_terminal(st: RingState, cfg: ScenarioConfig) -> bool:
    if st.cur_fork_gen != st.create_fork_gen:
        return all(st.child_ops_done)
    if cfg.kind == "S4":
        return st.destroyer == "FREED"
    all_p_done = all(p[0] == "JOINED" for p in st.producers)
    all_c_idle = all(c[0] == "IDLE" for c in st.consumers)
    ring_empty = st.enqueue_pos == st.dequeue_pos
    return all_p_done and all_c_idle and ring_empty and not st.drain_active


def _step_child(
    st: RingState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[RingState, Optional[str]]]:
    out: List[Tuple[RingState, Optional[str]]] = []
    done_emit, done_drain, done_mask = st.child_ops_done

    if not done_emit:
        if mut == "mut_miss_fork_poison_check":
            # Buggy emit forgets fork_guard check and mutates dropped_events/enqueue_pos.
            out.append(
                (
                    make_state(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events + 1,
                        actual_drops=st.actual_drops + 1,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count,
                        last_event_seq=st.last_event_seq,
                        drain_active=st.drain_active,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=list(st.producers),
                        consumers=list(st.consumers),
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=(True, done_drain, done_mask),
                        destroyer=st.destroyer,
                    ),
                    "child_emit_noop",
                )
            )
        else:
            out.append(
                (
                    make_state(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        actual_drops=st.actual_drops,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count,
                        last_event_seq=st.last_event_seq,
                        drain_active=st.drain_active,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=list(st.producers),
                        consumers=list(st.consumers),
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=(True, done_drain, done_mask),
                        destroyer=st.destroyer,
                    ),
                    "child_emit_noop",
                )
            )

    if not done_drain:
        if mut == "mut_miss_fork_poison_check":
            fault = "[ERR_FORK_POISON] child drain_trace() returned SLC_OK instead of SLC_ERR_FORK_POISONED"
        else:
            fault = None
        out.append(
            (
                make_state(
                    slots=st.slots,
                    enqueue_pos=st.enqueue_pos,
                    dequeue_pos=st.dequeue_pos,
                    dropped_events=st.dropped_events,
                    actual_drops=st.actual_drops,
                    attempted_events=st.attempted_events,
                    drained_count=st.drained_count,
                    last_event_seq=st.last_event_seq,
                    drain_active=st.drain_active,
                    trace_mask=st.trace_mask,
                    toggles_done=st.toggles_done,
                    saw_mask_off=st.saw_mask_off,
                    saw_gap=st.saw_gap,
                    producers=list(st.producers),
                    consumers=list(st.consumers),
                    create_fork_gen=st.create_fork_gen,
                    cur_fork_gen=st.cur_fork_gen,
                    fork_snapshot=st.fork_snapshot,
                    child_ops_done=(done_emit, True, done_mask),
                    destroyer=st.destroyer,
                    fault=fault,
                ),
                "child_drain_fork_poisoned",
            )
        )

    if not done_mask:
        out.append(
            (
                make_state(
                    slots=st.slots,
                    enqueue_pos=st.enqueue_pos,
                    dequeue_pos=st.dequeue_pos,
                    dropped_events=st.dropped_events,
                    actual_drops=st.actual_drops,
                    attempted_events=st.attempted_events,
                    drained_count=st.drained_count,
                    last_event_seq=st.last_event_seq,
                    drain_active=st.drain_active,
                    trace_mask=st.trace_mask,
                    toggles_done=st.toggles_done,
                    saw_mask_off=st.saw_mask_off,
                    saw_gap=st.saw_gap,
                    producers=list(st.producers),
                    consumers=list(st.consumers),
                    create_fork_gen=st.create_fork_gen,
                    cur_fork_gen=st.cur_fork_gen,
                    fork_snapshot=st.fork_snapshot,
                    child_ops_done=(done_emit, done_drain, True),
                    destroyer=st.destroyer,
                ),
                "child_set_mask_fork_poisoned",
            )
        )

    return out


def step_transitions(
    st: RingState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[RingState, Optional[str]]]:
    if st.cur_fork_gen != st.create_fork_gen:
        return _step_child(st, cfg, mut)
    if st.destroyer == "FREED":
        return []

    out: List[Tuple[RingState, Optional[str]]] = []
    mask = cfg.cap - 1

    # 1. Producer transitions (dedup identical producer tuples)
    seen_p: Set[Tuple[str, int, int]] = set()
    for pidx, (pphase, prem, ppos) in enumerate(st.producers):
        if (pphase, prem, ppos) in seen_p:
            continue
        seen_p.add((pphase, prem, ppos))

        if pphase == "IDLE":
            if prem > 0 and st.destroyer != "QUIESCING":
                # Dynamic trace_mask check: disabled -> true zero-write skip
                if not st.trace_mask:
                    pl = list(st.producers)
                    pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=pl,
                                consumers=list(st.consumers),
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            "emit_skipped_mask_off",
                        )
                    )
                else:
                    # Sample enqueue_pos (allows modeling diff > 0 CAS race in S1)
                    if cfg.kind == "S1":
                        pl = list(st.producers)
                        pl[pidx] = ("SAMPLED", prem, st.enqueue_pos)
                        out.append(
                            (
                                make_state(
                                    slots=st.slots,
                                    enqueue_pos=st.enqueue_pos,
                                    dequeue_pos=st.dequeue_pos,
                                    dropped_events=st.dropped_events,
                                    actual_drops=st.actual_drops,
                                    attempted_events=st.attempted_events,
                                    drained_count=st.drained_count,
                                    last_event_seq=st.last_event_seq,
                                    drain_active=st.drain_active,
                                    trace_mask=st.trace_mask,
                                    toggles_done=st.toggles_done,
                                    saw_mask_off=st.saw_mask_off,
                                    saw_gap=st.saw_gap,
                                    producers=pl,
                                    consumers=list(st.consumers),
                                    create_fork_gen=st.create_fork_gen,
                                    cur_fork_gen=st.cur_fork_gen,
                                    fork_snapshot=st.fork_snapshot,
                                    child_ops_done=st.child_ops_done,
                                    destroyer=st.destroyer,
                                ),
                                None,
                            )
                        )
                    else:
                        # Direct emit attempt at current enqueue_pos
                        pos = st.enqueue_pos
                        slot = st.slots[pos & mask]
                        diff = slot.seq - pos
                        if diff == 0:
                            pl = list(st.producers)
                            if mut == "mut_publish_seq_before_payload":
                                # Bug: publish seq = pos + 1 BEFORE writing ev payload!
                                pl[pidx] = ("SEQ_ONLY", prem, pos)
                                nslots = replace_slot(
                                    st.slots,
                                    pos & mask,
                                    SlotState(
                                        seq=pos + 1,
                                        ev_seq=slot.ev_seq,
                                        ev_payload=slot.ev_payload,
                                        ev_valid=slot.ev_valid,
                                        ev_torn=slot.ev_torn,
                                    ),
                                )
                            else:
                                pl[pidx] = ("CLAIMED", prem, pos)
                                nslots = st.slots
                            wit = "ring_wrapped" if pos >= cfg.cap else None
                            out.append(
                                (
                                    make_state(
                                        slots=nslots,
                                        enqueue_pos=pos + 1,
                                        dequeue_pos=st.dequeue_pos,
                                        dropped_events=st.dropped_events,
                                        actual_drops=st.actual_drops,
                                        attempted_events=st.attempted_events + 1,
                                        drained_count=st.drained_count,
                                        last_event_seq=st.last_event_seq,
                                        drain_active=st.drain_active,
                                        trace_mask=st.trace_mask,
                                        toggles_done=st.toggles_done,
                                        saw_mask_off=st.saw_mask_off,
                                        saw_gap=st.saw_gap,
                                        producers=pl,
                                        consumers=list(st.consumers),
                                        create_fork_gen=st.create_fork_gen,
                                        cur_fork_gen=st.cur_fork_gen,
                                        fork_snapshot=st.fork_snapshot,
                                        child_ops_done=st.child_ops_done,
                                        destroyer=st.destroyer,
                                    ),
                                    wit,
                                )
                            )
                        elif diff < 0:
                            # Drop-newest
                            pl = list(st.producers)
                            pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
                            drop_inc = 0 if mut == "mut_miss_dropped_count" else 1
                            out.append(
                                (
                                    make_state(
                                        slots=st.slots,
                                        enqueue_pos=st.enqueue_pos,
                                        dequeue_pos=st.dequeue_pos,
                                        dropped_events=st.dropped_events + drop_inc,
                                        actual_drops=st.actual_drops + 1,
                                        attempted_events=st.attempted_events + 1,
                                        drained_count=st.drained_count,
                                        last_event_seq=st.last_event_seq,
                                        drain_active=st.drain_active,
                                        trace_mask=st.trace_mask,
                                        toggles_done=st.toggles_done,
                                        saw_mask_off=st.saw_mask_off,
                                        saw_gap=st.saw_gap,
                                        producers=pl,
                                        consumers=list(st.consumers),
                                        create_fork_gen=st.create_fork_gen,
                                        cur_fork_gen=st.cur_fork_gen,
                                        fork_snapshot=st.fork_snapshot,
                                        child_ops_done=st.child_ops_done,
                                        destroyer=st.destroyer,
                                    ),
                                    "drop_newest_triggered",
                                )
                            )
            elif prem == 0 or (cfg.kind == "S4" and st.destroyer == "QUIESCING"):
                # Retire/join idle producer
                pl = list(st.producers)
                pl[pidx] = ("JOINED", 0, -1)
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=pl,
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        None,
                    )
                )

        elif pphase == "SAMPLED":
            pos = ppos
            slot = st.slots[pos & mask]
            diff = slot.seq - pos
            if diff == 0:
                if pos == st.enqueue_pos:
                    # CAS(enqueue_pos, pos, pos + 1) succeeds
                    pl = list(st.producers)
                    pl[pidx] = ("CLAIMED", prem, pos)
                    wit = "ring_wrapped" if pos >= cfg.cap else None
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=pos + 1,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events + 1,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=pl,
                                consumers=list(st.consumers),
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            wit,
                        )
                    )
                else:
                    # CAS fails because another producer already claimed pos -> retry
                    pl = list(st.producers)
                    pl[pidx] = ("SAMPLED", prem, st.enqueue_pos)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=pl,
                                consumers=list(st.consumers),
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            None,
                        )
                    )
            elif diff < 0:
                if mut == "mut_ignore_diff_lt_0_overwrite" and pos == st.enqueue_pos:
                    # Buggy producer ignores diff < 0 (ring full) and overwrites live unconsumed slot!
                    pl = list(st.producers)
                    pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
                    nslots = replace_slot(
                        st.slots,
                        pos & mask,
                        SlotState(
                            seq=pos + 1,
                            ev_seq=pos + 1,
                            ev_payload=expected_payload(pos + 1),
                            ev_valid=True,
                            ev_torn=slot.ev_valid,
                        ),
                    )
                    out.append(
                        (
                            make_state(
                                slots=nslots,
                                enqueue_pos=pos + 1,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events + 1,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=pl,
                                consumers=list(st.consumers),
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            None,
                        )
                    )
                else:
                    # Correct drop-newest
                    pl = list(st.producers)
                    pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
                    drop_inc = 0 if mut == "mut_miss_dropped_count" else 1
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events + drop_inc,
                                actual_drops=st.actual_drops + 1,
                                attempted_events=st.attempted_events + 1,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=pl,
                                consumers=list(st.consumers),
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            "drop_newest_triggered",
                        )
                    )
            else:
                # diff > 0: another producer claimed & published this slot -> reload enqueue_pos
                pl = list(st.producers)
                pl[pidx] = ("SAMPLED", prem, st.enqueue_pos)
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=pl,
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        "cas_retry_diff_gt_0",
                    )
                )

        elif pphase == "CLAIMED":
            pos = ppos
            slot = st.slots[pos & mask]
            pl = list(st.producers)
            if cfg.kind == "S2":
                # Microstep 1: write payload ONLY (slot.seq still == pos)
                nslots = replace_slot(
                    st.slots,
                    pos & mask,
                    SlotState(
                        seq=slot.seq,
                        ev_seq=pos + 1,
                        ev_payload=expected_payload(pos + 1),
                        ev_valid=True,
                        ev_torn=slot.ev_valid,
                    ),
                )
                pl[pidx] = ("PAYLOAD", prem, pos)
                out.append(
                    (
                        make_state(
                            slots=nslots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=pl,
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        "payload_written_before_seq_publish",
                    )
                )
            else:
                # Write payload + slot.seq.store(pos + 1, release)
                nslots = replace_slot(
                    st.slots,
                    pos & mask,
                    SlotState(
                        seq=pos + 1,
                        ev_seq=pos + 1,
                        ev_payload=expected_payload(pos + 1),
                        ev_valid=True,
                        ev_torn=slot.ev_valid,
                    ),
                )
                next_phase = "IDLE" if prem - 1 > 0 else "JOINED"
                pl[pidx] = (next_phase, prem - 1, -1)
                out.append(
                    (
                        make_state(
                            slots=nslots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=pl,
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        None,
                    )
                )

        elif pphase == "PAYLOAD":
            # Microstep 2: slot.seq.store(pos + 1, release)
            pos = ppos
            slot = st.slots[pos & mask]
            nslots = replace_slot(
                st.slots,
                pos & mask,
                SlotState(
                    seq=pos + 1,
                    ev_seq=slot.ev_seq,
                    ev_payload=slot.ev_payload,
                    ev_valid=slot.ev_valid,
                    ev_torn=slot.ev_torn,
                ),
            )
            pl = list(st.producers)
            pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
            wit = None
            if any(
                (other_ph in ("CLAIMED", "PAYLOAD")) and other_pos < pos
                for other_ph, _, other_pos in st.producers
            ):
                wit = "out_of_order_publish_observed"
            out.append(
                (
                    make_state(
                        slots=nslots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        actual_drops=st.actual_drops,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count,
                        last_event_seq=st.last_event_seq,
                        drain_active=st.drain_active,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=pl,
                        consumers=list(st.consumers),
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=st.child_ops_done,
                        destroyer=st.destroyer,
                    ),
                    wit,
                )
            )

        elif pphase == "SEQ_ONLY":
            # Mutation completion: write payload after seq was already published
            pos = ppos
            slot = st.slots[pos & mask]
            nslots = replace_slot(
                st.slots,
                pos & mask,
                SlotState(
                    seq=slot.seq,
                    ev_seq=pos + 1,
                    ev_payload=expected_payload(pos + 1),
                    ev_valid=True,
                    ev_torn=False,
                ),
            )
            pl = list(st.producers)
            pl[pidx] = ("IDLE" if prem - 1 > 0 else "JOINED", prem - 1, -1)
            out.append(
                (
                    make_state(
                        slots=nslots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        actual_drops=st.actual_drops,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count,
                        last_event_seq=st.last_event_seq,
                        drain_active=st.drain_active,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=pl,
                        consumers=list(st.consumers),
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=st.child_ops_done,
                        destroyer=st.destroyer,
                    ),
                    None,
                )
            )

    # 2. Consumer transitions (dedup identical consumer tuples)
    seen_c: Set[Tuple[str, int, int, int]] = set()
    for cidx, (cphase, cpos, cspins, crc) in enumerate(st.consumers):
        if (cphase, cpos, cspins, crc) in seen_c:
            continue
        seen_c.add((cphase, cpos, cspins, crc))

        if cphase == "IDLE":
            # Call drain_trace(max_events > 0)
            should_enter = (st.enqueue_pos > st.dequeue_pos) or (cfg.kind == "S3" and st.drain_active)
            if should_enter and st.destroyer != "FREED":
                if st.drain_active and mut != "mut_miss_drain_active_mutex":
                    # Concurrent consumer observes drain_active_ == true -> returns SLC_ERR_BUSY
                    cl = list(st.consumers)
                    cl[cidx] = ("IDLE", -1, 0, SLC_ERR_BUSY)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=st.drain_active,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            "concurrent_drain_busy",
                        )
                    )
                else:
                    cl = list(st.consumers)
                    cl[cidx] = ("HOLDING", st.dequeue_pos, 0, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=True,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            None,
                        )
                    )

            # Call drain_trace(max_events == 0) stats-only snapshot in S3
            if cfg.kind == "S3" and not st.drain_active and crc == SLC_OK:
                cl = list(st.consumers)
                cl[cidx] = ("STATS", -1, 0, SLC_OK)
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=True,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=list(st.producers),
                            consumers=cl,
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        "drain_stats_only_ok",
                    )
                )

        elif cphase == "STATS":
            # Finish stats-only drain (dequeue_pos untouched)
            cl = list(st.consumers)
            cl[cidx] = ("IDLE", -1, 0, SLC_OK)
            out.append(
                (
                    make_state(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        actual_drops=st.actual_drops,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count,
                        last_event_seq=st.last_event_seq,
                        drain_active=False,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=list(st.producers),
                        consumers=cl,
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=st.child_ops_done,
                        destroyer=st.destroyer,
                    ),
                    None,
                )
            )

        elif cphase == "HOLDING":
            pos = cpos
            slot = st.slots[pos & mask]
            diff = slot.seq - (pos + 1)

            if diff == 0:
                if mut == "mut_early_slot_release":
                    # Bug: store slot.seq = pos + cap BEFORE copying slot.ev!
                    nslots = replace_slot(
                        st.slots,
                        pos & mask,
                        SlotState(
                            seq=pos + cfg.cap,
                            ev_seq=slot.ev_seq,
                            ev_payload=slot.ev_payload,
                            ev_valid=False,
                            ev_torn=slot.ev_torn,
                        ),
                    )
                    cl = list(st.consumers)
                    cl[cidx] = ("READING", pos, 0, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=nslots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=pos + 1,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=True,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            None,
                        )
                    )
                else:
                    # Validate copied payload (no tear + strict monotonic event_seq)
                    fault = None
                    if (
                        not slot.ev_valid
                        or slot.ev_torn
                        or slot.ev_seq != pos + 1
                        or slot.ev_payload != expected_payload(pos + 1)
                    ):
                        fault = (
                            f"[ERR_TORN_READ] drain at pos={pos} read invalid/torn slot {slot}"
                        )
                    elif slot.ev_seq != st.last_event_seq + 1:
                        fault = (
                            f"[ERR_EVENT_SEQ_MONO] drain read event_seq={slot.ev_seq}, "
                            f"expected {st.last_event_seq + 1}"
                        )
                    nslots = replace_slot(
                        st.slots,
                        pos & mask,
                        SlotState(
                            seq=pos + cfg.cap,
                            ev_seq=slot.ev_seq,
                            ev_payload=slot.ev_payload,
                            ev_valid=False,
                            ev_torn=False,
                        ),
                    )
                    cl = list(st.consumers)
                    cl[cidx] = ("IDLE", -1, 0, SLC_OK)
                    wit = None
                    if pos + 1 >= cfg.cap:
                        wit = "consumer_wrapped"
                    if st.saw_gap and all(p[0] == "JOINED" for p in st.producers) and pos + 1 == st.enqueue_pos:
                        wit = "clean_drain_after_gap"
                    if cfg.kind == "S3" and st.saw_mask_off and st.trace_mask:
                        wit = "drain_completed_after_toggle"
                    out.append(
                        (
                            make_state(
                                slots=nslots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=pos + 1,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count + 1,
                                last_event_seq=slot.ev_seq,
                                drain_active=False,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=st.saw_gap,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                                fault=fault,
                            ),
                            wit,
                        )
                    )
            elif diff < 0 and st.enqueue_pos > pos:
                # TRANSIENT_GAP: producer claimed enqueue_pos but has not yet stored slot.seq = pos + 1
                if mut == "mut_ignore_transient_gap_read":
                    # Buggy drain reads unpublished slot.ev directly!
                    fault = None
                    if (
                        not slot.ev_valid
                        or slot.ev_seq != pos + 1
                        or slot.ev_payload != expected_payload(pos + 1)
                    ):
                        fault = (
                            f"[ERR_TORN_READ] drain ignored TRANSIENT_GAP at pos={pos}, "
                            f"read unpublished slot {slot} (diff={diff})"
                        )
                    cl = list(st.consumers)
                    cl[cidx] = ("IDLE", -1, 0, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=pos + 1,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count + 1,
                                last_event_seq=slot.ev_seq,
                                drain_active=False,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=True,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                                fault=fault,
                            ),
                            "transient_gap_detected",
                        )
                    )
                elif mut == "mut_drain_spin_unbounded":
                    # Buggy drain spins past max_spin without returning TRANSIENT_GAP
                    fault = None
                    if cspins >= cfg.max_spin:
                        fault = (
                            f"[ERR_UNBOUNDED_WAIT] drain spun past bound max_spin={cfg.max_spin} "
                            f"on TRANSIENT_GAP at pos={pos}"
                        )
                    cl = list(st.consumers)
                    cl[cidx] = ("HOLDING", pos, cspins + 1, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=True,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=True,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                                fault=fault,
                            ),
                            "transient_gap_detected",
                        )
                    )
                elif cspins < cfg.max_spin:
                    # Bounded spin retry
                    cl = list(st.consumers)
                    cl[cidx] = ("HOLDING", pos, cspins + 1, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=True,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=True,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            "transient_gap_detected",
                        )
                    )
                else:
                    # Bounded wait exhausted: set TRANSIENT_GAP flag and release drain_active_
                    cl = list(st.consumers)
                    cl[cidx] = ("IDLE", -1, 0, SLC_OK)
                    out.append(
                        (
                            make_state(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                actual_drops=st.actual_drops,
                                attempted_events=st.attempted_events,
                                drained_count=st.drained_count,
                                last_event_seq=st.last_event_seq,
                                drain_active=False,
                                trace_mask=st.trace_mask,
                                toggles_done=st.toggles_done,
                                saw_mask_off=st.saw_mask_off,
                                saw_gap=True,
                                producers=list(st.producers),
                                consumers=cl,
                                create_fork_gen=st.create_fork_gen,
                                cur_fork_gen=st.cur_fork_gen,
                                fork_snapshot=st.fork_snapshot,
                                child_ops_done=st.child_ops_done,
                                destroyer=st.destroyer,
                            ),
                            "transient_gap_spin_bounded",
                        )
                    )
            else:
                # Ring empty: exit drain cleanly
                cl = list(st.consumers)
                cl[cidx] = ("IDLE", -1, 0, SLC_OK)
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=False,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=list(st.producers),
                            consumers=cl,
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer=st.destroyer,
                        ),
                        None,
                    )
                )

        elif cphase == "READING":
            # Mutation completion: consumer reads slot.ev AFTER having already released slot.seq
            pos = cpos
            slot = st.slots[pos & mask]
            fault = None
            if slot.ev_torn or slot.ev_seq != pos + 1 or slot.ev_payload != expected_payload(pos + 1):
                fault = (
                    f"[ERR_TORN_READ] early slot release allowed overwrite before read at "
                    f"pos={pos}: {slot}"
                )
            cl = list(st.consumers)
            cl[cidx] = ("IDLE", -1, 0, SLC_OK)
            out.append(
                (
                    make_state(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        actual_drops=st.actual_drops,
                        attempted_events=st.attempted_events,
                        drained_count=st.drained_count + 1,
                        last_event_seq=slot.ev_seq,
                        drain_active=False,
                        trace_mask=st.trace_mask,
                        toggles_done=st.toggles_done,
                        saw_mask_off=st.saw_mask_off,
                        saw_gap=st.saw_gap,
                        producers=list(st.producers),
                        consumers=cl,
                        create_fork_gen=st.create_fork_gen,
                        cur_fork_gen=st.cur_fork_gen,
                        fork_snapshot=st.fork_snapshot,
                        child_ops_done=st.child_ops_done,
                        destroyer=st.destroyer,
                        fault=fault,
                    ),
                    None,
                )
            )

    # 3. Dynamic set_trace_mask toggle (S3)
    if cfg.max_toggles > 0 and st.toggles_done < cfg.max_toggles:
        new_mask = not st.trace_mask
        new_saw_off = st.saw_mask_off or (not new_mask)
        wit = "mask_toggled_off_then_on" if (st.saw_mask_off and new_mask) else None
        out.append(
            (
                make_state(
                    slots=st.slots,
                    enqueue_pos=st.enqueue_pos,
                    dequeue_pos=st.dequeue_pos,
                    dropped_events=st.dropped_events,
                    actual_drops=st.actual_drops,
                    attempted_events=st.attempted_events,
                    drained_count=st.drained_count,
                    last_event_seq=st.last_event_seq,
                    drain_active=st.drain_active,
                    trace_mask=new_mask,
                    toggles_done=st.toggles_done + 1,
                    saw_mask_off=new_saw_off,
                    saw_gap=st.saw_gap,
                    producers=list(st.producers),
                    consumers=list(st.consumers),
                    create_fork_gen=st.create_fork_gen,
                    cur_fork_gen=st.cur_fork_gen,
                    fork_snapshot=st.fork_snapshot,
                    child_ops_done=st.child_ops_done,
                    destroyer=st.destroyer,
                ),
                wit,
            )
        )

    # 4. POSIX fork() transition (S4) — spawns child state from any non-FREED parent state
    if cfg.allow_fork and st.cur_fork_gen == st.create_fork_gen:
        wit = (
            "fork_from_inflight_producer"
            if any(p[0] in ("CLAIMED", "PAYLOAD") for p in st.producers)
            else None
        )
        out.append(
            (
                make_state(
                    slots=st.slots,
                    enqueue_pos=st.enqueue_pos,
                    dequeue_pos=st.dequeue_pos,
                    dropped_events=st.dropped_events,
                    actual_drops=st.actual_drops,
                    attempted_events=st.attempted_events,
                    drained_count=st.drained_count,
                    last_event_seq=st.last_event_seq,
                    drain_active=st.drain_active,
                    trace_mask=st.trace_mask,
                    toggles_done=st.toggles_done,
                    saw_mask_off=st.saw_mask_off,
                    saw_gap=st.saw_gap,
                    producers=list(st.producers),
                    consumers=list(st.consumers),
                    create_fork_gen=st.create_fork_gen,
                    cur_fork_gen=st.cur_fork_gen + 1,
                    fork_snapshot=make_snapshot(st),
                    child_ops_done=(False, False, False),
                    destroyer=st.destroyer,
                ),
                wit,
            )
        )

    # 5. Destroyer Phase 2 quiesce/join transitions (S4)
    if cfg.kind == "S4":
        if st.destroyer == "INIT":
            if mut == "mut_destroy_before_quiesce":
                # Buggy destroy frees TraceRing immediately while producers/consumers still active
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=list(st.producers),
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer="FREED",
                        ),
                        None,
                    )
                )
            else:
                wit = (
                    "destroy_waited_quiesce"
                    if (
                        any(p[0] != "JOINED" for p in st.producers)
                        or any(c[0] != "IDLE" for c in st.consumers)
                    )
                    else None
                )
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=list(st.producers),
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer="QUIESCING",
                        ),
                        wit,
                    )
                )
        elif st.destroyer == "QUIESCING":
            all_p_joined = all(p[0] == "JOINED" for p in st.producers)
            all_c_idle = all(c[0] == "IDLE" for c in st.consumers) and not st.drain_active
            if all_p_joined and all_c_idle:
                out.append(
                    (
                        make_state(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            actual_drops=st.actual_drops,
                            attempted_events=st.attempted_events,
                            drained_count=st.drained_count,
                            last_event_seq=st.last_event_seq,
                            drain_active=st.drain_active,
                            trace_mask=st.trace_mask,
                            toggles_done=st.toggles_done,
                            saw_mask_off=st.saw_mask_off,
                            saw_gap=st.saw_gap,
                            producers=list(st.producers),
                            consumers=list(st.consumers),
                            create_fork_gen=st.create_fork_gen,
                            cur_fork_gen=st.cur_fork_gen,
                            fork_snapshot=st.fork_snapshot,
                            child_ops_done=st.child_ops_done,
                            destroyer="FREED",
                        ),
                        "destroy_completed_cleanly",
                    )
                )

    return out


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_initial_state(cfg)
    visited: Set[RingState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if _is_terminal(st, cfg):
            if cfg.kind == "S1":
                witnesses.add("drain_completed_all")
            continue

        transitions = step_transitions(st, cfg, mutation)
        if not transitions:
            return (
                False,
                len(visited),
                witnesses,
                f"[ERR_DEADLOCK] non-terminal deadlock: enq={st.enqueue_pos}, "
                f"deq={st.dequeue_pos}, producers={st.producers}, consumers={st.consumers}, "
                f"destroyer={st.destroyer}, fork_gen={st.cur_fork_gen}",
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
                        f"[ERR_STATE_BUDGET_EXCEEDED] > {MAX_STATES_PER_SCENARIO}",
                    )
                q.append(nxt)

    if mutation is None:
        missing = [w for w in cfg.required_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"[ERR_MISSING_WITNESSES] {missing}"

    return True, len(visited), witnesses, None


# (mutation_name, scenario_name, expected_error_tag)
MUTATIONS: Tuple[Tuple[str, str, str], ...] = (
    ("mut_ignore_diff_lt_0_overwrite", "S1_mpsc_wrap_full", "[ERR_BOUNDED_OCCUPANCY]"),
    ("mut_early_slot_release", "S1_mpsc_wrap_full", "[ERR_TORN_READ]"),
    ("mut_miss_dropped_count", "S1_mpsc_wrap_full", "[ERR_CONSERVATION]"),
    ("mut_ignore_transient_gap_read", "S2_transient_gap_and_drain", "[ERR_TORN_READ]"),
    ("mut_publish_seq_before_payload", "S2_transient_gap_and_drain", "[ERR_TORN_READ]"),
    ("mut_drain_spin_unbounded", "S2_transient_gap_and_drain", "[ERR_UNBOUNDED_WAIT]"),
    ("mut_miss_drain_active_mutex", "S3_concurrent_drain_busy_and_toggle", "[ERR_DRAIN_MUTEX]"),
    ("mut_miss_fork_poison_check", "S4_fork_and_quiesce_destroy", "[ERR_FORK_POISON]"),
    ("mut_destroy_before_quiesce", "S4_fork_and_quiesce_destroy", "[ERR_DESTROY_UNSAFE]"),
)


# =============================================================================
# SLUICE_1.10 (v1.3.0): Overwrite-Oldest Flight-Recorder Seqlock BFS Model (S5)
# =============================================================================

@dataclass(**_DC_KW)
class OwSlot:
    seq: int            # even = stable/published; odd = writer holds exclusive slot lock
    w0: int             # atomic<uint64_t> word 0 (event_seq = pos + 1)
    w1: int             # atomic<uint64_t> word 1 (payload = expected_payload(event_seq))
    active_writers: int # ghost counter: must never exceed 1


@dataclass(**_DC_KW)
class OwState:
    slots: Tuple[OwSlot, ...]
    enqueue_pos: int
    dequeue_pos: int
    dropped_events: int
    # Producer tuple: (phase, rem, pos, spins, saved_seq)
    #   "IDLE" | "TRY_LOCK" | "WRITE_W0" | "WRITE_W1" | "PUBLISH" | "EARLY_PUB_W1"
    producers: Tuple[Tuple[str, int, int, int, int], ...]
    # Consumer tuple: (phase, start, cur_pos, end_pos, s1, r_w0, r_w1, flag_overwritten, saw_stale_s2_budget)
    #   "IDLE" | "READ_S1" | "READ_W0" | "READ_W1" | "READ_S2"
    consumer: Tuple[str, int, int, int, int, int, int, bool, int]
    fault: Optional[str]


OVERWRITE_MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("mut_ow_no_even_odd_cas", "[ERR_OW_CONCURRENT_WRITERS]"),
    ("mut_ow_missing_acquire_fence", "[ERR_OW_TORN_READ]"),
    ("mut_ow_ignore_odd_seq", "[ERR_OW_TORN_READ]"),
    ("mut_ow_publish_before_w1", "[ERR_OW_TORN_READ]"),
    ("mut_ow_unbounded_writer_spin", "[ERR_OW_UNBOUNDED_SPIN]"),
    ("mut_ow_miss_overwritten_flag", "[ERR_OW_FLAG_MISSING]"),
)


def run_overwrite_seqlock_scenario(
    mutation: Optional[str] = None,
) -> Tuple[bool, int, Set[str], Optional[str]]:
    """
    Exhaustive BFS for SLUICE_1.10 SLC_FLAG_TRACE_OVERWRITE_OLDEST:
      - cap = 2, 2 producers with (2, 2) emits (forces wrap-around & same-slot collisions)
      - 128B TraceSlot with atomic<uint64_t> words[8] (modeled as split w0/w1 writes)
      - Writer even->odd CAS with bounded short spin (max 2 in model == 8 in C++) -> drop on collision
      - Single-consumer drain(): start = max(dequeue_pos, enq - cap), SLC_TRACE_DRAIN_FLAG_OVERWRITTEN,
        seqlock s1 -> load w0, w1 -> acquire fence -> load s2, zero torn reads.
    """
    cap = 2
    mask = cap - 1
    max_writer_spin = 2

    init_slots_ow = tuple(OwSlot(seq=0, w0=0, w1=0, active_writers=0) for _ in range(cap))
    init_prods = tuple(sorted([("IDLE", 2, -1, 0, 0), ("IDLE", 2, -1, 0, 0)]))
    init_cons = ("IDLE", 0, 0, 0, 0, 0, 0, False, 1)
    init = OwState(
        slots=init_slots_ow,
        enqueue_pos=0,
        dequeue_pos=0,
        dropped_events=0,
        producers=init_prods,
        consumer=init_cons,
        fault=None,
    )

    visited: Set[OwState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()
    req_witnesses = (
        "ow_ring_wrapped",
        "ow_writer_collision_dropped",
        "ow_overwritten_flag_set",
        "ow_seqlock_clean_read",
        "ow_seqlock_retry_caught_overwrite",
    )

    def _replace_ow_slot(slots: Tuple[OwSlot, ...], idx: int, ns: OwSlot) -> Tuple[OwSlot, ...]:
        lst = list(slots)
        lst[idx] = ns
        return tuple(lst)

    while q:
        st = q.popleft()
        if st.fault is not None:
            return False, len(visited), witnesses, st.fault

        for idx, sl in enumerate(st.slots):
            if sl.active_writers > 1:
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"[ERR_OW_CONCURRENT_WRITERS] slot[{idx}] active_writers={sl.active_writers}",
                )

        all_p_done = all(p[0] == "IDLE" and p[1] == 0 for p in st.producers)
        if all_p_done and st.consumer[0] == "IDLE" and st.dequeue_pos >= st.enqueue_pos:
            continue

        nxts: List[Tuple[OwState, Optional[str]]] = []

        # 1. Producer transitions
        seen_p: Set[Tuple[str, int, int, int, int]] = set()
        for pi, p in enumerate(st.producers):
            if p in seen_p:
                continue
            seen_p.add(p)
            phase, rem, pos, spins, saved_seq = p
            base_prods = list(st.producers)

            if phase == "IDLE" and rem > 0:
                npos = st.enqueue_pos
                base_prods[pi] = ("TRY_LOCK", rem, npos, 0, 0)
                wit = "ow_ring_wrapped" if npos >= cap else None
                nxts.append(
                    (
                        OwState(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos + 1,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            producers=tuple(sorted(base_prods)),
                            consumer=st.consumer,
                            fault=None,
                        ),
                        wit,
                    )
                )
            elif phase == "TRY_LOCK":
                idx = pos & mask
                sl = st.slots[idx]
                if (sl.seq & 1) == 0:
                    # Even -> odd CAS acquires exclusive slot write ownership
                    nsl = OwSlot(
                        seq=sl.seq + 1,
                        w0=sl.w0,
                        w1=sl.w1,
                        active_writers=sl.active_writers + 1,
                    )
                    base_prods[pi] = ("WRITE_W0", rem, pos, 0, sl.seq)
                    nxts.append(
                        (
                            OwState(
                                slots=_replace_ow_slot(st.slots, idx, nsl),
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=tuple(sorted(base_prods)),
                                consumer=st.consumer,
                                fault=None,
                            ),
                            None,
                        )
                    )
                else:
                    # Odd seq: slot currently held by a wrapped-around preempted writer
                    if mutation == "mut_ow_no_even_odd_cas":
                        nsl = OwSlot(
                            seq=sl.seq,
                            w0=sl.w0,
                            w1=sl.w1,
                            active_writers=sl.active_writers + 1,
                        )
                        base_prods[pi] = ("WRITE_W0", rem, pos, 0, sl.seq)
                        nxts.append(
                            (
                                OwState(
                                    slots=_replace_ow_slot(st.slots, idx, nsl),
                                    enqueue_pos=st.enqueue_pos,
                                    dequeue_pos=st.dequeue_pos,
                                    dropped_events=st.dropped_events,
                                    producers=tuple(sorted(base_prods)),
                                    consumer=st.consumer,
                                    fault=None,
                                ),
                                None,
                            )
                        )
                    elif spins < max_writer_spin:
                        base_prods[pi] = ("TRY_LOCK", rem, pos, spins + 1, 0)
                        nxts.append(
                            (
                                OwState(
                                    slots=st.slots,
                                    enqueue_pos=st.enqueue_pos,
                                    dequeue_pos=st.dequeue_pos,
                                    dropped_events=st.dropped_events,
                                    producers=tuple(sorted(base_prods)),
                                    consumer=st.consumer,
                                    fault=None,
                                ),
                                None,
                            )
                        )
                    else:
                        if mutation == "mut_ow_unbounded_writer_spin":
                            nxts.append(
                                (
                                    OwState(
                                        slots=st.slots,
                                        enqueue_pos=st.enqueue_pos,
                                        dequeue_pos=st.dequeue_pos,
                                        dropped_events=st.dropped_events,
                                        producers=st.producers,
                                        consumer=st.consumer,
                                        fault="[ERR_OW_UNBOUNDED_SPIN] writer exceeded bounded spin budget",
                                    ),
                                    None,
                                )
                            )
                        else:
                            # Bounded spin exhausted -> drop without blocking
                            base_prods[pi] = ("IDLE", rem - 1, -1, 0, 0)
                            nxts.append(
                                (
                                    OwState(
                                        slots=st.slots,
                                        enqueue_pos=st.enqueue_pos,
                                        dequeue_pos=st.dequeue_pos,
                                        dropped_events=st.dropped_events + 1,
                                        producers=tuple(sorted(base_prods)),
                                        consumer=st.consumer,
                                        fault=None,
                                    ),
                                    "ow_writer_collision_dropped",
                                )
                            )
            elif phase == "WRITE_W0":
                idx = pos & mask
                sl = st.slots[idx]
                nsl = OwSlot(
                    seq=sl.seq,
                    w0=pos + 1,
                    w1=sl.w1,
                    active_writers=sl.active_writers,
                )
                if mutation == "mut_ow_publish_before_w1":
                    # Buggy: publish even seq BEFORE writing w1!
                    nsl_pub = OwSlot(
                        seq=saved_seq + 2,
                        w0=pos + 1,
                        w1=sl.w1,
                        active_writers=sl.active_writers,
                    )
                    base_prods[pi] = ("EARLY_PUB_W1", rem, pos, 0, saved_seq)
                    nxts.append(
                        (
                            OwState(
                                slots=_replace_ow_slot(st.slots, idx, nsl_pub),
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=tuple(sorted(base_prods)),
                                consumer=st.consumer,
                                fault=None,
                            ),
                            None,
                        )
                    )
                else:
                    base_prods[pi] = ("WRITE_W1", rem, pos, 0, saved_seq)
                    nxts.append(
                        (
                            OwState(
                                slots=_replace_ow_slot(st.slots, idx, nsl),
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=tuple(sorted(base_prods)),
                                consumer=st.consumer,
                                fault=None,
                            ),
                            None,
                        )
                    )
            elif phase == "EARLY_PUB_W1":
                idx = pos & mask
                sl = st.slots[idx]
                nsl = OwSlot(
                    seq=sl.seq,
                    w0=sl.w0,
                    w1=expected_payload(pos + 1),
                    active_writers=max(0, sl.active_writers - 1),
                )
                base_prods[pi] = ("IDLE", rem - 1, -1, 0, 0)
                nxts.append(
                    (
                        OwState(
                            slots=_replace_ow_slot(st.slots, idx, nsl),
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            producers=tuple(sorted(base_prods)),
                            consumer=st.consumer,
                            fault=None,
                        ),
                        None,
                    )
                )
            elif phase == "WRITE_W1":
                idx = pos & mask
                sl = st.slots[idx]
                nsl = OwSlot(
                    seq=sl.seq,
                    w0=sl.w0,
                    w1=expected_payload(pos + 1),
                    active_writers=sl.active_writers,
                )
                base_prods[pi] = ("PUBLISH", rem, pos, 0, saved_seq)
                nxts.append(
                    (
                        OwState(
                            slots=_replace_ow_slot(st.slots, idx, nsl),
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            producers=tuple(sorted(base_prods)),
                            consumer=st.consumer,
                            fault=None,
                        ),
                        None,
                    )
                )
            elif phase == "PUBLISH":
                idx = pos & mask
                sl = st.slots[idx]
                nsl = OwSlot(
                    seq=saved_seq + 2,
                    w0=sl.w0,
                    w1=sl.w1,
                    active_writers=max(0, sl.active_writers - 1),
                )
                base_prods[pi] = ("IDLE", rem - 1, -1, 0, 0)
                nxts.append(
                    (
                        OwState(
                            slots=_replace_ow_slot(st.slots, idx, nsl),
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=st.dequeue_pos,
                            dropped_events=st.dropped_events,
                            producers=tuple(sorted(base_prods)),
                            consumer=st.consumer,
                            fault=None,
                        ),
                        None,
                    )
                )

        # 2. Single-consumer drain() seqlock transitions
        c_phase, c_start, c_cur, c_end, c_s1, c_w0, c_w1, c_ov, c_stale_b = st.consumer
        if c_phase == "IDLE":
            if st.enqueue_pos > st.dequeue_pos:
                enq = st.enqueue_pos
                start = max(st.dequeue_pos, max(0, enq - cap))
                overwritten = start > st.dequeue_pos
                if overwritten and mutation == "mut_ow_miss_overwritten_flag":
                    nxts.append(
                        (
                            OwState(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=st.producers,
                                consumer=st.consumer,
                                fault="[ERR_OW_FLAG_MISSING] start > dequeue_pos without SLC_TRACE_DRAIN_FLAG_OVERWRITTEN",
                            ),
                            None,
                        )
                    )
                else:
                    wit = "ow_overwritten_flag_set" if overwritten else None
                    nxts.append(
                        (
                            OwState(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=st.producers,
                                consumer=("READ_S1", start, start, enq, 0, 0, 0, overwritten, c_stale_b),
                                fault=None,
                            ),
                            wit,
                        )
                    )
        elif c_phase == "READ_S1":
            if c_cur >= c_end:
                nxts.append(
                    (
                        OwState(
                            slots=st.slots,
                            enqueue_pos=st.enqueue_pos,
                            dequeue_pos=max(st.dequeue_pos, c_end),
                            dropped_events=st.dropped_events,
                            producers=st.producers,
                            consumer=("IDLE", 0, 0, 0, 0, 0, 0, False, c_stale_b),
                            fault=None,
                        ),
                        None,
                    )
                )
            else:
                sl = st.slots[c_cur & mask]
                if (sl.seq & 1) == 1 and mutation != "mut_ow_ignore_odd_seq":
                    # Slot currently being written -> skip without accepting torn data
                    nxts.append(
                        (
                            OwState(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=st.producers,
                                consumer=("READ_S1", c_start, c_cur + 1, c_end, 0, 0, 0, c_ov, c_stale_b),
                                fault=None,
                            ),
                            "ow_seqlock_retry_caught_overwrite",
                        )
                    )
                else:
                    nxts.append(
                        (
                            OwState(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=st.producers,
                                consumer=("READ_W0", c_start, c_cur, c_end, sl.seq, 0, 0, c_ov, c_stale_b),
                                fault=None,
                            ),
                            None,
                        )
                    )
        elif c_phase == "READ_W0":
            sl = st.slots[c_cur & mask]
            nxts.append(
                (
                    OwState(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        producers=st.producers,
                        consumer=("READ_W1", c_start, c_cur, c_end, c_s1, sl.w0, 0, c_ov, c_stale_b),
                        fault=None,
                    ),
                    None,
                )
            )
        elif c_phase == "READ_W1":
            sl = st.slots[c_cur & mask]
            nxts.append(
                (
                    OwState(
                        slots=st.slots,
                        enqueue_pos=st.enqueue_pos,
                        dequeue_pos=st.dequeue_pos,
                        dropped_events=st.dropped_events,
                        producers=st.producers,
                        consumer=("READ_S2", c_start, c_cur, c_end, c_s1, c_w0, sl.w1, c_ov, c_stale_b),
                        fault=None,
                    ),
                    None,
                )
            )
        elif c_phase == "READ_S2":
            sl = st.slots[c_cur & mask]
            s2_candidates = [sl.seq]
            if mutation == "mut_ow_missing_acquire_fence" and c_stale_b > 0 and sl.seq != c_s1:
                # Without acquire fence before s2, CPU/compiler may hoist s2 before w0/w1 loads
                s2_candidates.append(c_s1)
            for s2 in s2_candidates:
                nb = c_stale_b - 1 if (s2 != sl.seq) else c_stale_b
                if mutation == "mut_ow_ignore_odd_seq":
                    seq_ok = (c_s1 == s2)
                else:
                    seq_ok = (c_s1 == s2) and ((c_s1 & 1) == 0)
                if seq_ok and c_w0 >= c_start + 1:
                    if c_w1 != expected_payload(c_w0):
                        nxts.append(
                            (
                                OwState(
                                    slots=st.slots,
                                    enqueue_pos=st.enqueue_pos,
                                    dequeue_pos=st.dequeue_pos,
                                    dropped_events=st.dropped_events,
                                    producers=st.producers,
                                    consumer=st.consumer,
                                    fault=f"[ERR_OW_TORN_READ] accepted torn event w0={c_w0} w1={c_w1} "
                                          f"(expected {expected_payload(c_w0)}) s1={c_s1} s2={s2}",
                                ),
                                None,
                            )
                        )
                    else:
                        nxts.append(
                            (
                                OwState(
                                    slots=st.slots,
                                    enqueue_pos=st.enqueue_pos,
                                    dequeue_pos=st.dequeue_pos,
                                    dropped_events=st.dropped_events,
                                    producers=st.producers,
                                    consumer=("READ_S1", c_start, c_cur + 1, c_end, 0, 0, 0, c_ov, nb),
                                    fault=None,
                                ),
                                "ow_seqlock_clean_read",
                            )
                        )
                else:
                    nxts.append(
                        (
                            OwState(
                                slots=st.slots,
                                enqueue_pos=st.enqueue_pos,
                                dequeue_pos=st.dequeue_pos,
                                dropped_events=st.dropped_events,
                                producers=st.producers,
                                consumer=("READ_S1", c_start, c_cur + 1, c_end, 0, 0, 0, c_ov, nb),
                                fault=None,
                            ),
                            "ow_seqlock_retry_caught_overwrite",
                        )
                    )

        if not nxts:
            return (
                False,
                len(visited),
                witnesses,
                f"[ERR_OW_DEADLOCK] non-terminal deadlock enq={st.enqueue_pos} deq={st.dequeue_pos}",
            )

        for nst, wit in nxts:
            if wit is not None:
                witnesses.add(wit)
            if nst not in visited:
                visited.add(nst)
                if len(visited) > MAX_STATES_PER_SCENARIO:
                    return False, len(visited), witnesses, "[ERR_STATE_BUDGET_EXCEEDED]"
                q.append(nst)

    if mutation is None:
        missing = [w for w in req_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"[ERR_MISSING_WITNESSES] {missing}"
    return True, len(visited), witnesses, None


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for SLUICE_1.6/1.10 lock-free MPSC TraceRing (drop-newest & overwrite-oldest)"
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run mutation self-tests (assert all injected bugs are caught)",
    )
    args = parser.parse_args()

    t0 = time.monotonic()
    scenario_map: Dict[str, ScenarioConfig] = {s.name: s for s in SCENARIOS}

    if not args.self_test:
        total_states = 0
        for cfg in SCENARIOS:
            ok, n_states, _wits, err = run_scenario(cfg, mutation=None)
            total_states += n_states
            if not ok:
                print(f"FAIL [{cfg.name}]: {err} (states={n_states})", file=sys.stderr)
                return 1
            print(
                f"PASS [{cfg.name}]: {n_states:,} states, "
                f"{len(cfg.required_witnesses)}/{len(cfg.required_witnesses)} witnesses"
            )
        ok_ow, n_ow, wits_ow, err_ow = run_overwrite_seqlock_scenario(mutation=None)
        total_states += n_ow
        if not ok_ow:
            print(f"FAIL [S5_overwrite_oldest_seqlock]: {err_ow} (states={n_ow})", file=sys.stderr)
            return 1
        print(
            f"PASS [S5_overwrite_oldest_seqlock]: {n_ow:,} states, "
            f"{len(wits_ow)}/{len(wits_ow)} witnesses"
        )
        dt = time.monotonic() - t0
        print(f"ALL {len(SCENARIOS) + 1} SCENARIOS PASSED ({total_states:,} total states in {dt:.2f}s)")
        return 0

    caught = 0
    total_muts = len(MUTATIONS) + len(OVERWRITE_MUTATIONS)
    for mut_name, sc_name, expected_tag in MUTATIONS:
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

    for mut_name, expected_tag in OVERWRITE_MUTATIONS:
        ok, n_states, _wits, err = run_overwrite_seqlock_scenario(mutation=mut_name)
        if ok or err is None or expected_tag not in err:
            print(
                f"SELF-TEST FAIL: mutation '{mut_name}' on 'S5_overwrite_oldest_seqlock' "
                f"expected '{expected_tag}', got ok={ok}, err={err} (states={n_states})",
                file=sys.stderr,
            )
            return 1
        caught += 1
        print(f"CAUGHT [{mut_name}] on [S5_overwrite_oldest_seqlock] ({n_states:,} states): {err}")

    dt = time.monotonic() - t0
    print(f"ALL {caught}/{total_muts} MUTATIONS CAUGHT in {dt:.2f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
