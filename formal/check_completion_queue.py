#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for CompletionQueueCore
(src/core/completion_queue.{h,cc}):
  1. Lock-free Vyukov intrusive MPSC enqueue/drain with stub_ reinsertion
     (push_stub split into head_.exchange(&stub_) and p->next=&stub_),
     transient empty windows W1/W2/W3, SLC_CQ_FLAG_MORE, and CqNode reuse
  2. Dekker wakeup protocol (P2 seq_cst, P3 wp_.exchange(seq_cst) vs
     C_Y wp_.store(seq_cst), C_X tail_->next.load(seq_cst)) with an explicit
     ARM64 weak-memory 1-entry store-buffer model
  3. Destroy ww_ / kWait / dmu_ / dcv_ fence against producers still in
     wake_fn_ / P3..P4 after bs_ drops to 0
  4. POSIX fork() poisoning both externally and inside wake_fn_: zero writes
     to inherited state and SLC_ERR_FORK_POISONED unwind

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

STUB = -1
NONE = -2

SLC_OK = 0
SLC_ERR_BUSY = -1
SLC_ERR_ENGINE_CLOSING = -2
SLC_ERR_FORK_POISONED = -3

SLC_CQ_FLAG_MORE = 1
SLC_CQ_FLAG_TRANSIENT_EMPTY = 2


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    kind: str  # "S1" | "S2" | "S3" | "S4" | "S5"
    num_producers: int
    posts_per_producer: int
    has_wake_fn: bool
    has_destroyer: bool
    allow_fork: bool
    max_events: int
    required_witnesses: Tuple[str, ...]
    has_close_and_quiesce: bool = False


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="S1_vyukov_mpsc_2p_1c_stub_reinsert",
        kind="S1",
        num_producers=2,
        posts_per_producer=2,
        has_wake_fn=False,
        has_destroyer=False,
        allow_fork=False,
        max_events=1,
        required_witnesses=(
            "w1_transient_empty",
            "w2_transient_empty",
            "w3_transient_empty_after_push_stub",
            "push_stub_interleaved_with_p1",
            "node_reused_after_detach",
            "flag_more_returned",
            "all_events_delivered_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S2_dekker_arm64_wakeup_2p_1c",
        kind="S2",
        num_producers=2,
        posts_per_producer=1,
        has_wake_fn=True,
        has_destroyer=False,
        allow_fork=False,
        max_events=2,
        required_witnesses=(
            "dekker_p3_saw_false_woke",
            "dekker_p3_saw_true_suppressed",
            "dekker_cx_saw_node_avoided_sleep",
            "consumer_slept_and_woke",
            "all_events_delivered_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S3_destroy_ww_fence_2p_1c_1d",
        kind="S3",
        num_producers=2,
        posts_per_producer=1,
        has_wake_fn=True,
        has_destroyer=True,
        allow_fork=False,
        max_events=2,
        required_witnesses=(
            "destroy_returned_busy",
            "destroy_waited_ww_fence",
            "producer_p4_fast_cas",
            "producer_p4_slow_notify",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S4_fork_poison_in_wake_and_post",
        kind="S4",
        num_producers=2,
        posts_per_producer=1,
        has_wake_fn=True,
        has_destroyer=True,
        allow_fork=True,
        max_events=2,
        required_witnesses=(
            "fork_inside_wake_fn",
            "fork_before_post_drain_destroy",
            "child_post_fork_poisoned",
            "child_drain_fork_zero",
            "child_close_fork_poisoned",
            "child_destroy_fork_poisoned",
            "child_unwound_after_wake_fork",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="S5_close_and_quiesce_2p_1c",
        kind="S5",
        num_producers=2,
        posts_per_producer=1,
        has_wake_fn=True,
        has_destroyer=False,
        allow_fork=False,
        max_events=2,
        has_close_and_quiesce=True,
        required_witnesses=(
            "close_quiesce_returned_busy_bs",
            "close_quiesce_returned_busy_ww",
            "close_quiesce_succeeded",
        ),
    ),
)


# Producer phases (per producer i, owning CqNode i):
#   "READY"     - outside post(); can call post() if rem > 0 (or retry if node busy)
#   "P0"        - armed node & incremented bs_; about to do ww_++ (P0)
#   "P1"        - ww_ incremented & n->next = nullptr; about to head_.exchange(n) (P1)
#   "P2"        - head_.exchange(n) returned prev; about to store prev->next = n (P2)
#   "P3"        - prev->next stored (or buffered in p_sb under M2); about to wp_.exchange(true)
#   "WAKE_FN"   - wp_.exchange(true) returned false; executing wake_fn_(wake_ctx_)
#   "POST_WAKE" - exited wake_fn_; checking fork_guard_generation() != saved_fork_gen
#   "P4_LOAD"   - about to load ww_ (fast-path CAS vs slow-path kWait)
#   "P4_SLOW"   - observed kWait; about to acquire dmu_, ww_--, maybe dcv_.notify_all()
#   "DONE"      - finished all posts (or unwound via fork poison)
#
# Consumer phases:
#   "IDLE"       - outside drain()
#   "SLEEPING"   - sleeping waiting for wake_fn_() (S2/S3/S4)
#   "LOOP"       - top of drain() while (cnt < max_events)
#   "PRE_STUB"   - observed t == head_, about to run push_stub() (head_.exchange(&stub_))
#   "STUB2"      - inside push_stub(), finished head_.exchange(&stub_), about to p->next = &stub_
#   "AFTER_STUB" - finished push_stub(), about to re-read t->next
#   "DETACH"     - popped node `c_pop`, about to fill_event_and_detach & bs_--
#   "BS_DEC"     - detached node (state=IDLE), about to bs_-- (normal path)
#   "DETACH_MUT" - (M5 only) decremented bs_ BEFORE detaching `c_pop`
#   "DEKKER_CY"  - about to execute wp_.store(false, seq_cst) (C_Y)
#   "DEKKER_CX"  - executed C_Y (or buffered in c_sb under M3), about to tail_->next.load() (C_X)
#   "FINISH"     - exiting drain() with flags computed; will go to IDLE or SLEEPING
#
# Destroyer phases:
#   "INIT"       - not started (may attempt close()/destroy() if bs_ > 0 -> SLC_ERR_BUSY)
#   "WAIT_WW"    - set kClosed & kWait, sleeping in dcv_.wait(dmu_) while ww_ > 0
#   "RECHECK_WW" - woken by dcv_.notify_all(), rechecking ww_ == 0
#   "FREED"      - delete this completed


@dataclass(**_DC_KW)
class ProducerState:
    phase: str
    rem: int
    prev: int
    node_id: int
    token: int
    sb_target: int  # NONE when store buffer empty; else target link id whose .next = node_id is buffered
    saw_fork_in_wake: bool
    access_after_free: bool


@dataclass(**_DC_KW)
class NodeState:
    state: str  # "IDLE" | "ARMED"
    next: int   # NONE | STUB | node_id
    token: int  # logical event id (0 when empty)


@dataclass(**_DC_KW)
class CqSnapshot:
    head: int
    tail: int
    stub_next: int
    bs: int
    closed: bool
    ww: int
    ww_wait: bool
    wp: bool
    nodes: Tuple[NodeState, ...]
    delivered: Tuple[int, ...]
    freed: bool


@dataclass(**_DC_KW)
class CqState:
    head: int
    tail: int
    stub_next: int
    bs: int
    closed: bool
    ww: int
    ww_wait: bool
    wp: bool
    wake_sig: bool
    nodes: Tuple[NodeState, ...]
    producers: Tuple[ProducerState, ...]
    # Consumer fields
    c_phase: str
    c_cnt: int
    c_tr: bool
    c_pop: int
    c_saved_p: int
    c_sb_wp: bool  # True when C_Y (wp_ = false) is buffered in ARM64 store buffer (M3)
    c_has_slept: bool
    c_access_after_free: bool
    # Destroyer fields
    d_phase: str
    d_saw_busy: bool
    freed: bool
    # Event accounting
    next_token: int
    expected_tokens: Tuple[int, ...]
    delivered: Tuple[int, ...]
    # Fork lifecycle
    create_fork_gen: int
    cur_fork_gen: int
    fork_snapshot: Optional[CqSnapshot]
    child_ops_done: Tuple[bool, bool, bool, bool]  # (post, drain, close, destroy)
    # Fault latched by transition check
    fault: Optional[str]
    # SLUICE_1.9 exact non-terminal quiesce state
    quiesced_ok: bool = False


def _make_snapshot(st: CqState) -> CqSnapshot:
    return CqSnapshot(
        head=st.head,
        tail=st.tail,
        stub_next=st.stub_next,
        bs=st.bs,
        closed=st.closed,
        ww=st.ww,
        ww_wait=st.ww_wait,
        wp=st.wp,
        nodes=st.nodes,
        delivered=st.delivered,
        freed=st.freed,
    )


def _get_next(st: CqState, link: int) -> int:
    if link == STUB:
        return st.stub_next
    return st.nodes[link].next


def _set_next(st: CqState, link: int, val: int) -> Tuple[int, Tuple[NodeState, ...]]:
    if link == STUB:
        return val, st.nodes
    nl = list(st.nodes)
    old = nl[link]
    nl[link] = NodeState(state=old.state, next=val, token=old.token)
    return st.stub_next, tuple(nl)


def _set_node(
    nodes: Tuple[NodeState, ...], nid: int, *, state: Optional[str] = None,
    next_val: Optional[int] = None, token: Optional[int] = None,
) -> Tuple[NodeState, ...]:
    nl = list(nodes)
    old = nl[nid]
    nl[nid] = NodeState(
        state=old.state if state is None else state,
        next=old.next if next_val is None else next_val,
        token=old.token if token is None else token,
    )
    return tuple(nl)


def _replace_prod(
    prods: Tuple[ProducerState, ...], idx: int, new_p: ProducerState
) -> Tuple[ProducerState, ...]:
    pl = list(prods)
    pl[idx] = new_p
    return tuple(pl)


def _update_state(st: CqState, **kw) -> CqState:
    return CqState(
        head=kw.get("head", st.head),
        tail=kw.get("tail", st.tail),
        stub_next=kw.get("stub_next", st.stub_next),
        bs=kw.get("bs", st.bs),
        closed=kw.get("closed", st.closed),
        ww=kw.get("ww", st.ww),
        ww_wait=kw.get("ww_wait", st.ww_wait),
        wp=kw.get("wp", st.wp),
        wake_sig=kw.get("wake_sig", st.wake_sig),
        nodes=kw.get("nodes", st.nodes),
        producers=kw.get("producers", st.producers),
        c_phase=kw.get("c_phase", st.c_phase),
        c_cnt=kw.get("c_cnt", st.c_cnt),
        c_tr=kw.get("c_tr", st.c_tr),
        c_pop=kw.get("c_pop", st.c_pop),
        c_saved_p=kw.get("c_saved_p", st.c_saved_p),
        c_sb_wp=kw.get("c_sb_wp", st.c_sb_wp),
        c_has_slept=kw.get("c_has_slept", st.c_has_slept),
        c_access_after_free=kw.get("c_access_after_free", st.c_access_after_free),
        d_phase=kw.get("d_phase", st.d_phase),
        d_saw_busy=kw.get("d_saw_busy", st.d_saw_busy),
        freed=kw.get("freed", st.freed),
        next_token=kw.get("next_token", st.next_token),
        expected_tokens=kw.get("expected_tokens", st.expected_tokens),
        delivered=kw.get("delivered", st.delivered),
        create_fork_gen=kw.get("create_fork_gen", st.create_fork_gen),
        cur_fork_gen=kw.get("cur_fork_gen", st.cur_fork_gen),
        fork_snapshot=kw.get("fork_snapshot", st.fork_snapshot),
        child_ops_done=kw.get("child_ops_done", st.child_ops_done),
        fault=kw.get("fault", st.fault),
        quiesced_ok=kw.get("quiesced_ok", st.quiesced_ok),
    )


def make_initial_state(cfg: ScenarioConfig) -> CqState:
    nodes = tuple(NodeState(state="IDLE", next=NONE, token=0) for _ in range(cfg.num_producers))
    prods = tuple(
        ProducerState(
            phase="READY",
            rem=cfg.posts_per_producer,
            prev=NONE,
            node_id=i,
            token=0,
            sb_target=NONE,
            saw_fork_in_wake=False,
            access_after_free=False,
        )
        for i in range(cfg.num_producers)
    )
    c_init = "SLEEPING" if cfg.has_wake_fn else "IDLE"
    return CqState(
        head=STUB,
        tail=STUB,
        stub_next=NONE,
        bs=0,
        closed=False,
        ww=0,
        ww_wait=False,
        wp=False,
        wake_sig=False,
        nodes=nodes,
        producers=prods,
        c_phase=c_init,
        c_cnt=0,
        c_tr=False,
        c_pop=NONE,
        c_saved_p=NONE,
        c_sb_wp=False,
        c_has_slept=False,
        c_access_after_free=False,
        d_phase="INIT",
        d_saw_busy=False,
        freed=False,
        next_token=1,
        expected_tokens=(),
        delivered=(),
        create_fork_gen=0,
        cur_fork_gen=0,
        fork_snapshot=None,
        child_ops_done=(False, False, False, False),
        fault=None,
        quiesced_ok=False,
    )


def _reachable_from_tail(st: CqState) -> Tuple[Set[int], bool]:
    """Return (set of reachable non-STUB node IDs, has_cycle)."""
    visited_links: Set[int] = set()
    cur = st.tail
    while cur != NONE:
        if cur in visited_links:
            return {x for x in visited_links if x >= 0}, True
        visited_links.add(cur)
        cur = _get_next(st, cur)
    return {x for x in visited_links if x >= 0}, False


def _is_terminal(st: CqState, cfg: ScenarioConfig) -> bool:
    if st.cur_fork_gen != st.create_fork_gen:
        # In child process: wait until any in-flight wake_fn_ producer unwound and all child APIs ran
        in_wake = any(p.phase == "POST_WAKE" for p in st.producers)
        return (not in_wake) and all(st.child_ops_done)
    if cfg.has_destroyer:
        return st.d_phase == "FREED"
    if cfg.has_close_and_quiesce:
        all_p_done = all(p.phase == "DONE" and p.sb_target == NONE for p in st.producers)
        return st.quiesced_ok and all_p_done
    all_p_done = all(p.phase == "DONE" and p.sb_target == NONE for p in st.producers)
    c_quiesced = st.c_phase in ("IDLE", "SLEEPING") and (not st.c_sb_wp)
    q_empty = (st.tail == STUB and st.head == STUB and st.stub_next == NONE and st.bs == 0)
    return all_p_done and c_quiesced and q_empty and (not st.wake_sig)


def check_invariants(st: CqState, cfg: ScenarioConfig) -> Optional[str]:
    if st.fault is not None:
        return st.fault

    # INV6_FORK_ZERO_WRITE
    if st.cur_fork_gen != st.create_fork_gen:
        snap = st.fork_snapshot
        assert snap is not None
        if (
            st.head != snap.head
            or st.tail != snap.tail
            or st.stub_next != snap.stub_next
            or st.bs != snap.bs
            or st.closed != snap.closed
            or st.ww != snap.ww
            or st.ww_wait != snap.ww_wait
            or st.wp != snap.wp
            or st.nodes != snap.nodes
            or st.delivered != snap.delivered
            or st.freed != snap.freed
        ):
            return (
                "[INV6_FORK_ZERO_WRITE] child process mutated CompletionQueue after fork(): "
                f"ww {snap.ww}->{st.ww}, bs {snap.bs}->{st.bs}, head {snap.head}->{st.head}, "
                f"tail {snap.tail}->{st.tail}, wp {snap.wp}->{st.wp}, closed {snap.closed}->{st.closed}, "
                f"freed {snap.freed}->{st.freed}"
            )
        return None

    # INV1_NO_UAF
    if st.freed:
        active_prods = [
            p.phase for p in st.producers
            if p.phase in ("P0", "P1", "P2", "P3", "WAKE_FN", "POST_WAKE", "P4_LOAD", "P4_SLOW")
        ]
        if active_prods or any(p.access_after_free for p in st.producers):
            return f"[INV1_NO_UAF] freed while producers still in CQ: {active_prods}"
        if st.c_phase not in ("IDLE", "SLEEPING") or st.c_access_after_free:
            return f"[INV1_NO_UAF] freed while consumer active in drain(): c_phase={st.c_phase}"
        if st.ww != 0:
            return f"[INV1_NO_UAF] freed with ww_={st.ww} != 0"
        if st.bs != 0:
            return f"[INV1_NO_UAF] freed with bs_={st.bs} != 0"

    # INV5_NODE_STATE_SAFETY
    reachable, has_cycle = _reachable_from_tail(st)
    if has_cycle:
        return f"[INV5_NODE_STATE_SAFETY] cycle detected in MPSC intrusive list (tail={st.tail}, head={st.head})"
    for nid, nd in enumerate(st.nodes):
        if nid in reachable and nd.state != "ARMED":
            return f"[INV5_NODE_STATE_SAFETY] reachable node {nid} has state={nd.state} != ARMED"
    if st.head >= 0 and st.nodes[st.head].state != "ARMED":
        return f"[INV5_NODE_STATE_SAFETY] head_ points to non-ARMED node {st.head}"

    # INV2_EXACT_DELIVERY_NO_DUP_NO_LOSS (no duplicates at any state; exact match at terminal)
    if len(st.delivered) != len(set(st.delivered)):
        return f"[INV2_EXACT_DELIVERY_NO_DUP_NO_LOSS] duplicate delivery detected: {st.delivered}"
    if _is_terminal(st, cfg):
        if set(st.delivered) != set(st.expected_tokens):
            return (
                f"[INV2_EXACT_DELIVERY_NO_DUP_NO_LOSS] delivered={st.delivered} "
                f"!= expected={st.expected_tokens}"
            )
        # INV4_DESTROY_EMPTY_QUIESCE
        if (
            st.tail != STUB
            or st.head != STUB
            or st.stub_next != NONE
            or st.bs != 0
            or st.ww != 0
        ):
            return (
                f"[INV4_DESTROY_EMPTY_QUIESCE] terminal not empty/quiesced: "
                f"tail={st.tail}, head={st.head}, stub.next={st.stub_next}, "
                f"bs={st.bs}, ww={st.ww}"
            )

    if st.freed:
        if (
            st.tail != STUB
            or st.head != STUB
            or st.stub_next != NONE
            or st.bs != 0
            or st.ww != 0
        ):
            return (
                f"[INV4_DESTROY_EMPTY_QUIESCE] freed while not empty/quiesced: "
                f"tail={st.tail}, head={st.head}, stub.next={st.stub_next}, "
                f"bs={st.bs}, ww={st.ww}"
            )

    # INV3_NO_LOST_WAKEUP
    if cfg.has_wake_fn and (not st.freed) and st.c_phase == "SLEEPING" and (not st.wake_sig):
        undelivered = len(st.expected_tokens) - len(st.delivered)
        if undelivered > 0:
            # Is any producer still actively progressing through P1..WAKE_FN?
            # If a producer has finished P3 (is at P4_LOAD/P4_SLOW/DONE) with its store
            # buffered or flushed, nobody is left to wake the sleeping consumer.
            any_producer_will_wake = any(
                p.phase in ("P0", "P1", "P2", "P3", "WAKE_FN")
                for p in st.producers
            )
            if not any_producer_will_wake:
                return (
                    f"[INV3_NO_LOST_WAKEUP] consumer SLEEPING with {undelivered} undelivered "
                    f"item(s), wake_sig=False, wp={st.wp}, tail={st.tail}, head={st.head}, "
                    f"stub.next={st.stub_next}, p_phases={[p.phase for p in st.producers]}, "
                    f"p_sb={[p.sb_target for p in st.producers]}"
                )

    # INV7_EXACT_NON_TERMINAL_QUIESCE (SLUICE_1.9)
    if st.quiesced_ok:
        active_prods = [
            p.phase for p in st.producers
            if p.phase in ("P0", "P1", "P2", "P3", "WAKE_FN", "POST_WAKE", "P4_LOAD", "P4_SLOW")
        ]
        if (
            (not st.closed)
            or st.bs != 0
            or st.ww != 0
            or st.head != STUB
            or st.tail != STUB
            or st.stub_next != NONE
            or active_prods
        ):
            return (
                f"[INV7_EXACT_NON_TERMINAL_QUIESCE] close_and_quiesce()==SLC_OK violated: "
                f"closed={st.closed}, bs={st.bs}, ww={st.ww}, head={st.head}, tail={st.tail}, "
                f"stub_next={st.stub_next}, active_prods={active_prods}"
            )

    return None


def _step_child(
    st: CqState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[CqState, Optional[str]]]:
    out: List[Tuple[CqState, Optional[str]]] = []

    # First: any producer sitting at POST_WAKE (returned from wake_fn_ after fork inside wake_fn_)
    for idx, p in enumerate(st.producers):
        if p.phase == "POST_WAKE":
            if mut == "M7_skip_fork_check_after_wake":
                # Buggy unwind forgets fork_guard_generation() != saved_fork_gen and writes ww_!
                np = ProducerState(
                    phase="DONE", rem=0, prev=NONE, node_id=p.node_id, token=0,
                    sb_target=NONE, saw_fork_in_wake=True, access_after_free=False,
                )
                out.append((
                    _update_state(
                        st,
                        ww=max(0, st.ww - 1),
                        producers=_replace_prod(st.producers, idx, np),
                    ),
                    "child_unwound_after_wake_fork",
                ))
            else:
                # Safe unwind: return SLC_ERR_FORK_POISONED without touching ww_ / dmu_ / dcv_
                np = ProducerState(
                    phase="DONE", rem=0, prev=NONE, node_id=p.node_id, token=0,
                    sb_target=NONE, saw_fork_in_wake=True, access_after_free=False,
                )
                out.append((
                    _update_state(st, producers=_replace_prod(st.producers, idx, np)),
                    "child_unwound_after_wake_fork",
                ))
            return out

    d_post, d_drain, d_close, d_destroy = st.child_ops_done
    if not d_post:
        out.append((
            _update_state(st, child_ops_done=(True, d_drain, d_close, d_destroy)),
            "child_post_fork_poisoned",
        ))
    if not d_drain:
        out.append((
            _update_state(st, child_ops_done=(d_post, True, d_close, d_destroy)),
            "child_drain_fork_zero",
        ))
    if not d_close:
        out.append((
            _update_state(st, child_ops_done=(d_post, d_drain, True, d_destroy)),
            "child_close_fork_poisoned",
        ))
    if not d_destroy:
        out.append((
            _update_state(st, child_ops_done=(d_post, d_drain, d_close, True)),
            "child_destroy_fork_poisoned",
        ))
    return out


def _finish_drain_flags(st: CqState, cfg: ScenarioConfig) -> int:
    fl = 0
    if st.c_cnt == cfg.max_events:
        fl |= SLC_CQ_FLAG_MORE
    elif st.c_tr or st.head != st.tail:
        fl |= SLC_CQ_FLAG_TRANSIENT_EMPTY
    return fl


def step_transitions(
    st: CqState, cfg: ScenarioConfig, mut: Optional[str]
) -> List[Tuple[CqState, Optional[str]]]:
    if st.cur_fork_gen != st.create_fork_gen:
        return _step_child(st, cfg, mut)
    if st.freed:
        return []

    out: List[Tuple[CqState, Optional[str]]] = []

    # 0. External fork() in S4 (before post/drain/destroy complete)
    if cfg.allow_fork and not st.freed and st.cur_fork_gen == 0:
        if any(p.phase == "READY" for p in st.producers) and st.d_phase == "INIT":
            out.append((
                _update_state(
                    st,
                    cur_fork_gen=1,
                    fork_snapshot=_make_snapshot(st),
                ),
                "fork_before_post_drain_destroy",
            ))

    # 1. Flush any ARM64 producer store buffer (M2)
    for idx, p in enumerate(st.producers):
        if p.sb_target != NONE:
            new_stub_next, new_nodes = _set_next(st, p.sb_target, p.node_id)
            np = ProducerState(
                phase=p.phase, rem=p.rem, prev=p.prev, node_id=p.node_id,
                token=p.token, sb_target=NONE, saw_fork_in_wake=p.saw_fork_in_wake,
                access_after_free=p.access_after_free,
            )
            out.append((
                _update_state(
                    st,
                    stub_next=new_stub_next,
                    nodes=new_nodes,
                    producers=_replace_prod(st.producers, idx, np),
                ),
                None,
            ))

    # 2. Flush consumer ARM64 store buffer for C_Y (M3)
    if st.c_sb_wp:
        out.append((_update_state(st, wp=False, c_sb_wp=False), None))

    # 3. Producer transitions
    for idx, p in enumerate(st.producers):
        if p.phase == "READY":
            if p.rem > 0:
                nd = st.nodes[p.node_id]
                # Try arm_cq_node + try_add_binding
                # Under M8_skip_node_arm_cas, skip the kIdle -> kArmed CAS guard and
                # genuinely re-arm/re-enqueue an already-ARMED node through P0 -> P1 -> P2.
                if nd.state == "IDLE" or mut == "M8_skip_node_arm_cas":
                    if st.closed:
                        # try_add_binding() fails -> rollback node to kIdle, return SLC_ERR_ENGINE_CLOSING
                        np = ProducerState(
                            phase="DONE", rem=0, prev=NONE, node_id=p.node_id,
                            token=0, sb_target=NONE, saw_fork_in_wake=False,
                            access_after_free=False,
                        )
                        out.append((
                            _update_state(st, producers=_replace_prod(st.producers, idx, np)),
                            None,
                        ))
                    else:
                        tok = st.next_token
                        is_reuse = (p.rem < cfg.posts_per_producer)
                        new_nodes = _set_node(st.nodes, p.node_id, state="ARMED", next_val=NONE, token=tok)
                        np = ProducerState(
                            phase="P0", rem=p.rem - 1, prev=NONE, node_id=p.node_id,
                            token=tok, sb_target=NONE, saw_fork_in_wake=False,
                            access_after_free=False,
                        )
                        out.append((
                            _update_state(
                                st,
                                bs=st.bs + 1,
                                nodes=new_nodes,
                                producers=_replace_prod(st.producers, idx, np),
                                next_token=tok + 1,
                                expected_tokens=st.expected_tokens + (tok,),
                            ),
                            "node_reused_after_detach" if is_reuse else None,
                        ))
            else:
                np = ProducerState(
                    phase="DONE", rem=0, prev=NONE, node_id=p.node_id,
                    token=0, sb_target=NONE, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((_update_state(st, producers=_replace_prod(st.producers, idx, np)), None))

        elif p.phase == "P0":
            # ww_.fetch_add(1, acq_rel)
            np = ProducerState(
                phase="P1", rem=p.rem, prev=NONE, node_id=p.node_id,
                token=p.token, sb_target=NONE, saw_fork_in_wake=False,
                access_after_free=False,
            )
            out.append((
                _update_state(st, ww=st.ww + 1, producers=_replace_prod(st.producers, idx, np)),
                None,
            ))

        elif p.phase == "P1":
            # n->next = nullptr; prev = head_.exchange(n, acq_rel)
            old_head = st.head
            new_nodes = _set_node(st.nodes, p.node_id, next_val=NONE)
            np = ProducerState(
                phase="P2", rem=p.rem, prev=old_head, node_id=p.node_id,
                token=p.token, sb_target=NONE, saw_fork_in_wake=False,
                access_after_free=False,
            )
            wit = "push_stub_interleaved_with_p1" if st.c_phase == "STUB2" else None
            out.append((
                _update_state(
                    st,
                    head=p.node_id,
                    nodes=new_nodes,
                    producers=_replace_prod(st.producers, idx, np),
                ),
                wit,
            ))

        elif p.phase == "P2":
            next_phase = "P3" if cfg.has_wake_fn else "P4_LOAD"
            if mut == "M2_downgrade_dekker_p2_release" and cfg.has_wake_fn:
                # ARM64 weak memory: release store may sit in producer store buffer across P3!
                np = ProducerState(
                    phase=next_phase, rem=p.rem, prev=p.prev, node_id=p.node_id,
                    token=p.token, sb_target=p.prev, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(st, producers=_replace_prod(st.producers, idx, np)),
                    None,
                ))
            else:
                new_stub_next, new_nodes = _set_next(st, p.prev, p.node_id)
                np = ProducerState(
                    phase=next_phase, rem=p.rem, prev=p.prev, node_id=p.node_id,
                    token=p.token, sb_target=NONE, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(
                        st,
                        stub_next=new_stub_next,
                        nodes=new_nodes,
                        producers=_replace_prod(st.producers, idx, np),
                    ),
                    None,
                ))

        elif p.phase == "P3":
            # if (!wp_.exchange(true, seq_cst)) -> call wake_fn_()
            old_wp = st.wp
            if not old_wp:
                np = ProducerState(
                    phase="WAKE_FN", rem=p.rem, prev=p.prev, node_id=p.node_id,
                    token=p.token, sb_target=p.sb_target, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(st, wp=True, producers=_replace_prod(st.producers, idx, np)),
                    "dekker_p3_saw_false_woke",
                ))
            else:
                np = ProducerState(
                    phase="P4_LOAD", rem=p.rem, prev=p.prev, node_id=p.node_id,
                    token=p.token, sb_target=p.sb_target, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(st, wp=True, producers=_replace_prod(st.producers, idx, np)),
                    "dekker_p3_saw_true_suppressed",
                ))

        elif p.phase == "WAKE_FN":
            # Normal wake_fn_ completion: signal consumer via wake_sig (eventfd/condvar semantics;
            # never teleports consumer into drain() if owner thread is currently in destroy()).
            np = ProducerState(
                phase="P4_LOAD", rem=p.rem, prev=p.prev, node_id=p.node_id,
                token=p.token, sb_target=p.sb_target, saw_fork_in_wake=False,
                access_after_free=False,
            )
            out.append((
                _update_state(
                    st,
                    wake_sig=True,
                    producers=_replace_prod(st.producers, idx, np),
                ),
                None,
            ))
            # S4: fork() happens INSIDE wake_fn_()
            if cfg.allow_fork and st.cur_fork_gen == 0:
                fp = ProducerState(
                    phase="POST_WAKE", rem=p.rem, prev=p.prev, node_id=p.node_id,
                    token=p.token, sb_target=p.sb_target, saw_fork_in_wake=True,
                    access_after_free=False,
                )
                forked_st = _update_state(
                    st,
                    producers=_replace_prod(st.producers, idx, fp),
                    cur_fork_gen=1,
                )
                forked_st = _update_state(forked_st, fork_snapshot=_make_snapshot(forked_st))
                out.append((forked_st, "fork_inside_wake_fn"))

        elif p.phase == "P4_LOAD":
            # Fast-path CAS when kWait == 0, else enter P4_SLOW (LockGuard(dmu_))
            next_p = "READY" if p.rem > 0 else "DONE"
            if st.ww_wait:
                np = ProducerState(
                    phase="P4_SLOW", rem=p.rem, prev=NONE, node_id=p.node_id,
                    token=0, sb_target=p.sb_target, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(st, producers=_replace_prod(st.producers, idx, np)),
                    None,
                ))
            else:
                np = ProducerState(
                    phase=next_p, rem=p.rem, prev=NONE, node_id=p.node_id,
                    token=0, sb_target=p.sb_target, saw_fork_in_wake=False,
                    access_after_free=False,
                )
                out.append((
                    _update_state(
                        st,
                        ww=st.ww - 1,
                        producers=_replace_prod(st.producers, idx, np),
                    ),
                    "producer_p4_fast_cas",
                ))

        elif p.phase == "P4_SLOW":
            new_ww = st.ww - 1
            new_d = st.d_phase
            wit = None
            if new_ww == 0 and st.d_phase == "WAIT_WW":
                if mut != "M4_skip_ww_notify_slow_path":
                    new_d = "RECHECK_WW"
                    wit = "producer_p4_slow_notify"
            next_p = "READY" if p.rem > 0 else "DONE"
            np = ProducerState(
                phase=next_p, rem=p.rem, prev=NONE, node_id=p.node_id,
                token=0, sb_target=p.sb_target, saw_fork_in_wake=False,
                access_after_free=False,
            )
            out.append((
                _update_state(
                    st,
                    ww=new_ww,
                    d_phase=new_d,
                    producers=_replace_prod(st.producers, idx, np),
                ),
                wit,
            ))

    # 4. Consumer transitions (single consumer; cannot enter drain() while owner is inside destroy())
    if st.c_phase == "SLEEPING":
        if st.wake_sig and st.d_phase == "INIT":
            out.append((
                _update_state(st, wake_sig=False, c_phase="LOOP", c_cnt=0, c_tr=False),
                "consumer_slept_and_woke",
            ))

    elif st.c_phase == "IDLE":
        # Consumer can start drain() whenever there is work, a pending wake signal,
        # or transiently non-empty queue (in S2/S3/S4 an IDLE consumer after FLAG_MORE
        # drains again until empty and then sleeps).
        if st.d_phase == "INIT" and (
            st.bs > 0
            or st.wake_sig
            or st.head != st.tail
            or st.stub_next != NONE
            or (cfg.has_wake_fn and any(p.phase == "DONE" for p in st.producers))
            or any(p.phase in ("P0", "P1", "P2", "P3") for p in st.producers)
        ):
            out.append((
                _update_state(st, wake_sig=False, c_phase="LOOP", c_cnt=0, c_tr=False),
                None,
            ))

    elif st.c_phase == "LOOP":
        if st.c_cnt == cfg.max_events:
            out.append((
                _update_state(st, c_phase="IDLE", c_cnt=0, c_tr=False),
                "flag_more_returned",
            ))
        else:
            t = st.tail
            nx = _get_next(st, t)
            if t == STUB:
                if nx == NONE:
                    if st.head != STUB:
                        # W1: head_ != &stub_ while stub_.next == nullptr
                        next_after = "DEKKER_CY" if cfg.has_wake_fn else "IDLE"
                        out.append((
                            _update_state(st, c_phase=next_after, c_tr=True),
                            "w1_transient_empty",
                        ))
                    else:
                        next_after = "DEKKER_CY" if cfg.has_wake_fn else "IDLE"
                        out.append((
                            _update_state(st, c_phase=next_after, c_tr=False),
                            None,
                        ))
                else:
                    # Skip stub_: tail_ = t = nx; inspect nx->next
                    t = nx
                    nx = _get_next(st, t)
                    if nx != NONE:
                        out.append((
                            _update_state(st, tail=nx, c_phase="DETACH", c_pop=t),
                            None,
                        ))
                    else:
                        if t != st.head:
                            # W2
                            next_after = "DEKKER_CY" if cfg.has_wake_fn else "IDLE"
                            out.append((
                                _update_state(st, tail=t, c_phase=next_after, c_tr=True),
                                "w2_transient_empty",
                            ))
                        elif mut == "M6_skip_push_stub_on_last":
                            # Bug: pop last node WITHOUT push_stub(), leaving tail_ pointing to freed/popped node
                            out.append((
                                _update_state(st, tail=t, c_phase="DETACH", c_pop=t),
                                None,
                            ))
                        else:
                            # Observed t == head_; enter PRE_STUB before push_stub()
                            out.append((
                                _update_state(st, tail=t, c_phase="PRE_STUB"),
                                None,
                            ))
            else:
                if nx != NONE:
                    out.append((
                        _update_state(st, tail=nx, c_phase="DETACH", c_pop=t),
                        None,
                    ))
                else:
                    if t != st.head:
                        # W2
                        next_after = "DEKKER_CY" if cfg.has_wake_fn else "IDLE"
                        out.append((
                            _update_state(st, c_phase=next_after, c_tr=True),
                            "w2_transient_empty",
                        ))
                    elif mut == "M6_skip_push_stub_on_last":
                        # Bug: pop last node WITHOUT push_stub()
                        out.append((
                            _update_state(st, c_phase="DETACH", c_pop=t),
                            None,
                        ))
                    else:
                        # Observed t == head_; enter PRE_STUB before push_stub()
                        out.append((
                            _update_state(st, c_phase="PRE_STUB"),
                            None,
                        ))

    elif st.c_phase == "PRE_STUB":
        # push_stub() step 1: stub_.next = nullptr; p = head_.exchange(&stub_)
        old_head = st.head
        out.append((
            _update_state(
                st,
                stub_next=NONE,
                head=STUB,
                c_phase="STUB2",
                c_saved_p=old_head,
            ),
            None,
        ))

    elif st.c_phase == "STUB2":
        # push_stub() step 2: p->next.store(&stub_, release)
        new_stub_next, new_nodes = _set_next(st, st.c_saved_p, STUB)
        out.append((
            _update_state(
                st,
                stub_next=new_stub_next,
                nodes=new_nodes,
                c_phase="AFTER_STUB",
                c_saved_p=NONE,
            ),
            None,
        ))

    elif st.c_phase == "AFTER_STUB":
        t = st.tail
        nx = _get_next(st, t)
        if nx != NONE:
            out.append((_update_state(st, tail=nx, c_phase="DETACH", c_pop=t), None))
        else:
            # W3: producer did P1 between t != head_ check and push_stub()'s head_.exchange(&stub_)!
            next_after = "DEKKER_CY" if cfg.has_wake_fn else "IDLE"
            out.append((
                _update_state(st, c_phase=next_after, c_tr=True),
                "w3_transient_empty_after_push_stub",
            ))

    elif st.c_phase == "DETACH":
        nid = st.c_pop
        tok = st.nodes[nid].token
        if mut == "M5_decrement_bs_before_detach":
            # Bug: decrement bs_ BEFORE reading/detaching node!
            out.append((
                _update_state(
                    st,
                    bs=st.bs - 1,
                    c_phase="DETACH_MUT",
                ),
                None,
            ))
        else:
            # fill_event_and_detach(pop): read token, store state = kIdle
            new_nodes = _set_node(st.nodes, nid, state="IDLE", next_val=NONE, token=0)
            out.append((
                _update_state(
                    st,
                    nodes=new_nodes,
                    delivered=st.delivered + (tok,),
                    c_phase="BS_DEC",
                    c_pop=NONE,
                    c_cnt=st.c_cnt + 1,
                ),
                None,
            ))

    elif st.c_phase == "DETACH_MUT":
        # M5 completion: finish reading/detaching pop after bs_ was already decremented
        nid = st.c_pop
        tok = st.nodes[nid].token
        new_nodes = _set_node(st.nodes, nid, state="IDLE", next_val=NONE, token=0)
        out.append((
            _update_state(
                st,
                nodes=new_nodes,
                delivered=st.delivered + (tok,),
                c_phase="LOOP",
                c_pop=NONE,
                c_cnt=st.c_cnt + 1,
            ),
            None,
        ))

    elif st.c_phase == "BS_DEC":
        out.append((_update_state(st, bs=st.bs - 1, c_phase="LOOP"), None))

    elif st.c_phase == "DEKKER_CY":
        if mut == "M3_downgrade_dekker_cy_relaxed":
            # ARM64 weak memory: relaxed store buffered in c_sb_wp across C_X!
            out.append((_update_state(st, c_sb_wp=True, c_phase="DEKKER_CX"), None))
        else:
            out.append((_update_state(st, wp=False, c_phase="DEKKER_CX"), None))

    elif st.c_phase == "DEKKER_CX":
        if _get_next(st, st.tail) != NONE:
            out.append((
                _update_state(st, c_phase="LOOP", c_tr=False),
                "dekker_cx_saw_node_avoided_sleep",
            ))
        elif st.c_sb_wp:
            # Under M3, consumer may still go to SLEEPING after its buffered store drains (wait for flush)
            out.append((
                _update_state(st, c_phase="FINISH"),
                None,
            ))
        else:
            out.append((
                _update_state(st, c_phase="FINISH"),
                None,
            ))

    elif st.c_phase == "FINISH":
        if st.c_sb_wp:
            # Do not enter SLEEPING until buffered C_Y store becomes visible (model flush on sleep)
            pass
        elif st.wake_sig:
            # Eventfd / condvar already signaled while draining -> immediately re-enter LOOP
            out.append((
                _update_state(st, wake_sig=False, c_phase="LOOP", c_cnt=0, c_tr=False),
                "consumer_slept_and_woke",
            ))
        else:
            wit = "consumer_slept_and_woke" if st.c_has_slept else None
            out.append((
                _update_state(
                    st,
                    c_phase="SLEEPING",
                    c_cnt=0,
                    c_tr=False,
                    c_has_slept=True,
                ),
                wit,
            ))

    # 5. Destroyer transitions (S3 / S4)
    if cfg.has_destroyer:
        if st.d_phase == "INIT":
            if st.bs > 0:
                if not st.d_saw_busy:
                    out.append((_update_state(st, d_saw_busy=True), "destroy_returned_busy"))
            else:
                # Only call final destroy() once no producer is in READY (so all posts happened)
                # and consumer is outside list-traversal drain phases. Symmetric rule for both
                # baseline and mutations: in DETACH/BS_DEC/DETACH_MUT, bs_ is what gates a
                # polling destroyer (baseline keeps bs_ > 0 until BS_DEC finishes; M5 drops
                # bs_ to 0 before DETACH_MUT completes, genuinely exposing UAF).
                # Producers ARE allowed to still be in P3/WAKE_FN/P4 when bs_ == 0!
                consumer_out = st.c_phase in (
                    "IDLE", "SLEEPING", "DETACH", "BS_DEC", "DETACH_MUT"
                )
                if consumer_out and all(p.phase != "READY" or p.rem == 0 for p in st.producers):
                    # CAS bs_: 0 -> kClosed
                    if st.ww != 0 and mut != "M1_remove_ww_fence":
                        # Enter slow wait: LockGuard(dmu_), ww_ |= kWait, wait while ww_ != 0
                        out.append((
                            _update_state(st, closed=True, ww_wait=True, d_phase="WAIT_WW"),
                            "destroy_waited_ww_fence",
                        ))
                    else:
                        # Either ww_ == 0 OR M1_remove_ww_fence!
                        out.append((
                            _update_state(st, closed=True, freed=True, d_phase="FREED"),
                            "destroy_completed_cleanly",
                        ))
        elif st.d_phase == "RECHECK_WW":
            if st.ww != 0:
                out.append((_update_state(st, d_phase="WAIT_WW"), None))
            else:
                out.append((
                    _update_state(st, freed=True, d_phase="FREED"),
                    "destroy_completed_cleanly",
                ))

    # 6. SLUICE_1.9 non-terminal exact close_and_quiesce() transitions (S5)
    if cfg.has_close_and_quiesce and not st.quiesced_ok:
        # Atomically sets closed=True, then checks bs == 0, ww == 0, !draining_guard, head==stub & stub.next==NONE
        if st.bs != 0:
            if not st.closed:
                out.append((_update_state(st, closed=True), "close_quiesce_returned_busy_bs"))
            elif not st.d_saw_busy:
                out.append((_update_state(st, d_saw_busy=True), "close_quiesce_returned_busy_bs"))
        elif st.ww != 0 and mut != "M9_close_quiesce_ignores_ww":
            if not st.closed:
                out.append((_update_state(st, closed=True), "close_quiesce_returned_busy_ww"))
            else:
                out.append((st, "close_quiesce_returned_busy_ww"))
        elif (
            st.c_phase not in ("IDLE", "SLEEPING")
            or st.head != STUB
            or st.stub_next != NONE
        ):
            if not st.closed:
                out.append((_update_state(st, closed=True), None))
        else:
            # Either ww == 0 (valid) OR M9_close_quiesce_ignores_ww (triggers INV7!)
            out.append((
                _update_state(st, closed=True, quiesced_ok=True),
                "close_quiesce_succeeded",
            ))

    return out


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_initial_state(cfg)
    visited: Set[CqState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg)
        if err is not None:
            return False, len(visited), witnesses, err

        if _is_terminal(st, cfg):
            if cfg.kind in ("S1", "S2") and set(st.delivered) == set(st.expected_tokens):
                witnesses.add("all_events_delivered_cleanly")
            continue

        transitions = step_transitions(st, cfg, mutation)
        if not transitions:
            return (
                False,
                len(visited),
                witnesses,
                f"[DEADLOCK] non-terminal deadlock: head={st.head}, tail={st.tail}, "
                f"stub_next={st.stub_next}, bs={st.bs}, ww={st.ww}, ww_wait={st.ww_wait}, "
                f"wp={st.wp}, wake_sig={st.wake_sig}, c_phase={st.c_phase}, d_phase={st.d_phase}, "
                f"producers={[(p.phase, p.rem, p.sb_target) for p in st.producers]}",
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
    ("M1_remove_ww_fence", "S3_destroy_ww_fence_2p_1c_1d", "INV1_NO_UAF"),
    ("M2_downgrade_dekker_p2_release", "S2_dekker_arm64_wakeup_2p_1c", "INV3_NO_LOST_WAKEUP"),
    ("M3_downgrade_dekker_cy_relaxed", "S2_dekker_arm64_wakeup_2p_1c", "INV3_NO_LOST_WAKEUP"),
    ("M4_skip_ww_notify_slow_path", "S3_destroy_ww_fence_2p_1c_1d", "DEADLOCK"),
    ("M5_decrement_bs_before_detach", "S3_destroy_ww_fence_2p_1c_1d", "INV1_NO_UAF"),
    ("M6_skip_push_stub_on_last", "S1_vyukov_mpsc_2p_1c_stub_reinsert", "INV5_NODE_STATE_SAFETY"),
    ("M7_skip_fork_check_after_wake", "S4_fork_poison_in_wake_and_post", "INV6_FORK_ZERO_WRITE"),
    ("M8_skip_node_arm_cas", "S1_vyukov_mpsc_2p_1c_stub_reinsert", "INV5_NODE_STATE_SAFETY"),
    ("M9_close_quiesce_ignores_ww", "S5_close_and_quiesce_2p_1c", "INV7_EXACT_NON_TERMINAL_QUIESCE"),
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for CompletionQueueCore (Vyukov MPSC, ARM64 Dekker, ww_ fence, fork poison)"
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
