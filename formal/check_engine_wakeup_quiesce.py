#!/usr/bin/env python3
"""
Exhaustive BFS state-space model checker for v0.7.0 Opt-3 EngineCore:
  1. idle_workers_ / pending_wakeups_ wakeup gating + spurious wakeup clamping
  2. Off-lock work_cv_.notify_one() + active_notifiers_ / kNotifierWait destruction fence
  3. Phase 1 Quiesce with concurrent COMPLETION_DRAIN (TrackedOpGuard) submission
  4. worker_loop() single-lock completion+pop fusion (has_pending_completion)

3 mandatory scenarios, 5 invariants, 8 --self-test mutations.
Budget: MAX_STATES_PER_SCENARIO = 500_000, total < 1_000_000.
"""

import argparse
from collections import deque
from dataclasses import dataclass
import sys
import time
from typing import Dict, List, Optional, Set, Tuple

_DC_KW = {"frozen": True, "slots": True} if sys.version_info >= (3, 10) else {"frozen": True}

MAX_STATES_PER_SCENARIO = 500_000


@dataclass(**_DC_KW)
class ScenarioConfig:
    name: str
    num_workers: int
    num_normal_producers: int
    num_drain_producers: int
    max_normal_tasks: int
    max_drain_tasks: int
    allow_spurious: bool
    required_witnesses: Tuple[str, ...] = ()
    num_grouped_producers: int = 0
    max_grouped_tasks: int = 0
    allow_batch_post: bool = False


SCENARIOS: Tuple[ScenarioConfig, ...] = (
    ScenarioConfig(
        name="wakeup_2w_2p_spurious_fusion",
        num_workers=2,
        num_normal_producers=2,
        num_drain_producers=0,
        max_normal_tasks=3,
        max_drain_tasks=0,
        allow_spurious=True,
        required_witnesses=(
            "offlock_notify_sent",
            "gating_suppressed_notify",
            "spurious_wakeup_clamped_or_handled",
            "fusion_settled_and_popped",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="quiesce_drain_uaf_2w_1n_1d",
        num_workers=2,
        num_normal_producers=1,
        num_drain_producers=1,
        max_normal_tasks=1,
        max_drain_tasks=1,
        allow_spurious=True,
        required_witnesses=(
            "drain_post_during_closing",
            "destroy_waited_phase1_quiesce",
            "destroy_waited_active_notifiers",
            "notifier_slow_path_signaled_quiesce",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="quiesce_2drain_notifiers_race",
        num_workers=2,
        num_normal_producers=0,
        num_drain_producers=2,
        max_normal_tasks=0,
        max_drain_tasks=2,
        allow_spurious=False,
        required_witnesses=(
            "destroy_waited_active_notifiers",
            "notifier_fast_cas_completed",
            "notifier_slow_path_signaled_quiesce",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="wakeup_1w_1p_single_worker",
        num_workers=1,
        num_normal_producers=1,
        num_drain_producers=0,
        max_normal_tasks=2,
        max_drain_tasks=0,
        allow_spurious=True,
        required_witnesses=(
            "offlock_notify_sent",
            "gating_suppressed_notify",
            "fusion_settled_and_popped",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="quiesce_grouped_offlock_2w_2g_1d",
        num_workers=2,
        num_normal_producers=0,
        num_drain_producers=1,
        max_normal_tasks=0,
        max_drain_tasks=1,
        allow_spurious=False,
        num_grouped_producers=2,
        max_grouped_tasks=2,
        required_witnesses=(
            "grouped_offlock_dec_no_lock",
            "grouped_offlock_dec_notified_quiesce",
            "grouped_deferred_recycle_on_exit",
            "destroy_waited_phase1_quiesce",
            "destroy_completed_cleanly",
        ),
    ),
    ScenarioConfig(
        name="batch_post_2w_2p_quiesce",
        num_workers=2,
        num_normal_producers=2,
        num_drain_producers=0,
        max_normal_tasks=3,
        max_drain_tasks=0,
        allow_spurious=True,
        allow_batch_post=True,
        required_witnesses=(
            "batch_post_woke_two",
            "batch_notifier_fast_cas",
            "batch_notifier_slow_quiesce",
            "destroy_completed_cleanly",
        ),
    ),
)


# Worker states:
#   "IDLE_SLEEP"   - sleeping in work_cv_.wait(mu_) (counted in idle_workers_)
#   "WOKEN"        - signaled or spuriously woken, waiting to reacquire mu_
#   "RUN_NORMAL"   - executing a normal task (grp == nullptr)
#   "RUN_DRAIN_OP" - executing a drain task that holds tracked_ops_
#   "PENDING_COMP" - finished execution, has_pending_completion=True, about to acquire mu_
#   "EXITED"       - exited worker_loop()
#
# Producer states:
#   "READY_N"       - normal producer ready to post (does not race with destroy() after closing_)
#   "READY_D"       - drain producer holding TrackedOpGuard (tracked_ops_ += 1), allowed during Phase 1
#   "NEED_NOTIFY"   - unlocked mu_ with active_notifiers_++, about to call work_cv_.notify_one()
#   "NOTIFY_CAS"    - finished work_cv_.notify_one(), about to run active_notifiers_ CAS/check
#   "WAIT_MU_DEC"   - observed kNotifierWait, about to lock mu_, fetch_sub(1), maybe notify quiesce_cv_
#   "DONE"          - done
#
# Destroyer states:
#   "INIT"          - not started
#   "P1_CHECK"      - holding mu_ (or ready to recheck) Phase 1 quiesce
#   "P1_WAIT"       - sleeping in quiesce_cv_.wait(mu_) for active_tasks==0 && tracked_ops==0
#   "P2_WAIT"       - set stop_workers_=True, set kNotifierWait, sleeping in quiesce_cv_.wait(mu_)
#   "P2_CHECK"      - woken from P2_WAIT, ready to recheck active_notifiers_ == 0
#   "JOINING"       - unlocked mu_, joining all worker threads
#   "FREED"         - delete this completed

@dataclass(**_DC_KW)
class EngineState:
    workers: Tuple[str, ...]
    producers: Tuple[str, ...]
    destroyer: str
    q_normal: int
    q_drain: int
    active_tasks: int
    tracked_ops: int
    closing: bool
    stop_workers: bool
    idle_workers: int
    pending_wakeups: int
    active_notifiers: int
    notifier_wait: bool
    posted_normal: int
    posted_drain: int
    completed: int
    q_grouped: int = 0
    posted_grouped: int = 0
    atomic_closing: bool = False
    deferred_nodes: int = 0


def make_initial_state(cfg: ScenarioConfig) -> EngineState:
    workers = tuple(["IDLE_SLEEP"] * cfg.num_workers)
    producers = tuple(
        sorted(
            ["READY_N"] * cfg.num_normal_producers
            + ["READY_G"] * cfg.num_grouped_producers
            + ["READY_D"] * cfg.num_drain_producers
        )
    )
    return EngineState(
        workers=workers,
        producers=producers,
        destroyer="INIT",
        q_normal=0,
        q_drain=0,
        active_tasks=0,
        tracked_ops=cfg.num_drain_producers,
        closing=False,
        stop_workers=False,
        idle_workers=cfg.num_workers,
        pending_wakeups=0,
        active_notifiers=0,
        notifier_wait=False,
        posted_normal=0,
        posted_drain=0,
        completed=0,
        q_grouped=0,
        posted_grouped=0,
        atomic_closing=False,
        deferred_nodes=0,
    )


def _canonical(
    workers: List[str],
    producers: List[str],
    destroyer: str,
    q_normal: int,
    q_drain: int,
    active_tasks: int,
    tracked_ops: int,
    closing: bool,
    stop_workers: bool,
    idle_workers: int,
    pending_wakeups: int,
    active_notifiers: int,
    notifier_wait: bool,
    posted_normal: int,
    posted_drain: int,
    completed: int,
    q_grouped: int = 0,
    posted_grouped: int = 0,
    atomic_closing: bool = False,
    deferred_nodes: int = 0,
) -> EngineState:
    return EngineState(
        workers=tuple(sorted(workers)),
        producers=tuple(sorted(producers)),
        destroyer=destroyer,
        q_normal=q_normal,
        q_drain=q_drain,
        active_tasks=active_tasks,
        tracked_ops=tracked_ops,
        closing=closing,
        stop_workers=stop_workers,
        idle_workers=idle_workers,
        pending_wakeups=pending_wakeups,
        active_notifiers=active_notifiers,
        notifier_wait=notifier_wait,
        posted_normal=posted_normal,
        posted_drain=posted_drain,
        completed=completed,
        q_grouped=q_grouped,
        posted_grouped=posted_grouped,
        atomic_closing=atomic_closing,
        deferred_nodes=deferred_nodes,
    )


def check_invariants(st: EngineState, cfg: ScenarioConfig, mutation: Optional[str]) -> Optional[str]:
    # INV-1: Zero Destruction UAF & Zero Deferred Node Leak
    if st.destroyer == "FREED":
        if any(w != "EXITED" for w in st.workers):
            return f"UAF: EngineCore freed while workers still active: {st.workers}"
        if any(
            p in ("NEED_NOTIFY", "NOTIFY_CAS", "WAIT_MU_DEC", "NEED_NOTIFY_2", "NOTIFY_CAS_2", "WAIT_MU_DEC_2")
            for p in st.producers
        ):
            return f"UAF: EngineCore freed while off-lock notifiers active: {st.producers}"
        if st.active_notifiers != 0:
            return f"UAF: EngineCore freed with active_notifiers={st.active_notifiers}"
        if st.deferred_nodes != 0:
            return f"NODE_LEAK: EngineCore freed with deferred_nodes={st.deferred_nodes}"
        if (
            st.active_tasks != 0
            or st.tracked_ops != 0
            or st.q_normal != 0
            or st.q_drain != 0
            or st.q_grouped != 0
        ):
            return (
                f"PREMATURE_FREE: freed with active_tasks={st.active_tasks}, "
                f"tracked_ops={st.tracked_ops}, q=({st.q_normal},{st.q_drain},{st.q_grouped})"
            )

    # INV-2: Zero Lost Wakeup
    total_q = st.q_normal + st.q_drain + st.q_grouped
    if not st.stop_workers and total_q > 0:
        all_sleeping = all(w == "IDLE_SLEEP" for w in st.workers)
        any_notify_in_flight = any(p in ("NEED_NOTIFY", "NEED_NOTIFY_2") for p in st.producers)
        if all_sleeping and not any_notify_in_flight:
            return (
                f"LOST_WAKEUP: queue={total_q} > 0, all workers IDLE_SLEEP, "
                f"no NEED_NOTIFY in flight (idle={st.idle_workers}, pending={st.pending_wakeups})"
            )

    # INV-3: Counter consistency
    expected_idle = sum(1 for w in st.workers if w in ("IDLE_SLEEP", "WOKEN"))
    if st.idle_workers != expected_idle:
        return f"COUNTER_MISMATCH: idle_workers={st.idle_workers} != expected={expected_idle}"
    if st.pending_wakeups < 0 or st.pending_wakeups > st.idle_workers:
        return (
            f"PENDING_BOUNDS: pending_wakeups={st.pending_wakeups} "
            f"out of [0, idle_workers={st.idle_workers}]"
        )
    expected_notifiers = sum(
        2 if p in ("NEED_NOTIFY_2", "NOTIFY_CAS_2", "WAIT_MU_DEC_2")
        else (1 if p in ("NEED_NOTIFY", "NOTIFY_CAS", "WAIT_MU_DEC") else 0)
        for p in st.producers
    )
    if st.active_notifiers != expected_notifiers:
        return (
            f"NOTIFIER_MISMATCH: active_notifiers={st.active_notifiers} "
            f"!= expected={expected_notifiers}"
        )
    running_or_pending = sum(
        1 for w in st.workers if w in ("RUN_NORMAL", "RUN_DRAIN_OP", "RUN_GROUPED", "PENDING_COMP")
    )
    if st.active_tasks != total_q + running_or_pending:
        return (
            f"ACTIVE_TASKS_MISMATCH: active_tasks={st.active_tasks} "
            f"!= q({total_q}) + running({running_or_pending})"
        )
    if st.tracked_ops < 0:
        return f"NEGATIVE_TRACKED_OPS: tracked_ops={st.tracked_ops}"

    return None


def step_transitions(
    st: EngineState, cfg: ScenarioConfig, mutation: Optional[str]
) -> Tuple[List[Tuple[str, EngineState, Optional[str]]], bool]:
    """
    Returns (list of (action_label, next_state, witness_tag), has_non_spurious_progress).
    """
    out: List[Tuple[str, EngineState, Optional[str]]] = []
    non_spurious = False

    if st.destroyer == "FREED":
        return out, False

    def canonical(
        workers: List[str],
        producers: List[str],
        destroyer: str,
        q_normal: int,
        q_drain: int,
        active_tasks: int,
        tracked_ops: int,
        closing: bool,
        stop_workers: bool,
        idle_workers: int,
        pending_wakeups: int,
        active_notifiers: int,
        notifier_wait: bool,
        posted_normal: int,
        posted_drain: int,
        completed: int,
        q_grouped: int = st.q_grouped,
        posted_grouped: int = st.posted_grouped,
        atomic_closing: bool = st.atomic_closing,
        deferred_nodes: int = st.deferred_nodes,
    ) -> EngineState:
        return _canonical(
            workers, producers, destroyer,
            q_normal, q_drain, active_tasks, tracked_ops,
            closing, stop_workers, idle_workers, pending_wakeups,
            active_notifiers, notifier_wait, posted_normal, posted_drain, completed,
            q_grouped, posted_grouped, atomic_closing, deferred_nodes,
        )

    def wake_quiesce(dest: str) -> str:
        if dest == "P1_WAIT":
            return "P1_CHECK"
        if dest == "P2_WAIT":
            return "P2_CHECK"
        return dest

    # 1. Producer transitions (deduplicate by producer state)
    seen_p_states: Set[str] = set()
    for idx, ps in enumerate(st.producers):
        if ps in seen_p_states:
            continue
        seen_p_states.add(ps)

        if ps == "READY_N":
            # Normal producer can post (only while not closing_, per sluice_c.h contract)
            # or finish if it has already posted at least once or closing_ is set.
            if not st.closing and st.posted_normal < cfg.max_normal_tasks:
                w_list = list(st.workers)
                p_list = list(st.producers)
                if mutation == "wrong_gating_strict_gt_1":
                    need_notify = st.idle_workers > (st.pending_wakeups + 1)
                else:
                    need_notify = st.idle_workers > st.pending_wakeups

                if need_notify:
                    p_list[idx] = "NEED_NOTIFY"
                    next_pending = st.pending_wakeups + 1
                    next_an = st.active_notifiers + 1
                    wit = "offlock_notify_sent"
                else:
                    p_list[idx] = "READY_N" if (st.posted_normal + 1 < cfg.max_normal_tasks) else "DONE"
                    next_pending = st.pending_wakeups
                    next_an = st.active_notifiers
                    wit = "gating_suppressed_notify"

                nxt = canonical(
                    w_list, p_list, st.destroyer,
                    st.q_normal + 1, st.q_drain,
                    st.active_tasks + 1, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, next_pending,
                    next_an, st.notifier_wait,
                    st.posted_normal + 1, st.posted_drain, st.completed,
                )
                out.append(("prod_post_normal", nxt, wit))
                non_spurious = True

            # SLUICE_1.9 post_batch(2) with amortized wakeup
            if cfg.allow_batch_post and not st.closing and (st.posted_normal + 2) <= cfg.max_normal_tasks:
                w_list = list(st.workers)
                p_list = list(st.producers)
                avail_idle = max(0, st.idle_workers - st.pending_wakeups)
                to_wake = min(avail_idle, 2)
                if mutation == "batch_post_over_pending_wakeups":
                    next_pending = st.pending_wakeups + 2
                else:
                    next_pending = st.pending_wakeups + to_wake
                next_an = st.active_notifiers + to_wake
                if to_wake == 2:
                    p_list[idx] = "NEED_NOTIFY_2"
                    wit = "batch_post_woke_two"
                elif to_wake == 1:
                    p_list[idx] = "NEED_NOTIFY"
                    wit = "offlock_notify_sent"
                else:
                    p_list[idx] = "READY_N" if (st.posted_normal + 2 < cfg.max_normal_tasks) else "DONE"
                    wit = "gating_suppressed_notify"
                nxt = canonical(
                    w_list, p_list, st.destroyer,
                    st.q_normal + 2, st.q_drain,
                    st.active_tasks + 2, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, next_pending,
                    next_an, st.notifier_wait,
                    st.posted_normal + 2, st.posted_drain, st.completed,
                )
                out.append(("prod_post_batch_2", nxt, wit))
                non_spurious = True

            # Producer can also retire early (e.g. when closing_ or done posting)
            if st.closing or st.posted_normal >= cfg.max_normal_tasks:
                p_list = list(st.producers)
                p_list[idx] = "DONE"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_normal_done", nxt, None))
                non_spurious = True

        elif ps == "READY_G":
            # Grouped producer posts 1 grouped task (allowed while not closing)
            if not st.closing and st.posted_grouped < cfg.max_grouped_tasks:
                w_list = list(st.workers)
                p_list = list(st.producers)
                need_notify = st.idle_workers > st.pending_wakeups
                if need_notify:
                    p_list[idx] = "NEED_NOTIFY"
                    next_pending = st.pending_wakeups + 1
                    next_an = st.active_notifiers + 1
                    wit = "offlock_notify_sent"
                else:
                    p_list[idx] = "DONE"
                    next_pending = st.pending_wakeups
                    next_an = st.active_notifiers
                    wit = "gating_suppressed_notify"
                nxt = canonical(
                    w_list, p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks + 1, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, next_pending,
                    next_an, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    q_grouped=st.q_grouped + 1, posted_grouped=st.posted_grouped + 1,
                )
                out.append(("prod_post_grouped", nxt, wit))
                non_spurious = True

            if st.closing or st.posted_grouped >= cfg.max_grouped_tasks:
                p_list = list(st.producers)
                p_list[idx] = "DONE"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_grouped_done", nxt, None))
                non_spurious = True

        elif ps == "READY_D":
            # Drain producer holds TrackedOpGuard (tracked_ops_ > 0) and posts a
            # COMPLETION_DRAIN task (allowed even when closing_ == True during Phase 1!).
            if not st.stop_workers and st.posted_drain < cfg.max_drain_tasks:
                p_list = list(st.producers)
                if mutation == "wrong_gating_strict_gt_1":
                    need_notify = st.idle_workers > (st.pending_wakeups + 1)
                else:
                    need_notify = st.idle_workers > st.pending_wakeups

                if need_notify:
                    p_list[idx] = "NEED_NOTIFY"
                    next_pending = st.pending_wakeups + 1
                    next_an = st.active_notifiers + 1
                else:
                    p_list[idx] = "DONE"
                    next_pending = st.pending_wakeups
                    next_an = st.active_notifiers

                wit = "drain_post_during_closing" if st.closing else "offlock_notify_sent"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain + 1,
                    st.active_tasks + 1, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, next_pending,
                    next_an, st.notifier_wait,
                    st.posted_normal, st.posted_drain + 1, st.completed,
                )
                out.append(("prod_post_drain", nxt, wit))
                non_spurious = True

        elif ps == "NEED_NOTIFY":
            # Off-lock work_cv_.notify_one(): wakes at most 1 IDLE_SLEEP worker (or no-op if none)
            p_list = list(st.producers)
            p_list[idx] = "NOTIFY_CAS"
            w_list = list(st.workers)
            for wi, ws in enumerate(w_list):
                if ws == "IDLE_SLEEP":
                    w_list[wi] = "WOKEN"
                    break
            nxt = canonical(
                w_list, p_list, st.destroyer,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("prod_notify_one", nxt, "offlock_notify_sent"))
            non_spurious = True

        elif ps == "NOTIFY_CAS":
            # Check kNotifierWait bit in active_notifiers_
            p_list = list(st.producers)
            if st.notifier_wait:
                p_list[idx] = "WAIT_MU_DEC"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_see_kwait", nxt, None))
                non_spurious = True
            else:
                # Fast-path CAS decrement (lock-free)
                can_post_more = (
                    cfg.num_normal_producers > 0
                    and st.posted_normal < cfg.max_normal_tasks
                    and not st.closing
                    and cfg.num_drain_producers == 0
                )
                p_list[idx] = "READY_N" if can_post_more else "DONE"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers - 1, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_fast_cas_dec", nxt, "notifier_fast_cas_completed"))
                non_spurious = True

        elif ps == "WAIT_MU_DEC":
            # Slow path under mu_: fetch_sub(1), if 1->0 notify quiesce_cv_
            p_list = list(st.producers)
            p_list[idx] = "DONE"
            next_an = st.active_notifiers - 1
            next_dest = st.destroyer
            wit = None
            if next_an == 0:
                if mutation != "notifier_slow_path_no_quiesce_notify":
                    next_dest = wake_quiesce(st.destroyer)
                    wit = "notifier_slow_path_signaled_quiesce"
            nxt = canonical(
                list(st.workers), p_list, next_dest,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                next_an, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("prod_slow_mu_dec", nxt, wit))
            non_spurious = True

        elif ps == "NEED_NOTIFY_2":
            # Off-lock batch notify (2 workers or notify_all)
            p_list = list(st.producers)
            p_list[idx] = "NOTIFY_CAS_2"
            w_list = list(st.workers)
            woken = 0
            for wi, ws in enumerate(w_list):
                if ws == "IDLE_SLEEP" and woken < 2:
                    w_list[wi] = "WOKEN"
                    woken += 1
            nxt = canonical(
                w_list, p_list, st.destroyer,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("prod_notify_batch_2", nxt, "batch_post_woke_two"))
            non_spurious = True

        elif ps == "NOTIFY_CAS_2":
            p_list = list(st.producers)
            if st.notifier_wait:
                p_list[idx] = "WAIT_MU_DEC_2"
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_batch_see_kwait", nxt, None))
                non_spurious = True
            else:
                can_post_more = (
                    cfg.num_normal_producers > 0
                    and st.posted_normal < cfg.max_normal_tasks
                    and not st.closing
                    and cfg.num_drain_producers == 0
                )
                p_list[idx] = "READY_N" if can_post_more else "DONE"
                dec = 1 if mutation == "batch_post_wrong_notifier_dec" else 2
                nxt = canonical(
                    list(st.workers), p_list, st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers - dec, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("prod_batch_fast_cas_dec", nxt, "batch_notifier_fast_cas"))
                non_spurious = True

        elif ps == "WAIT_MU_DEC_2":
            p_list = list(st.producers)
            p_list[idx] = "DONE"
            dec = 1 if mutation == "batch_post_wrong_notifier_dec" else 2
            next_an = st.active_notifiers - dec
            next_dest = st.destroyer
            wit = None
            if next_an == 0:
                next_dest = wake_quiesce(st.destroyer)
                wit = "batch_notifier_slow_quiesce"
            nxt = canonical(
                list(st.workers), p_list, next_dest,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                next_an, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("prod_batch_slow_mu_dec", nxt, wit))
            non_spurious = True

    # 2. Worker transitions (deduplicate by worker state)
    seen_w_states: Set[str] = set()
    for idx, ws in enumerate(st.workers):
        if ws in seen_w_states:
            continue
        seen_w_states.add(ws)

        if ws == "IDLE_SLEEP":
            # Spurious wakeup (bounded to when queue non-empty or pending_wakeups > 0 to avoid
            # pointless infinite self-loops when completely idle, while still covering all races)
            if cfg.allow_spurious and (st.q_normal > 0 or st.q_drain > 0 or st.pending_wakeups > 0):
                w_list = list(st.workers)
                w_list[idx] = "WOKEN"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_spurious_wake", nxt, "spurious_wakeup_clamped_or_handled"))
                # Note: spurious wakeup is NOT counted as non_spurious progress

        elif ws == "WOKEN":
            # Worker re-acquires mu_ after work_cv_.wait(mu_)
            w_list = list(st.workers)
            next_idle = st.idle_workers - 1
            next_pending = st.pending_wakeups
            if mutation != "stale_pending_no_dec_or_clamp":
                if next_pending > 0:
                    next_pending -= 1
            if mutation not in ("no_pending_clamp_on_spurious", "stale_pending_no_dec_or_clamp"):
                if next_pending > next_idle:
                    next_pending = next_idle

            # Pop next task or exit or go back to sleep
            if st.q_drain > 0:
                w_list[idx] = "RUN_DRAIN_OP"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain - 1,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    next_idle, next_pending,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_wake_pop_drain", nxt, None))
                non_spurious = True
            elif st.q_grouped > 0:
                w_list[idx] = "RUN_GROUPED"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    next_idle, next_pending,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    q_grouped=st.q_grouped - 1,
                )
                out.append(("worker_wake_pop_grouped", nxt, None))
                non_spurious = True
            elif st.q_normal > 0:
                w_list[idx] = "RUN_NORMAL"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal - 1, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    next_idle, next_pending,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_wake_pop_normal", nxt, None))
                non_spurious = True
            elif st.stop_workers:
                w_list[idx] = "EXITED"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    next_idle, next_pending,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_wake_exit", nxt, None))
                non_spurious = True
            else:
                # Queue empty & not stopping: go back to sleep (++idle_workers_)
                w_list[idx] = "IDLE_SLEEP"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    next_idle + 1, next_pending,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_wake_resleep", nxt, "spurious_wakeup_clamped_or_handled"))
                non_spurious = True

        elif ws == "RUN_NORMAL":
            # Finishes task execution, enters single-lock fusion (has_pending_completion = True)
            w_list = list(st.workers)
            w_list[idx] = "PENDING_COMP"
            nxt = canonical(
                w_list, list(st.producers), st.destroyer,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("worker_finish_normal", nxt, None))
            non_spurious = True

        elif ws == "RUN_DRAIN_OP":
            # Task exec.fn calls track_op_end() (tracked_ops_--) under mu_, then enters PENDING_COMP
            w_list = list(st.workers)
            w_list[idx] = "PENDING_COMP"
            next_tracked = st.tracked_ops - 1
            next_dest = st.destroyer
            if st.active_tasks == 0 and next_tracked == 0 and st.closing:
                next_dest = wake_quiesce(st.destroyer)
            nxt = canonical(
                w_list, list(st.producers), next_dest,
                st.q_normal, st.q_drain,
                st.active_tasks, next_tracked,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("worker_finish_drain_op", nxt, None))
            non_spurious = True

        elif ws == "RUN_GROUPED":
            # Grouped task finishes off-lock:
            #   prev_pooled = pooled_to_recycle (deferred_nodes + 1)
            #   prev_active = stat_active_tasks_.fetch_sub(1, seq_cst)
            #   stat_completed_tasks_.fetch_add(1, release)
            w_list = list(st.workers)
            next_active = st.active_tasks - 1
            next_completed = st.completed + 1
            if next_active == 0 and mutation != "grouped_skip_closing_check":
                w_list[idx] = "GRP_CHECK_CLOSING"
                wit = None
            else:
                w_list[idx] = "GRP_RECYCLE"
                wit = "grouped_offlock_dec_no_lock"
            nxt = canonical(
                w_list, list(st.producers), st.destroyer,
                st.q_normal, st.q_drain,
                next_active, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, next_completed,
                deferred_nodes=st.deferred_nodes + 1,
            )
            out.append(("worker_grouped_offlock_dec", nxt, wit))
            non_spurious = True

        elif ws == "GRP_CHECK_CLOSING":
            # Off-lock atomic_closing_.load(seq_cst) after prev_active == 1
            w_list = list(st.workers)
            if st.atomic_closing:
                w_list[idx] = "GRP_LOCK_NOTIFY"
                wit = None
            else:
                w_list[idx] = "GRP_RECYCLE"
                wit = "grouped_offlock_dec_no_lock"
            nxt = canonical(
                w_list, list(st.producers), st.destroyer,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("worker_grouped_check_closing", nxt, wit))
            non_spurious = True

        elif ws == "GRP_LOCK_NOTIFY":
            # Slow path under mu_: notify quiesce_cv_ if active==0 && tracked==0 && closing
            w_list = list(st.workers)
            w_list[idx] = "GRP_RECYCLE"
            next_dest = st.destroyer
            wit = None
            if st.active_tasks == 0 and st.tracked_ops == 0 and st.closing:
                if mutation != "grouped_miss_quiesce_notify":
                    next_dest = wake_quiesce(st.destroyer)
                    wit = "grouped_offlock_dec_notified_quiesce"
            nxt = canonical(
                w_list, list(st.producers), next_dest,
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("worker_grouped_lock_notify", nxt, wit))
            non_spurious = True

        elif ws == "GRP_RECYCLE":
            # Top of worker_loop under mu_: recycle prev_pooled BEFORE checking stop_workers_,
            # then pop next task / exit / sleep (no active_tasks decrement needed here).
            w_list = list(st.workers)
            if st.q_drain > 0:
                w_list[idx] = "RUN_DRAIN_OP"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain - 1,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    deferred_nodes=st.deferred_nodes - 1,
                )
                out.append(("worker_grp_recycle_pop_drain", nxt, None))
                non_spurious = True
            elif st.q_grouped > 0:
                w_list[idx] = "RUN_GROUPED"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    q_grouped=st.q_grouped - 1,
                    deferred_nodes=st.deferred_nodes - 1,
                )
                out.append(("worker_grp_recycle_pop_grouped", nxt, None))
                non_spurious = True
            elif st.q_normal > 0:
                w_list[idx] = "RUN_NORMAL"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal - 1, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    deferred_nodes=st.deferred_nodes - 1,
                )
                out.append(("worker_grp_recycle_pop_normal", nxt, None))
                non_spurious = True
            elif st.stop_workers:
                w_list[idx] = "EXITED"
                next_deferred = (
                    st.deferred_nodes
                    if mutation == "grouped_leak_prev_pooled_on_exit"
                    else st.deferred_nodes - 1
                )
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    deferred_nodes=next_deferred,
                )
                out.append(("worker_grp_recycle_exit", nxt, "grouped_deferred_recycle_on_exit"))
                non_spurious = True
            else:
                w_list[idx] = "IDLE_SLEEP"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers + 1, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    deferred_nodes=st.deferred_nodes - 1,
                )
                out.append(("worker_grp_recycle_sleep", nxt, None))
                non_spurious = True

        elif ws == "PENDING_COMP":
            # Single-lock fusion: settle previous completion (--active_tasks_, quiesce_cv_.notify_all)
            # AND pop next task / check stop_workers_ / sleep in a single mu_ acquisition!
            w_list = list(st.workers)

            if mutation == "fusion_settle_after_wait" and st.q_normal == 0 and st.q_drain == 0:
                # Buggy mutation: enters work_cv_.wait(mu_) BEFORE settling has_pending_completion!
                # active_tasks_ stays > 0 while worker sleeps -> Phase 1 Quiesce hangs forever.
                w_list[idx] = "IDLE_SLEEP"
                nxt = canonical(
                    w_list, list(st.producers), st.destroyer,
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers + 1, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("worker_fusion_bug_sleep_before_settle", nxt, None))
                non_spurious = True
                continue

            next_active = st.active_tasks - 1
            next_completed = st.completed + 1
            next_dest = st.destroyer
            if next_active == 0 and st.tracked_ops == 0 and st.closing:
                if mutation != "fusion_miss_quiesce_notify":
                    next_dest = wake_quiesce(st.destroyer)

            if st.q_drain > 0:
                w_list[idx] = "RUN_DRAIN_OP"
                nxt = canonical(
                    w_list, list(st.producers), next_dest,
                    st.q_normal, st.q_drain - 1,
                    next_active, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, next_completed,
                )
                out.append(("worker_fusion_settle_pop_drain", nxt, "fusion_settled_and_popped"))
                non_spurious = True
            elif st.q_grouped > 0:
                w_list[idx] = "RUN_GROUPED"
                nxt = canonical(
                    w_list, list(st.producers), next_dest,
                    st.q_normal, st.q_drain,
                    next_active, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, next_completed,
                    q_grouped=st.q_grouped - 1,
                )
                out.append(("worker_fusion_settle_pop_grouped", nxt, "fusion_settled_and_popped"))
                non_spurious = True
            elif st.q_normal > 0:
                w_list[idx] = "RUN_NORMAL"
                nxt = canonical(
                    w_list, list(st.producers), next_dest,
                    st.q_normal - 1, st.q_drain,
                    next_active, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, next_completed,
                )
                out.append(("worker_fusion_settle_pop_normal", nxt, "fusion_settled_and_popped"))
                non_spurious = True
            elif st.stop_workers:
                w_list[idx] = "EXITED"
                nxt = canonical(
                    w_list, list(st.producers), next_dest,
                    st.q_normal, st.q_drain,
                    next_active, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, next_completed,
                )
                out.append(("worker_fusion_settle_exit", nxt, None))
                non_spurious = True
            else:
                w_list[idx] = "IDLE_SLEEP"
                nxt = canonical(
                    w_list, list(st.producers), next_dest,
                    st.q_normal, st.q_drain,
                    next_active, st.tracked_ops,
                    st.closing, st.stop_workers,
                    st.idle_workers + 1, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, next_completed,
                )
                out.append(("worker_fusion_settle_sleep", nxt, None))
                non_spurious = True

    # 3. Destroyer transitions
    if st.destroyer == "INIT":
        # Per sluice_c.h: regular (non-drain) producers must have finished calling post()
        # before slc_engine_destroy() begins, OR we allow destroy() once normal/grouped producers
        # are done posting. Drain producers (READY_D) ARE allowed to race concurrently with
        # destroy() Phase 1 Quiesce!
        normal_producers_still_posting = any(p == "READY_N" for p in st.producers)
        grouped_producers_still_posting = any(p == "READY_G" for p in st.producers)
        if (not normal_producers_still_posting or st.posted_normal >= cfg.max_normal_tasks) and (
            not grouped_producers_still_posting or st.posted_grouped >= cfg.max_grouped_tasks
        ):
            p_list = ["DONE" if p in ("READY_N", "READY_G") else p for p in st.producers]
            if cfg.num_grouped_producers > 0:
                # Explicitly model atomic_closing_.store(true, seq_cst) BEFORE mu_ lock + closing_=true
                nxt = canonical(
                    list(st.workers), p_list, "CLOSING_ATOMIC",
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    False, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    atomic_closing=True,
                )
                out.append(("destroy_set_atomic_closing", nxt, None))
                non_spurious = True
            else:
                # Transition directly into Phase 1 (closing_ = true)
                nxt = canonical(
                    list(st.workers), p_list, "P1_CHECK",
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    True, st.stop_workers,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                    atomic_closing=True,
                )
                out.append(("destroy_begin", nxt, None))
                non_spurious = True

    elif st.destroyer == "CLOSING_ATOMIC":
        # Acquires mu_, sets closing_ = true, enters P1_CHECK
        nxt = canonical(
            list(st.workers), list(st.producers), "P1_CHECK",
            st.q_normal, st.q_drain,
            st.active_tasks, st.tracked_ops,
            True, st.stop_workers,
            st.idle_workers, st.pending_wakeups,
            st.active_notifiers, st.notifier_wait,
            st.posted_normal, st.posted_drain, st.completed,
        )
        out.append(("destroy_begin_locked", nxt, None))
        non_spurious = True

    elif st.destroyer == "P1_CHECK":
        if (st.active_tasks > 0 or st.tracked_ops > 0) and mutation != "destroy_no_quiesce_wait":
            nxt = canonical(
                list(st.workers), list(st.producers), "P1_WAIT",
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("destroy_p1_wait", nxt, "destroy_waited_phase1_quiesce"))
            non_spurious = True
        else:
            # Phase 1 complete: stop_workers_ = true, work_cv_.notify_all()
            w_list = ["WOKEN" if w == "IDLE_SLEEP" else w for w in st.workers]
            if st.active_notifiers > 0 and mutation != "no_active_notifiers_fence":
                next_kwait = (mutation != "no_kwait_bit_in_destroy")
                nxt = canonical(
                    w_list, list(st.producers), "P2_WAIT",
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, True,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, next_kwait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("destroy_p2_wait_notifiers", nxt, "destroy_waited_active_notifiers"))
                non_spurious = True
            else:
                nxt = canonical(
                    w_list, list(st.producers), "JOINING",
                    st.q_normal, st.q_drain,
                    st.active_tasks, st.tracked_ops,
                    st.closing, True,
                    st.idle_workers, st.pending_wakeups,
                    st.active_notifiers, st.notifier_wait,
                    st.posted_normal, st.posted_drain, st.completed,
                )
                out.append(("destroy_enter_joining", nxt, None))
                non_spurious = True

    elif st.destroyer == "P2_CHECK":
        if st.active_notifiers > 0:
            nxt = canonical(
                list(st.workers), list(st.producers), "P2_WAIT",
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("destroy_p2_rewait", nxt, None))
            non_spurious = True
        else:
            nxt = canonical(
                list(st.workers), list(st.producers), "JOINING",
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("destroy_p2_done_joining", nxt, None))
            non_spurious = True

    elif st.destroyer == "JOINING":
        if all(w == "EXITED" for w in st.workers):
            nxt = canonical(
                list(st.workers), list(st.producers), "FREED",
                st.q_normal, st.q_drain,
                st.active_tasks, st.tracked_ops,
                st.closing, st.stop_workers,
                st.idle_workers, st.pending_wakeups,
                st.active_notifiers, st.notifier_wait,
                st.posted_normal, st.posted_drain, st.completed,
            )
            out.append(("destroy_delete_this", nxt, "destroy_completed_cleanly"))
            non_spurious = True

    return out, non_spurious


def run_scenario(
    cfg: ScenarioConfig, mutation: Optional[str] = None
) -> Tuple[bool, int, Set[str], Optional[str]]:
    init = make_initial_state(cfg)
    visited: Set[EngineState] = {init}
    q: deque = deque([init])
    witnesses: Set[str] = set()

    while q:
        st = q.popleft()
        err = check_invariants(st, cfg, mutation)
        if err is not None:
            return False, len(visited), witnesses, err

        transitions, non_spurious = step_transitions(st, cfg, mutation)
        if st.destroyer != "FREED" and not non_spurious:
            return (
                False,
                len(visited),
                witnesses,
                f"QUIESCE_DEADLOCK: terminal non-FREED state: "
                f"destroyer={st.destroyer}, workers={st.workers}, producers={st.producers}, "
                f"q=({st.q_normal},{st.q_drain}), active={st.active_tasks}, "
                f"tracked={st.tracked_ops}, an={st.active_notifiers}, kwait={st.notifier_wait}",
            )

        for _label, nxt, wit in transitions:
            if wit is not None:
                witnesses.add(wit)
            if nxt not in visited:
                visited.add(nxt)
                if len(visited) > MAX_STATES_PER_SCENARIO:
                    return (
                        False,
                        len(visited),
                        witnesses,
                        f"STATE_BUDGET_EXCEEDED: > {MAX_STATES_PER_SCENARIO}",
                    )
                q.append(nxt)

    if mutation is None:
        missing = [w for w in cfg.required_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"MISSING_WITNESSES: {missing}"

    return True, len(visited), witnesses, None


MUTATIONS: Tuple[Tuple[str, str], ...] = (
    ("no_active_notifiers_fence", "quiesce_drain_uaf_2w_1n_1d"),
    ("stale_pending_no_dec_or_clamp", "wakeup_2w_2p_spurious_fusion"),
    ("fusion_miss_quiesce_notify", "quiesce_drain_uaf_2w_1n_1d"),
    ("wrong_gating_strict_gt_1", "wakeup_1w_1p_single_worker"),
    ("fusion_settle_after_wait", "quiesce_drain_uaf_2w_1n_1d"),
    ("no_kwait_bit_in_destroy", "quiesce_drain_uaf_2w_1n_1d"),
    ("notifier_slow_path_no_quiesce_notify", "quiesce_drain_uaf_2w_1n_1d"),
    ("destroy_no_quiesce_wait", "quiesce_drain_uaf_2w_1n_1d"),
    ("grouped_skip_closing_check", "quiesce_grouped_offlock_2w_2g_1d"),
    ("grouped_miss_quiesce_notify", "quiesce_grouped_offlock_2w_2g_1d"),
    ("grouped_leak_prev_pooled_on_exit", "quiesce_grouped_offlock_2w_2g_1d"),
    ("batch_post_wrong_notifier_dec", "batch_post_2w_2p_quiesce"),
    ("batch_post_over_pending_wakeups", "batch_post_2w_2p_quiesce"),
)


LOCKFREE_MUTATIONS: Tuple[str, ...] = (
    "lf_miss_track_closing_bit",
    "lf_miss_timer_closing_bit",
    "lf_missing_seq_cst_dekker",
    "lf_clone_allows_zero_after_close",
    "lf_track_end_dec_before_lock_uaf",
)


def run_lockfree_quiesce_scenario(
    mutation: Optional[str] = None,
) -> Tuple[bool, int, Set[str], Optional[str]]:
    """
    Exhaustive BFS for lock-free tracked_state_ (kTrackClosingBit/kTrackStopBit/count)
    and pending_timer_state_ (kTimerClosingBit/count) interleaved with active task
    completion, request_close(), and destroy() Phase 1 Quiesce + Phase 2 P2_JOIN.
    """
    # Actors:
    # - track_actor: "INIT" -> "HELD1" (via begin) -> "HELD2" (via clone) -> "HELD1" (via end)
    #                -> "DONE" (atomic under mu_ when count==1 && closing_bit; or buggy
    #                   "NEED_NOTIFY" when mutation == "lf_track_end_dec_before_lock_uaf")
    # - timer_actor: "INIT" -> "ARMED" (via timer_arm_op CAS)
    #                -> "DONE" (atomic under mu_ when count==1 && closing_bit)
    # - worker_actor: "RUN" -> "NEED_NOTIFY" (if fetch_sub saw 1 && closing) -> "DONE"
    # - destroyer: "INIT" -> optional "REQ_CLOSED" -> "P1_WAIT" / "P1_CHECK" -> "P2_JOIN" -> "FREED"
    # State tuple:
    # (track_act, timer_act, work_act, dest,
    #  track_cnt, track_closing_bit, track_stop_bit,
    #  timer_cnt, timer_closing_bit,
    #  active_tasks, closing_mu, dekker_stale_budget)
    init = ("INIT", "INIT", "RUN", "INIT", 0, False, False, 0, False, 1, False, 1)
    visited: Set = {init}
    q = deque([init])
    witnesses: Set[str] = set()
    req_witnesses = (
        "lf_track_end_notified_quiesce",
        "lf_timer_retire_notified_quiesce",
        "lf_track_begin_rejected_on_closing",
        "lf_timer_arm_rejected_on_closing",
        "lf_clone_succeeded_during_closing",
        "lf_destroy_quiesced_cleanly",
    )

    while q:
        st = q.popleft()
        (
            t_act,
            tm_act,
            w_act,
            dest,
            t_cnt,
            t_cbit,
            t_sbit,
            tm_cnt,
            tm_cbit,
            a_tasks,
            c_mu,
            stale_b,
        ) = st

        if dest == "FREED":
            if t_cnt != 0 or tm_cnt != 0 or a_tasks != 0:
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"LF_PREMATURE_FREE: freed with t={t_cnt}, tm={tm_cnt}, a={a_tasks}",
                )
            if t_act not in ("INIT", "DONE") or tm_act not in ("INIT", "DONE") or w_act != "DONE":
                return (
                    False,
                    len(visited),
                    witnesses,
                    f"LF_UAF: freed while actors active ({t_act}, {tm_act}, {w_act})",
                )
            continue

        nxt_list: List[Tuple[tuple, Optional[str]]] = []

        # 1. track_op_begin / track_op_clone / track_op_end
        if t_act == "INIT":
            if t_cbit or t_sbit:
                # Rejected with SLC_ERR_ENGINE_CLOSING
                nxt_list.append(
                    (
                        ("DONE", tm_act, w_act, dest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        "lf_track_begin_rejected_on_closing",
                    )
                )
                if mutation == "lf_clone_allows_zero_after_close" and t_cnt == 0 and t_cbit:
                    # Buggy clone revives count from 0 after closing (even after Phase 1 exited)
                    nxt_list.append(
                        (
                            ("HELD1", tm_act, w_act, dest, 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                            None,
                        )
                    )
            else:
                nxt_list.append(
                    (
                        ("HELD1", tm_act, w_act, dest, t_cnt + 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
        elif t_act == "HELD1":
            # Optional clone while count > 0 and !stop_bit
            if not t_sbit and t_cnt > 0:
                wit = "lf_clone_succeeded_during_closing" if t_cbit else None
                nxt_list.append(
                    (
                        ("HELD2", tm_act, w_act, dest, t_cnt + 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        wit,
                    )
                )
            # track_op_end (1 -> 0)
            if t_cbit:
                if mutation == "lf_track_end_dec_before_lock_uaf":
                    # Buggy pre-fix order: lock-free CAS 1->0 BEFORE acquiring mu_ -> Heap-UAF window!
                    nxt_list.append(
                        (
                            ("NEED_NOTIFY", tm_act, w_act, dest, t_cnt - 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                            None,
                        )
                    )
                else:
                    # Fixed order: acquire mu_ BEFORE decrementing 1 -> 0 and notifying quiesce_cv_
                    new_t_cnt = t_cnt - 1
                    all_zero = (a_tasks == 0 and new_t_cnt == 0 and tm_cnt == 0 and c_mu)
                    if mutation == "lf_missing_seq_cst_dekker" and stale_b > 0 and all_zero and dest == "P1_WAIT":
                        nxt_list.append(
                            (
                                ("DONE", tm_act, w_act, dest, new_t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b - 1),
                                None,
                            )
                        )
                    else:
                        ndest = "P1_CHECK" if (all_zero and dest == "P1_WAIT") else dest
                        wit = "lf_track_end_notified_quiesce" if (all_zero and dest == "P1_WAIT") else None
                        nxt_list.append(
                            (
                                ("DONE", tm_act, w_act, ndest, new_t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                                wit,
                            )
                        )
            else:
                nxt_list.append(
                    (
                        ("DONE", tm_act, w_act, dest, t_cnt - 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
        elif t_act == "HELD2":
            # First end (2 -> 1): count != 1, never locks mu_
            nxt_list.append(
                (
                    ("HELD1", tm_act, w_act, dest, t_cnt - 1, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                    None,
                )
            )
        elif t_act == "NEED_NOTIFY":
            # Only reachable under mutation == "lf_track_end_dec_before_lock_uaf"
            all_zero = (a_tasks == 0 and t_cnt == 0 and tm_cnt == 0 and c_mu)
            ndest = "P1_CHECK" if (all_zero and dest == "P1_WAIT") else dest
            wit = "lf_track_end_notified_quiesce" if (all_zero and dest == "P1_WAIT") else None
            nxt_list.append(
                (
                    ("DONE", tm_act, w_act, ndest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                    wit,
                )
            )

        # 2. timer_arm_op / on_timer_op_retired
        if tm_act == "INIT":
            if tm_cbit:
                nxt_list.append(
                    (
                        (t_act, "DONE", w_act, dest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        "lf_timer_arm_rejected_on_closing",
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, "ARMED", w_act, dest, t_cnt, t_cbit, t_sbit, tm_cnt + 1, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
        elif tm_act == "ARMED":
            # on_timer_op_retired: if closing && count == 1, locks mu_ BEFORE fetch_sub(1, seq_cst) + notify
            if tm_cbit and tm_cnt == 1:
                new_tm_cnt = tm_cnt - 1
                all_zero = (a_tasks == 0 and t_cnt == 0 and new_tm_cnt == 0 and c_mu)
                ndest = "P1_CHECK" if (all_zero and dest == "P1_WAIT") else dest
                wit = "lf_timer_retire_notified_quiesce" if (all_zero and dest == "P1_WAIT") else None
                nxt_list.append(
                    (
                        (t_act, "DONE", w_act, ndest, t_cnt, t_cbit, t_sbit, new_tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        wit,
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, "DONE", w_act, dest, t_cnt, t_cbit, t_sbit, tm_cnt - 1, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )

        # 3. Worker active task completion (1 -> 0)
        if w_act == "RUN":
            if c_mu:
                nxt_list.append(
                    (
                        (t_act, tm_act, "NEED_NOTIFY", dest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks - 1, c_mu, stale_b),
                        None,
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, tm_act, "DONE", dest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks - 1, c_mu, stale_b),
                        None,
                    )
                )
        elif w_act == "NEED_NOTIFY":
            all_zero = (a_tasks == 0 and t_cnt == 0 and tm_cnt == 0 and c_mu)
            ndest = "P1_CHECK" if (all_zero and dest == "P1_WAIT") else dest
            nxt_list.append(
                (
                    (t_act, tm_act, "DONE", ndest, t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                    None,
                )
            )

        # 4. request_close() & Destroyer Phase 1 Quiesce -> Phase 2 P2_JOIN -> FREED
        if dest == "INIT":
            nt_cbit = False if mutation == "lf_miss_track_closing_bit" else True
            ntm_cbit = False if mutation == "lf_miss_timer_closing_bit" else True
            # Branch A: request_close() sets closing bits before destroy() enters
            nxt_list.append(
                (
                    (t_act, tm_act, w_act, "REQ_CLOSED", t_cnt, nt_cbit, t_sbit, tm_cnt, ntm_cbit, a_tasks, True, stale_b),
                    None,
                )
            )
            # Branch B: direct destroy()
            if a_tasks > 0 or t_cnt > 0 or tm_cnt > 0:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P1_WAIT", t_cnt, nt_cbit, t_sbit, tm_cnt, ntm_cbit, a_tasks, True, stale_b),
                        None,
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P2_JOIN", t_cnt, nt_cbit, True, tm_cnt, ntm_cbit, a_tasks, True, stale_b),
                        None,
                    )
                )
        elif dest == "REQ_CLOSED":
            if a_tasks > 0 or t_cnt > 0 or tm_cnt > 0:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P1_WAIT", t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P2_JOIN", t_cnt, t_cbit, True, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
        elif dest == "P1_CHECK":
            if a_tasks > 0 or t_cnt > 0 or tm_cnt > 0:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P1_WAIT", t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
            else:
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "P2_JOIN", t_cnt, t_cbit, True, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        None,
                    )
                )
        elif dest == "P2_JOIN":
            # Phase 2 threads_[i].join(): wait for worker actor to exit before delete this
            if w_act == "DONE":
                nxt_list.append(
                    (
                        (t_act, tm_act, w_act, "FREED", t_cnt, t_cbit, t_sbit, tm_cnt, tm_cbit, a_tasks, c_mu, stale_b),
                        "lf_destroy_quiesced_cleanly",
                    )
                )

        if not nxt_list:
            return (
                False,
                len(visited),
                witnesses,
                f"LF_QUIESCE_DEADLOCK: terminal non-FREED state: "
                f"actors=({t_act},{tm_act},{w_act}) dest={dest} "
                f"counts=(t={t_cnt},tm={tm_cnt},a={a_tasks}) bits=(tc={t_cbit},tmc={tm_cbit})",
            )

        for ns, wit in nxt_list:
            if wit is not None:
                witnesses.add(wit)
            if ns not in visited:
                visited.add(ns)
                q.append(ns)

    if mutation is None:
        missing = [w for w in req_witnesses if w not in witnesses]
        if missing:
            return False, len(visited), witnesses, f"MISSING_WITNESSES: {missing}"
    return True, len(visited), witnesses, None


def main() -> int:
    parser = argparse.ArgumentParser(
        description="BFS model checker for EngineCore Opt-3 wakeup gating & quiesce fence"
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
            ok, n_states, wits, err = run_scenario(cfg, mutation=None)
            total_states += n_states
            if not ok:
                print(f"FAIL [{cfg.name}]: {err} (states={n_states})", file=sys.stderr)
                return 1
            print(
                f"PASS [{cfg.name}]: {n_states:,} states, "
                f"{len(cfg.required_witnesses)}/{len(cfg.required_witnesses)} witnesses"
            )
        ok_lf, n_lf, wits_lf, err_lf = run_lockfree_quiesce_scenario(mutation=None)
        total_states += n_lf
        if not ok_lf:
            print(f"FAIL [lockfree_tracked_timer_quiesce]: {err_lf} (states={n_lf})", file=sys.stderr)
            return 1
        print(
            f"PASS [lockfree_tracked_timer_quiesce]: {n_lf:,} states, "
            f"{len(wits_lf)}/{len(wits_lf)} witnesses"
        )
        dt = time.monotonic() - t0
        print(f"ALL {len(SCENARIOS) + 1} SCENARIOS PASSED ({total_states:,} total states in {dt:.2f}s)")
        return 0

    # Mutation self-test mode
    caught = 0
    total_muts = len(MUTATIONS) + len(LOCKFREE_MUTATIONS)
    for mut_name, sc_name in MUTATIONS:
        cfg = scenario_map[sc_name]
        ok, n_states, _wits, err = run_scenario(cfg, mutation=mut_name)
        if ok:
            print(
                f"SELF-TEST FAIL: mutation '{mut_name}' on '{sc_name}' was NOT caught! "
                f"(states={n_states})",
                file=sys.stderr,
            )
            return 1
        caught += 1
        print(f"CAUGHT [{mut_name}] on [{sc_name}] ({n_states:,} states): {err}")

    for mut_name in LOCKFREE_MUTATIONS:
        ok, n_states, _wits, err = run_lockfree_quiesce_scenario(mutation=mut_name)
        if ok:
            print(
                f"SELF-TEST FAIL: mutation '{mut_name}' on 'lockfree_tracked_timer_quiesce' was NOT caught! "
                f"(states={n_states})",
                file=sys.stderr,
            )
            return 1
        caught += 1
        print(f"CAUGHT [{mut_name}] on [lockfree_tracked_timer_quiesce] ({n_states:,} states): {err}")

    dt = time.monotonic() - t0
    print(f"ALL {caught}/{total_muts} MUTATIONS CAUGHT in {dt:.2f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
