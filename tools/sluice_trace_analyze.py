#!/usr/bin/env python3
"""
Sluice TraceRing Diagnostics & Visualization Toolkit (v0.8.2, pure Python 3 stdlib).

Zero external dependencies. Reads Chrome Trace JSON (with optional additive `sluiceMeta`),
streaming JSONL, or plain JSON event arrays produced by `slc_engine_drain_trace()`.
Produces aligned terminal ASCII tables, schema-v1 JSON reports, and single self-contained
interactive HTML5 swimlane Gantt reports (zero CDN / zero external URLs).
"""

import argparse
from collections import Counter, defaultdict
import html
import json
import math
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple


# --- SLUICE_1.6 constants (mirrors include/sluice/sluice_c.h) ---

PRIM_NAMES = {
    1: "Engine",
    2: "ByteGate",
    3: "ResourceLane",
    4: "OrderedCommitter",
    5: "TaskGroup",
    6: "TimerHeap",
}
PRIM_IDS = {v: k for k, v in PRIM_NAMES.items()}

KIND_NAMES = {
    1: "ENQUEUED",
    2: "RUNNABLE",
    3: "STARTED",
    4: "FINISHED",
    5: "WAITING",
    6: "WOKEN",
    7: "CANCEL_TRIGGER",
    8: "CANCELLED",
    9: "FAST_GRANT",
}
KIND_IDS = {v: k for k, v in KIND_NAMES.items()}

WAIT_REASON_NAMES = {
    0: "NONE",
    1: "ENGINE_QUEUE",
    2: "GATE_BUDGET",
    3: "GATE_FIFO_OR_THROTTLE",
    4: "LANE_PERMIT",
    5: "LANE_FIFO_OR_THROTTLE",
    6: "COMMITTER_WINDOW",
    7: "COMMITTER_REORDER_GAP",
}

WAKE_REASON_NAMES = {
    0: "NONE",
    1: "WORKER_DEQUEUE",
    2: "GATE_RELEASE",
    3: "GATE_SHRINK_OR_RESIZE",
    4: "GATE_SET_BUDGET",
    5: "LANE_RELEASE",
    6: "LANE_SET_LIMIT",
    7: "COMMITTER_ADVANCE",
    8: "OP_CANCEL_UNBLOCK",
}

CANCEL_SRC_NAMES = {
    0: "NONE",
    1: "OP_CANCEL_API",
    2: "GROUP_CANCEL_API",
    3: "GROUP_REPORT_ERROR",
    4: "GROUP_SOFT_DEADLINE",
    5: "GROUP_POLL_CALLBACK",
    6: "OP_DEADLINE_ACTIVE",
    7: "OP_DEADLINE_LAZY",
    8: "GATE_BUDGET_SHRINK",
    9: "ENGINE_CLOSING",
    10: "COMMITTER_SINK_ERROR",
    11: "GROUP_DESTROY_CLEANUP",
}

FLAG_ORD64_IN_TRACE_ID = 0x01
FLAG_ORDINAL_SATURATED = 0x02
FLAG_FAST_PATH = 0x04
FLAG_TOKEN_MODE = 0x08
FLAG_SYNC_WAITER = 0x10
FLAG_SKIPPED_CANCELLED = 0x20

STAGE_ORDER = ("GateWait", "LaneWait", "QueueWait", "Exec", "CommitReorder")


def _as_int(val: Any, default: int = 0) -> int:
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return default
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return default
        try:
            return int(s, 0)
        except ValueError:
            try:
                return int(float(s))
            except ValueError:
                return default
    return default


def _parse_prim(raw: Any) -> Tuple[int, str]:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw, PRIM_NAMES.get(raw, f"Prim{raw}")
    if isinstance(raw, str):
        name = raw.strip()
        if name in PRIM_IDS:
            return PRIM_IDS[name], name
        try:
            pid = int(name, 0)
            return pid, PRIM_NAMES.get(pid, f"Prim{pid}")
        except ValueError:
            return 0, name or "Unknown"
    return 0, "Unknown"


def _parse_kind(raw: Any) -> Tuple[int, str]:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw, KIND_NAMES.get(raw, f"Kind{raw}")
    if isinstance(raw, str):
        name = raw.strip()
        if name in KIND_IDS:
            return KIND_IDS[name], name
        try:
            kid = int(name, 0)
            return kid, KIND_NAMES.get(kid, f"Kind{kid}")
        except ValueError:
            return 0, name or "UNKNOWN"
    return 0, "UNKNOWN"


def normalize_event(raw: Dict[str, Any], idx: int) -> Optional[Dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    # Skip metadata entries if mixed in JSONL arrays
    if "traceEvents" in raw or "_meta" in raw or "sluiceMeta" in raw:
        if "name" not in raw and "kind" not in raw:
            return None

    args = raw.get("args")
    if not isinstance(args, dict):
        args = {}

    # Detect Chrome Trace format vs raw slc_trace_event_t dict
    prim_id, prim_name = 0, "Unknown"
    kind_id, kind_name = 0, "UNKNOWN"
    name = raw.get("name")
    cat = raw.get("cat")
    if isinstance(name, str) and ":" in name:
        p_part, k_part = name.split(":", 1)
        prim_id, prim_name = _parse_prim(cat if cat else p_part)
        kind_id, kind_name = _parse_kind(k_part)
    else:
        if "primitive" in raw:
            prim_id, prim_name = _parse_prim(raw["primitive"])
        elif "cat" in raw:
            prim_id, prim_name = _parse_prim(raw["cat"])
        elif "primitive" in args:
            prim_id, prim_name = _parse_prim(args["primitive"])
        if "kind" in raw:
            kind_id, kind_name = _parse_kind(raw["kind"])
        elif "kind" in args:
            kind_id, kind_name = _parse_kind(args["kind"])

    # Timestamp normalization: prefer exact integer ts_ns
    if "ts_ns" in args:
        ts_ns = _as_int(args["ts_ns"])
    elif "ts_ns" in raw:
        ts_ns = _as_int(raw["ts_ns"])
    elif "ts" in raw:
        ts_val = raw["ts"]
        try:
            ts_f = float(ts_val)
            ts_ns = 0 if (math.isnan(ts_f) or math.isinf(ts_f)) else int(round(ts_f * 1000.0))
        except (TypeError, ValueError):
            ts_ns = 0
    else:
        ts_ns = 0

    seq = _as_int(args.get("seq", raw.get("event_seq", raw.get("seq", 0))))
    ticket = _as_int(args.get("ticket", raw.get("ticket_id", raw.get("ticket", 0))))
    cause = _as_int(args.get("cause", raw.get("cause_id", raw.get("cause", 0))))
    trace_id = _as_int(args.get("trace_id", raw.get("trace_id", 0)))
    obj_id = _as_int(raw.get("obj_id", args.get("obj_id", raw.get("tid", 0))))
    group_id = _as_int(args.get("group", raw.get("group_id", 0)))
    ordinal = _as_int(args.get("ord", raw.get("ordinal", 0)))
    status_code = _as_int(args.get("status", raw.get("status_code", 0)))
    wait_reason = _as_int(args.get("wait_reason", raw.get("wait_reason", 0)))
    wake_reason = _as_int(args.get("wake_reason", raw.get("wake_reason", 0)))
    cancel_source = _as_int(args.get("cancel_source", raw.get("cancel_source", 0)))
    flags = _as_int(args.get("flags", raw.get("flags", 0)))
    lane_cls = _as_int(args.get("lane_cls", raw.get("lane_cls", 0xFF)), 0xFF)
    prio = _as_int(args.get("prio", raw.get("prio", 0xFF)), 0xFF)

    exact_ordinal64 = trace_id if (flags & FLAG_ORD64_IN_TRACE_ID) else ordinal

    return {
        "_idx": idx,
        "seq": seq,
        "ts_ns": ts_ns,
        "ticket": ticket,
        "cause": cause,
        "trace_id": trace_id,
        "obj_id": obj_id,
        "group_id": group_id,
        "ordinal": ordinal,
        "exact_ordinal64": exact_ordinal64,
        "status_code": status_code,
        "prim_id": prim_id,
        "prim": prim_name,
        "kind_id": kind_id,
        "kind": kind_name,
        "wait_reason": wait_reason,
        "wake_reason": wake_reason,
        "cancel_source": cancel_source,
        "flags": flags,
        "lane_cls": lane_cls,
        "prio": prio,
    }


def load_trace_text(text: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any], List[str]]:
    """Parse Chrome Trace JSON, streaming JSONL, or plain JSON array."""
    warnings: List[str] = []
    meta: Dict[str, Any] = {}
    raw_events: List[Dict[str, Any]] = []

    stripped = text.strip()
    if not stripped:
        return [], meta, warnings

    # Try full JSON parse first (handles Chrome Trace JSON & plain arrays)
    parsed_whole = False
    try:
        doc = json.loads(stripped)
        parsed_whole = True
        if isinstance(doc, dict):
            if isinstance(doc.get("sluiceMeta"), dict):
                meta.update(doc["sluiceMeta"])
            if isinstance(doc.get("_meta"), dict):
                meta.update(doc["_meta"])
            if "traceEvents" in doc:
                te = doc["traceEvents"]
                if not isinstance(te, list):
                    raise ValueError("traceEvents must be a JSON array")
                raw_events = te
            else:
                # Single event object
                raw_events = [doc]
        elif isinstance(doc, list):
            raw_events = doc
        else:
            raise ValueError("top-level JSON must be an object or array")
    except json.JSONDecodeError:
        parsed_whole = False

    if not parsed_whole:
        # Parse as streaming JSONL
        lines = text.splitlines()
        bad_lines = 0
        for lineno, line in enumerate(lines, start=1):
            s = line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s)
            except json.JSONDecodeError as exc:
                bad_lines += 1
                if bad_lines <= 5:
                    warnings.append(f"JSONL line {lineno}: {exc.msg}")
                continue
            if not isinstance(obj, dict):
                bad_lines += 1
                if bad_lines <= 5:
                    warnings.append(f"JSONL line {lineno}: expected JSON object")
                continue
            if isinstance(obj.get("_meta"), dict):
                meta.update(obj["_meta"])
                if "name" not in obj and "kind" not in obj:
                    continue
            if isinstance(obj.get("sluiceMeta"), dict):
                meta.update(obj["sluiceMeta"])
                if "name" not in obj and "kind" not in obj:
                    continue
            raw_events.append(obj)
        if not raw_events and bad_lines > 0:
            raise ValueError(f"failed to parse trace input ({bad_lines} malformed lines)")
        if bad_lines > 5:
            warnings.append(f"... and {bad_lines - 5} more malformed JSONL lines skipped")

    events: List[Dict[str, Any]] = []
    for idx, rev in enumerate(raw_events):
        norm = normalize_event(rev, idx)
        if norm is not None:
            events.append(norm)
        else:
            warnings.append(f"skipped non-event entry at index {idx}")

    return events, meta, warnings


def percentile_nearest_rank(sorted_vals: List[float], p: float) -> float:
    """Nearest-rank percentile for p in [0, 100]."""
    if not sorted_vals:
        return 0.0
    n = len(sorted_vals)
    if p <= 0.0:
        return sorted_vals[0]
    if p >= 100.0:
        return sorted_vals[-1]
    rank = int(math.ceil((p / 100.0) * n))
    rank = max(1, min(n, rank))
    return sorted_vals[rank - 1]


def compute_stats(samples_us: List[float]) -> Dict[str, Any]:
    if not samples_us:
        return {
            "count": 0,
            "min_us": 0.0,
            "p50_us": 0.0,
            "p95_us": 0.0,
            "p99_us": 0.0,
            "max_us": 0.0,
            "mean_us": 0.0,
        }
    s = sorted(samples_us)
    total = sum(s)
    return {
        "count": len(s),
        "min_us": round(s[0], 3),
        "p50_us": round(percentile_nearest_rank(s, 50.0), 3),
        "p95_us": round(percentile_nearest_rank(s, 95.0), 3),
        "p99_us": round(percentile_nearest_rank(s, 99.0), 3),
        "max_us": round(s[-1], 3),
        "mean_us": round(total / len(s), 3),
    }


def analyze_events(
    events: List[Dict[str, Any]],
    meta: Dict[str, Any],
    warnings: Optional[List[str]] = None,
    top_hol: int = 10,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Analyze normalized TraceRing events.
    Returns (report_schema_v1, viz_payload).
    """
    warnings = list(warnings or [])

    # Check raw input seq regressions before sorting
    seq_regressions = 0
    prev_raw_seq = None
    for ev in events:
        sq = ev["seq"]
        if sq > 0:
            if prev_raw_seq is not None and sq <= prev_raw_seq:
                seq_regressions += 1
            prev_raw_seq = sq

    # Sort by monotonic event_seq (preferred), then ts_ns, then original order
    has_any_seq = any(ev["seq"] > 0 for ev in events)
    if has_any_seq:
        sorted_events = sorted(
            events,
            key=lambda e: (0 if e["seq"] > 0 else 1, e["seq"], e["ts_ns"], e["_idx"]),
        )
    else:
        sorted_events = sorted(events, key=lambda e: (e["ts_ns"], e["_idx"]))

    # Independent seq gap inspection on sorted sequence
    observed_seq_gaps = 0
    observed_missing_events = 0
    seq_gap_ranges: List[List[int]] = []
    prev_seq: Optional[int] = None
    for ev in sorted_events:
        sq = ev["seq"]
        if sq <= 0:
            continue
        if prev_seq is not None:
            if sq > prev_seq + 1:
                observed_seq_gaps += 1
                missing = sq - prev_seq - 1
                observed_missing_events += missing
                if len(seq_gap_ranges) < 20:
                    seq_gap_ranges.append([prev_seq + 1, sq - 1])
            elif sq == prev_seq:
                seq_regressions += 1
        prev_seq = sq

    meta_present = bool(meta)
    dropped_total = _as_int(meta.get("dropped_total", 0))
    transient_gap_count = _as_int(meta.get("transient_gap_count", 0))
    ring_capacity = meta.get("ring_capacity")
    trace_mask = meta.get("trace_mask")

    # Basic counters & fast-grant hit rates
    prim_counts: Counter = Counter()
    kind_counts: Counter = Counter()
    skipped_cancelled = 0
    fast_grant_by_prim: Counter = Counter()
    waiting_by_prim: Counter = Counter()

    min_ts_ns: Optional[int] = None
    max_ts_ns: Optional[int] = None

    for ev in sorted_events:
        prim_counts[ev["prim"]] += 1
        kind_counts[ev["kind"]] += 1
        if ev["flags"] & FLAG_SKIPPED_CANCELLED:
            skipped_cancelled += 1
        if ev["kind"] == "FAST_GRANT":
            fast_grant_by_prim[ev["prim"]] += 1
        elif ev["kind"] == "WAITING" and ev["prim"] in ("ByteGate", "ResourceLane"):
            waiting_by_prim[ev["prim"]] += 1
        ts = ev["ts_ns"]
        if ts > 0:
            if min_ts_ns is None or ts < min_ts_ns:
                min_ts_ns = ts
            if max_ts_ns is None or ts > max_ts_ns:
                max_ts_ns = ts

    base_ts_ns = min_ts_ns if min_ts_ns is not None else 0
    time_span_us = round((max_ts_ns - min_ts_ns) / 1000.0, 3) if (min_ts_ns is not None and max_ts_ns is not None) else 0.0

    def _hit_rate(prim_name: str) -> Dict[str, Any]:
        fg = fast_grant_by_prim[prim_name]
        wt = waiting_by_prim[prim_name]
        denom = fg + wt
        return {
            "fast_grant": fg,
            "waiting": wt,
            "hit_rate": round(fg / denom, 4) if denom > 0 else None,
        }

    total_fg = fast_grant_by_prim["ByteGate"] + fast_grant_by_prim["ResourceLane"]
    total_wt = waiting_by_prim["ByteGate"] + waiting_by_prim["ResourceLane"]
    fast_grant_stats = {
        "overall": {
            "fast_grant": total_fg,
            "waiting": total_wt,
            "hit_rate": round(total_fg / (total_fg + total_wt), 4) if (total_fg + total_wt) > 0 else None,
        },
        "ByteGate": _hit_rate("ByteGate"),
        "ResourceLane": _hit_rate("ResourceLane"),
    }

    # --- 5-Stage Per-Ticket Pairing + Gantt Spans ---
    spans: List[Dict[str, Any]] = []
    markers: List[Dict[str, Any]] = []

    gate_wait_open: Dict[Tuple[int, int], Dict[str, Any]] = {}
    lane_wait_open: Dict[Tuple[int, int], Dict[str, Any]] = {}
    queue_open: Dict[Tuple[int, int], Dict[str, Any]] = {}
    exec_open: Dict[Tuple[str, int, int], Dict[str, Any]] = {}
    commit_reorder_open: Dict[Tuple[int, int], Dict[str, Any]] = {}
    commit_window_open: Dict[Tuple[int, int], Dict[str, Any]] = {}

    gate_wait_us: List[float] = []
    lane_wait_us: List[float] = []
    queue_wait_us: List[float] = []
    exec_us: List[float] = []
    exec_breakdown_us: Dict[str, List[float]] = defaultdict(list)
    commit_reorder_us: List[float] = []
    commit_window_us: List[float] = []

    # For HoL culprit detection
    committer_t_start: Dict[int, Dict[int, int]] = defaultdict(dict)
    committer_t_wait: Dict[int, Dict[int, int]] = defaultdict(dict)
    committer_group_hint: Dict[int, Dict[int, int]] = defaultdict(dict)
    engine_exec_by_ord: Dict[int, List[Tuple[int, int, float]]] = defaultdict(list)

    # Gate/Lane FIFO_OR_THROTTLE summary
    fifo_throttle_stats: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"count": 0, "max_us": 0.0, "total_us": 0.0}
    )

    # Cancellation tree grouping
    cancel_groups: Dict[int, List[Dict[str, Any]]] = defaultdict(list)

    def _add_span(
        stage: str,
        start_ev: Dict[str, Any],
        end_ev: Dict[str, Any],
        *,
        status_override: Optional[int] = None,
        extra_reason: str = "",
    ) -> float:
        dur_ns = max(0, end_ev["ts_ns"] - start_ev["ts_ns"])
        dur_us = dur_ns / 1000.0
        st = end_ev["status_code"] if status_override is None else status_override
        spans.append(
            {
                "stage": stage,
                "prim": start_ev["prim"],
                "obj_id": start_ev["obj_id"],
                "ticket": start_ev["ticket"],
                "end_ticket": end_ev["ticket"],
                "ord": start_ev["exact_ordinal64"],
                "group": start_ev["group_id"] or end_ev["group_id"],
                "cause": end_ev["cause"] or start_ev["cause"],
                "start_us": round((start_ev["ts_ns"] - base_ts_ns) / 1000.0, 3),
                "dur_us": round(dur_us, 3),
                "start_ts_ns": start_ev["ts_ns"],
                "end_ts_ns": end_ev["ts_ns"],
                "status": st,
                "wait_reason": WAIT_REASON_NAMES.get(start_ev["wait_reason"], str(start_ev["wait_reason"])),
                "wake_reason": WAKE_REASON_NAMES.get(end_ev["wake_reason"], str(end_ev["wake_reason"])),
                "cancel_source": CANCEL_SRC_NAMES.get(end_ev["cancel_source"], str(end_ev["cancel_source"])),
                "reason": extra_reason,
                "cancelled": end_ev["kind"] == "CANCELLED" or st < 0,
            }
        )
        return dur_us

    for ev in sorted_events:
        prim = ev["prim"]
        kind = ev["kind"]
        obj_id = ev["obj_id"]
        tid = ev["ticket"]
        ord64 = ev["exact_ordinal64"]
        wr = ev["wait_reason"]
        wkr = ev["wake_reason"]
        flags = ev["flags"]

        if ev["cause"] != 0:
            cancel_groups[ev["cause"]].append(ev)

        if kind == "FAST_GRANT":
            markers.append(
                {
                    "kind": "FAST_GRANT",
                    "prim": prim,
                    "obj_id": obj_id,
                    "ticket": tid,
                    "ord": ord64,
                    "group": ev["group_id"],
                    "ts_us": round((ev["ts_ns"] - base_ts_ns) / 1000.0, 3),
                    "ts_ns": ev["ts_ns"],
                    "status": ev["status_code"],
                    "cause": ev["cause"],
                }
            )
            continue

        if kind == "CANCEL_TRIGGER":
            markers.append(
                {
                    "kind": "CANCEL_TRIGGER",
                    "prim": prim,
                    "obj_id": obj_id,
                    "ticket": tid,
                    "ord": ord64,
                    "group": ev["group_id"],
                    "ts_us": round((ev["ts_ns"] - base_ts_ns) / 1000.0, 3),
                    "ts_ns": ev["ts_ns"],
                    "status": ev["status_code"],
                    "cause": ev["cause"],
                    "cancel_source": CANCEL_SRC_NAMES.get(ev["cancel_source"], str(ev["cancel_source"])),
                }
            )
            continue

        # 1. ByteGate wait
        if prim == "ByteGate":
            key = (obj_id, tid)
            if kind == "WAITING" and tid != 0 and wr in (2, 3):
                gate_wait_open[key] = ev
            elif kind in ("WOKEN", "CANCELLED") and key in gate_wait_open:
                start_ev = gate_wait_open.pop(key)
                dur_us = _add_span("GateWait", start_ev, ev)
                gate_wait_us.append(dur_us)
                if start_ev["wait_reason"] == 3:
                    fk = f"ByteGate#{obj_id}:GATE_FIFO_OR_THROTTLE"
                    st_entry = fifo_throttle_stats[fk]
                    st_entry["count"] += 1
                    st_entry["total_us"] += dur_us
                    if dur_us > st_entry["max_us"]:
                        st_entry["max_us"] = dur_us
            continue

        # 2. ResourceLane wait + LeafExec
        if prim == "ResourceLane":
            wkey = (obj_id, tid)
            if kind == "WAITING" and tid != 0 and wr in (4, 5):
                lane_wait_open[wkey] = ev
            elif kind in ("WOKEN", "CANCELLED") and wkey in lane_wait_open:
                start_ev = lane_wait_open.pop(wkey)
                dur_us = _add_span("LaneWait", start_ev, ev)
                lane_wait_us.append(dur_us)
                if start_ev["wait_reason"] == 5:
                    fk = f"ResourceLane#{obj_id}:LANE_FIFO_OR_THROTTLE"
                    st_entry = fifo_throttle_stats[fk]
                    st_entry["count"] += 1
                    st_entry["total_us"] += dur_us
                    if dur_us > st_entry["max_us"]:
                        st_entry["max_us"] = dur_us
            elif kind == "STARTED" and tid != 0:
                exec_open[(prim, obj_id, tid)] = ev
            elif kind == "FINISHED" and tid != 0 and not (flags & FLAG_SKIPPED_CANCELLED):
                ekey = (prim, obj_id, tid)
                if ekey in exec_open:
                    start_ev = exec_open.pop(ekey)
                    dur_us = _add_span("Exec", start_ev, ev, extra_reason="ResourceLane:LeafExec")
                    exec_us.append(dur_us)
                    exec_breakdown_us["ResourceLane:LeafExec"].append(dur_us)
            continue

        # 3. Engine QueueWait + Exec
        if prim == "Engine":
            qkey = (obj_id, tid)
            if kind == "ENQUEUED" and tid != 0 and wr in (0, 1):
                queue_open[qkey] = ev
            elif kind == "RUNNABLE" and tid != 0 and qkey in queue_open:
                start_ev = queue_open.pop(qkey)
                dur_us = _add_span("QueueWait", start_ev, ev)
                queue_wait_us.append(dur_us)
            elif kind == "STARTED" and tid != 0:
                exec_open[(prim, obj_id, tid)] = ev
            elif kind == "FINISHED" and tid != 0 and not (flags & FLAG_SKIPPED_CANCELLED):
                ekey = (prim, obj_id, tid)
                if ekey in exec_open:
                    start_ev = exec_open.pop(ekey)
                    dur_us = _add_span("Exec", start_ev, ev, extra_reason="Engine:Exec")
                    exec_us.append(dur_us)
                    exec_breakdown_us["Engine:Exec"].append(dur_us)
                    engine_exec_by_ord[ord64].append((start_ev["ts_ns"], ev["ts_ns"], dur_us))
            continue

        # 4. OrderedCommitter: CommitReorder (by (obj_id, exact_ordinal64)), WindowWait (by (obj_id, ticket)), SinkExec
        if prim == "OrderedCommitter":
            if kind == "WAITING" and wr == 7:
                # Reorder-gap wait correlates by (obj_id, exact_ordinal64)
                commit_reorder_open[(obj_id, ord64)] = ev
                committer_t_wait[obj_id][ord64] = ev["ts_ns"]
                if ev["group_id"]:
                    committer_group_hint[obj_id][ord64] = ev["group_id"]
            elif kind == "WAITING" and wr == 6 and tid != 0:
                # Window backpressure correlates by (obj_id, ticket_id)
                commit_window_open[(obj_id, tid)] = ev
            elif kind == "WOKEN" and tid != 0 and (obj_id, tid) in commit_window_open:
                start_ev = commit_window_open.pop((obj_id, tid))
                dur_us = _add_span("CommitWindow", start_ev, ev)
                commit_window_us.append(dur_us)
            elif kind == "STARTED":
                # Record start timestamp for HoL culprit detection
                if ord64 not in committer_t_start[obj_id]:
                    committer_t_start[obj_id][ord64] = ev["ts_ns"]
                if ev["group_id"]:
                    committer_group_hint[obj_id][ord64] = ev["group_id"]
                rkey = (obj_id, ord64)
                if rkey in commit_reorder_open:
                    start_ev = commit_reorder_open.pop(rkey)
                    dur_us = _add_span("CommitReorder", start_ev, ev, extra_reason="COMMITTER_REORDER_GAP")
                    commit_reorder_us.append(dur_us)
                if tid != 0:
                    exec_open[(prim, obj_id, tid)] = ev
            elif kind == "FINISHED" and tid != 0 and not (flags & FLAG_SKIPPED_CANCELLED):
                ekey = (prim, obj_id, tid)
                if ekey in exec_open:
                    start_ev = exec_open.pop(ekey)
                    dur_us = _add_span("Exec", start_ev, ev, extra_reason="OrderedCommitter:SinkExec")
                    exec_us.append(dur_us)
                    exec_breakdown_us["OrderedCommitter:SinkExec"].append(dur_us)
            elif kind == "CANCELLED":
                matched_window = False
                if tid != 0 and (obj_id, tid) in commit_window_open:
                    start_ev = commit_window_open.pop((obj_id, tid))
                    dur_us = _add_span("CommitWindow", start_ev, ev)
                    commit_window_us.append(dur_us)
                    matched_window = True
                rkey = (obj_id, ord64)
                if not matched_window and rkey in commit_reorder_open:
                    start_ev = commit_reorder_open.pop(rkey)
                    dur_us = _add_span("CommitReorder", start_ev, ev, extra_reason="COMMITTER_REORDER_GAP")
                    commit_reorder_us.append(dur_us)
            continue

        # 5. Any other primitive STARTED/FINISHED
        if kind == "STARTED" and tid != 0:
            exec_open[(prim, obj_id, tid)] = ev
        elif kind == "FINISHED" and tid != 0 and not (flags & FLAG_SKIPPED_CANCELLED):
            ekey = (prim, obj_id, tid)
            if ekey in exec_open:
                start_ev = exec_open.pop(ekey)
                label = f"{prim}:Exec"
                dur_us = _add_span("Exec", start_ev, ev, extra_reason=label)
                exec_us.append(dur_us)
                exec_breakdown_us[label].append(dur_us)

    # Record unmatched CANCELLED events without an active wait as zero-width markers
    for ev in sorted_events:
        if ev["kind"] == "CANCELLED":
            markers.append(
                {
                    "kind": "CANCELLED",
                    "prim": ev["prim"],
                    "obj_id": ev["obj_id"],
                    "ticket": ev["ticket"],
                    "ord": ev["exact_ordinal64"],
                    "group": ev["group_id"],
                    "ts_us": round((ev["ts_ns"] - base_ts_ns) / 1000.0, 3),
                    "ts_ns": ev["ts_ns"],
                    "status": ev["status_code"],
                    "cause": ev["cause"],
                    "cancel_source": CANCEL_SRC_NAMES.get(ev["cancel_source"], str(ev["cancel_source"])),
                }
            )

    # Build 5-stage report dict
    gate_stats = compute_stats(gate_wait_us)
    gate_stats["fast_grant_count"] = fast_grant_by_prim["ByteGate"]
    gate_stats["unmatched_open"] = len(gate_wait_open)

    lane_stats = compute_stats(lane_wait_us)
    lane_stats["fast_grant_count"] = fast_grant_by_prim["ResourceLane"]
    lane_stats["unmatched_open"] = len(lane_wait_open)

    queue_stats = compute_stats(queue_wait_us)
    queue_stats["unmatched_open"] = len(queue_open)

    exec_stats = compute_stats(exec_us)
    exec_stats["breakdown"] = {k: compute_stats(v) for k, v in sorted(exec_breakdown_us.items())}
    exec_stats["unmatched_open"] = len(exec_open)

    reorder_gap_stats = compute_stats(commit_reorder_us)
    reorder_gap_stats["unmatched_open"] = len(commit_reorder_open)
    window_wait_stats = compute_stats(commit_window_us)
    window_wait_stats["unmatched_open"] = len(commit_window_open)

    commit_stats = dict(reorder_gap_stats)
    commit_stats["reorder_gap"] = reorder_gap_stats
    commit_stats["window_wait"] = window_wait_stats
    commit_stats["total_wait_count"] = reorder_gap_stats["count"] + window_wait_stats["count"]

    stages = {
        "GateWait": gate_stats,
        "LaneWait": lane_stats,
        "QueueWait": queue_stats,
        "Exec": exec_stats,
        "CommitReorder": commit_stats,
    }

    # --- Top-N HoL Blocking Culprit Detection ---
    culprit_acc: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for obj_id, waits in committer_t_wait.items():
        starts = committer_t_start.get(obj_id, {})
        for ord_val, t_wait in waits.items():
            # True head-of-line blocker in a strictly ordered reorder buffer:
            # the smallest predecessor c < ord that had not yet started committing at t_wait.
            # (Picking max t_start[c] would mistakenly blame ord - 1 because consecutive
            # victims drain in order right after the real head-of-line culprit unblocks.)
            best_c = None
            best_t = -1
            for c, t_start_c in starts.items():
                if c < ord_val and t_start_c > t_wait:
                    if best_c is None or c < best_c:
                        best_c = c
                        best_t = t_start_c
            if best_c is None:
                continue
            stall_us = (best_t - t_wait) / 1000.0
            ckey = (obj_id, best_c)
            entry = culprit_acc.get(ckey)
            if entry is None:
                # Enrich with Engine:Exec latency for culprit ordinal if available
                exec_match_us: Optional[float] = None
                cand_execs = engine_exec_by_ord.get(best_c, [])
                if cand_execs:
                    prior = [e for e in cand_execs if e[0] <= best_t]
                    chosen = max(prior, key=lambda e: e[2]) if prior else max(cand_execs, key=lambda e: e[2])
                    exec_match_us = round(chosen[2], 3)
                entry = {
                    "committer_obj_id": obj_id,
                    "ordinal": best_c,
                    "blocked_ordinals_set": set(),
                    "blocked_count": 0,
                    "total_stall_us": 0.0,
                    "max_stall_us": 0.0,
                    "start_ts_ns": best_t,
                    "start_us": round((best_t - base_ts_ns) / 1000.0, 3),
                    "culprit_exec_us": exec_match_us,
                    "group_id": committer_group_hint.get(obj_id, {}).get(best_c, 0),
                }
                culprit_acc[ckey] = entry
            entry["blocked_count"] += 1
            entry["blocked_ordinals_set"].add(ord_val)
            entry["total_stall_us"] += stall_us
            if stall_us > entry["max_stall_us"]:
                entry["max_stall_us"] = stall_us

    hol_culprits: List[Dict[str, Any]] = []
    for entry in sorted(
        culprit_acc.values(),
        key=lambda e: (-e["total_stall_us"], -e["blocked_count"], e["ordinal"]),
    )[: max(0, top_hol)]:
        hol_culprits.append(
            {
                "committer_obj_id": entry["committer_obj_id"],
                "ordinal": entry["ordinal"],
                "blocked_count": entry["blocked_count"],
                "blocked_ordinals": sorted(entry["blocked_ordinals_set"]),
                "total_stall_us": round(entry["total_stall_us"], 3),
                "max_stall_us": round(entry["max_stall_us"], 3),
                "start_ts_ns": entry["start_ts_ns"],
                "start_us": entry["start_us"],
                "culprit_exec_us": entry["culprit_exec_us"],
                "group_id": entry["group_id"],
            }
        )

    fifo_throttle_summary = [
        {
            "key": k,
            "count": v["count"],
            "total_us": round(v["total_us"], 3),
            "max_us": round(v["max_us"], 3),
        }
        for k, v in sorted(fifo_throttle_stats.items(), key=lambda kv: -kv[1]["total_us"])
    ]

    # --- 1-to-N Cancellation Causality Trees ---
    cancel_trees: List[Dict[str, Any]] = []
    for cause_id, gevs in cancel_groups.items():
        triggers = [e for e in gevs if e["kind"] == "CANCEL_TRIGGER"]
        victims = [e for e in gevs if e["kind"] == "CANCELLED"]
        unblocks = [e for e in gevs if e["kind"] == "WOKEN" and e["wake_reason"] == 8]
        # Skip pure non-cancel wake groups with neither trigger nor victims
        if not triggers and not victims:
            continue
        if triggers:
            tr = triggers[0]
            root = {
                "synthetic_root": False,
                "cause_id": cause_id,
                "cancel_source": CANCEL_SRC_NAMES.get(tr["cancel_source"], str(tr["cancel_source"])),
                "cancel_source_code": tr["cancel_source"],
                "primitive": tr["prim"],
                "obj_id": tr["obj_id"],
                "group_id": tr["group_id"],
                "ordinal": tr["exact_ordinal64"],
                "status_code": tr["status_code"],
                "ts_ns": tr["ts_ns"],
                "ts_us": round((tr["ts_ns"] - base_ts_ns) / 1000.0, 3),
            }
            root_ts = tr["ts_ns"]
        else:
            earliest_ts = min(e["ts_ns"] for e in gevs)
            root = {
                "synthetic_root": True,
                "cause_id": cause_id,
                "cancel_source": "UNKNOWN_DROPPED",
                "cancel_source_code": 0,
                "primitive": "Unknown",
                "obj_id": 0,
                "group_id": 0,
                "ordinal": 0,
                "status_code": 0,
                "ts_ns": earliest_ts,
                "ts_us": round((earliest_ts - base_ts_ns) / 1000.0, 3),
            }
            root_ts = earliest_ts

        prop_us: List[float] = []
        affected_prims: set = set()
        status_hist: Counter = Counter()
        victim_items: List[Dict[str, Any]] = []
        all_ts = [root_ts]
        for v in victims:
            delta_us = max(0, v["ts_ns"] - root_ts) / 1000.0
            prop_us.append(delta_us)
            affected_prims.add(v["prim"])
            status_hist[str(v["status_code"])] += 1
            all_ts.append(v["ts_ns"])
            victim_items.append(
                {
                    "primitive": v["prim"],
                    "obj_id": v["obj_id"],
                    "ticket": v["ticket"],
                    "group_id": v["group_id"],
                    "ordinal": v["exact_ordinal64"],
                    "status_code": v["status_code"],
                    "cancel_source": CANCEL_SRC_NAMES.get(v["cancel_source"], str(v["cancel_source"])),
                    "delta_us": round(delta_us, 3),
                    "ts_us": round((v["ts_ns"] - base_ts_ns) / 1000.0, 3),
                }
            )
        for u in unblocks:
            all_ts.append(u["ts_ns"])

        prop_sorted = sorted(prop_us)
        w_start = min(all_ts)
        w_end = max(all_ts)
        cancel_trees.append(
            {
                "cause_id": cause_id,
                "root": root,
                "victim_count": len(victims),
                "unblock_count": len(unblocks),
                "affected_primitives": sorted(affected_prims),
                "propagation_p95_us": round(percentile_nearest_rank(prop_sorted, 95.0), 3),
                "propagation_max_us": round(prop_sorted[-1], 3) if prop_sorted else 0.0,
                "status_histogram": dict(sorted(status_hist.items())),
                "window_start_us": round((w_start - base_ts_ns) / 1000.0, 3),
                "window_end_us": round((w_end - base_ts_ns) / 1000.0, 3),
                "victims": victim_items[:128],
                "victims_truncated": len(victim_items) > 128,
            }
        )

    cancel_trees.sort(key=lambda t: (-t["victim_count"], -t["propagation_max_us"], t["cause_id"]))

    health = {
        "total_events": len(sorted_events),
        "meta_present": meta_present,
        "dropped_total": dropped_total,
        "transient_gap_count": transient_gap_count,
        "ring_capacity": ring_capacity,
        "trace_mask": trace_mask,
        "observed_seq_gaps": observed_seq_gaps,
        "observed_missing_events": observed_missing_events,
        "seq_gap_ranges": seq_gap_ranges,
        "seq_regressions": seq_regressions,
        "skipped_cancelled_count": skipped_cancelled,
        "time_span_us": time_span_us,
        "per_primitive_counts": dict(sorted(prim_counts.items())),
        "per_kind_counts": dict(sorted(kind_counts.items())),
        "fast_grant": fast_grant_stats,
        "warnings": warnings,
    }

    report = {
        "schema_version": 1,
        "health": health,
        "stages": stages,
        "hol_culprits": hol_culprits,
        "fifo_throttle_waits": fifo_throttle_summary,
        "cancel_trees": cancel_trees,
    }

    # Build lane list & sample arrays for interactive HTML visualization
    lane_keys = sorted(
        {(s["prim"], s["obj_id"]) for s in spans} | {(m["prim"], m["obj_id"]) for m in markers},
        key=lambda k: (PRIM_IDS.get(k[0], 99), k[0], k[1]),
    )
    stage_samples_us = {
        "GateWait": [round(x, 3) for x in gate_wait_us[:512]],
        "LaneWait": [round(x, 3) for x in lane_wait_us[:512]],
        "QueueWait": [round(x, 3) for x in queue_wait_us[:512]],
        "Exec": [round(x, 3) for x in exec_us[:512]],
        "CommitReorder": [round(x, 3) for x in commit_reorder_us[:512]],
    }
    viz = {
        "report": report,
        "time_span_us": time_span_us,
        "lanes": [{"prim": p, "obj_id": oid, "label": f"{p} #{oid}"} for p, oid in lane_keys],
        "spans": spans[:20000],
        "spans_truncated": len(spans) > 20000,
        "markers": markers[:10000],
        "stage_samples_us": stage_samples_us,
    }
    return report, viz


def _fmt_table(headers: List[str], rows: List[List[str]], alignments: Optional[List[str]] = None) -> str:
    if not rows:
        return "  (none)"
    ncols = len(headers)
    aligns = alignments or ["<"] * ncols
    widths = [len(h) for h in headers]
    for r in rows:
        for i in range(ncols):
            widths[i] = max(widths[i], len(r[i]))

    def _fmt_row(cells: List[str]) -> str:
        parts = []
        for i, c in enumerate(cells):
            if aligns[i] == ">":
                parts.append(c.rjust(widths[i]))
            else:
                parts.append(c.ljust(widths[i]))
        return "  " + " | ".join(parts)

    sep = "  " + "-+-".join("-" * w for w in widths)
    out = [_fmt_row(headers), sep]
    for r in rows:
        out.append(_fmt_row(r))
    return "\n".join(out)


def render_ascii_summary(report: Dict[str, Any]) -> str:
    h = report["health"]
    lines: List[str] = []
    lines.append("=== Sluice TraceRing Analysis Report (schema v1) ===")
    fg = h["fast_grant"]["overall"]
    fg_rate = f"{fg['hit_rate'] * 100:.1f}%" if fg["hit_rate"] is not None else "n/a"
    lines.append("\n[Health & Integrity]")
    health_rows = [
        ["total_events", str(h["total_events"])],
        ["time_span_us", f"{h['time_span_us']:.3f}"],
        ["dropped_total", str(h["dropped_total"]) + ("" if h["meta_present"] else " (no sluiceMeta)")],
        ["transient_gap_count", str(h["transient_gap_count"])],
        ["observed_seq_gaps", f"{h['observed_seq_gaps']} (missing={h['observed_missing_events']})"],
        ["fast_grant_hit_rate", f"{fg_rate} ({fg['fast_grant']}/{fg['fast_grant'] + fg['waiting']})"],
        ["skipped_cancelled", str(h["skipped_cancelled_count"])],
    ]
    lines.append(_fmt_table(["Metric", "Value"], health_rows, ["<", ">"]))

    lines.append("\n[5-Stage Latency Percentiles (us, nearest-rank)]")
    stage_rows = []
    for st in STAGE_ORDER:
        d = report["stages"][st]
        stage_rows.append(
            [
                st,
                str(d["count"]),
                f"{d['p50_us']:.2f}",
                f"{d['p95_us']:.2f}",
                f"{d['p99_us']:.2f}",
                f"{d['max_us']:.2f}",
                f"{d['mean_us']:.2f}",
            ]
        )
    lines.append(
        _fmt_table(
            ["Stage", "Count", "P50", "P95", "P99", "Max", "Mean"],
            stage_rows,
            ["<", ">", ">", ">", ">", ">", ">"],
        )
    )
    cw = report["stages"]["CommitReorder"]["window_wait"]
    if cw["count"] > 0:
        lines.append(
            f"  CommitWindow wait: count={cw['count']} p50={cw['p50_us']:.2f}us "
            f"p95={cw['p95_us']:.2f}us max={cw['max_us']:.2f}us"
        )
    bd = report["stages"]["Exec"].get("breakdown", {})
    if bd:
        bd_rows = [
            [k, str(v["count"]), f"{v['p50_us']:.2f}", f"{v['p95_us']:.2f}", f"{v['max_us']:.2f}"]
            for k, v in bd.items()
        ]
        lines.append("\n[Exec Breakdown (us)]")
        lines.append(_fmt_table(["Source", "Count", "P50", "P95", "Max"], bd_rows, ["<", ">", ">", ">", ">"]))

    lines.append("\n[Top-N Head-of-Line (HoL) Culprits]")
    hol_rows = []
    for idx, c in enumerate(report["hol_culprits"], start=1):
        ords_preview = ",".join(str(o) for o in c["blocked_ordinals"][:8])
        if len(c["blocked_ordinals"]) > 8:
            ords_preview += ",..."
        ex = f"{c['culprit_exec_us']:.1f}us" if c["culprit_exec_us"] is not None else "n/a"
        hol_rows.append(
            [
                f"#{idx}",
                f"Comm#{c['committer_obj_id']}",
                str(c["ordinal"]),
                str(c["blocked_count"]),
                f"{c['total_stall_us']:.1f}",
                f"{c['max_stall_us']:.1f}",
                ex,
                ords_preview,
            ]
        )
    lines.append(
        _fmt_table(
            ["Rank", "Committer", "Ord", "Blocked", "TotalStall(us)", "MaxStall(us)", "Exec", "Victims"],
            hol_rows,
            [">", "<", ">", ">", ">", ">", ">", "<"],
        )
    )

    lines.append("\n[Cancellation Causality Trees (cause_id)]")
    ct_rows = []
    for t in report["cancel_trees"]:
        r = t["root"]
        root_desc = f"{r['cancel_source']} ({r['primitive']}#{r['obj_id']})"
        if r["synthetic_root"]:
            root_desc += " [synthetic]"
        ct_rows.append(
            [
                str(t["cause_id"]),
                root_desc,
                str(t["victim_count"]),
                str(t["unblock_count"]),
                f"{t['propagation_p95_us']:.1f}",
                f"{t['propagation_max_us']:.1f}",
                ",".join(t["affected_primitives"]),
            ]
        )
    lines.append(
        _fmt_table(
            ["CauseID", "Trigger", "Victims", "Unblocks", "PropP95(us)", "PropMax(us)", "Primitives"],
            ct_rows,
            [">", "<", ">", ">", ">", ">", "<"],
        )
    )

    if h["warnings"]:
        lines.append("\n[Warnings]")
        for w in h["warnings"]:
            lines.append(f"  - {w}")
    return "\n".join(lines) + "\n"


def _build_log_bar_svg(stats: Dict[str, Any], max_ref_us: float) -> str:
    """Build a compact inline SVG log-scale distribution bar (zero external xmlns URLs)."""
    w, h = 220, 18
    if stats["count"] == 0 or max_ref_us <= 0.0:
        return (
            f'<svg class="dist-svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">'
            f'<rect x="0" y="6" width="{w}" height="6" rx="3" class="bar-track"/></svg>'
        )

    denom = math.log10(max(max_ref_us, 1.0) + 1.0)

    def _x(val_us: float) -> float:
        if denom <= 0.0:
            return 0.0
        pos = math.log10(max(val_us, 0.0) + 1.0) / denom
        return max(1.0, min(float(w - 2), pos * (w - 2) + 1.0))

    x_min = _x(stats["min_us"])
    x_p50 = _x(stats["p50_us"])
    x_p95 = _x(stats["p95_us"])
    x_max = _x(stats["max_us"])
    seg_w = max(2.0, x_p95 - x_min)
    return (
        f'<svg class="dist-svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">'
        f'<rect x="0" y="6" width="{w}" height="6" rx="3" class="bar-track"/>'
        f'<line x1="{x_min:.1f}" y1="9" x2="{x_max:.1f}" y2="9" class="bar-whisker"/>'
        f'<rect x="{x_min:.1f}" y="5" width="{seg_w:.1f}" height="8" rx="2" class="bar-box"/>'
        f'<line x1="{x_p50:.1f}" y1="3" x2="{x_p50:.1f}" y2="15" class="bar-p50"/>'
        f'<circle cx="{x_max:.1f}" cy="9" r="2.2" class="bar-max"/>'
        f'</svg>'
    )


def render_html_report(viz: Dict[str, Any]) -> str:
    report = viz["report"]
    h = report["health"]
    stages = report["stages"]

    max_ref_us = max([stages[st]["max_us"] for st in STAGE_ORDER] + [1.0])

    # Pre-render 5-stage rows with inline SVG log-scale bars
    stage_rows_html = []
    for st in STAGE_ORDER:
        d = stages[st]
        svg = _build_log_bar_svg(d, max_ref_us)
        note = ""
        if st in ("GateWait", "LaneWait"):
            note = f" (fast={d.get('fast_grant_count', 0)})"
        elif st == "CommitReorder":
            cw = d.get("window_wait", {})
            if cw.get("count", 0) > 0:
                note = f" (+win={cw['count']})"
        stage_rows_html.append(
            "<tr>"
            f"<td><span class='stage-pill st-{html.escape(st)}'>{html.escape(st)}</span>"
            f"<span class='muted'>{html.escape(note)}</span></td>"
            f"<td class='num'>{d['count']}</td>"
            f"<td class='num'>{d['p50_us']:.2f}</td>"
            f"<td class='num'>{d['p95_us']:.2f}</td>"
            f"<td class='num'>{d['p99_us']:.2f}</td>"
            f"<td class='num'>{d['max_us']:.2f}</td>"
            f"<td>{svg}</td>"
            "</tr>"
        )

    # Safe embedded JSON (prevent </script> breakout and JS line separators)
    safe_json = (
        json.dumps(viz, separators=(",", ":"))
        .replace("</", "<\\/")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )

    fg = h["fast_grant"]["overall"]
    fg_str = f"{fg['hit_rate'] * 100:.1f}%" if fg["hit_rate"] is not None else "n/a"
    health_ok = (h["dropped_total"] == 0 and h["transient_gap_count"] == 0 and h["observed_seq_gaps"] == 0)
    status_cls = "ok" if health_ok else "warn"

    return f"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sluice TraceRing Diagnostic Report</title>
<style>
:root {{
  --bg: #0f1419;
  --surface: #161d24;
  --surface2: #1c2630;
  --border: #2a3642;
  --text: #e6edf3;
  --muted: #8b99a8;
  --accent: #38bdf8;
  --ok: #22c55e;
  --warn: #f59e0b;
  --bad: #ef4444;
  --track: #24303c;
  --canvas-bg: #0b1015;
  --grid: #1d2732;
}}
[data-theme="light"] {{
  --bg: #f6f8fa;
  --surface: #ffffff;
  --surface2: #f0f3f6;
  --border: #d0d7de;
  --text: #1f2328;
  --muted: #59636e;
  --accent: #0969da;
  --ok: #1a7f37;
  --warn: #9a6700;
  --bad: #cf222e;
  --track: #e1e6ec;
  --canvas-bg: #fbfcfd;
  --grid: #e5e9ee;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  background: var(--bg);
  color: var(--text);
  font-size: 13px;
  line-height: 1.45;
}}
header {{
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 12px 20px;
  border-bottom: 1px solid var(--border);
  background: var(--surface);
  position: sticky;
  top: 0;
  z-index: 20;
}}
header h1 {{ margin: 0; font-size: 16px; font-weight: 600; letter-spacing: 0.2px; }}
header .sub {{ color: var(--muted); font-size: 12px; margin-left: 10px; }}
button {{
  background: var(--surface2);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 5px 10px;
  font-size: 12px;
  cursor: pointer;
}}
button:hover {{ border-color: var(--accent); }}
main {{ padding: 16px 20px 32px; max-width: 1480px; margin: 0 auto; }}
.kpi-grid {{
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
  gap: 10px;
  margin-bottom: 16px;
}}
.kpi {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 10px 14px;
}}
.kpi .label {{ color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.4px; }}
.kpi .val {{ font-size: 19px; font-weight: 600; margin-top: 2px; font-variant-numeric: tabular-nums; }}
.kpi.ok .val {{ color: var(--ok); }}
.kpi.warn .val {{ color: var(--warn); }}
.panel {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 14px 16px;
  margin-bottom: 16px;
}}
.panel-head {{
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
  gap: 10px;
  flex-wrap: wrap;
}}
.panel h2 {{ margin: 0; font-size: 14px; font-weight: 600; }}
.toolbar {{ display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }}
.legend {{ display: flex; gap: 10px; flex-wrap: wrap; font-size: 11px; color: var(--muted); margin-top: 8px; }}
.legend span {{ display: inline-flex; align-items: center; gap: 4px; }}
.swatch {{ width: 10px; height: 10px; border-radius: 2px; display: inline-block; }}
#timeline-wrap {{
  position: relative;
  border: 1px solid var(--border);
  border-radius: 6px;
  overflow: hidden;
  background: var(--canvas-bg);
}}
canvas {{ display: block; width: 100%; cursor: grab; }}
canvas:active {{ cursor: grabbing; }}
#tooltip {{
  position: fixed;
  pointer-events: none;
  display: none;
  background: var(--surface);
  border: 1px solid var(--accent);
  border-radius: 6px;
  padding: 8px 10px;
  font-size: 11px;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  z-index: 50;
  max-width: 340px;
  box-shadow: 0 6px 20px rgba(0, 0, 0, 0.35);
}}
table {{ width: 100%; border-collapse: collapse; font-size: 12px; }}
th, td {{ padding: 7px 9px; border-bottom: 1px solid var(--border); text-align: left; }}
th {{ color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; }}
td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
tr.clickable {{ cursor: pointer; }}
tr.clickable:hover {{ background: var(--surface2); }}
.muted {{ color: var(--muted); font-size: 11px; }}
.stage-pill {{
  display: inline-block;
  padding: 1px 7px;
  border-radius: 10px;
  font-size: 11px;
  font-weight: 600;
  color: #0b1015;
}}
.st-GateWait {{ background: #f59e0b; }}
.st-LaneWait {{ background: #a855f7; }}
.st-QueueWait {{ background: #38bdf8; }}
.st-Exec {{ background: #22c55e; }}
.st-CommitReorder {{ background: #f43f5e; }}
.bar-track {{ fill: var(--track); }}
.bar-whisker {{ stroke: var(--muted); stroke-width: 1.5; }}
.bar-box {{ fill: var(--accent); opacity: 0.78; }}
.bar-p50 {{ stroke: var(--text); stroke-width: 2; }}
.bar-max {{ fill: var(--bad); }}
.grid-2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
@media (max-width: 980px) {{ .grid-2 {{ grid-template-columns: 1fr; }} }}
details.tree {{
  border: 1px solid var(--border);
  border-radius: 6px;
  margin-bottom: 8px;
  background: var(--surface2);
}}
details.tree summary {{
  padding: 8px 12px;
  cursor: pointer;
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  font-weight: 500;
}}
details.tree .tree-body {{ padding: 6px 12px 10px; border-top: 1px solid var(--border); max-height: 240px; overflow: auto; }}
.badge {{
  display: inline-block;
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 11px;
  background: var(--surface);
  border: 1px solid var(--border);
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
}}
</style>
</head>
<body>
<header>
  <div>
    <h1>Sluice TraceRing Diagnostic Report<span class="sub">schema v1 &middot; zero external assets</span></h1>
  </div>
  <div class="toolbar">
    <span id="sel-info" class="muted">Click a span to highlight ticket/ordinal</span>
    <button id="btn-clear-sel">Clear Selection</button>
    <button id="btn-theme">Light / Dark</button>
  </div>
</header>
<main>
  <section class="kpi-grid">
    <div class="kpi"><div class="label">Events</div><div class="val">{h['total_events']}</div></div>
    <div class="kpi"><div class="label">Time Span</div><div class="val">{h['time_span_us']:.1f} &micro;s</div></div>
    <div class="kpi {status_cls}"><div class="label">Dropped</div><div class="val">{h['dropped_total']}</div></div>
    <div class="kpi {status_cls}"><div class="label">Transient / Seq Gaps</div><div class="val">{h['transient_gap_count']} / {h['observed_seq_gaps']}</div></div>
    <div class="kpi"><div class="label">Fast-Grant Hit</div><div class="val">{html.escape(fg_str)}</div></div>
    <div class="kpi"><div class="label">Skipped Cancelled</div><div class="val">{h['skipped_cancelled_count']}</div></div>
  </section>

  <section class="panel">
    <div class="panel-head">
      <h2>Swimlane Gantt Timeline <span class="muted">(wheel zoom &middot; drag pan &middot; click span)</span></h2>
      <div class="toolbar">
        <button id="btn-zoom-in">Zoom +</button>
        <button id="btn-zoom-out">Zoom &minus;</button>
        <button id="btn-reset">Reset View</button>
      </div>
    </div>
    <div id="timeline-wrap"><canvas id="gantt" height="320"></canvas></div>
    <div class="legend">
      <span><i class="swatch" style="background:#f59e0b"></i>GateWait</span>
      <span><i class="swatch" style="background:#a855f7"></i>LaneWait</span>
      <span><i class="swatch" style="background:#38bdf8"></i>QueueWait</span>
      <span><i class="swatch" style="background:#22c55e"></i>Exec</span>
      <span><i class="swatch" style="background:#f43f5e"></i>CommitReorder</span>
      <span><i class="swatch" style="background:#fb7185"></i>CommitWindow</span>
      <span><i class="swatch" style="background:#ef4444"></i>Cancelled / Error</span>
      <span><i class="swatch" style="background:#10b981"></i>FastGrant</span>
    </div>
  </section>

  <section class="panel">
    <div class="panel-head"><h2>5-Stage Per-Ticket Latency Percentiles (&micro;s, log-scale bars)</h2></div>
    <table>
      <thead><tr><th>Stage</th><th class="num">Count</th><th class="num">P50</th><th class="num">P95</th><th class="num">P99</th><th class="num">Max</th><th>Distribution (log10 &micro;s)</th></tr></thead>
      <tbody>{''.join(stage_rows_html)}</tbody>
    </table>
  </section>

  <div class="grid-2">
    <section class="panel">
      <div class="panel-head"><h2>Top-N HoL Blocking Culprits <span class="muted">(click row to jump)</span></h2></div>
      <table id="hol-table">
        <thead><tr><th>Rank</th><th>Committer</th><th class="num">Ord</th><th class="num">Blocked</th><th class="num">Total Stall</th><th class="num">Max Stall</th><th class="num">Exec</th></tr></thead>
        <tbody></tbody>
      </table>
    </section>

    <section class="panel">
      <div class="panel-head"><h2>Cancellation Causality Trees (cause_id)</h2></div>
      <div id="cancel-trees"></div>
    </section>
  </div>
</main>
<div id="tooltip"></div>
<script id="trace-data" type="application/json">{safe_json}</script>
<script>
(() => {{
  const DATA = JSON.parse(document.getElementById("trace-data").textContent);
  const REPORT = DATA.report;
  const LANES = DATA.lanes || [];
  const SPANS = DATA.spans || [];
  const MARKERS = DATA.markers || [];
  const TOTAL_US = Math.max(DATA.time_span_us || 0, 1);

  const STAGE_COLORS = {{
    GateWait: "#f59e0b",
    LaneWait: "#a855f7",
    QueueWait: "#38bdf8",
    Exec: "#22c55e",
    CommitReorder: "#f43f5e",
    CommitWindow: "#fb7185",
  }};

  // Theme toggle
  const btnTheme = document.getElementById("btn-theme");
  btnTheme.addEventListener("click", () => {{
    const cur = document.documentElement.getAttribute("data-theme") || "dark";
    document.documentElement.setAttribute("data-theme", cur === "dark" ? "light" : "dark");
    draw();
  }});

  // Timeline state
  const canvas = document.getElementById("gantt");
  const ctx = canvas.getContext("2d");
  const tooltip = document.getElementById("tooltip");
  const selInfo = document.getElementById("sel-info");

  const LABEL_W = 158;
  const TOP_H = 26;
  const LANE_H = 34;
  const PAD_B = 12;

  let viewStart = 0;
  let viewEnd = TOTAL_US;
  let highlightTicket = null;
  let highlightOrd = null;
  let highlightWindow = null;
  let hitRects = [];

  const laneIndex = new Map();
  LANES.forEach((l, i) => laneIndex.set(l.prim + "#" + l.obj_id, i));

  function resizeCanvas() {{
    const wrap = document.getElementById("timeline-wrap");
    const cssW = Math.max(400, wrap.clientWidth);
    const cssH = Math.max(160, TOP_H + Math.max(LANES.length, 1) * LANE_H + PAD_B);
    const dpr = window.devicePixelRatio || 1;
    canvas.style.height = cssH + "px";
    canvas.width = Math.floor(cssW * dpr);
    canvas.height = Math.floor(cssH * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return {{ w: cssW, h: cssH }};
  }}

  function cssVar(name) {{
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }}

  function xOf(tUs, w) {{
    const plotW = Math.max(10, w - LABEL_W - 12);
    return LABEL_W + ((tUs - viewStart) / Math.max(viewEnd - viewStart, 0.001)) * plotW;
  }}

  function draw() {{
    const {{ w, h }} = resizeCanvas();
    const bg = cssVar("--canvas-bg");
    const grid = cssVar("--grid");
    const textCol = cssVar("--text");
    const muted = cssVar("--muted");
    const accent = cssVar("--accent");
    const border = cssVar("--border");

    ctx.fillStyle = bg;
    ctx.fillRect(0, 0, w, h);

    const plotW = Math.max(10, w - LABEL_W - 12);
    const span = Math.max(viewEnd - viewStart, 0.001);

    // Highlight storm / HoL window
    if (highlightWindow) {{
      const wx1 = Math.max(LABEL_W, xOf(highlightWindow[0], w));
      const wx2 = Math.min(w, xOf(highlightWindow[1], w));
      if (wx2 > wx1) {{
        ctx.fillStyle = "rgba(239, 68, 68, 0.14)";
        ctx.fillRect(wx1, TOP_H, Math.max(3, wx2 - wx1), h - TOP_H);
        ctx.strokeStyle = "#ef4444";
        ctx.strokeRect(wx1, TOP_H, Math.max(3, wx2 - wx1), h - TOP_H);
      }}
    }}

    // Time axis ticks
    const tickCount = Math.max(4, Math.floor(plotW / 120));
    const rawStep = span / tickCount;
    const mag = Math.pow(10, Math.floor(Math.log10(Math.max(rawStep, 1e-6))));
    const norm = rawStep / mag;
    const step = (norm < 1.5 ? 1 : norm < 3.5 ? 2 : norm < 7.5 ? 5 : 10) * mag;
    const firstTick = Math.ceil(viewStart / step) * step;

    ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.textBaseline = "middle";
    for (let t = firstTick; t <= viewEnd; t += step) {{
      const x = xOf(t, w);
      if (x < LABEL_W || x > w - 4) continue;
      ctx.strokeStyle = grid;
      ctx.beginPath();
      ctx.moveTo(x, TOP_H);
      ctx.lineTo(x, h);
      ctx.stroke();
      ctx.fillStyle = muted;
      const lbl = t >= 1000 ? (t / 1000).toFixed(2) + " ms" : t.toFixed(1) + " us";
      ctx.fillText(lbl, x + 3, TOP_H / 2);
    }}

    // Lane dividers & labels
    LANES.forEach((lane, i) => {{
      const y = TOP_H + i * LANE_H;
      ctx.strokeStyle = border;
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(w, y);
      ctx.stroke();
      ctx.fillStyle = textCol;
      ctx.fillText(lane.label, 8, y + LANE_H / 2);
    }});

    // Vertical separator for label column
    ctx.strokeStyle = border;
    ctx.beginPath();
    ctx.moveTo(LABEL_W, 0);
    ctx.lineTo(LABEL_W, h);
    ctx.stroke();

    // Draw spans
    hitRects = [];
    const hasFilter = (highlightTicket !== null || highlightOrd !== null);
    ctx.save();
    ctx.beginPath();
    ctx.rect(LABEL_W, TOP_H, plotW + 12, h - TOP_H);
    ctx.clip();

    for (const s of SPANS) {{
      if (s.start_us + s.dur_us < viewStart || s.start_us > viewEnd) continue;
      const li = laneIndex.get(s.prim + "#" + s.obj_id);
      if (li === undefined) continue;
      const y = TOP_H + li * LANE_H + 6;
      const bh = LANE_H - 12;
      const x1 = xOf(s.start_us, w);
      const x2 = xOf(s.start_us + Math.max(s.dur_us, 0), w);
      const bw = Math.max(3, x2 - x1);

      const isMatch = (highlightTicket !== null && (s.ticket === highlightTicket || s.end_ticket === highlightTicket))
                   || (highlightOrd !== null && s.ord === highlightOrd && s.stage !== "GateWait");
      ctx.globalAlpha = hasFilter ? (isMatch ? 1.0 : 0.16) : 0.9;
      ctx.fillStyle = s.cancelled ? "#ef4444" : (STAGE_COLORS[s.stage] || accent);
      ctx.fillRect(x1, y, bw, bh);
      if (isMatch) {{
        ctx.strokeStyle = textCol;
        ctx.lineWidth = 1.5;
        ctx.strokeRect(x1, y, bw, bh);
        ctx.lineWidth = 1;
      }}
      hitRects.push({{ x: x1, y, w: bw, h: bh, item: s, kind: "span" }});
    }}

    // Draw point markers (FastGrant, CancelTrigger, standalone Cancelled)
    for (const m of MARKERS) {{
      if (m.ts_us < viewStart || m.ts_us > viewEnd) continue;
      const li = laneIndex.get(m.prim + "#" + m.obj_id);
      if (li === undefined) continue;
      const cx = xOf(m.ts_us, w);
      const cy = TOP_H + li * LANE_H + LANE_H / 2;
      const isMatch = (highlightTicket !== null && m.ticket === highlightTicket)
                   || (highlightOrd !== null && m.ord === highlightOrd);
      ctx.globalAlpha = hasFilter ? (isMatch ? 1.0 : 0.15) : 0.85;
      if (m.kind === "CANCEL_TRIGGER") {{
        ctx.strokeStyle = "#ef4444";
        ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.moveTo(cx, TOP_H);
        ctx.lineTo(cx, h);
        ctx.stroke();
        ctx.lineWidth = 1;
        ctx.fillStyle = "#ef4444";
        ctx.beginPath();
        ctx.arc(cx, cy, 4.5, 0, Math.PI * 2);
        ctx.fill();
      }} else if (m.kind === "FAST_GRANT") {{
        ctx.fillStyle = "#10b981";
        ctx.fillRect(cx - 1.5, cy - 5, 3, 10);
      }} else {{
        ctx.fillStyle = "#ef4444";
        ctx.fillRect(cx - 2, cy - 4, 4, 8);
      }}
      hitRects.push({{ x: cx - 5, y: cy - 7, w: 10, h: 14, item: m, kind: "marker" }});
    }}

    ctx.restore();
    ctx.globalAlpha = 1;
  }}

  function zoomBy(factor, anchorFrac = 0.5) {{
    const span = viewEnd - viewStart;
    const anchor = viewStart + span * anchorFrac;
    const nextSpan = Math.max(0.5, Math.min(TOTAL_US * 1.1, span * factor));
    viewStart = anchor - nextSpan * anchorFrac;
    viewEnd = viewStart + nextSpan;
    if (viewStart < 0) {{ viewStart = 0; viewEnd = Math.min(TOTAL_US * 1.1, nextSpan); }}
    draw();
  }}

  function jumpToWindow(startUs, endUs) {{
    const pad = Math.max(200, (endUs - startUs) * 0.25);
    viewStart = Math.max(0, startUs - pad);
    viewEnd = Math.max(viewStart + 50, endUs + pad);
    draw();
  }}

  document.getElementById("btn-zoom-in").addEventListener("click", () => zoomBy(0.6));
  document.getElementById("btn-zoom-out").addEventListener("click", () => zoomBy(1.6));
  document.getElementById("btn-reset").addEventListener("click", () => {{
    viewStart = 0; viewEnd = TOTAL_US; highlightWindow = null; draw();
  }});
  document.getElementById("btn-clear-sel").addEventListener("click", () => {{
    highlightTicket = null; highlightOrd = null; highlightWindow = null;
    selInfo.textContent = "Click a span to highlight ticket/ordinal";
    draw();
  }});

  // Wheel zoom & drag pan
  let dragging = false, dragX = 0, dragStart = 0, dragEnd = 0, moved = false;
  canvas.addEventListener("mousedown", (e) => {{
    dragging = true; moved = false; dragX = e.clientX; dragStart = viewStart; dragEnd = viewEnd;
  }});
  window.addEventListener("mouseup", () => {{ dragging = false; }});
  window.addEventListener("mousemove", (e) => {{
    if (dragging) {{
      const dx = e.clientX - dragX;
      if (Math.abs(dx) > 3) moved = true;
      const plotW = Math.max(10, canvas.clientWidth - LABEL_W - 12);
      const dt = -(dx / plotW) * (dragEnd - dragStart);
      viewStart = Math.max(0, dragStart + dt);
      viewEnd = viewStart + (dragEnd - dragStart);
      tooltip.style.display = "none";
      draw();
      return;
    }}
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    const my = e.clientY - rect.top;
    let found = null;
    for (let i = hitRects.length - 1; i >= 0; i--) {{
      const r = hitRects[i];
      if (mx >= r.x && mx <= r.x + r.w && my >= r.y && my <= r.y + r.h) {{ found = r; break; }}
    }}
    if (found) {{
      const it = found.item;
      if (found.kind === "span") {{
        tooltip.textContent =
          `${{it.stage}} (${{it.prim}}#${{it.obj_id}})\n` +
          `dur: ${{it.dur_us.toFixed(2)}} us  start: ${{it.start_us.toFixed(2)}} us\n` +
          `ticket: ${{it.ticket}}  ord: ${{it.ord}}  group: ${{it.group}}\n` +
          `status: ${{it.status}}  wait: ${{it.wait_reason}}  wake: ${{it.wake_reason}}` +
          (it.cancelled ? `\ncancel: ${{it.cancel_source}} cause: ${{it.cause}}` : "");
      }} else {{
        tooltip.textContent =
          `${{it.kind}} (${{it.prim}}#${{it.obj_id}})\n` +
          `ts: ${{it.ts_us.toFixed(2)}} us  ticket: ${{it.ticket}}  ord: ${{it.ord}}\n` +
          `group: ${{it.group}}  status: ${{it.status}}  cause: ${{it.cause}}` +
          (it.cancel_source ? `  src: ${{it.cancel_source}}` : "");
      }}
      tooltip.style.whiteSpace = "pre";
      tooltip.style.display = "block";
      tooltip.style.left = (e.clientX + 12) + "px";
      tooltip.style.top = (e.clientY + 12) + "px";
    }} else {{
      tooltip.style.display = "none";
    }}
  }});
  canvas.addEventListener("wheel", (e) => {{
    e.preventDefault();
    const rect = canvas.getBoundingClientRect();
    const plotW = Math.max(10, rect.width - LABEL_W - 12);
    const frac = Math.max(0, Math.min(1, (e.clientX - rect.left - LABEL_W) / plotW));
    zoomBy(e.deltaY < 0 ? 0.78 : 1.28, frac);
  }}, {{ passive: false }});
  canvas.addEventListener("click", (e) => {{
    if (moved) return;
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    const my = e.clientY - rect.top;
    for (let i = hitRects.length - 1; i >= 0; i--) {{
      const r = hitRects[i];
      if (mx >= r.x && mx <= r.x + r.w && my >= r.y && my <= r.y + r.h) {{
        const it = r.item;
        highlightTicket = it.ticket || null;
        highlightOrd = it.ord;
        highlightWindow = null;
        selInfo.textContent = `Highlighted ticket=${{it.ticket}} ord=${{it.ord}}`;
        draw();
        return;
      }}
    }}
  }});

  // Populate HoL culprit table
  const holBody = document.querySelector("#hol-table tbody");
  const culprits = REPORT.hol_culprits || [];
  if (!culprits.length) {{
    holBody.innerHTML = '<tr><td colspan="7" class="muted">No head-of-line reorder stalls detected.</td></tr>';
  }} else {{
    culprits.forEach((c, idx) => {{
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const ex = c.culprit_exec_us !== null ? c.culprit_exec_us.toFixed(1) + " us" : "n/a";
      tr.innerHTML =
        `<td>#${{idx + 1}}</td>` +
        `<td>Comm#${{c.committer_obj_id}}</td>` +
        `<td class="num">${{c.ordinal}}</td>` +
        `<td class="num">${{c.blocked_count}}</td>` +
        `<td class="num">${{c.total_stall_us.toFixed(1)}} us</td>` +
        `<td class="num">${{c.max_stall_us.toFixed(1)}} us</td>` +
        `<td class="num">${{ex}}</td>`;
      tr.addEventListener("click", () => {{
        highlightTicket = null;
        highlightOrd = c.ordinal;
        highlightWindow = null;
        selInfo.textContent = `HoL culprit ord=${{c.ordinal}} (blocked ${{c.blocked_ordinals.join(",")}})`;
        jumpToWindow(Math.max(0, c.start_us - c.max_stall_us), c.start_us + 500);
      }});
      holBody.appendChild(tr);
    }});
  }}

  // Populate cancellation causality trees
  const treeBox = document.getElementById("cancel-trees");
  const trees = REPORT.cancel_trees || [];
  if (!trees.length) {{
    treeBox.innerHTML = '<div class="muted">No cancellation causality trees recorded.</div>';
  }} else {{
    trees.forEach((t, idx) => {{
      const det = document.createElement("details");
      det.className = "tree";
      if (idx === 0) det.open = true;
      const sum = document.createElement("summary");
      const r = t.root;
      const title = document.createElement("span");
      title.textContent = `cause_id=${{t.cause_id}}  ${{r.cancel_source}} (${{r.primitive}}#${{r.obj_id}})` +
        (r.synthetic_root ? " [synthetic]" : "");
      const badges = document.createElement("span");
      const b1 = document.createElement("span");
      b1.className = "badge";
      b1.textContent = `victims=${{t.victim_count}} p95=${{t.propagation_p95_us.toFixed(1)}}us`;
      const btn = document.createElement("button");
      btn.textContent = "Highlight Storm";
      btn.style.marginLeft = "6px";
      btn.addEventListener("click", (ev) => {{
        ev.preventDefault();
        ev.stopPropagation();
        highlightTicket = null;
        highlightOrd = null;
        highlightWindow = [t.window_start_us, t.window_end_us];
        selInfo.textContent = `Storm cause_id=${{t.cause_id}} (${{t.victim_count}} victims)`;
        jumpToWindow(t.window_start_us, t.window_end_us);
      }});
      badges.appendChild(b1);
      badges.appendChild(btn);
      sum.appendChild(title);
      sum.appendChild(badges);
      det.appendChild(sum);

      const body = document.createElement("div");
      body.className = "tree-body";
      const tbl = document.createElement("table");
      const thead = document.createElement("thead");
      const htr = document.createElement("tr");
      [["Primitive", ""], ["Ord", "num"], ["Status", "num"], ["\u0394t", "num"]].forEach(([lbl, cls]) => {{
        const th = document.createElement("th");
        if (cls) th.className = cls;
        th.textContent = lbl;
        htr.appendChild(th);
      }});
      thead.appendChild(htr);
      tbl.appendChild(thead);
      const tbody = document.createElement("tbody");
      (t.victims || []).forEach((v) => {{
        const tr = document.createElement("tr");
        const tdPrim = document.createElement("td");
        tdPrim.textContent = `${{v.primitive}}#${{v.obj_id}}`;
        const tdOrd = document.createElement("td");
        tdOrd.className = "num";
        tdOrd.textContent = String(v.ordinal);
        const tdSt = document.createElement("td");
        tdSt.className = "num";
        tdSt.textContent = String(v.status_code);
        const tdDt = document.createElement("td");
        tdDt.className = "num";
        tdDt.textContent = `+${{v.delta_us.toFixed(1)}} us`;
        tr.appendChild(tdPrim);
        tr.appendChild(tdOrd);
        tr.appendChild(tdSt);
        tr.appendChild(tdDt);
        tbody.appendChild(tr);
      }});
      tbl.appendChild(tbody);
      body.appendChild(tbl);
      if (t.victims_truncated) {{
        const note = document.createElement("div");
        note.className = "muted";
        note.textContent = "... truncated at 128 victims";
        body.appendChild(note);
      }}
      det.appendChild(body);
      treeBox.appendChild(det);
    }});
  }}

  window.addEventListener("resize", draw);
  draw();
}})();
</script>
</body>
</html>
"""


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Analyze Sluice TraceRing Chrome Trace JSON or JSONL traces."
    )
    parser.add_argument("input", help="Input trace file path, or '-' for stdin")
    parser.add_argument("--json-out", help="Write schema-v1 analysis JSON report to file")
    parser.add_argument("--html", help="Write single self-contained interactive HTML5 report")
    parser.add_argument("--top-hol", type=int, default=10, help="Number of top HoL culprits (default: 10)")
    parser.add_argument(
        "--fail-on-dropped",
        action="store_true",
        help="Exit non-zero if dropped_total > 0, transient_gap_count > 0, or observed_seq_gaps > 0",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress terminal ASCII summary")
    args = parser.parse_args(argv)

    try:
        if args.input == "-":
            raw_text = sys.stdin.read()
        else:
            raw_text = Path(args.input).read_text(encoding="utf-8")
    except OSError as exc:
        print(f"error: failed to read input '{args.input}': {exc}", file=sys.stderr)
        return 2

    try:
        events, meta, warnings = load_trace_text(raw_text)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    report, viz = analyze_events(events, meta, warnings=warnings, top_hol=args.top_hol)

    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    if args.html:
        html_path = Path(args.html)
        html_path.parent.mkdir(parents=True, exist_ok=True)
        html_path.write_text(render_html_report(viz), encoding="utf-8")

    if not args.quiet:
        sys.stdout.write(render_ascii_summary(report))

    if args.fail_on_dropped:
        h = report["health"]
        if h["dropped_total"] > 0 or h["transient_gap_count"] > 0 or h["observed_seq_gaps"] > 0:
            print(
                f"error: trace integrity check failed "
                f"(dropped={h['dropped_total']}, transient_gaps={h['transient_gap_count']}, "
                f"seq_gaps={h['observed_seq_gaps']})",
                file=sys.stderr,
            )
            return 3

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
