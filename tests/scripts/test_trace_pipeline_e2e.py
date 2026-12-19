#!/usr/bin/env python3
"""
End-to-end self-verifying test for Track 4 (v0.8.2 TraceRing Diagnostics & Visualization Toolkit):
1. Runs example_pipeline_backpressure_trace_demo --json <tmp>/pipeline.json
2. Runs tools/sluice_trace_analyze.py with --json-out, --html, and --fail-on-dropped
3. Validates schema v1, ring health, all 5 stages, HoL culprit #1 == ordinal 3,
   cancel tree >= 6 victims, and self-contained HTML (zero external http(s):// links)
4. Backward compatibility: pipes example_trace_chrome_json_export --json into analyzer
5. Unit tests for empty, malformed, JSONL, dropped/seq-gap detection, and </script> escaping
"""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def run_cmd(cmd, *, input_text=None, expected_rc=0):
    proc = subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        timeout=30,
    )
    if proc.returncode != expected_rc:
        raise AssertionError(
            f"Command {cmd} exited {proc.returncode} (expected {expected_rc})\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def test_unit_edge_cases(analyzer: Path, tmp: Path):
    # 1. Empty input
    empty_json = tmp / "empty_report.json"
    run_cmd(
        [sys.executable, str(analyzer), "-", "--json-out", str(empty_json), "--quiet"],
        input_text="",
        expected_rc=0,
    )
    rep = json.loads(empty_json.read_text(encoding="utf-8"))
    assert rep["schema_version"] == 1
    assert rep["health"]["total_events"] == 0
    assert rep["hol_culprits"] == []
    assert rep["cancel_trees"] == []

    # 2. Malformed JSON must fail cleanly (exit 2)
    run_cmd(
        [sys.executable, str(analyzer), "-", "--quiet"],
        input_text="not valid json at all\n{broken\n",
        expected_rc=2,
    )

    # 3. JSONL + dropped_total + seq gap detection + --fail-on-dropped
    jsonl_lines = [
        json.dumps({"_meta": {"schema_version": 1, "dropped_total": 3, "transient_gap_count": 1}}),
        json.dumps(
            {
                "name": "ByteGate:WAITING",
                "cat": "ByteGate",
                "ts": 100.0,
                "tid": 2,
                "args": {"seq": 1, "ts_ns": 100000, "ticket": 10, "wait_reason": 2},
            }
        ),
        # seq jump 1 -> 5 (gap of 3 missing events)
        json.dumps(
            {
                "name": "ByteGate:WOKEN",
                "cat": "ByteGate",
                "ts": 250.0,
                "tid": 2,
                "args": {"seq": 5, "ts_ns": 250000, "ticket": 10, "wake_reason": 2},
            }
        ),
        # Trigger missing -> synthetic root cancel tree
        json.dumps(
            {
                "name": "ByteGate:CANCELLED",
                "cat": "ByteGate",
                "ts": 300.0,
                "tid": 2,
                "args": {"seq": 6, "ts_ns": 300000, "ticket": 11, "cause": 99, "status": -5},
            }
        ),
    ]
    gap_report = tmp / "gap_report.json"
    gap_html = tmp / "gap_report.html"
    run_cmd(
        [
            sys.executable,
            str(analyzer),
            "-",
            "--json-out",
            str(gap_report),
            "--html",
            str(gap_html),
            "--fail-on-dropped",
            "--quiet",
        ],
        input_text="\n".join(jsonl_lines) + "\n",
        expected_rc=3,
    )
    grep = json.loads(gap_report.read_text(encoding="utf-8"))
    assert grep["health"]["dropped_total"] == 3
    assert grep["health"]["transient_gap_count"] == 1
    assert grep["health"]["observed_seq_gaps"] == 1
    assert grep["health"]["observed_missing_events"] == 3
    assert grep["stages"]["GateWait"]["count"] == 1
    assert grep["stages"]["GateWait"]["p50_us"] == 150.0
    assert len(grep["cancel_trees"]) == 1
    assert grep["cancel_trees"][0]["root"]["synthetic_root"] is True
    assert grep["cancel_trees"][0]["victim_count"] == 1

    # 4. Safe HTML escaping (no raw </script> inside embedded JSON, no raw victim DOM XSS)
    evil_lines = [
        json.dumps(
            {
                "name": "TaskGroup:CANCEL_TRIGGER",
                "cat": "</script><script>alert(1)</script>",
                "ts": 10.0,
                "tid": 5,
                "args": {"seq": 1, "ts_ns": 10000, "cause": 7, "cancel_source": 3},
            }
        ),
        json.dumps(
            {
                "name": "ByteGate:CANCELLED",
                "cat": "<img src=x onerror=alert(1)>",
                "ts": 15.0,
                "tid": 2,
                "args": {"seq": 2, "ts_ns": 15000, "cause": 7, "ord": 1, "status": -5},
            }
        ),
    ]
    evil_html = tmp / "evil.html"
    run_cmd(
        [sys.executable, str(analyzer), "-", "--html", str(evil_html), "--quiet"],
        input_text="\n".join(evil_lines) + "\n",
        expected_rc=0,
    )
    eh = evil_html.read_text(encoding="utf-8")
    assert "</script><script>alert(1)</script>" not in eh
    assert "<\\/script>" in eh
    assert "body.innerHTML" not in eh
    assert "tdPrim.textContent" in eh
    assert re.search(r"https?://", eh) is None

    # 5. ORD64_IN_TRACE_ID correlation for >UINT32_MAX ordinals on OrderedCommitter
    big_ord = (1 << 40) + 7
    ord64_lines = [
        json.dumps(
            {
                "name": "OrderedCommitter:WAITING",
                "cat": "OrderedCommitter",
                "ts": 100.0,
                "tid": 4,
                "args": {
                    "seq": 1,
                    "ts_ns": 100000,
                    "ticket": 100,
                    "ord": 0xFFFFFFFF,
                    "trace_id": big_ord,
                    "wait_reason": 7,
                    "flags": 1,
                },
            }
        ),
        json.dumps(
            {
                "name": "OrderedCommitter:STARTED",
                "cat": "OrderedCommitter",
                "ts": 600.0,
                "tid": 4,
                "args": {
                    "seq": 2,
                    "ts_ns": 600000,
                    "ticket": 200,  # distinct ticket_id
                    "ord": 0xFFFFFFFF,
                    "trace_id": big_ord,
                    "flags": 1,
                },
            }
        ),
    ]
    ord64_report = tmp / "ord64_report.json"
    run_cmd(
        [sys.executable, str(analyzer), "-", "--json-out", str(ord64_report), "--quiet"],
        input_text="\n".join(ord64_lines) + "\n",
        expected_rc=0,
    )
    orep = json.loads(ord64_report.read_text(encoding="utf-8"))
    assert orep["stages"]["CommitReorder"]["count"] == 1
    assert orep["stages"]["CommitReorder"]["p50_us"] == 500.0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo-bin", required=True, help="Path to example_pipeline_backpressure_trace_demo")
    parser.add_argument("--compat-bin", required=True, help="Path to example_trace_chrome_json_export")
    parser.add_argument("--analyzer", required=True, help="Path to tools/sluice_trace_analyze.py")
    parser.add_argument("--flagship-bin", default=None, help="Optional path to example_flagship_streaming_pipeline")
    parser.add_argument("--pftrace-cli", default=None, help="Optional path to modules/telemetry/tests/test_pftrace_cli.py")
    args = parser.parse_args()

    demo_bin = Path(args.demo_bin)
    compat_bin = Path(args.compat_bin)
    analyzer = Path(args.analyzer)
    repo_root = analyzer.resolve().parents[1]
    default_flagship = demo_bin.parent / "example_flagship_streaming_pipeline"
    flagship_bin = Path(args.flagship_bin) if args.flagship_bin else (
        default_flagship if default_flagship.is_file() else None
    )
    default_pftrace_cli = repo_root / "modules" / "telemetry" / "tests" / "test_pftrace_cli.py"
    pftrace_cli = Path(args.pftrace_cli) if args.pftrace_cli else (
        default_pftrace_cli if default_pftrace_cli.is_file() else None
    )

    with tempfile.TemporaryDirectory(prefix="sluice_trace_e2e_") as td:
        tmp = Path(td)
        pipeline_json = tmp / "pipeline.json"
        report_json = tmp / "report.json"
        report_html = tmp / "report.html"

        # 1. Run deterministic multi-stage demo
        run_cmd([str(demo_bin), "--json", str(pipeline_json)], expected_rc=0)
        assert pipeline_json.exists() and pipeline_json.stat().st_size > 0

        # 2. Analyze with JSON & self-contained HTML output + strict drop/gap gate
        run_cmd(
            [
                sys.executable,
                str(analyzer),
                str(pipeline_json),
                "--json-out",
                str(report_json),
                "--html",
                str(report_html),
                "--fail-on-dropped",
            ],
            expected_rc=0,
        )

        # 3. Validate report.json assertions from RFC
        rep = json.loads(report_json.read_text(encoding="utf-8"))
        assert rep["schema_version"] == 1, rep
        h = rep["health"]
        assert h["dropped_total"] == 0, h
        assert h["transient_gap_count"] == 0, h
        assert h["observed_seq_gaps"] == 0, h
        assert h["total_events"] > 0, h

        for stage in ("GateWait", "LaneWait", "QueueWait", "Exec", "CommitReorder"):
            cnt = rep["stages"][stage]["count"]
            assert cnt > 0, f"expected stage {stage} count > 0, got {rep['stages'][stage]}"

        assert len(rep["hol_culprits"]) >= 1, "expected at least 1 HoL culprit"
        assert rep["hol_culprits"][0]["ordinal"] == 3, (
            f"expected HoL #1 culprit ordinal == 3, got {rep['hol_culprits'][0]}"
        )
        assert rep["hol_culprits"][0]["blocked_count"] >= 2, (
            f"expected HoL #1 culprit blocked_count >= 2, got {rep['hol_culprits'][0]}"
        )
        assert rep["hol_culprits"][0]["total_stall_us"] >= 5000.0, (
            f"expected HoL #1 culprit total_stall_us >= 5000 us, got {rep['hol_culprits'][0]}"
        )
        assert len(rep["cancel_trees"]) >= 1, "expected at least 1 cancellation tree"
        assert rep["cancel_trees"][0]["victim_count"] >= 6, (
            f"expected cancel tree victim_count >= 6, got {rep['cancel_trees'][0]}"
        )

        # 4. Validate self-contained HTML (zero external http:// or https:// links)
        html_text = report_html.read_text(encoding="utf-8")
        assert len(html_text) > 1024
        assert "<!DOCTYPE html>" in html_text
        assert re.search(r"https?://", html_text) is None, "HTML must contain ZERO http(s):// links"

        # 5. Backward compatibility with existing example_trace_chrome_json_export --json
        compat_proc = run_cmd([str(compat_bin), "--json"], expected_rc=0)
        compat_report = tmp / "compat_report.json"
        run_cmd(
            [
                sys.executable,
                str(analyzer),
                "-",
                "--json-out",
                str(compat_report),
                "--quiet",
            ],
            input_text=compat_proc.stdout,
            expected_rc=0,
        )
        crep = json.loads(compat_report.read_text(encoding="utf-8"))
        assert crep["health"]["total_events"] > 0, crep

        # 6. Unit tests for empty, malformed, JSONL, gaps, escaping, ord64
        test_unit_edge_cases(analyzer, tmp)

        # 7. Validate pipeline.pftrace (with --require-flows for real cancel storm) and
        #    optional flagship -> JSON -> .pftrace -> generic protobuf wire decode E2E.
        flagship_status = "skipped"
        if pftrace_cli is not None and pftrace_cli.is_file():
            pipeline_pf = tmp / "pipeline.pftrace"
            run_cmd(
                [
                    sys.executable,
                    str(analyzer),
                    str(pipeline_json),
                    "--pftrace",
                    str(pipeline_pf),
                    "--quiet",
                ],
                expected_rc=0,
            )
            assert pipeline_pf.exists() and pipeline_pf.stat().st_size > 0
            run_cmd(
                [
                    sys.executable,
                    str(pftrace_cli),
                    "--check-pftrace",
                    str(pipeline_pf),
                    "--require-flows",
                    "--min-slices",
                    "1",
                ],
                expected_rc=0,
            )
            if flagship_bin is not None and flagship_bin.is_file():
                flagship_json = tmp / "flagship.json"
                flagship_pf = tmp / "flagship.pftrace"
                run_cmd([str(flagship_bin), "--json", str(flagship_json)], expected_rc=0)
                assert flagship_json.exists() and flagship_json.stat().st_size > 0
                run_cmd(
                    [
                        sys.executable,
                        str(analyzer),
                        str(flagship_json),
                        "--pftrace",
                        str(flagship_pf),
                        "--quiet",
                    ],
                    expected_rc=0,
                )
                assert flagship_pf.exists() and flagship_pf.stat().st_size > 0
                run_cmd(
                    [
                        sys.executable,
                        str(pftrace_cli),
                        "--check-pftrace",
                        str(flagship_pf),
                        "--min-slices",
                        "1",
                    ],
                    expected_rc=0,
                )
                flagship_status = f"passed({flagship_pf.stat().st_size}B)"

        print(
            f"test_trace_pipeline_e2e PASSED "
            f"(events={h['total_events']}, "
            f"stages={{G:{rep['stages']['GateWait']['count']},"
            f"L:{rep['stages']['LaneWait']['count']},"
            f"Q:{rep['stages']['QueueWait']['count']},"
            f"E:{rep['stages']['Exec']['count']},"
            f"C:{rep['stages']['CommitReorder']['count']},"
            f"CW:{rep['stages']['CommitReorder']['window_wait']['count']}}}, "
            f"hol1_ord={rep['hol_culprits'][0]['ordinal']} "
            f"blocked={rep['hol_culprits'][0]['blocked_count']}, "
            f"cancel_victims={rep['cancel_trees'][0]['victim_count']}, "
            f"compat_events={crep['health']['total_events']}, "
            f"html_bytes={len(html_text)}, "
            f"flagship_pftrace={flagship_status})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
