#!/usr/bin/env python3
"""Unit and regression tests for tools/bench/run_bench.py (B6, B7, strict HTTP/CLI/validation)."""

from __future__ import annotations

import asyncio
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.bench import run_bench  # noqa: E402


def _make_valid_report() -> dict[str, object]:
    def _wl(n: int = 8) -> dict[str, object]:
        return {
            "attempted": n,
            "completed": n,
            "failed": 0,
            "completion_rate": 1.0,
            "failure_rate": 0.0,
            "wall_seconds": 0.1,
            "throughput_req_per_s": 80.0,
            "throughput_events_per_s": 1280.0,
            "throughput_kib_per_s": 100.0,
            "ttft_ms": {"count": n, "min_ms": 1.0, "p50_ms": 1.5, "p95_ms": 2.0, "p99_ms": 2.5, "max_ms": 2.5, "mean_ms": 1.6},
            "e2e_ms": {"count": n, "min_ms": 5.0, "p50_ms": 6.0, "p95_ms": 7.0, "p99_ms": 8.0, "max_ms": 8.0, "mean_ms": 6.1},
            "sample_errors": [],
        }

    proxy_cr = {
        "normal_completion": 20,  # 2 * (warmup=2 + measured=8)
        "client_disconnected": 0,
        "upstream_error": 0,
        "upstream_timeout": 0,
        "downstream_error": 0,
        "downstream_write_timeout": 0,
        "request_read_timeout": 0,
        "request_rejected": 0,
        "rate_limited": 0,
        "event_overflow": 0,
        "redaction_error": 0,
        "server_stopped": 0,
        "internal_error": 0,
        "other": 0,
    }

    def _pstats() -> dict[str, object]:
        return {"peak_in_flight": 4, "open_fds": 10, "close_reasons": dict(proxy_cr)}

    g4_cr = dict(proxy_cr)
    g4_cr["normal_completion"] = 4
    g4_cr["client_disconnected"] = 8

    return {
        "schema_version": "fluxgate-bench-v1",
        "quick_mode": True,
        "command": "run_bench.py --quick",
        "environment": {
            "timestamp_utc": "2027-01-01T00:00:00Z",
            "git_commit": "0000000",
            "git_dirty": False,
            "build_type": "Release",
            "compiler": "clang",
            "release_cxx_flags": "-O3",
            "os": "Darwin",
            "cpu_model": "Apple",
            "cpu_count": 8,
            "python_version": "3.9.6",
        },
        "controls": {
            "seed": 20270301,
            "event_count": 16,
            "chunk_chars": 8,
            "pattern_every_attempted": 6,
            "pattern_rich_actual_matches": 2,
            "interval_ms": 0.5,
            "concurrency": 4,
            "warmup_requests": 2,
            "measured_requests": 8,
            "dictionary_pattern_count": 64,
            "dictionary_max_pattern_bytes": 64,
            "dictionary_total_bytes": 2747,
            "replacement": "[REDACTED]",
            "group4": {
                "warmup_requests": 0,
                "interval_ms": 0.0,
                "slow_streams": 4,
                "slow_concurrency": 4,
                "cancel_streams": 8,
                "cancel_concurrency": 4,
                "rss_requested_interval_ms": 25.0,
            },
        },
        "groups": {
            "group1_direct": {"clean": _wl(), "pattern_rich": _wl()},
            "group2_passthrough": {"clean": _wl(), "pattern_rich": _wl(), "proxy_stats": _pstats()},
            "group3a_fixed": {"clean": _wl(), "pattern_rich": _wl(), "proxy_stats": _pstats()},
            "group3b_state_aware": {"clean": _wl(), "pattern_rich": _wl(), "proxy_stats": _pstats()},
            "group4_backpressure_cancel": {
                "slow_consumers": {"attempted": 4, "completed": 4, "failed": 0, "failure_rate": 0.0, "sample_errors": []},
                "cancellations": {
                    "attempted": 8,
                    "recorded_aborts": 8,
                    "failed": 0,
                    "failure_rate": 0.0,
                    "teardown_latency_ms": {"count": 8, "min_ms": 0.5, "p50_ms": 1.0, "p95_ms": 1.5, "p99_ms": 2.0, "max_ms": 2.0, "mean_ms": 1.1},
                    "sample_errors": [],
                    "infra_errors": [],
                },
                "resources": {
                    "rss_method": "ps",
                    "rss_requested_interval_ms": 25.0,
                    "rss_actual_interval_ms": {"count": 4, "min_ms": 24.0, "p50_ms": 25.0, "p95_ms": 26.0, "p99_ms": 26.0, "max_ms": 26.0, "mean_ms": 25.0},
                    "rss_sample_count": 5,
                    "baseline_rss_kib": 4096,
                    "peak_sampled_rss_kib": 5120,
                    "final_rss_kib": 4608,
                    "vm_hwm_kib": None,
                    "idle_open_fds": 10,
                    "post_run_open_fds": 10,
                    "open_fds_returned_to_baseline": True,
                    "peak_in_flight": 4,
                    "final_in_flight": 0,
                    "close_reasons": g4_cr,
                    "configured_buffer_ceilings": {
                        "max_request_header_bytes": 16384,
                        "max_request_body_bytes": 1048576,
                        "max_upstream_header_bytes": 16384,
                        "max_error_body_bytes": 65536,
                        "max_read_chunk_bytes": 8192,
                        "max_sse_event_bytes": 65536,
                        "max_in_flight": 64,
                    },
                },
            },
        },
    }


class RunBenchUnitTests(unittest.TestCase):
    def test_validation_survives_pythonoptimize_and_emits_reports(self) -> None:
        """Regression for B6: validation must fail with exit code 1 under PYTHONOPTIMIZE=1."""
        bad_report = _make_valid_report()
        bad_report["groups"]["group3b_state_aware"]["clean"]["completed"] = 0  # type: ignore[index]
        bad_report["groups"]["group3b_state_aware"]["clean"]["failed"] = 8  # type: ignore[index]

        with tempfile.TemporaryDirectory() as tmpdir:
            payload_path = Path(tmpdir) / "bad_input.json"
            out_json = Path(tmpdir) / "out.json"
            out_md = Path(tmpdir) / "out.md"
            payload_path.write_text(json.dumps(bad_report), encoding="utf-8")

            harness = (
                "import json, sys\n"
                f"sys.path.insert(0, {str(REPO_ROOT)!r})\n"
                "from tools.bench import run_bench\n"
                f"data = json.loads(open({str(payload_path)!r}, encoding='utf-8').read())\n"
                "async def fake_run(args): return data\n"
                "run_bench.run_all_benchmarks = fake_run\n"
                "sys.exit(run_bench.main(['--fluxgate-bin', '/bin/true', "
                f"'--output-json', {str(out_json)!r}, '--output-md', {str(out_md)!r}]))\n"
            )
            env = dict(os.environ)
            env["PYTHONOPTIMIZE"] = "1"
            proc = subprocess.run(
                [sys.executable, "-O", "-B", "-c", harness],
                env=env,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            self.assertEqual(proc.returncode, 1, f"expected exit 1 under -O, stderr={proc.stderr!r}")
            self.assertTrue(out_json.exists(), "JSON report must be emitted before failing exit")
            self.assertTrue(out_md.exists(), "Markdown report must be emitted before failing exit")
            self.assertIn("BENCHMARK VALIDATION FAILED", proc.stderr)

    def test_validation_reconciles_group2_and_group3_close_reasons(self) -> None:
        valid = _make_valid_report()
        run_bench.validate_result_schema_and_correctness(valid)

        bad_cr = copy.deepcopy(valid)
        cr = bad_cr["groups"]["group3b_state_aware"]["proxy_stats"]["close_reasons"]  # type: ignore[index]
        cr["normal_completion"] = 0
        cr["redaction_error"] = 20
        with self.assertRaises(run_bench.BenchmarkValidationError):
            run_bench.validate_result_schema_and_correctness(bad_cr)

    def test_startup_failure_terminates_and_reaps_child_process(self) -> None:
        """Regression for B7: FluxGateInstance.start() must reap child if readiness fails."""
        spawned_pids: list[int] = []
        orig_popen = run_bench.subprocess.Popen

        class _SleeperInstance(run_bench.FluxGateInstance):
            pass

        def _capture_popen(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
            # Spawn a harmless long-running Python process that ignores FluxGate CLI flags
            # and never opens a listening socket, guaranteeing readiness timeout.
            proc = orig_popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                stdout=kwargs.get("stdout"),
                stderr=kwargs.get("stderr"),
            )
            spawned_pids.append(proc.pid)
            return proc

        fg = _SleeperInstance(Path(sys.executable), "127.0.0.1:1", [])
        run_bench.subprocess.Popen = _capture_popen  # type: ignore[assignment]
        try:
            with self.assertRaises(RuntimeError):
                asyncio.run(fg.start(ready_timeout_s=0.15))
        finally:
            run_bench.subprocess.Popen = orig_popen  # type: ignore[assignment]

        self.assertIsNone(fg.process)
        self.assertEqual(len(spawned_pids), 1)
        pid = spawned_pids[0]
        # Verify the child process is actually dead and reaped (os.kill(pid, 0) raises ProcessLookupError).
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_parse_args_rejects_invalid_controls(self) -> None:
        base = ["--fluxgate-bin", "/bin/true"]
        bad_argvs = [
            [*base, "--quick", "--warmup", "0"],
            [*base, "--requests", "-1"],
            [*base, "--concurrency", "0"],
            [*base, "--event-count", "0"],
            [*base, "--chunk-chars", "0"],
            [*base, "--pattern-every", "0"],
            [*base, "--group4-slow-streams", "0"],
            [*base, "--group4-cancel-streams", "0"],
            [*base, "--interval-ms", "-0.1"],
            [*base, "--interval-ms", "nan"],
            [*base, "--rss-sample-ms", "0"],
            [*base, "--rss-sample-ms", "inf"],
        ]
        for argv in bad_argvs:
            with self.subTest(argv=argv):
                with self.assertRaises(SystemExit) as cm:
                    run_bench.parse_args(argv)
                self.assertEqual(cm.exception.code, 2)

    def test_strict_http_head_and_chunk_parsing(self) -> None:
        async def _check_conflicting_headers() -> None:
            reader = asyncio.StreamReader()
            reader.feed_data(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Length: 5\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
            )
            reader.feed_eof()
            await run_bench.read_http_head(reader)

        with self.assertRaises(ValueError):
            asyncio.run(_check_conflicting_headers())

        async def _check_noncanonical_zero_chunk() -> None:
            reader = asyncio.StreamReader()
            reader.feed_data(b"00\r\n\r\n")
            reader.feed_eof()
            await run_bench.read_http_chunk(reader)

        with self.assertRaises(ValueError):
            asyncio.run(_check_noncanonical_zero_chunk())

        async def _check_trailing_bytes_after_final_chunk() -> run_bench.StreamSample:
            async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                await reader.readuntil(b"\r\n\r\n")
                f1 = b'data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}\n\n'
                f2 = b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
                f3 = b"data: [DONE]\n\n"
                wire = (
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/event-stream; charset=utf-8\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                    + f"{len(f1):x}\r\n".encode("ascii") + f1 + b"\r\n"
                    + f"{len(f2):x}\r\n".encode("ascii") + f2 + b"\r\n"
                    + f"{len(f3):x}\r\n".encode("ascii") + f3 + b"\r\n"
                    + b"0\r\n\r\nEXTRA"
                )
                writer.write(wire)
                await writer.drain()
                writer.close()

            srv = await asyncio.start_server(handle, "127.0.0.1", 0)
            try:
                port = srv.sockets[0].getsockname()[1]
                req = run_bench.build_http_request(port, b"{}")
                return await run_bench.run_one_sse_request(port, req, expected_text="hi", timeout=3.0)
            finally:
                srv.close()
                await srv.wait_closed()

        sample = asyncio.run(_check_trailing_bytes_after_final_chunk())
        self.assertFalse(sample.ok)
        self.assertIn("trailing bytes", sample.error or "")

    def test_markdown_summary_surfaces_infra_errors(self) -> None:
        rep = _make_valid_report()
        rep["groups"]["group4_backpressure_cancel"]["cancellations"]["infra_errors"] = [  # type: ignore[index]
            "aborts_fetch: OSError: transient reset"
        ]
        md = run_bench.format_markdown_summary(rep)
        self.assertIn("Group 4 infrastructure diagnostics", md)
        self.assertIn("aborts_fetch: OSError: transient reset", md)


if __name__ == "__main__":
    unittest.main()
