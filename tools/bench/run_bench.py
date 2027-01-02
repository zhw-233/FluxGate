#!/usr/bin/env python3
"""FluxGate Week 3 reproducible 4-group self-controlled benchmark suite.

Pure Python 3 stdlib (zero external dependencies). Runs against a deterministic
in-process MockUpstreamServer (`bench_stream`) with a fresh FluxGate process per
group and fixed token sequences, dictionary, event count, pacing, concurrency,
and excluded warmup counts:

  Group 1   — Direct Client -> Mock (baseline TTFT, E2E latency, throughput)
  Group 2   — Client -> FluxGate (--redact-mode off) -> Mock (proxy overhead)
  Group 3A  — Client -> FluxGate (--redact-mode fixed) -> Mock
  Group 3B  — Client -> FluxGate (--redact-mode state-aware) -> Mock
  Group 4   — Slow Consumers & Active Client Cancellations (live process RSS,
              buffer ceilings, idle vs post-run open_fds, peak_in_flight,
              per-stream cancellation teardown P50/P95/P99)

Use `--quick` for bounded CTest smoke verification (correctness + schema checks
under Debug and ASan/UBSan, with no latency thresholds).
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.mock_upstream.server import MockUpstreamServer  # noqa: E402

HOST = "127.0.0.1"
CHAT_PATH = "/v1/chat/completions"

# Deterministic 64-pattern benchmark dictionary (lengths 18..64 bytes, max_pattern_len = 64).
# Strictly uppercase/digits/underscore so clean lowercase `bench_stream` produces 0 matches.
BENCH_PATTERNS: tuple[str, ...] = (
    "SECRET_LONG_API_KEY_TOKEN_0123456789_ABCDEFGHIJKLMNOPQRSTUVWXYZ0",  # 64 bytes (L = 64)
    "SECRET_LONG_BEARER_CREDENTIAL_9876543210_ZYXWVUTSRQPONMLKJIHGFED",  # 64 bytes
    "SECRET_TOKEN_ALPHA_0192837465_XYZ",  # 33 bytes
    "APIKEY_BETA_9988776655443322",  # 28 bytes
    "INTERNAL_KEY_GAMMA_424242",  # 25 bytes
    "CREDENTIAL_DELTA_778899",  # 23 bytes
    "PRIVATE_SIGN_EPSILON_01",  # 23 bytes
    "AUTH_BEARER_ZETA_009988",  # 23 bytes
    *(f"BENCH_DICT_PATTERN_{i:02d}_FIXED_TOKEN_VALUE_{i * 17:04d}" for i in range(56)),
)
BENCH_REPLACEMENT = "[REDACTED]"


# ---------------------------------------------------------------------------
# Independent Full-Text Oracle & Math Helpers
# ---------------------------------------------------------------------------


def _utf8_scalar_width(first_byte: int) -> int:
    if first_byte < 0x80:
        return 1
    if 0xC2 <= first_byte <= 0xDF:
        return 2
    if 0xE0 <= first_byte <= 0xEF:
        return 3
    if 0xF0 <= first_byte <= 0xF4:
        return 4
    raise ValueError(f"invalid UTF-8 lead byte: 0x{first_byte:02x}")


def oracle_redact_text(text: str, patterns: Sequence[str], replacement: str) -> str:
    """Independent brute-force leftmost-longest non-overlapping UTF-8 oracle."""
    data = text.encode("utf-8")
    rep_bytes = replacement.encode("utf-8")
    unique_pats = sorted({p.encode("utf-8") for p in patterns if p}, key=len, reverse=True)
    if not unique_pats:
        return text
    out = bytearray()
    i = 0
    n = len(data)
    while i < n:
        matched_len = 0
        for pat in unique_pats:
            if data.startswith(pat, i):
                matched_len = len(pat)
                break
        if matched_len > 0:
            out.extend(rep_bytes)
            i += matched_len
        else:
            step = _utf8_scalar_width(data[i])
            out.extend(data[i : i + step])
            i += step
    return out.decode("utf-8")


def nearest_rank_percentile(values: Sequence[float], pct: float) -> float | None:
    """Exact nearest-rank percentile (pct in (0, 100])."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return ordered[min(rank - 1, len(ordered) - 1)]


def summarize_latencies(values_ms: Sequence[float]) -> dict[str, Any]:
    if not values_ms:
        return {
            "count": 0,
            "min_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
            "mean_ms": None,
        }
    ordered = sorted(values_ms)
    return {
        "count": len(ordered),
        "min_ms": round(ordered[0], 3),
        "p50_ms": round(nearest_rank_percentile(ordered, 50.0) or 0.0, 3),
        "p95_ms": round(nearest_rank_percentile(ordered, 95.0) or 0.0, 3),
        "p99_ms": round(nearest_rank_percentile(ordered, 99.0) or 0.0, 3),
        "max_ms": round(ordered[-1], 3),
        "mean_ms": round(sum(ordered) / len(ordered), 3),
    }


# ---------------------------------------------------------------------------
# Platform-Specific Live Process RSS Sampling (Never RUSAGE_CHILDREN)
# ---------------------------------------------------------------------------


def sample_process_rss_kib(pid: int) -> tuple[int | None, int | None, str]:
    """Return (current_rss_kib, vm_hwm_kib_or_none, method_label) for live `pid`."""
    proc_status = Path(f"/proc/{pid}/status")
    if proc_status.exists():
        try:
            text = proc_status.read_text(encoding="ascii")
        except OSError:
            return None, None, "/proc/<pid>/status VmRSS & VmHWM (KiB)"
        vm_rss: int | None = None
        vm_hwm: int | None = None
        for line in text.splitlines():
            if line.startswith("VmRSS:"):
                vm_rss = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                vm_hwm = int(line.split()[1])
        return vm_rss, vm_hwm, "/proc/<pid>/status VmRSS & VmHWM (KiB)"

    try:
        res = subprocess.run(
            ["ps", "-o", "rss=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        token = res.stdout.strip()
        if res.returncode == 0 and token:
            return int(token), None, "ps -o rss= (macOS live RSS, KiB)"
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return None, None, "ps -o rss= (macOS live RSS, KiB)"


# ---------------------------------------------------------------------------
# Environment & Build Metadata
# ---------------------------------------------------------------------------


def run_cmd_stdout(cmd: Sequence[str], *, cwd: Path | None = None) -> str | None:
    try:
        res = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            timeout=3.0,
            check=False,
        )
        if res.returncode == 0:
            return res.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def detect_cpu_model() -> str:
    if sys.platform == "darwin":
        brand = run_cmd_stdout(["sysctl", "-n", "machdep.cpu.brand_string"])
        if brand:
            return brand
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        try:
            for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.lower().startswith("model name"):
                    return line.split(":", 1)[1].strip()
        except OSError:
            pass
    return platform.processor() or platform.machine()


def detect_build_info(fluxgate_bin: Path) -> dict[str, Any]:
    build_type = "unknown"
    compiler = None
    cxx_flags = None
    sanitizers = False
    cache_file = fluxgate_bin.parent / "CMakeCache.txt"
    if cache_file.exists():
        try:
            for line in cache_file.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("CMAKE_BUILD_TYPE:STRING="):
                    build_type = line.split("=", 1)[1].strip() or "unknown"
                elif line.startswith("CMAKE_CXX_COMPILER:FILEPATH="):
                    compiler = line.split("=", 1)[1].strip()
                elif line.startswith("CMAKE_CXX_FLAGS_RELEASE:STRING="):
                    cxx_flags = line.split("=", 1)[1].strip()
                elif line.startswith("FLUXGATE_ENABLE_SANITIZERS:BOOL="):
                    sanitizers = line.split("=", 1)[1].strip().upper() == "ON"
        except OSError:
            pass
    if sanitizers:
        build_type = f"{build_type}+ASan/UBSan"
    compiler_ver = None
    if compiler:
        ver_out = run_cmd_stdout([compiler, "--version"])
        if ver_out:
            compiler_ver = ver_out.splitlines()[0].strip()
    if compiler_ver is None:
        ver_out = run_cmd_stdout(["c++", "--version"])
        if ver_out:
            compiler_ver = ver_out.splitlines()[0].strip()

    fg_ver = run_cmd_stdout([str(fluxgate_bin), "--version"]) or "unknown"
    git_sha = run_cmd_stdout(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT) or "unknown"
    git_short = run_cmd_stdout(["git", "rev-parse", "--short", "HEAD"], cwd=REPO_ROOT) or "unknown"
    git_dirty = bool(run_cmd_stdout(["git", "status", "--porcelain"], cwd=REPO_ROOT))
    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": git_sha,
        "git_commit_short": git_short,
        "git_dirty": git_dirty,
        "fluxgate_bin": str(fluxgate_bin),
        "fluxgate_version": fg_ver,
        "build_type": build_type,
        "release_cxx_flags": cxx_flags,
        "compiler": compiler_ver or "unknown",
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": detect_cpu_model(),
        "cpu_count": os.cpu_count(),
        "python_version": platform.python_version(),
    }


# ---------------------------------------------------------------------------
# Raw HTTP/1.1 Async & Blocking Clients
# ---------------------------------------------------------------------------


def build_http_request(
    port: int,
    body: bytes | None = None,
    *,
    method: str | None = None,
    path: str = CHAT_PATH,
    headers: dict[str, str] | None = None,
) -> bytes:
    verb = method or ("GET" if body is None else "POST")
    fields = {"Host": f"{HOST}:{port}", "Connection": "close"}
    if body is not None:
        fields["Content-Type"] = "application/json"
        fields["Content-Length"] = str(len(body))
    if headers:
        fields.update(headers)
    head = f"{verb} {path} HTTP/1.1\r\n" + "".join(
        f"{k}: {v}\r\n" for k, v in fields.items()
    )
    return (head + "\r\n").encode("ascii") + (body or b"")


async def read_http_head(reader: asyncio.StreamReader) -> tuple[int, dict[str, str]]:
    head = await reader.readuntil(b"\r\n\r\n")
    status_line, *lines = head[:-4].decode("latin-1").split("\r\n")
    match = re.fullmatch(r"HTTP/1\.1 ([0-9]{3}) [^\r\n]*", status_line)
    if not match:
        raise ValueError(f"invalid status line: {status_line!r}")
    headers: dict[str, str] = {}
    for line in lines:
        name, val = line.split(":", 1)
        headers[name.lower()] = val.strip(" \t")
    return int(match[1]), headers


async def read_http_chunk(reader: asyncio.StreamReader) -> bytes | None:
    line = await reader.readline()
    if not line:
        return None
    if not re.fullmatch(rb"[0-9a-fA-F]+\r\n", line):
        raise ValueError(f"invalid chunk size: {line!r}")
    size = int(line, 16)
    try:
        data = await reader.readexactly(size)
        if await reader.readexactly(2) != b"\r\n":
            raise ValueError("missing chunk CRLF")
    except asyncio.IncompleteReadError:
        return None
    return data


async def http_get_json(port: int, path: str, *, timeout: float = 3.0) -> dict[str, Any]:
    async def _run() -> dict[str, Any]:
        reader, writer = await asyncio.open_connection(HOST, port)
        try:
            writer.write(build_http_request(port, None, method="GET", path=path))
            await writer.drain()
            status, headers = await read_http_head(reader)
            if status != 200:
                raise RuntimeError(f"GET {path} returned HTTP {status}")
            length = int(headers.get("content-length", "0"))
            body = await reader.readexactly(length) if length else await reader.read()
            return json.loads(body.decode("utf-8"))
        finally:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), 1.0)
            except (asyncio.TimeoutError, OSError):
                if writer.transport is not None:
                    writer.transport.abort()

    return await asyncio.wait_for(_run(), timeout)


async def http_post_json(port: int, path: str, payload: Any = None, *, timeout: float = 3.0) -> dict[str, Any]:
    async def _run() -> dict[str, Any]:
        body = json.dumps(payload).encode("utf-8") if payload is not None else b""
        reader, writer = await asyncio.open_connection(HOST, port)
        try:
            writer.write(build_http_request(port, body, method="POST", path=path))
            await writer.drain()
            status, headers = await read_http_head(reader)
            if status != 200:
                raise RuntimeError(f"POST {path} returned HTTP {status}")
            length = int(headers.get("content-length", "0"))
            resp = await reader.readexactly(length) if length else await reader.read()
            return json.loads(resp.decode("utf-8"))
        finally:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), 1.0)
            except (asyncio.TimeoutError, OSError):
                if writer.transport is not None:
                    writer.transport.abort()

    return await asyncio.wait_for(_run(), timeout)


@dataclass
class StreamSample:
    ok: bool
    ttft_ms: float | None = None
    e2e_ms: float | None = None
    text: str = ""
    events: int = 0
    error: str | None = None


def parse_sse_frame_content(raw_frame: bytes) -> tuple[str | None, bool, bool]:
    """Return (content_or_none, saw_finish, saw_done) for one SSE frame."""
    text = raw_frame.decode("utf-8")
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    data_lines: list[str] = []
    for line in normalized.split("\n"):
        if line.startswith("data:"):
            val = line[5:]
            if val.startswith(" "):
                val = val[1:]
            data_lines.append(val)
    if not data_lines:
        return None, False, False
    payload = "\n".join(data_lines)
    if payload == "[DONE]":
        return None, False, True
    obj = json.loads(payload)
    choices = obj.get("choices")
    if not isinstance(choices, list) or not choices:
        return None, False, False
    choice0 = choices[0]
    delta = choice0.get("delta") or {}
    content = delta.get("content")
    finish = choice0.get("finish_reason") is not None
    return (content if isinstance(content, str) and content != "" else None), finish, False


async def run_one_sse_request(
    port: int,
    raw_req: bytes,
    *,
    expected_text: str | None,
    timeout: float = 30.0,
) -> StreamSample:
    """Send one streaming request and measure exact TTFT (first non-empty delta.content) & E2E."""
    async def _execute() -> StreamSample:
        reader, writer = await asyncio.open_connection(HOST, port)
        try:
            sock = writer.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
            t_start = time.perf_counter()
            writer.write(raw_req)
            await writer.drain()

            status, headers = await read_http_head(reader)
            if status != 200:
                return StreamSample(ok=False, error=f"HTTP {status}")
            if headers.get("transfer-encoding", "").lower() != "chunked":
                return StreamSample(ok=False, error="not chunked")

            ttft_ms: float | None = None
            pieces: list[str] = []
            sse_buf = bytearray()
            events = 0
            saw_finish = False
            saw_done = False

            while True:
                chunk = await read_http_chunk(reader)
                if chunk is None:
                    return StreamSample(ok=False, error="truncated chunked stream")
                if chunk == b"":
                    break
                sse_buf.extend(chunk)
                while True:
                    idx = sse_buf.find(b"\n\n")
                    if idx == -1:
                        break
                    frame = bytes(sse_buf[: idx + 2])
                    del sse_buf[: idx + 2]
                    events += 1
                    content, finish, done = parse_sse_frame_content(frame)
                    if content is not None:
                        if ttft_ms is None:
                            ttft_ms = (time.perf_counter() - t_start) * 1000.0
                        pieces.append(content)
                    if finish:
                        saw_finish = True
                    if done:
                        saw_done = True

            if sse_buf:
                return StreamSample(ok=False, error="unterminated trailing SSE bytes")
            t_end = time.perf_counter()
            full_text = "".join(pieces)
            if not saw_finish or not saw_done:
                return StreamSample(
                    ok=False,
                    error=f"missing terminal markers (finish={saw_finish}, done={saw_done})",
                )
            if ttft_ms is None:
                return StreamSample(ok=False, error="no non-empty delta.content observed")
            if expected_text is not None and full_text != expected_text:
                return StreamSample(
                    ok=False,
                    error=f"redacted output mismatch (got len={len(full_text)}, want len={len(expected_text)})",
                )
            return StreamSample(
                ok=True,
                ttft_ms=ttft_ms,
                e2e_ms=(t_end - t_start) * 1000.0,
                text=full_text,
                events=events,
            )
        finally:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), 1.0)
            except (asyncio.TimeoutError, OSError):
                if writer.transport is not None:
                    writer.transport.abort()

    try:
        return await asyncio.wait_for(_execute(), timeout)
    except Exception as exc:
        return StreamSample(ok=False, error=f"{type(exc).__name__}: {exc}")


class SlowBlockingClient:
    """Blocking raw TCP socket with small SO_RCVBUF for Group 4 slow-consumer tests."""

    def __init__(self, port: int, *, rcvbuf: int = 4096) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(10.0)
        self.sock.connect((HOST, port))
        self.buf = bytearray()

    def _read_until(self, marker: bytes) -> bytes:
        while True:
            idx = self.buf.find(marker)
            if idx != -1:
                end = idx + len(marker)
                out = bytes(self.buf[:end])
                del self.buf[:end]
                return out
            data = self.sock.recv(4096)
            if not data:
                raise EOFError("unexpected EOF")
            self.buf.extend(data)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            data = self.sock.recv(max(4096, n - len(self.buf)))
            if not data:
                raise EOFError("unexpected EOF")
            self.buf.extend(data)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def run_slow_drain(
        self,
        raw_req: bytes,
        *,
        initial_pause_s: float,
        per_chunk_pause_s: float,
        expected_text: str,
    ) -> tuple[bool, str | None]:
        try:
            self.sock.sendall(raw_req)
            head = self._read_until(b"\r\n\r\n")
            if not head.startswith(b"HTTP/1.1 200 "):
                return False, f"non-200 status: {head[:40]!r}"
            pieces: list[str] = []
            chunks_read = 0
            while True:
                line = self._read_until(b"\r\n")
                size = int(line[:-2], 16)
                if size == 0:
                    if self._read_exact(2) != b"\r\n":
                        return False, "bad final chunk CRLF"
                    break
                payload = self._read_exact(size)
                if self._read_exact(2) != b"\r\n":
                    return False, "bad chunk CRLF"
                chunks_read += 1
                content, _, _ = parse_sse_frame_content(payload)
                if content is not None:
                    pieces.append(content)
                if chunks_read == 1 and initial_pause_s > 0:
                    time.sleep(initial_pause_s)
                elif per_chunk_pause_s > 0 and chunks_read % 4 == 0:
                    time.sleep(per_chunk_pause_s)
            actual = "".join(pieces)
            if actual != expected_text:
                return False, f"slow consumer output mismatch ({len(actual)} vs {len(expected_text)})"
            return True, None
        except Exception as exc:
            return False, f"{type(exc).__name__}: {exc}"
        finally:
            self.close()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Fresh FluxGate Process Context Manager
# ---------------------------------------------------------------------------


class FluxGateInstance:
    def __init__(self, fluxgate_bin: Path, upstream_addr: str, extra_flags: Sequence[str]) -> None:
        self._bin = fluxgate_bin
        self._upstream_addr = upstream_addr
        self._extra_flags = list(extra_flags)
        self.port: int = 0
        self.process: subprocess.Popen[bytes] | None = None
        self._stack = ExitStack()
        self._stdout: Any = None
        self._stderr: Any = None

    @property
    def pid(self) -> int:
        assert self.process is not None
        return self.process.pid

    async def start(self) -> None:
        with socket.socket() as reserve:
            reserve.bind((HOST, 0))
            self.port = reserve.getsockname()[1]
        cmd = [
            str(self._bin),
            "--listen",
            f"{HOST}:{self.port}",
            "--upstream",
            self._upstream_addr,
            *self._extra_flags,
        ]
        self._stdout = self._stack.enter_context(tempfile.TemporaryFile())
        self._stderr = self._stack.enter_context(tempfile.TemporaryFile())
        self.process = subprocess.Popen(cmd, stdout=self._stdout, stderr=self._stderr)

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(
                    f"FluxGate exited early (code={self.process.returncode})\n{self._logs()}"
                )
            try:
                res = await http_get_json(self.port, "/healthz", timeout=0.5)
                if res.get("status") == "ok":
                    return
            except Exception:
                await asyncio.sleep(0.02)
        raise RuntimeError(f"FluxGate did not become ready on {HOST}:{self.port}\n{self._logs()}")

    def _logs(self) -> str:
        if self._stdout is None or self._stderr is None:
            return ""
        self._stdout.seek(0)
        self._stderr.seek(0)
        return (
            f"stdout:\n{self._stdout.read().decode(errors='replace')}\n"
            f"stderr:\n{self._stderr.read().decode(errors='replace')}"
        )

    def stop(self) -> None:
        try:
            if self.process is not None:
                if self.process.poll() is None:
                    self.process.terminate()
                    try:
                        self.process.wait(timeout=3.0)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait(timeout=2.0)
                if self.process.returncode != 0:
                    raise RuntimeError(
                        f"FluxGate exited with code {self.process.returncode}\n{self._logs()}"
                    )
        finally:
            self._stack.close()
            self.process = None


# ---------------------------------------------------------------------------
# Workload Execution
# ---------------------------------------------------------------------------


def make_bench_body(
    *,
    mode: str,
    seed: int,
    event_count: int,
    chunk_chars: int,
    pattern_every: int,
    interval_ms: float,
    patterns: Sequence[str],
    stall_after_events: int | None = None,
    stall_ms: float = 0.0,
    stream_id: str | None = None,
    write_high_water: int | None = None,
) -> bytes:
    mock_cfg: dict[str, Any] = {
        "scenario": "bench_stream",
        "mode": mode,
        "seed": seed,
        "event_count": event_count,
        "chunk_chars": chunk_chars,
        "pattern_every": pattern_every,
        "interval_ms": interval_ms,
        "include_role": True,
        "patterns": list(patterns),
    }
    if stall_after_events is not None:
        mock_cfg["stall_after_events"] = stall_after_events
        mock_cfg["stall_ms"] = stall_ms
    if stream_id is not None:
        mock_cfg["stream_id"] = stream_id
    if write_high_water is not None:
        mock_cfg["write_high_water"] = write_high_water
    return json.dumps(
        {
            "model": f"mock-bench-{mode}",
            "stream": True,
            "messages": [{"role": "user", "content": "benchmark"}],
            "mock": mock_cfg,
        },
        separators=(",", ":"),
    ).encode("utf-8")


async def run_workload_batch(
    *,
    target_port: int,
    raw_req: bytes,
    concurrency: int,
    warmup: int,
    requests: int,
    expected_text: str | None,
) -> tuple[dict[str, Any], str]:
    """Run excluded warmups followed by `requests` measured concurrent streaming requests."""
    sem = asyncio.Semaphore(concurrency)

    async def one(check_text: str | None) -> StreamSample:
        async with sem:
            return await run_one_sse_request(target_port, raw_req, expected_text=check_text)

    # Warmup phase (excluded from all reported metrics).
    warm_samples = await asyncio.gather(*(one(expected_text) for _ in range(warmup)))
    observed_text = expected_text
    for ws in warm_samples:
        if not ws.ok:
            raise RuntimeError(f"warmup request failed: {ws.error}")
        if observed_text is None:
            observed_text = ws.text
        elif ws.text != observed_text:
            raise RuntimeError("non-deterministic warmup stream text observed")

    # Measured phase.
    t0 = time.perf_counter()
    samples = await asyncio.gather(*(one(observed_text) for _ in range(requests)))
    wall_s = max(time.perf_counter() - t0, 1e-9)

    ttfts: list[float] = []
    e2es: list[float] = []
    errors: list[str] = []
    total_events = 0
    total_content_bytes = 0
    completed = 0

    for s in samples:
        if s.ok:
            completed += 1
            assert s.ttft_ms is not None and s.e2e_ms is not None
            ttfts.append(s.ttft_ms)
            e2es.append(s.e2e_ms)
            total_events += s.events
            total_content_bytes += len(s.text.encode("utf-8"))
        else:
            errors.append(s.error or "unknown error")

    failed = requests - completed
    result = {
        "attempted": requests,
        "completed": completed,
        "failed": failed,
        "completion_rate": round(completed / requests, 6) if requests else 0.0,
        "failure_rate": round(failed / requests, 6) if requests else 0.0,
        "wall_seconds": round(wall_s, 4),
        "throughput_req_per_s": round(completed / wall_s, 2),
        "throughput_events_per_s": round(total_events / wall_s, 2),
        "throughput_kib_per_s": round((total_content_bytes / 1024.0) / wall_s, 2),
        "ttft_ms": summarize_latencies(ttfts),
        "e2e_ms": summarize_latencies(e2es),
        "sample_errors": errors[:5],
    }
    return result, observed_text or ""


async def poll_until(fetch: Any, predicate: Any, *, timeout: float = 5.0, interval: float = 0.015) -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await fetch()
        if predicate(last):
            return last
        await asyncio.sleep(interval)
    raise RuntimeError(f"condition not satisfied within {timeout}s; last={last!r}")


async def run_group4(
    *,
    fluxgate_bin: Path,
    mock: MockUpstreamServer,
    dict_path: Path,
    expected_rich_redacted: str,
    slow_streams: int,
    cancel_streams: int,
    cancel_concurrency: int,
    rss_sample_ms: float,
    seed: int,
    event_count: int,
    chunk_chars: int,
    pattern_every: int,
    quick: bool,
) -> dict[str, Any]:
    """Group 4: Slow consumers + active client cancellations on a fresh FluxGate process."""
    await mock.reset_all()
    max_in_flight = max(64, slow_streams + cancel_concurrency + 8)
    buffer_ceilings = {
        "max_request_header_bytes": 16384,
        "max_request_body_bytes": 1048576,
        "max_upstream_header_bytes": 16384,
        "max_error_body_bytes": 65536,
        "max_read_chunk_bytes": 8192,
        "max_sse_event_bytes": 65536,
        "max_in_flight": max_in_flight,
    }
    fg = FluxGateInstance(
        fluxgate_bin,
        mock.address,
        [
            "--redact-mode",
            "state-aware",
            "--redact-words-file",
            str(dict_path),
            "--redact-replacement",
            BENCH_REPLACEMENT,
            "--max-in-flight",
            str(max_in_flight),
            "--downstream-write-timeout-ms",
            "10000",
            "--stream-idle-timeout-ms",
            "15000",
        ],
    )
    await fg.start()
    try:
        idle_stats = await http_get_json(fg.port, "/stats")
        idle_open_fds = int(idle_stats["open_fds"])
        baseline_rss, baseline_hwm, rss_method = sample_process_rss_kib(fg.pid)

        rss_samples: list[int] = []
        hwm_samples: list[int] = []
        if baseline_rss is not None:
            rss_samples.append(baseline_rss)
        if baseline_hwm is not None:
            hwm_samples.append(baseline_hwm)

        stop_sampling = asyncio.Event()

        async def rss_sampler() -> None:
            interval_s = max(0.005, rss_sample_ms / 1000.0)
            while not stop_sampling.is_set():
                rss_v, hwm_v, _ = await asyncio.to_thread(sample_process_rss_kib, fg.pid)
                if rss_v is not None:
                    rss_samples.append(rss_v)
                if hwm_v is not None:
                    hwm_samples.append(hwm_v)
                try:
                    await asyncio.wait_for(stop_sampling.wait(), timeout=interval_s)
                except asyncio.TimeoutError:
                    pass

        sampler_task = asyncio.create_task(rss_sampler())
        try:
            # Phase 4A: Concurrent slow consumers under active AC redaction.
            slow_body = make_bench_body(
                mode="pattern_rich",
                seed=seed,
                event_count=event_count,
                chunk_chars=chunk_chars,
                pattern_every=pattern_every,
                interval_ms=0.0,
                patterns=BENCH_PATTERNS[:8],
                write_high_water=16384,
            )
            slow_req = build_http_request(fg.port, slow_body)
            initial_pause_s = 0.06 if quick else 0.15
            per_chunk_pause_s = 0.002 if quick else 0.005

            def _run_slow_one() -> tuple[bool, str | None]:
                client = SlowBlockingClient(fg.port, rcvbuf=4096)
                return client.run_slow_drain(
                    slow_req,
                    initial_pause_s=initial_pause_s,
                    per_chunk_pause_s=per_chunk_pause_s,
                    expected_text=expected_rich_redacted,
                )

            slow_results = await asyncio.gather(
                *(asyncio.to_thread(_run_slow_one) for _ in range(slow_streams))
            )
            slow_completed = sum(1 for ok, _ in slow_results if ok)
            slow_errors = [err for ok, err in slow_results if not ok and err]

            await poll_until(
                lambda: http_get_json(mock.port, "/_control/stats"),
                lambda s: s["active_connections"] == 0,
            )

            # Phase 4B: Active concurrent client cancellations measuring per-stream teardown latency.
            sem = asyncio.Semaphore(cancel_concurrency)
            close_times: dict[str, float] = {}
            cancel_errors: list[str] = []

            async def _cancel_one(idx: int) -> None:
                sid = f"g4-cancel-{idx:04d}"
                # Use `clean` mode under active `state-aware` redaction so event #1
                # always flushes immediately before Mock enters the post-event-2 stall.
                body = make_bench_body(
                    mode="clean",
                    seed=seed,
                    event_count=max(8, event_count),
                    chunk_chars=chunk_chars,
                    pattern_every=pattern_every,
                    interval_ms=0.0,
                    patterns=BENCH_PATTERNS[:8],
                    stall_after_events=2,
                    stall_ms=10000.0,
                    stream_id=sid,
                )
                req = build_http_request(fg.port, body)
                async with sem:
                    reader, writer = await asyncio.open_connection(HOST, fg.port)
                    try:
                        writer.write(req)
                        await writer.drain()
                        status, _ = await read_http_head(reader)
                        if status != 200:
                            cancel_errors.append(f"{sid}: HTTP {status}")
                            return
                        # Read until first non-empty content chunk so stream is actively streaming & stalled upstream.
                        got_content = False
                        for _ in range(8):
                            chunk = await asyncio.wait_for(read_http_chunk(reader), 5.0)
                            if not chunk:
                                cancel_errors.append(f"{sid}: unexpected EOF before content")
                                return
                            c, _, _ = parse_sse_frame_content(chunk)
                            if c is not None:
                                got_content = True
                                break
                        if not got_content:
                            cancel_errors.append(f"{sid}: did not observe content before cancel")
                            return
                        # Record exact monotonic time immediately before closing client TCP socket.
                        t_close = time.monotonic()
                        close_times[sid] = t_close
                        writer.close()
                        try:
                            await asyncio.wait_for(writer.wait_closed(), 1.0)
                        except (asyncio.TimeoutError, OSError):
                            if writer.transport is not None:
                                writer.transport.abort()
                    except Exception as exc:
                        cancel_errors.append(f"{sid}: {type(exc).__name__}: {exc}")
                        if writer.transport is not None:
                            writer.transport.abort()

            await asyncio.gather(*(_cancel_one(i) for i in range(cancel_streams)))

            # Wait for all upstream streams to register abort timestamps and close cleanly.
            aborts_resp = await poll_until(
                lambda: http_get_json(mock.port, "/_control/aborts"),
                lambda d: all(sid in d["aborts"] for sid in close_times),
                timeout=5.0,
            )
            await poll_until(
                lambda: http_get_json(mock.port, "/_control/stats"),
                lambda s: s["active_connections"] == 0,
                timeout=5.0,
            )
            post_stats = await poll_until(
                lambda: http_get_json(fg.port, "/stats"),
                lambda s: (
                    s["in_flight"] == 0
                    and s["active_connections"] == 1
                    and s["open_fds"] == idle_open_fds
                ),
                timeout=5.0,
            )
        finally:
            stop_sampling.set()
            await sampler_task

        final_rss, final_hwm, _ = sample_process_rss_kib(fg.pid)
        if final_rss is not None:
            rss_samples.append(final_rss)
        if final_hwm is not None:
            hwm_samples.append(final_hwm)

        teardown_ms: list[float] = []
        aborts_map = aborts_resp["aborts"]
        for sid, t_close in close_times.items():
            abort_ts = aborts_map.get(sid)
            if abort_ts is None:
                cancel_errors.append(f"{sid}: missing abort timestamp")
            else:
                teardown_ms.append(max(0.0, (float(abort_ts) - t_close) * 1000.0))

        post_open_fds = int(post_stats["open_fds"])
        return {
            "slow_consumers": {
                "attempted": slow_streams,
                "completed": slow_completed,
                "failed": slow_streams - slow_completed,
                "failure_rate": round((slow_streams - slow_completed) / slow_streams, 6)
                if slow_streams
                else 0.0,
                "sample_errors": slow_errors[:5],
            },
            "cancellations": {
                "attempted": cancel_streams,
                "recorded_aborts": len(teardown_ms),
                "failed": len(cancel_errors),
                "failure_rate": round(len(cancel_errors) / cancel_streams, 6)
                if cancel_streams
                else 0.0,
                "teardown_latency_ms": summarize_latencies(teardown_ms),
                "sample_errors": cancel_errors[:5],
            },
            "resources": {
                "rss_method": rss_method,
                "rss_sample_interval_ms": rss_sample_ms,
                "rss_sample_count": len(rss_samples),
                "baseline_rss_kib": baseline_rss,
                "peak_sampled_rss_kib": max(rss_samples) if rss_samples else None,
                "final_rss_kib": final_rss,
                "vm_hwm_kib": max(hwm_samples) if hwm_samples else None,
                "idle_open_fds": idle_open_fds,
                "post_run_open_fds": post_open_fds,
                "open_fds_returned_to_baseline": post_open_fds == idle_open_fds,
                "peak_in_flight": int(post_stats["peak_in_flight"]),
                "final_in_flight": int(post_stats["in_flight"]),
                "close_reasons": post_stats["close_reasons"],
                "configured_buffer_ceilings": buffer_ceilings,
            },
        }
    finally:
        fg.stop()


# ---------------------------------------------------------------------------
# Full 4-Group Orchestrator
# ---------------------------------------------------------------------------


async def run_all_benchmarks(args: argparse.Namespace) -> dict[str, Any]:
    fluxgate_bin = Path(args.fluxgate_bin).resolve()
    if not fluxgate_bin.is_file():
        raise FileNotFoundError(f"fluxgate binary not found: {fluxgate_bin}")

    env_info = detect_build_info(fluxgate_bin)
    mock = MockUpstreamServer(host=HOST, port=0)
    await mock.start()
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            dict_path = Path(tmpdir) / "bench_dictionary.txt"
            dict_path.write_text("\n".join(BENCH_PATTERNS) + "\n", encoding="utf-8")

            active_patterns = BENCH_PATTERNS[:8]
            workloads_cfg = {
                "clean": make_bench_body(
                    mode="clean",
                    seed=args.seed,
                    event_count=args.event_count,
                    chunk_chars=args.chunk_chars,
                    pattern_every=args.pattern_every,
                    interval_ms=args.interval_ms,
                    patterns=active_patterns,
                ),
                "pattern_rich": make_bench_body(
                    mode="pattern_rich",
                    seed=args.seed,
                    event_count=args.event_count,
                    chunk_chars=args.chunk_chars,
                    pattern_every=args.pattern_every,
                    interval_ms=args.interval_ms,
                    patterns=active_patterns,
                ),
            }

            groups: dict[str, Any] = {}
            raw_texts: dict[str, str] = {}
            expected_redacted: dict[str, str] = {}

            # Group 1 — Direct Client -> Mock
            await mock.reset_all()
            g1: dict[str, Any] = {}
            for wl_name, body in workloads_cfg.items():
                req = build_http_request(mock.port, body)
                metrics, text = await run_workload_batch(
                    target_port=mock.port,
                    raw_req=req,
                    concurrency=args.concurrency,
                    warmup=args.warmup,
                    requests=args.requests,
                    expected_text=None,
                )
                g1[wl_name] = metrics
                raw_texts[wl_name] = text
                expected_redacted[wl_name] = oracle_redact_text(
                    text, BENCH_PATTERNS, BENCH_REPLACEMENT
                )
            # Sanity-check our clean vs pattern_rich contrast!
            if expected_redacted["clean"] != raw_texts["clean"]:
                raise RuntimeError("clean workload unexpectedly matched a benchmark pattern")
            if expected_redacted["pattern_rich"] == raw_texts["pattern_rich"]:
                raise RuntimeError("pattern_rich workload did not match any benchmark pattern")
            groups["group1_direct"] = g1

            # Groups 2, 3A, 3B — Fresh FluxGate process per group!
            proxy_specs = [
                (
                    "group2_passthrough",
                    ["--redact-mode", "off", "--max-in-flight", str(max(64, args.concurrency * 2))],
                    raw_texts,
                ),
                (
                    "group3a_fixed",
                    [
                        "--redact-mode",
                        "fixed",
                        "--redact-words-file",
                        str(dict_path),
                        "--redact-replacement",
                        BENCH_REPLACEMENT,
                        "--max-in-flight",
                        str(max(64, args.concurrency * 2)),
                    ],
                    expected_redacted,
                ),
                (
                    "group3b_state_aware",
                    [
                        "--redact-mode",
                        "state-aware",
                        "--redact-words-file",
                        str(dict_path),
                        "--redact-replacement",
                        BENCH_REPLACEMENT,
                        "--max-in-flight",
                        str(max(64, args.concurrency * 2)),
                    ],
                    expected_redacted,
                ),
            ]

            for group_key, flags, expected_map in proxy_specs:
                await mock.reset_all()
                fg = FluxGateInstance(fluxgate_bin, mock.address, flags)
                await fg.start()
                try:
                    group_res: dict[str, Any] = {}
                    for wl_name, body in workloads_cfg.items():
                        req = build_http_request(fg.port, body)
                        metrics, _ = await run_workload_batch(
                            target_port=fg.port,
                            raw_req=req,
                            concurrency=args.concurrency,
                            warmup=args.warmup,
                            requests=args.requests,
                            expected_text=expected_map[wl_name],
                        )
                        group_res[wl_name] = metrics
                    stats = await poll_until(
                        lambda: http_get_json(fg.port, "/stats"),
                        lambda s: s["in_flight"] == 0 and s["active_connections"] == 1,
                    )
                    group_res["proxy_stats"] = {
                        "peak_in_flight": stats["peak_in_flight"],
                        "open_fds": stats["open_fds"],
                        "close_reasons": stats["close_reasons"],
                    }
                    groups[group_key] = group_res
                finally:
                    fg.stop()

            # Group 4 — Slow Consumers & Active Client Cancellations (fresh FluxGate process)
            groups["group4_backpressure_cancel"] = await run_group4(
                fluxgate_bin=fluxgate_bin,
                mock=mock,
                dict_path=dict_path,
                expected_rich_redacted=expected_redacted["pattern_rich"],
                slow_streams=args.group4_slow_streams,
                cancel_streams=args.group4_cancel_streams,
                cancel_concurrency=min(8, max(2, args.concurrency)),
                rss_sample_ms=args.rss_sample_ms,
                seed=args.seed,
                event_count=args.event_count,
                chunk_chars=args.chunk_chars,
                pattern_every=args.pattern_every,
                quick=args.quick,
            )

            return {
                "schema_version": "fluxgate-bench-v1",
                "quick_mode": bool(args.quick),
                "command": " ".join(sys.argv),
                "environment": env_info,
                "controls": {
                    "seed": args.seed,
                    "event_count": args.event_count,
                    "chunk_chars": args.chunk_chars,
                    "pattern_every": args.pattern_every,
                    "interval_ms": args.interval_ms,
                    "concurrency": args.concurrency,
                    "warmup_requests": args.warmup,
                    "measured_requests": args.requests,
                    "dictionary_pattern_count": len(BENCH_PATTERNS),
                    "dictionary_max_pattern_bytes": max(len(p.encode("utf-8")) for p in BENCH_PATTERNS),
                    "dictionary_total_bytes": sum(len(p.encode("utf-8")) for p in BENCH_PATTERNS),
                    "replacement": BENCH_REPLACEMENT,
                    "group4_slow_streams": args.group4_slow_streams,
                    "group4_cancel_streams": args.group4_cancel_streams,
                },
                "groups": groups,
            }
    finally:
        await mock.stop()


def validate_result_schema_and_correctness(report: dict[str, Any]) -> None:
    """Validate complete schema & 100% correctness without latency thresholds."""
    assert report["schema_version"] == "fluxgate-bench-v1"
    for key in ("environment", "controls", "groups"):
        assert key in report, f"missing top-level key {key}"
    groups = report["groups"]
    for gkey in ("group1_direct", "group2_passthrough", "group3a_fixed", "group3b_state_aware"):
        assert gkey in groups, f"missing {gkey}"
        for wl in ("clean", "pattern_rich"):
            wl_res = groups[gkey][wl]
            assert wl_res["failed"] == 0, f"{gkey}.{wl} had failures: {wl_res['sample_errors']}"
            assert wl_res["completed"] == wl_res["attempted"]
            assert wl_res["ttft_ms"]["count"] == wl_res["completed"]
            assert wl_res["e2e_ms"]["count"] == wl_res["completed"]

    g4 = groups["group4_backpressure_cancel"]
    assert g4["slow_consumers"]["failed"] == 0, f"group4 slow failed: {g4['slow_consumers']}"
    assert g4["cancellations"]["failed"] == 0, f"group4 cancel failed: {g4['cancellations']}"
    assert g4["cancellations"]["teardown_latency_ms"]["count"] == g4["cancellations"]["attempted"]
    res = g4["resources"]
    assert res["open_fds_returned_to_baseline"] is True, f"FDs did not return to baseline: {res}"
    assert res["final_in_flight"] == 0
    assert res["peak_in_flight"] >= 1
    assert res["rss_sample_count"] >= 1
    assert res["peak_sampled_rss_kib"] is not None


def format_markdown_summary(report: dict[str, Any]) -> str:
    env = report["environment"]
    ctrl = report["controls"]
    groups = report["groups"]

    def row(label: str, gkey: str, wl: str) -> str:
        m = groups[gkey][wl]
        t = m["ttft_ms"]
        e = m["e2e_ms"]
        return (
            f"| {label} | {wl} | {m['completed']}/{m['attempted']} "
            f"| {m['failure_rate'] * 100:.2f}% "
            f"| {t['p50_ms']:.3f} | {t['p95_ms']:.3f} | {t['p99_ms']:.3f} "
            f"| {e['p50_ms']:.3f} | {e['p95_ms']:.3f} | {e['p99_ms']:.3f} "
            f"| {m['throughput_req_per_s']:.1f} |"
        )

    g4 = groups["group4_backpressure_cancel"]
    res = g4["resources"]
    td = g4["cancellations"]["teardown_latency_ms"]
    ceilings = res["configured_buffer_ceilings"]

    build_flags_note = (
        f", flags `{env['release_cxx_flags']}`"
        if env["build_type"] == "Release" and env.get("release_cxx_flags")
        else ""
    )
    lines = [
        "# FluxGate 4-Group Benchmark Summary",
        "",
        f"- **Timestamp (UTC)**: `{env['timestamp_utc']}`",
        f"- **Commit**: `{env['git_commit']}` (dirty: `{env['git_dirty']}`)",
        f"- **Build**: `{env['build_type']}` (`{env['compiler']}`{build_flags_note})",
        f"- **Host**: `{env['os']}` / `{env['cpu_model']}` ({env['cpu_count']} logical CPUs)",
        f"- **Controls**: seed=`{ctrl['seed']}`, events=`{ctrl['event_count']}`, "
        f"chunk_chars=`{ctrl['chunk_chars']}`, interval=`{ctrl['interval_ms']} ms`, "
        f"concurrency=`{ctrl['concurrency']}`, warmup=`{ctrl['warmup_requests']}`, "
        f"measured=`{ctrl['measured_requests']}`, dict=`{ctrl['dictionary_pattern_count']}` patterns "
        f"(max `{ctrl['dictionary_max_pattern_bytes']} B`, total `{ctrl['dictionary_total_bytes']} B`)",
        "",
        "## Groups 1–3: TTFT (First Non-Empty `delta.content`) & E2E Latency",
        "",
        "| Group | Workload | Completed | Failure Rate | TTFT P50 (ms) | TTFT P95 (ms) | TTFT P99 (ms) | E2E P50 (ms) | E2E P95 (ms) | E2E P99 (ms) | Throughput (req/s) |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        row("Group 1 (Direct)", "group1_direct", "clean"),
        row("Group 2 (Pass-through)", "group2_passthrough", "clean"),
        row("Group 3A (`fixed`, L-1=63B)", "group3a_fixed", "clean"),
        row("Group 3B (`state-aware`)", "group3b_state_aware", "clean"),
        row("Group 1 (Direct)", "group1_direct", "pattern_rich"),
        row("Group 2 (Pass-through)", "group2_passthrough", "pattern_rich"),
        row("Group 3A (`fixed`, L-1=63B)", "group3a_fixed", "pattern_rich"),
        row("Group 3B (`state-aware`)", "group3b_state_aware", "pattern_rich"),
        "",
        "## Group 4: Slow Consumers & Active Client Cancellations",
        "",
        f"- **Slow consumers**: {g4['slow_consumers']['completed']}/{g4['slow_consumers']['attempted']} completed (failure rate {g4['slow_consumers']['failure_rate'] * 100:.2f}%)",
        f"- **Active cancellations**: {g4['cancellations']['recorded_aborts']}/{g4['cancellations']['attempted']} aborted cleanly (failure rate {g4['cancellations']['failure_rate'] * 100:.2f}%)",
        f"- **Cancellation teardown latency (client close -> Mock abort)**: "
        f"P50=`{td['p50_ms']:.3f} ms`, P95=`{td['p95_ms']:.3f} ms`, P99=`{td['p99_ms']:.3f} ms`, max=`{td['max_ms']:.3f} ms`",
        f"- **Live FluxGate RSS** (`{res['rss_method']}`, sampled every `{res['rss_sample_interval_ms']} ms`, `{res['rss_sample_count']}` samples): "
        f"baseline=`{res['baseline_rss_kib']} KiB`, peak_sampled=`{res['peak_sampled_rss_kib']} KiB`, "
        f"final=`{res['final_rss_kib']} KiB`, VmHWM=`{res['vm_hwm_kib']}`",
        f"- **FDs & concurrency**: idle `open_fds={res['idle_open_fds']}`, post-run `open_fds={res['post_run_open_fds']}` "
        f"(returned to baseline: `{res['open_fds_returned_to_baseline']}`), `peak_in_flight={res['peak_in_flight']}`",
        f"- **Configured per-session buffer ceilings**: "
        f"`max_read_chunk_bytes={ceilings['max_read_chunk_bytes']}`, "
        f"`max_sse_event_bytes={ceilings['max_sse_event_bytes']}`, "
        f"`max_request_body_bytes={ceilings['max_request_body_bytes']}`, "
        f"`max_in_flight={ceilings['max_in_flight']}`",
        "",
    ]
    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FluxGate 4-group self-controlled benchmark runner")
    parser.add_argument("--fluxgate-bin", default=os.environ.get("FLUXGATE_BIN"), required=False)
    parser.add_argument("--output-json", default=None, help="Path to write full JSON benchmark report")
    parser.add_argument("--output-md", default=None, help="Path to write Markdown summary table")
    parser.add_argument("--quick", action="store_true", help="Bounded smoke mode for CTest (no latency gates)")
    parser.add_argument("--concurrency", type=int, default=None)
    parser.add_argument("--requests", type=int, default=None)
    parser.add_argument("--warmup", type=int, default=None)
    parser.add_argument("--event-count", type=int, default=None)
    parser.add_argument("--chunk-chars", type=int, default=8)
    parser.add_argument("--pattern-every", type=int, default=None)
    parser.add_argument("--interval-ms", type=float, default=None)
    parser.add_argument("--seed", type=int, default=20270301)
    parser.add_argument("--group4-slow-streams", type=int, default=None)
    parser.add_argument("--group4-cancel-streams", type=int, default=None)
    parser.add_argument("--rss-sample-ms", type=float, default=25.0)
    args = parser.parse_args(argv)

    if not args.fluxgate_bin:
        parser.error("provide --fluxgate-bin PATH or set FLUXGATE_BIN")

    if args.quick:
        args.concurrency = args.concurrency or 4
        args.requests = args.requests or 8
        args.warmup = args.warmup or 2
        args.event_count = args.event_count or 16
        args.pattern_every = args.pattern_every or 6
        args.interval_ms = 0.5 if args.interval_ms is None else args.interval_ms
        args.group4_slow_streams = args.group4_slow_streams or 4
        args.group4_cancel_streams = args.group4_cancel_streams or 8
    else:
        args.concurrency = args.concurrency or 16
        args.requests = args.requests or 120
        args.warmup = args.warmup or 16
        args.event_count = args.event_count or 64
        args.pattern_every = args.pattern_every or 8
        args.interval_ms = 2.0 if args.interval_ms is None else args.interval_ms
        args.group4_slow_streams = args.group4_slow_streams or 16
        args.group4_cancel_streams = args.group4_cancel_streams or 48

    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    report = asyncio.run(run_all_benchmarks(args))
    validate_result_schema_and_correctness(report)

    md = format_markdown_summary(report)
    if args.output_json:
        out_json = Path(args.output_json)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    if args.output_md:
        out_md = Path(args.output_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(md, encoding="utf-8")

    print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
