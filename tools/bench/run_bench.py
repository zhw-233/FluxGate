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
from concurrent.futures import ThreadPoolExecutor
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
import threading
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


def oracle_redact_text_with_count(
    text: str, patterns: Sequence[str], replacement: str
) -> tuple[str, int]:
    """Independent brute-force leftmost-longest non-overlapping UTF-8 oracle.

    Returns (redacted_text, match_count).
    """
    data = text.encode("utf-8")
    rep_bytes = replacement.encode("utf-8")
    unique_pats = sorted({p.encode("utf-8") for p in patterns if p}, key=len, reverse=True)
    if not unique_pats:
        return text, 0
    out = bytearray()
    matches = 0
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
            matches += 1
            i += matched_len
        else:
            step = _utf8_scalar_width(data[i])
            out.extend(data[i : i + step])
            i += step
    return out.decode("utf-8"), matches


def oracle_redact_text(text: str, patterns: Sequence[str], replacement: str) -> str:
    redacted, _ = oracle_redact_text_with_count(text, patterns, replacement)
    return redacted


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
        lname = name.lower()
        stripped = val.strip(" \t")
        if lname in ("content-length", "transfer-encoding") and lname in headers:
            raise ValueError(f"duplicate {lname} header")
        headers[lname] = stripped
    if "content-length" in headers and "transfer-encoding" in headers:
        raise ValueError("conflicting Content-Length and Transfer-Encoding headers")
    return int(match[1]), headers


async def read_http_chunk(reader: asyncio.StreamReader) -> bytes | None:
    line = await reader.readline()
    if not line:
        return None
    if not re.fullmatch(rb"[0-9a-fA-F]+\r\n", line):
        raise ValueError(f"invalid chunk size: {line!r}")
    size = int(line, 16)
    if size == 0 and line != b"0\r\n":
        raise ValueError(f"noncanonical final chunk: {line!r}")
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
            stream_state = "StreamingContent"  # StreamingContent -> Finished -> DoneSeen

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
                    if done:
                        if stream_state != "Finished":
                            return StreamSample(
                                ok=False, error=f"[DONE] in unexpected state {stream_state}"
                            )
                        stream_state = "DoneSeen"
                    elif finish:
                        if stream_state != "StreamingContent" or content is not None:
                            return StreamSample(
                                ok=False, error=f"finish_reason in unexpected state {stream_state}"
                            )
                        stream_state = "Finished"
                    elif content is not None:
                        if stream_state != "StreamingContent":
                            return StreamSample(
                                ok=False, error=f"content in unexpected state {stream_state}"
                            )
                        if ttft_ms is None:
                            ttft_ms = (time.perf_counter() - t_start) * 1000.0
                        pieces.append(content)
                    else:
                        if stream_state != "StreamingContent":
                            return StreamSample(
                                ok=False, error=f"extra frame in unexpected state {stream_state}"
                            )

            if sse_buf:
                return StreamSample(ok=False, error="unterminated trailing SSE bytes")
            trailing = await reader.read(1)
            if trailing:
                return StreamSample(ok=False, error="trailing bytes after final chunk")
            t_end = time.perf_counter()
            full_text = "".join(pieces)
            if stream_state != "DoneSeen":
                return StreamSample(
                    ok=False,
                    error=f"incomplete terminal sequence (final state={stream_state})",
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
            sse_buf = bytearray()
            chunks_read = 0
            stream_state = "StreamingContent"  # StreamingContent -> Finished -> DoneSeen
            while True:
                line = self._read_until(b"\r\n")
                size = int(line[:-2], 16)
                if size == 0:
                    if line != b"0\r\n":
                        return False, "noncanonical final chunk"
                    if self._read_exact(2) != b"\r\n":
                        return False, "bad final chunk CRLF"
                    if self.buf or self.sock.recv(1):
                        return False, "trailing bytes after final chunk"
                    break
                payload = self._read_exact(size)
                if self._read_exact(2) != b"\r\n":
                    return False, "bad chunk CRLF"
                chunks_read += 1
                sse_buf.extend(payload)
                while True:
                    idx = sse_buf.find(b"\n\n")
                    if idx == -1:
                        break
                    frame = bytes(sse_buf[: idx + 2])
                    del sse_buf[: idx + 2]
                    content, finish, done = parse_sse_frame_content(frame)
                    if done:
                        if stream_state != "Finished":
                            return False, f"[DONE] in unexpected state {stream_state}"
                        stream_state = "DoneSeen"
                    elif finish:
                        if stream_state != "StreamingContent" or content is not None:
                            return False, f"finish_reason in unexpected state {stream_state}"
                        stream_state = "Finished"
                    elif content is not None:
                        if stream_state != "StreamingContent":
                            return False, f"content in unexpected state {stream_state}"
                        pieces.append(content)
                    else:
                        if stream_state != "StreamingContent":
                            return False, f"extra frame in unexpected state {stream_state}"
                if chunks_read == 1 and initial_pause_s > 0:
                    time.sleep(initial_pause_s)
                elif per_chunk_pause_s > 0 and chunks_read % 4 == 0:
                    time.sleep(per_chunk_pause_s)
            if sse_buf:
                return False, "unterminated trailing SSE bytes"
            if stream_state != "DoneSeen":
                return False, f"incomplete terminal sequence (final state={stream_state})"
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
        if self.process is None:
            raise RuntimeError("FluxGateInstance has no running process")
        return self.process.pid

    async def start(self, *, ready_timeout_s: float = 5.0) -> None:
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
        try:
            self._stdout = self._stack.enter_context(tempfile.TemporaryFile())
            self._stderr = self._stack.enter_context(tempfile.TemporaryFile())
            self.process = subprocess.Popen(cmd, stdout=self._stdout, stderr=self._stderr)

            deadline = time.monotonic() + ready_timeout_s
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
            raise RuntimeError(
                f"FluxGate did not become ready on {HOST}:{self.port}\n{self._logs()}"
            )
        except BaseException:
            self.stop(check=False)
            raise

    def _logs(self) -> str:
        if self._stdout is None or self._stderr is None:
            return ""
        self._stdout.seek(0)
        self._stderr.seek(0)
        return (
            f"stdout:\n{self._stdout.read().decode(errors='replace')}\n"
            f"stderr:\n{self._stderr.read().decode(errors='replace')}"
        )

    def stop(self, *, check: bool = True) -> None:
        try:
            if self.process is not None:
                if self.process.poll() is None:
                    self.process.terminate()
                    try:
                        self.process.wait(timeout=3.0)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait(timeout=2.0)
                if check and self.process.returncode != 0:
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
            if s.ttft_ms is None or s.e2e_ms is None:
                errors.append("missing latency timing on ok sample")
                continue
            completed += 1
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


class _IsolatedRssSampler:
    """Dedicated background OS thread for live process RSS sampling with measured cadence.

    Runs independently of both the asyncio event loop and slow-consumer worker threads.
    """

    def __init__(self, pid: int, requested_interval_ms: float) -> None:
        self._pid = pid
        self._interval_s = max(0.005, requested_interval_ms / 1000.0)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="fluxgate-rss-sampler", daemon=True)
        self.rss_samples: list[int] = []
        self.hwm_samples: list[int] = []
        self.timestamps: list[float] = []
        self.method: str = ""

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        next_tick = time.monotonic()
        while not self._stop.is_set():
            ts = time.monotonic()
            rss_v, hwm_v, method = sample_process_rss_kib(self._pid)
            self.method = method
            if rss_v is not None:
                self.rss_samples.append(rss_v)
                self.timestamps.append(ts)
            if hwm_v is not None:
                self.hwm_samples.append(hwm_v)
            next_tick += self._interval_s
            wait_s = next_tick - time.monotonic()
            if wait_s < 0.0:
                next_tick = time.monotonic()
                wait_s = 0.0
            if self._stop.wait(timeout=wait_s):
                break

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=3.0)

    def actual_interval_summary_ms(self) -> dict[str, Any]:
        if len(self.timestamps) < 2:
            return {"count": 0, "min_ms": None, "mean_ms": None, "max_ms": None}
        deltas = [
            (self.timestamps[i] - self.timestamps[i - 1]) * 1000.0
            for i in range(1, len(self.timestamps))
        ]
        return {
            "count": len(deltas),
            "min_ms": round(min(deltas), 3),
            "mean_ms": round(sum(deltas) / len(deltas), 3),
            "max_ms": round(max(deltas), 3),
        }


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

        sampler = _IsolatedRssSampler(fg.pid, rss_sample_ms)
        sampler.start()
        try:
            # Phase 4A: Concurrent slow consumers in a dedicated pool sized to `slow_streams`
            # so all slow clients truly overlap simultaneously (never starved by default pool caps).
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
                try:
                    client = SlowBlockingClient(fg.port, rcvbuf=4096)
                except Exception as exc:
                    return False, f"{type(exc).__name__}: {exc}"
                return client.run_slow_drain(
                    slow_req,
                    initial_pause_s=initial_pause_s,
                    per_chunk_pause_s=per_chunk_pause_s,
                    expected_text=expected_rich_redacted,
                )

            loop = asyncio.get_running_loop()
            with ThreadPoolExecutor(max_workers=max(1, slow_streams)) as slow_pool:
                slow_results = await asyncio.gather(
                    *(loop.run_in_executor(slow_pool, _run_slow_one) for _ in range(slow_streams))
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
            stream_errors: dict[str, str] = {}
            infra_errors: list[str] = []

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
                    writer: asyncio.StreamWriter | None = None
                    try:
                        reader, writer = await asyncio.wait_for(
                            asyncio.open_connection(HOST, fg.port), 5.0
                        )
                        writer.write(req)
                        await writer.drain()
                        status, _ = await read_http_head(reader)
                        if status != 200:
                            stream_errors[sid] = f"{sid}: HTTP {status}"
                            return
                        # Read until first non-empty content chunk so stream is actively streaming & stalled upstream.
                        got_content = False
                        for _ in range(8):
                            chunk = await asyncio.wait_for(read_http_chunk(reader), 5.0)
                            if not chunk:
                                stream_errors[sid] = f"{sid}: unexpected EOF before content"
                                return
                            c, _, _ = parse_sse_frame_content(chunk)
                            if c is not None:
                                got_content = True
                                break
                        if not got_content:
                            stream_errors[sid] = f"{sid}: did not observe content before cancel"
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
                        stream_errors[sid] = f"{sid}: {type(exc).__name__}: {exc}"
                        if writer is not None and writer.transport is not None:
                            writer.transport.abort()

            await asyncio.gather(*(_cancel_one(i) for i in range(cancel_streams)))

            # Poll for abort timestamps without aborting failure collection on any poll/transport error.
            try:
                aborts_resp = await poll_until(
                    lambda: http_get_json(mock.port, "/_control/aborts"),
                    lambda d: all(sid in d["aborts"] for sid in close_times),
                    timeout=5.0,
                )
            except Exception as exc:
                infra_errors.append(f"aborts_poll: {type(exc).__name__}: {exc}")
                try:
                    aborts_resp = await http_get_json(mock.port, "/_control/aborts")
                except Exception as exc2:
                    infra_errors.append(f"aborts_fetch: {type(exc2).__name__}: {exc2}")
                    aborts_resp = {"aborts": {}}

            try:
                await poll_until(
                    lambda: http_get_json(mock.port, "/_control/stats"),
                    lambda s: s["active_connections"] == 0,
                    timeout=5.0,
                )
            except Exception as exc:
                infra_errors.append(f"mock_stats_poll: {type(exc).__name__}: {exc}")
            try:
                post_stats = await poll_until(
                    lambda: http_get_json(fg.port, "/stats"),
                    lambda s: (
                        s["in_flight"] == 0
                        and s["active_connections"] == 1
                        and s["open_fds"] == idle_open_fds
                    ),
                    timeout=5.0,
                )
            except Exception as exc:
                infra_errors.append(f"proxy_stats_poll: {type(exc).__name__}: {exc}")
                try:
                    post_stats = await http_get_json(fg.port, "/stats")
                except Exception as exc2:
                    infra_errors.append(f"proxy_stats_fetch: {type(exc2).__name__}: {exc2}")
                    post_stats = {
                        "open_fds": -1,
                        "peak_in_flight": 0,
                        "in_flight": -1,
                        "close_reasons": {},
                    }
        finally:
            sampler.stop()

        final_rss, final_hwm, _ = sample_process_rss_kib(fg.pid)
        all_rss = ([baseline_rss] if baseline_rss is not None else []) + sampler.rss_samples + (
            [final_rss] if final_rss is not None else []
        )
        all_hwm = ([baseline_hwm] if baseline_hwm is not None else []) + sampler.hwm_samples + (
            [final_hwm] if final_hwm is not None else []
        )

        teardown_ms: list[float] = []
        aborts_map = aborts_resp.get("aborts", {}) if isinstance(aborts_resp, dict) else {}
        for sid, t_close in close_times.items():
            abort_ts = aborts_map.get(sid)
            if abort_ts is None:
                stream_errors.setdefault(sid, f"{sid}: missing abort timestamp")
            else:
                delta_ms = (float(abort_ts) - t_close) * 1000.0
                if delta_ms < 0.0:
                    stream_errors.setdefault(
                        sid, f"{sid}: abort timestamp preceded client close ({delta_ms:.3f} ms)"
                    )
                else:
                    teardown_ms.append(delta_ms)

        failed_cancels = len(stream_errors)
        post_open_fds = int(post_stats.get("open_fds", -1))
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
                "failed": failed_cancels,
                "failure_rate": round(failed_cancels / cancel_streams, 6)
                if cancel_streams
                else 0.0,
                "teardown_latency_ms": summarize_latencies(teardown_ms),
                "sample_errors": list(stream_errors.values())[:5],
                "infra_errors": infra_errors[:5],
            },
            "resources": {
                "rss_method": sampler.method or rss_method,
                "rss_requested_interval_ms": rss_sample_ms,
                "rss_actual_interval_ms": sampler.actual_interval_summary_ms(),
                "rss_sample_count": len(all_rss),
                "baseline_rss_kib": baseline_rss,
                "peak_sampled_rss_kib": max(all_rss) if all_rss else None,
                "final_rss_kib": final_rss,
                "vm_hwm_kib": max(all_hwm) if all_hwm else None,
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
            match_counts: dict[str, int] = {}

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
                redacted, count = oracle_redact_text_with_count(
                    text, BENCH_PATTERNS, BENCH_REPLACEMENT
                )
                expected_redacted[wl_name] = redacted
                match_counts[wl_name] = count
            # Sanity-check our clean vs pattern_rich contrast!
            if match_counts["clean"] != 0:
                raise RuntimeError("clean workload unexpectedly matched a benchmark pattern")
            if match_counts["pattern_rich"] == 0:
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
            g4_cancel_concurrency = min(8, max(2, args.concurrency))
            groups["group4_backpressure_cancel"] = await run_group4(
                fluxgate_bin=fluxgate_bin,
                mock=mock,
                dict_path=dict_path,
                expected_rich_redacted=expected_redacted["pattern_rich"],
                slow_streams=args.group4_slow_streams,
                cancel_streams=args.group4_cancel_streams,
                cancel_concurrency=g4_cancel_concurrency,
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
                    "pattern_every_attempted": args.pattern_every,
                    "pattern_rich_actual_matches": match_counts["pattern_rich"],
                    "interval_ms": args.interval_ms,
                    "concurrency": args.concurrency,
                    "warmup_requests": args.warmup,
                    "measured_requests": args.requests,
                    "dictionary_pattern_count": len(BENCH_PATTERNS),
                    "dictionary_max_pattern_bytes": max(len(p.encode("utf-8")) for p in BENCH_PATTERNS),
                    "dictionary_total_bytes": sum(len(p.encode("utf-8")) for p in BENCH_PATTERNS),
                    "replacement": BENCH_REPLACEMENT,
                    "group4": {
                        "warmup_requests": 0,
                        "interval_ms": 0.0,
                        "slow_streams": args.group4_slow_streams,
                        "slow_concurrency": args.group4_slow_streams,
                        "cancel_streams": args.group4_cancel_streams,
                        "cancel_concurrency": g4_cancel_concurrency,
                        "rss_requested_interval_ms": args.rss_sample_ms,
                    },
                },
                "groups": groups,
            }
    finally:
        await mock.stop()


class BenchmarkValidationError(RuntimeError):
    """Raised when benchmark schema or correctness invariants fail (immune to PYTHONOPTIMIZE)."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise BenchmarkValidationError(message)


def validate_result_schema_and_correctness(report: dict[str, Any]) -> None:
    """Validate complete schema & 100% correctness without latency thresholds."""
    _require(report.get("schema_version") == "fluxgate-bench-v1", "invalid schema_version")
    for key in ("environment", "controls", "groups"):
        _require(key in report, f"missing top-level key {key}")
    ctrl = report["controls"]
    groups = report["groups"]
    expected_proxy_total = 2 * (int(ctrl["warmup_requests"]) + int(ctrl["measured_requests"]))
    for gkey in ("group1_direct", "group2_passthrough", "group3a_fixed", "group3b_state_aware"):
        _require(gkey in groups, f"missing {gkey}")
        for wl in ("clean", "pattern_rich"):
            wl_res = groups[gkey][wl]
            _require(wl_res["failed"] == 0, f"{gkey}.{wl} had failures: {wl_res['sample_errors']}")
            _require(
                wl_res["completed"] == wl_res["attempted"],
                f"{gkey}.{wl} completed != attempted ({wl_res['completed']} != {wl_res['attempted']})",
            )
            _require(
                wl_res["ttft_ms"]["count"] == wl_res["completed"],
                f"{gkey}.{wl} ttft count mismatch",
            )
            _require(
                wl_res["e2e_ms"]["count"] == wl_res["completed"],
                f"{gkey}.{wl} e2e count mismatch",
            )
        if gkey != "group1_direct":
            pstats = groups[gkey].get("proxy_stats")
            _require(isinstance(pstats, dict), f"{gkey} missing proxy_stats")
            pcr = pstats.get("close_reasons", {})
            _require(
                pcr.get("normal_completion") == expected_proxy_total,
                f"{gkey} normal_completion mismatch: got {pcr.get('normal_completion')}, want {expected_proxy_total}",
            )
            unexpected_p = {
                k: v for k, v in pcr.items() if k != "normal_completion" and v != 0
            }
            _require(
                not unexpected_p,
                f"{gkey} unexpected nonzero close_reasons: {unexpected_p}",
            )

    _require("group4_backpressure_cancel" in groups, "missing group4_backpressure_cancel")
    g4 = groups["group4_backpressure_cancel"]
    _require(g4["slow_consumers"]["failed"] == 0, f"group4 slow failed: {g4['slow_consumers']}")
    _require(g4["cancellations"]["failed"] == 0, f"group4 cancel failed: {g4['cancellations']}")
    _require(
        not g4["cancellations"].get("infra_errors"),
        f"group4 infra errors: {g4['cancellations'].get('infra_errors')}",
    )
    _require(
        g4["cancellations"]["teardown_latency_ms"]["count"] == g4["cancellations"]["attempted"],
        "group4 teardown sample count != attempted",
    )
    res = g4["resources"]
    _require(res["open_fds_returned_to_baseline"] is True, f"FDs did not return to baseline: {res}")
    _require(res["final_in_flight"] == 0, f"group4 final_in_flight != 0: {res}")
    _require(res["peak_in_flight"] >= 1, f"group4 peak_in_flight < 1: {res}")
    _require(res["rss_sample_count"] >= 1, f"group4 rss_sample_count < 1: {res}")
    _require(res["peak_sampled_rss_kib"] is not None, f"group4 peak_sampled_rss_kib is None: {res}")

    # Reconcile Group 4 close reasons with attempted slow consumers & active cancellations!
    cr = res["close_reasons"]
    _require(
        cr.get("normal_completion") == g4["slow_consumers"]["completed"],
        f"group4 normal_completion mismatch: {cr}",
    )
    _require(
        cr.get("client_disconnected") == g4["cancellations"]["attempted"],
        f"group4 client_disconnected mismatch: {cr}",
    )
    unexpected = {
        k: v
        for k, v in cr.items()
        if k not in {"normal_completion", "client_disconnected"} and v != 0
    }
    _require(not unexpected, f"unexpected nonzero group4 close_reasons: {unexpected}")


def _fmt_ms(val: float | None) -> str:
    return "N/A" if val is None else f"{val:.3f}"


def format_markdown_summary(report: dict[str, Any]) -> str:
    env = report["environment"]
    ctrl = report["controls"]
    g4_ctrl = ctrl["group4"]
    groups = report["groups"]

    def row(label: str, gkey: str, wl: str) -> str:
        m = groups[gkey][wl]
        t = m["ttft_ms"]
        e = m["e2e_ms"]
        return (
            f"| {label} | {wl} | {m['completed']}/{m['attempted']} "
            f"| {m['failure_rate'] * 100:.2f}% "
            f"| {_fmt_ms(t['p50_ms'])} | {_fmt_ms(t['p95_ms'])} | {_fmt_ms(t['p99_ms'])} "
            f"| {_fmt_ms(e['p50_ms'])} | {_fmt_ms(e['p95_ms'])} | {_fmt_ms(e['p99_ms'])} "
            f"| {m['throughput_req_per_s']:.1f} |"
        )

    g4 = groups["group4_backpressure_cancel"]
    res = g4["resources"]
    td = g4["cancellations"]["teardown_latency_ms"]
    ceilings = res["configured_buffer_ceilings"]
    actual_iv = res["rss_actual_interval_ms"]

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
        f"- **Groups 1–3 Controls**: seed=`{ctrl['seed']}`, events=`{ctrl['event_count']}`, "
        f"chunk_chars=`{ctrl['chunk_chars']}`, interval=`{ctrl['interval_ms']} ms`, "
        f"concurrency=`{ctrl['concurrency']}`, warmup=`{ctrl['warmup_requests']}`, "
        f"measured=`{ctrl['measured_requests']}`, pattern_every_attempted=`{ctrl['pattern_every_attempted']}` "
        f"(actual matches=`{ctrl['pattern_rich_actual_matches']}`), "
        f"dict=`{ctrl['dictionary_pattern_count']}` patterns "
        f"(max `{ctrl['dictionary_max_pattern_bytes']} B`, total `{ctrl['dictionary_total_bytes']} B`)",
        f"- **Group 4 Controls**: warmup=`{g4_ctrl['warmup_requests']}`, interval=`{g4_ctrl['interval_ms']} ms`, "
        f"slow_streams=`{g4_ctrl['slow_streams']}` (concurrency=`{g4_ctrl['slow_concurrency']}`), "
        f"cancel_streams=`{g4_ctrl['cancel_streams']}` (concurrency=`{g4_ctrl['cancel_concurrency']}`), "
        f"rss_requested_interval=`{g4_ctrl['rss_requested_interval_ms']} ms`",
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
        f"- **Active cancellations**: {g4['cancellations']['recorded_aborts']}/{g4['cancellations']['attempted']} aborted cleanly (failure rate {g4['cancellations']['failure_rate'] * 100:.2f}%, `client_disconnected={res['close_reasons'].get('client_disconnected', 'N/A')}`)",
        f"- **Cancellation teardown latency (client close -> Mock abort)**: "
        f"P50=`{_fmt_ms(td['p50_ms'])} ms`, P95=`{_fmt_ms(td['p95_ms'])} ms`, P99=`{_fmt_ms(td['p99_ms'])} ms`, max=`{_fmt_ms(td['max_ms'])} ms`",
        f"- **Live FluxGate RSS** (`{res['rss_method']}`, requested `{res['rss_requested_interval_ms']} ms`, "
        f"measured mean `{_fmt_ms(actual_iv['mean_ms'])} ms` [min `{_fmt_ms(actual_iv['min_ms'])}`, max `{_fmt_ms(actual_iv['max_ms'])}`], `{res['rss_sample_count']}` samples): "
        f"baseline=`{res['baseline_rss_kib']} KiB`, peak_sampled=`{res['peak_sampled_rss_kib']} KiB`, "
        f"final=`{res['final_rss_kib']} KiB`, VmHWM=`{res['vm_hwm_kib']}`",
        f"- **FDs & concurrency**: idle `open_fds={res['idle_open_fds']}`, post-run `open_fds={res['post_run_open_fds']}` "
        f"(returned to baseline: `{res['open_fds_returned_to_baseline']}`), `peak_in_flight={res['peak_in_flight']}`",
        f"- **Configured per-session buffer ceilings**: "
        f"`max_read_chunk_bytes={ceilings['max_read_chunk_bytes']}`, "
        f"`max_sse_event_bytes={ceilings['max_sse_event_bytes']}`, "
        f"`max_request_body_bytes={ceilings['max_request_body_bytes']}`, "
        f"`max_in_flight={ceilings['max_in_flight']}`",
        *(
            [
                f"- **Group 4 infrastructure diagnostics**: `{g4['cancellations']['infra_errors']}`"
            ]
            if g4["cancellations"].get("infra_errors")
            else []
        ),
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
        args.concurrency = 4 if args.concurrency is None else args.concurrency
        args.requests = 8 if args.requests is None else args.requests
        args.warmup = 2 if args.warmup is None else args.warmup
        args.event_count = 16 if args.event_count is None else args.event_count
        args.pattern_every = 6 if args.pattern_every is None else args.pattern_every
        args.interval_ms = 0.5 if args.interval_ms is None else args.interval_ms
        args.group4_slow_streams = (
            4 if args.group4_slow_streams is None else args.group4_slow_streams
        )
        args.group4_cancel_streams = (
            8 if args.group4_cancel_streams is None else args.group4_cancel_streams
        )
    else:
        args.concurrency = 16 if args.concurrency is None else args.concurrency
        args.requests = 120 if args.requests is None else args.requests
        args.warmup = 16 if args.warmup is None else args.warmup
        args.event_count = 64 if args.event_count is None else args.event_count
        args.pattern_every = 8 if args.pattern_every is None else args.pattern_every
        args.interval_ms = 2.0 if args.interval_ms is None else args.interval_ms
        args.group4_slow_streams = (
            16 if args.group4_slow_streams is None else args.group4_slow_streams
        )
        args.group4_cancel_streams = (
            48 if args.group4_cancel_streams is None else args.group4_cancel_streams
        )

    for flag_name, value in (
        ("--concurrency", args.concurrency),
        ("--requests", args.requests),
        ("--warmup", args.warmup),
        ("--event-count", args.event_count),
        ("--chunk-chars", args.chunk_chars),
        ("--pattern-every", args.pattern_every),
        ("--group4-slow-streams", args.group4_slow_streams),
        ("--group4-cancel-streams", args.group4_cancel_streams),
    ):
        if value < 1:
            parser.error(f"{flag_name} must be >= 1 (got {value})")
    if not math.isfinite(args.interval_ms) or args.interval_ms < 0.0:
        parser.error(f"--interval-ms must be finite and >= 0 (got {args.interval_ms})")
    if not math.isfinite(args.rss_sample_ms) or args.rss_sample_ms <= 0.0:
        parser.error(f"--rss-sample-ms must be finite and > 0 (got {args.rss_sample_ms})")

    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    report = asyncio.run(run_all_benchmarks(args))

    # Always emit JSON/Markdown reports BEFORE validating zero failures so any
    # non-zero failure run still persists its complete diagnostic record.
    if args.output_json:
        out_json = Path(args.output_json)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md = format_markdown_summary(report)
    if args.output_md:
        out_md = Path(args.output_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(md, encoding="utf-8")

    print(md)
    try:
        validate_result_schema_and_correctness(report)
    except BenchmarkValidationError as exc:
        print(f"BENCHMARK VALIDATION FAILED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
