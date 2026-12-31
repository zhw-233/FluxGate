"""Week 2 E2E lifecycle, backpressure, and admission-control wire tests.

Run with -B and --fluxgate-bin PATH or --self-test-helpers.
Pass unittest selectors after the options, e.g.
LifecycleBackpressureTests.test_stream_idle_timeout_post_commit.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.mock_upstream.server import MockUpstreamServer  # noqa: E402

HOST = "127.0.0.1"
CHAT = "/v1/chat/completions"
SSE_TYPE = "text/event-stream; charset=utf-8"
DONE = b"data: [DONE]\n\n"
FLUXGATE_BIN = os.environ.get("FLUXGATE_BIN")

EXPECTED_CLOSE_REASONS = (
    "normal_completion",
    "request_rejected",
    "rate_limited",
    "request_read_timeout",
    "upstream_timeout",
    "stream_idle_timeout",
    "downstream_write_timeout",
    "client_disconnected",
    "upstream_error",
    "event_overflow",
    "downstream_error",
    "server_stopped",
    "internal_error",
)


def chat_body(scenario="basic", **params):
    return json.dumps({
        "model": "mock-" + scenario,
        "stream": True,
        "messages": [{"role": "user", "content": "hello"}],
        "mock": {"scenario": scenario, **params},
    }).encode()


def request(port, body=None, *, method=None, path=CHAT, headers=None):
    verb = method or ("GET" if body is None else "POST")
    fields = {"Host": f"{HOST}:{port}", "Connection": "close"}
    if body is not None:
        fields.update({"Content-Type": "application/json", "Content-Length": str(len(body))})
    fields.update(headers or {})
    head = f"{verb} {path} HTTP/1.1\r\n" + "".join(
        f"{key}: {value}\r\n" for key, value in fields.items()
    )
    return (head + "\r\n").encode("ascii") + (body or b"")


@asynccontextmanager
async def connection(port, raw=b""):
    reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, port), 2)
    try:
        if raw:
            writer.write(raw)
            await asyncio.wait_for(writer.drain(), 2)
        yield reader, writer
    finally:
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), 1)
        except (asyncio.TimeoutError, OSError):
            if writer.transport is not None:
                writer.transport.abort()


async def read_head(reader):
    head = await reader.readuntil(b"\r\n\r\n")
    status, *lines = head[:-4].decode("latin-1").split("\r\n")
    match = re.fullmatch(r"HTTP/1\.1 ([0-9]{3}) [^\r\n]*", status)
    if not match:
        raise ValueError(f"invalid HTTP/1.1 status: {status!r}")
    headers = {}
    for line in lines:
        name, value = line.split(":", 1)
        name = name.lower()
        if name in headers:
            raise ValueError(f"duplicate response header: {name}")
        headers[name] = value.strip(" \t")
    if "transfer-encoding" in headers and "content-length" in headers:
        raise ValueError("conflicting HTTP framing")
    return int(match[1]), headers


async def require_eof(reader):
    if await reader.read(1):
        raise ValueError("trailing bytes after HTTP message")


async def read_chunk(reader):
    """Return payload, b'' for exact 0 CRLF CRLF + EOF, or None for early EOF."""
    line = await reader.readline()
    if not line:
        return None
    if not re.fullmatch(rb"[0-9a-fA-F]+\r\n", line):
        raise ValueError(f"invalid chunk size: {line!r}")
    size = int(line, 16)
    if size == 0 and line != b"0\r\n":
        raise ValueError("noncanonical final chunk")
    data = await reader.readexactly(size)
    if await reader.readexactly(2) != b"\r\n":
        raise ValueError("missing chunk CRLF")
    if size == 0:
        await require_eof(reader)
    return data


@dataclass
class Response:
    status: int
    headers: dict[str, str]
    body: bytes
    chunks: list[bytes] | None = None
    complete: bool = True


async def read_response(reader):
    status, headers = await read_head(reader)
    if "transfer-encoding" in headers:
        if headers["transfer-encoding"].lower() != "chunked":
            raise ValueError("unsupported Transfer-Encoding")
        chunks = []
        while True:
            chunk = await read_chunk(reader)
            if not chunk:
                return Response(status, headers, b"".join(chunks), chunks, chunk == b"")
            chunks.append(chunk)
    if "content-length" in headers:
        length = headers["content-length"]
        if not re.fullmatch("[0-9]+", length):
            raise ValueError("invalid Content-Length")
        body = await reader.readexactly(int(length))
        await require_eof(reader)
    else:
        body = await reader.read()
    return Response(status, headers, body)


async def exchange(port, raw, timeout=10):
    async def run():
        async with connection(port, raw) as (reader, _):
            return await read_response(reader)

    return await asyncio.wait_for(run(), timeout)


def parse_events(body):
    normalized = body.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    frames = normalized.split(b"\n\n")
    if frames.pop():
        raise ValueError("unterminated SSE data")
    return [frame + b"\n\n" for frame in frames]


def event_json(event):
    if not re.fullmatch(rb"data: [^\r\n]+\n\n", event):
        raise ValueError(f"expected one JSON data line: {event[:100]!r}")
    return json.loads(event[6:-2].decode("utf-8"))


def expected_burst_event(seq: int, event_bytes: int, model: str = "mock-burst_stream") -> bytes:
    """Independently construct the exact expected UTF-8 wire bytes for burst event `seq`."""
    base_payload = {
        "id": f"chatcmpl-burst-{seq:06d}",
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": model,
        "choices": [{"index": 0, "delta": {"content": f"seq={seq:06d}:"}, "finish_reason": None}],
    }
    base_len = len(("data: " + json.dumps(base_payload, separators=(",", ":"), ensure_ascii=False) + "\n\n").encode("utf-8"))
    pad_len = event_bytes - base_len
    if pad_len < 0:
        raise ValueError(f"event_bytes {event_bytes} smaller than minimum {base_len}")
    base_payload["choices"][0]["delta"]["content"] = f"seq={seq:06d}:" + ("B" * pad_len)
    raw = ("data: " + json.dumps(base_payload, separators=(",", ":"), ensure_ascii=False) + "\n\n").encode("utf-8")
    assert len(raw) == event_bytes
    return raw


def parse_ps_cputime(text: str) -> float:
    """Parse `ps -o time=` format ([DD-]HH:MM:SS[.cc] or MM:SS[.cc]) to seconds."""
    token = text.strip()
    if not token:
        raise ValueError("empty ps time output")
    days = 0
    if "-" in token:
        day_part, token = token.split("-", 1)
        days = int(day_part)
    parts = token.split(":")
    if len(parts) == 2:
        hours = 0
        minutes = int(parts[0])
        seconds = float(parts[1])
    elif len(parts) == 3:
        hours = int(parts[0])
        minutes = int(parts[1])
        seconds = float(parts[2])
    else:
        raise ValueError(f"unexpected ps time format: {text!r}")
    return days * 86400.0 + hours * 3600.0 + minutes * 60.0 + seconds


def get_process_cpu_seconds(pid: int) -> float:
    """Return user + system CPU seconds for `pid` on Linux (/proc) or macOS (ps)."""
    proc_stat = Path(f"/proc/{pid}/stat")
    if proc_stat.exists():
        content = proc_stat.read_text(encoding="ascii")
        # Field 2 (comm) may contain spaces/parentheses; anchor after the last ')'.
        rest = content[content.rfind(")") + 2 :].split()
        utime = int(rest[11])
        stime = int(rest[12])
        clk_tck = os.sysconf("SC_CLK_TCK")
        return (utime + stime) / float(clk_tck)
    result = subprocess.run(
        ["ps", "-o", "time=", "-p", str(pid)],
        capture_output=True,
        text=True,
        check=True,
        timeout=2,
    )
    return parse_ps_cputime(result.stdout)


class RawBlockingSocket:
    """Raw blocking TCP socket with SO_RCVBUF configured BEFORE connect().

    Used to stop reading at the OS socket layer so kernel TCP receive buffers fill
    deterministically without asyncio's background reader draining the socket.
    """

    def __init__(self, port: int, *, rcvbuf: int = 4096) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(5.0)
        self.sock.connect((HOST, port))
        self.buf = bytearray()

    def send_all(self, data: bytes) -> None:
        self.sock.sendall(data)

    def _recv_more(self, max_bytes: int, timeout: float) -> bytes:
        self.sock.settimeout(timeout)
        return self.sock.recv(max_bytes)

    def read_until(self, marker: bytes, *, timeout: float = 5.0) -> bytes:
        deadline = time.monotonic() + timeout
        while True:
            idx = self.buf.find(marker)
            if idx != -1:
                end = idx + len(marker)
                out = bytes(self.buf[:end])
                del self.buf[:end]
                return out
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out waiting for marker")
            data = self._recv_more(4096, remaining)
            if not data:
                raise EOFError("unexpected EOF before marker")
            self.buf.extend(data)

    def read_exact(self, n: int, *, timeout: float = 5.0) -> bytes:
        deadline = time.monotonic() + timeout
        while len(self.buf) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out reading exact bytes")
            data = self._recv_more(max(4096, n - len(self.buf)), remaining)
            if not data:
                raise EOFError(f"unexpected EOF: needed {n}, got {len(self.buf)}")
            self.buf.extend(data)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_head(self, *, timeout: float = 5.0) -> tuple[int, dict[str, str]]:
        head = self.read_until(b"\r\n\r\n", timeout=timeout)
        status, *lines = head[:-4].decode("latin-1").split("\r\n")
        match = re.fullmatch(r"HTTP/1\.1 ([0-9]{3}) [^\r\n]*", status)
        if not match:
            raise ValueError(f"invalid HTTP/1.1 status: {status!r}")
        headers = {}
        for line in lines:
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip(" \t")
        return int(match[1]), headers

    def read_chunk(self, *, timeout: float = 5.0, allow_post_terminator_reset: bool = False) -> bytes | None:
        """Read one HTTP chunk; returns b'' on clean 0 CRLF CRLF + EOF, None on early EOF.

        When `allow_post_terminator_reset=True`, accepts `ConnectionResetError` ONLY after
        reading and validating the complete canonical `0\\r\\n\\r\\n` terminator with an empty
        local buffer (for Linux Path B unread-kernel-bytes close semantics).
        """
        try:
            line = self.read_until(b"\r\n", timeout=timeout)
        except EOFError:
            if not self.buf:
                return None
            raise
        if not re.fullmatch(rb"[0-9a-fA-F]+\r\n", line):
            raise ValueError(f"invalid chunk size: {line!r}")
        size = int(line, 16)
        if size == 0:
            if line != b"0\r\n":
                raise ValueError("noncanonical final chunk")
            if self.read_exact(2, timeout=timeout) != b"\r\n":
                raise ValueError("missing final chunk CRLF")
            # Reject any trailing data already buffered OR arriving on the socket.
            if self.buf:
                raise ValueError(f"trailing buffered bytes after final chunk: {bytes(self.buf)!r}")
            try:
                remaining = self._recv_more(1, timeout)
            except ConnectionResetError:
                if allow_post_terminator_reset:
                    return b""
                raise
            if remaining:
                raise ValueError(f"trailing bytes after final chunk: {remaining!r}")
            return b""
        payload = self.read_exact(size, timeout=timeout)
        if self.read_exact(2, timeout=timeout) != b"\r\n":
            raise ValueError("missing chunk CRLF")
        return payload

    def read_all_remaining(self, *, timeout: float = 5.0) -> bytes:
        out = bytearray(self.buf)
        self.buf.clear()
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out draining remaining bytes")
            try:
                data = self._recv_more(65536, remaining)
            except (ConnectionResetError, BrokenPipeError):
                break
            if not data:
                break
            out.extend(data)
        return bytes(out)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def proxy_output(stdout, stderr):
    stdout.seek(0)
    stderr.seek(0)
    return (
        f"stdout: {stdout.read().decode(errors='replace')}\n"
        f"stderr: {stderr.read().decode(errors='replace')}"
    )


def stop_proxy(process, stdout, stderr, *, check=True):
    problem = None
    if process.poll() is not None:
        problem = "exited before teardown"
    else:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            problem = "SIGTERM timed out, required SIGKILL"
            process.kill()
    code = process.wait()
    if check and (problem or code != 0):
        raise AssertionError(
            f"FluxGate {problem or 'failed during shutdown'} (returncode={code})\n"
            f"{proxy_output(stdout, stderr)}"
        )


async def poll_until(fetch, predicate, *, timeout: float = 3.0, interval: float = 0.015):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await fetch()
        if predicate(last):
            return last
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not satisfied within {timeout}s; last={last!r}")


class BaseWireCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.mock = MockUpstreamServer(host=HOST, port=0)
        await self.mock.start()
        self.addAsyncCleanup(self.mock.stop)

    def assert_json(self, response, status):
        self.assertEqual(response.status, status)
        self.assertTrue(response.complete)
        self.assertEqual(response.headers["connection"].lower(), "close")
        self.assertEqual(response.headers["content-type"].split(";")[0], "application/json")
        value = json.loads(response.body.decode("utf-8"))
        self.assertIsInstance(value, dict)
        return value

    def assert_stream_head(self, status, headers):
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-type"], SSE_TYPE)
        self.assertEqual(headers["cache-control"], "no-cache")
        self.assertEqual(headers["connection"].lower(), "close")
        self.assertEqual(headers["transfer-encoding"].lower(), "chunked")
        self.assertNotIn("content-length", headers)

    def stream_events(self, response, *, complete=True, done=True):
        self.assert_stream_head(response.status, response.headers)
        self.assertEqual(response.complete, complete, "unexpected HTTP termination")
        frames = parse_events(response.body)
        self.assertEqual(response.chunks, frames)
        if done:
            self.assertTrue(frames)
            self.assertEqual(frames.pop(), DONE)
        self.assertNotIn(DONE, frames)
        return frames

    async def control(self, path, payload=None):
        body = json.dumps(payload).encode() if payload is not None else None
        raw = request(self.mock.port, body, path="/_control/" + path)
        return self.assert_json(await exchange(self.mock.port, raw, timeout=2), 200)

    async def mock_stats(self):
        return await self.control("stats")


class LifecycleHelperTests(BaseWireCase):
    """Self-tests for Week 2 wire helpers without running FluxGate."""

    def test_parse_ps_cputime(self):
        self.assertAlmostEqual(parse_ps_cputime("0:00.12"), 0.12)
        self.assertAlmostEqual(parse_ps_cputime("1:02.50"), 62.5)
        self.assertAlmostEqual(parse_ps_cputime("01:02:03"), 3723.0)
        self.assertAlmostEqual(parse_ps_cputime("2-00:00:05.25"), 172805.25)

    def test_get_process_cpu_seconds_self(self):
        cpu = get_process_cpu_seconds(os.getpid())
        self.assertIsInstance(cpu, float)
        self.assertGreaterEqual(cpu, 0.0)

    async def test_raw_blocking_socket_against_mock(self):
        def run_sync():
            sock = RawBlockingSocket(self.mock.port, rcvbuf=4096)
            try:
                sock.send_all(request(self.mock.port, chat_body("burst_stream", event_count=4, event_bytes=512)))
                status, headers = sock.read_head()
                chunks = []
                while True:
                    chunk = sock.read_chunk()
                    if chunk is None:
                        raise AssertionError("unexpected premature EOF")
                    if chunk == b"":
                        break
                    chunks.append(chunk)
                return status, headers, chunks
            finally:
                sock.close()

        status, headers, chunks = await asyncio.wait_for(asyncio.to_thread(run_sync), 5)
        self.assertEqual(status, 200)
        self.assertEqual(headers["transfer-encoding"].lower(), "chunked")
        self.assertEqual(len(chunks), 5)
        for seq in range(4):
            self.assertEqual(chunks[seq], expected_burst_event(seq, 512))
        self.assertEqual(chunks[4], DONE)

    async def test_raw_blocking_socket_rejects_trailing_buffered_bytes_and_propagates_timeout(self):
        # Verify buffered trailing bytes after 0\r\n\r\n are rejected without ignoring self.buf.
        s1, s2 = socket.socketpair()
        try:
            wrapper = object.__new__(RawBlockingSocket)
            wrapper.sock = s1
            wrapper.buf = bytearray(b"0\r\n\r\nEXTRA")
            with self.assertRaisesRegex(ValueError, "trailing buffered bytes"):
                wrapper.read_chunk(timeout=0.5)

            # Verify read_all_remaining propagates TimeoutError / socket.timeout on an open silent socket.
            wrapper.buf = bytearray()
            with self.assertRaises((TimeoutError, socket.timeout)):
                wrapper.read_all_remaining(timeout=0.05)
        finally:
            s1.close()
            s2.close()


class LifecycleBackpressureTests(BaseWireCase):
    async def start_proxy(self, *flags, upstream=None):
        with socket.socket() as reserve:
            reserve.bind((HOST, 0))
            self.port = reserve.getsockname()[1]
        command = [
            FLUXGATE_BIN,
            "--listen",
            f"{HOST}:{self.port}",
            "--upstream",
            upstream or self.mock.address,
            *flags,
        ]
        cleanup = ExitStack()
        self.addCleanup(cleanup.close)
        stdout = cleanup.enter_context(tempfile.TemporaryFile())
        stderr = cleanup.enter_context(tempfile.TemporaryFile())
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr)
        self.proxy_process = process
        try:
            ready = await self.wait_ready(process)
        except BaseException:
            stop_proxy(process, stdout, stderr)
            raise
        if not ready:
            reason = "healthz timeout" if process.poll() is None else f"exit {process.returncode}"
            stop_proxy(process, stdout, stderr, check=False)
            self.fail(f"FluxGate startup failed ({reason})\n{proxy_output(stdout, stderr)}")
        cleanup.callback(stop_proxy, process, stdout, stderr)
        return cleanup.close

    async def wait_ready(self, process):
        deadline = time.monotonic() + 4
        while process.poll() is None and time.monotonic() < deadline:
            try:
                response = await exchange(self.port, request(self.port, path="/healthz"), 0.25)
                if response.status == 200 and process.poll() is None:
                    return True
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                pass
            try:
                process.wait(timeout=0.01)
            except subprocess.TimeoutExpired:
                pass
        return False

    async def proxy_stats(self):
        resp = await exchange(self.port, request(self.port, path="/stats"), timeout=2)
        data = self.assert_json(resp, 200)
        for key in (
            "active_connections",
            "in_flight",
            "peak_in_flight",
            "tracked_api_keys",
            "open_fds",
            "admitted_total",
            "rejected_in_flight_total",
            "rejected_rpm_total",
            "close_reasons",
        ):
            self.assertIn(key, data)
        for reason in EXPECTED_CLOSE_REASONS:
            self.assertIn(reason, data["close_reasons"])
        return data

    async def chat(self, scenario="basic", *, headers=None, timeout=10, **params):
        return await exchange(
            self.port,
            request(self.port, chat_body(scenario, **params), headers=headers),
            timeout=timeout,
        )

    async def test_admin_routing_and_admission_bypass(self):
        await self.start_proxy("--max-in-flight", "1")

        # Initial /stats and /healthz checks (admin endpoints excluded from data counters)
        health = self.assert_json(await exchange(self.port, request(self.port, path="/healthz")), 200)
        self.assertEqual(health, {"status": "ok"})

        stats = await self.proxy_stats()
        self.assertEqual(stats["active_connections"], 1)
        self.assertEqual(stats["in_flight"], 0)
        self.assertEqual(stats["admitted_total"], 0)
        self.assertIsInstance(stats["open_fds"], int)
        self.assertGreater(stats["open_fds"], 0)
        self.assertEqual(sum(stats["close_reasons"].values()), 0)

        # POST /stats, HEAD /stats, POST /healthz, HEAD /healthz -> 405 Allow: GET
        for path in ("/stats", "/healthz"):
            post_resp = await exchange(self.port, request(self.port, b"", path=path))
            self.assert_json(post_resp, 405)
            self.assertEqual(post_resp.headers["allow"], "GET")

            raw_head = request(self.port, method="HEAD", path=path)
            async with connection(self.port, raw_head) as (reader, _):
                status, hdrs = await asyncio.wait_for(read_head(reader), 2)
                self.assertEqual(status, 405)
                self.assertEqual(hdrs["allow"], "GET")
                await asyncio.wait_for(require_eof(reader), 2)

        stats_after_405 = await poll_until(
            self.proxy_stats,
            lambda s: s["close_reasons"]["request_rejected"] == 4,
        )
        self.assertEqual(stats_after_405["admitted_total"], 0)

        # Saturate max_in_flight=1 using lockstep; /healthz and /stats must still return 200!
        gate_id = uuid.uuid4().hex
        lock_body = chat_body("lockstep", events=1, step_timeout_ms=5000, lockstep_id=gate_id)
        async with connection(self.port, request(self.port, lock_body)) as (reader, _):
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            chunk = await asyncio.wait_for(read_chunk(reader), 2)
            payload = event_json(chunk)
            gen = int(re.fullmatch(r"chatcmpl-lockstep-g([0-9]+)-0", payload["id"])[1])

            # Admin endpoints bypass admission control even while in_flight == max_in_flight
            health_full = self.assert_json(
                await exchange(self.port, request(self.port, path="/healthz"), timeout=2), 200
            )
            self.assertEqual(health_full, {"status": "ok"})
            stats_full = await self.proxy_stats()
            self.assertEqual(stats_full["in_flight"], 1)
            self.assertEqual(stats_full["active_connections"], 2)

            await self.control("lockstep/ack", {"id": gate_id, "generation": gen, "seq": 0})
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), DONE)
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), b"")

        final_stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(final_stats["admitted_total"], 1)
        self.assertEqual(final_stats["close_reasons"]["normal_completion"], 1)

    async def test_request_read_timeout(self):
        await self.start_proxy("--request-read-timeout-ms", "250")

        # (a) Silent TCP connection (0 bytes) -> 408 JSON body
        async with connection(self.port) as (reader, _):
            resp = await asyncio.wait_for(read_response(reader), 2)
            body = self.assert_json(resp, 408)
            self.assertEqual(body["error"]["type"], "invalid_request_error")

        # (b) Slow request body stalling mid-transfer -> 408 JSON body
        partial_post = (
            f"POST {CHAT} HTTP/1.1\r\n"
            f"Host: {HOST}:{self.port}\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: 100\r\n"
            "Connection: close\r\n\r\n"
            "0123456789"
        ).encode("ascii")
        async with connection(self.port, partial_post) as (reader, _):
            resp = await asyncio.wait_for(read_response(reader), 2)
            body = self.assert_json(resp, 408)
            self.assertEqual(body["error"]["type"], "invalid_request_error")

        # (c) Partial HEAD request -> 408 with ZERO body bytes (RFC 9112 §6.3)
        partial_head = b"HEAD /stats HTTP/1.1\r\nHost:"
        async with connection(self.port, partial_head) as (reader, _):
            status, headers = await asyncio.wait_for(read_head(reader), 2)
            self.assertEqual(status, 408)
            self.assertEqual(headers["connection"].lower(), "close")
            await asyncio.wait_for(require_eof(reader), 2)

        self.assertFalse(self.mock.requests)
        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["close_reasons"]["request_read_timeout"] == 3,
        )
        self.assertEqual(stats["in_flight"], 0)
        self.assertEqual(stats["admitted_total"], 0)

    async def test_first_response_timeout_and_delayed_103(self):
        await self.start_proxy("--first-response-timeout-ms", "500")

        # (a) delay_headers exceeds first_response_timeout_ms -> 504 gateway_error, no POST retry
        resp1 = await self.chat("delay_headers", delay_ms=2000, timeout=3)
        err1 = self.assert_json(resp1, 504)
        self.assertEqual(err1["error"]["type"], "gateway_error")
        m1 = await poll_until(
            self.mock_stats,
            lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
        )
        self.assertEqual(len(self.mock.requests), 1)
        self.assertEqual(m1["completed_streams"], 0)

        # (b) delayed_103 sends 3 interims spaced by 150ms (150, 300, 450ms < 500ms; final at 600ms > 500ms).
        # A buggy gateway resetting its 500ms timer per 103 would return 200 instead of 504!
        resp2 = await self.chat("delayed_103", interim_count=3, interim_delay_ms=150, timeout=3)
        err2 = self.assert_json(resp2, 504)
        self.assertEqual(err2["error"]["type"], "gateway_error")
        m2 = await poll_until(
            self.mock_stats,
            lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 2,
        )
        self.assertGreaterEqual(m2["interim_responses_sent"], 2)
        self.assertEqual(len(self.mock.requests), 2)

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["upstream_timeout"], 2)

    async def test_pre_commit_slow_error_body_timeout(self):
        # first_response_timeout_ms (8000ms) >> test deadline (2.5s) >> stream_idle_timeout_ms (300ms)
        # so a gateway wrongly keeping FirstResponse instead of StreamIdle fails deterministically.
        await self.start_proxy(
            "--stream-idle-timeout-ms", "300", "--first-response-timeout-ms", "8000"
        )
        resp = await self.chat(
            "slow_error_body", status=500, stall_ms=5000, total_bytes=100, initial_bytes=10, timeout=2.5
        )
        err = self.assert_json(resp, 504)
        self.assertEqual(err["error"]["type"], "gateway_error")
        await poll_until(
            self.mock_stats,
            lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
        )
        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["upstream_timeout"], 1)

    async def test_stream_idle_timeout_post_commit(self):
        await self.start_proxy(
            "--stream-idle-timeout-ms", "300", "--first-response-timeout-ms", "2000"
        )
        resp = await self.chat("role_then_stall", stall_ms=2000, timeout=3)
        frames = self.stream_events(resp, complete=False, done=False)
        self.assertEqual(len(frames), 1)
        self.assertEqual(event_json(frames[0])["choices"][0]["delta"], {"role": "assistant"})

        await poll_until(
            self.mock_stats,
            lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
        )
        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["stream_idle_timeout"], 1)

    async def test_idle_timeout_suspended_during_slow_downstream_write(self):
        # stream_idle_timeout_ms (300ms) < measured stalled pause (550ms) < downstream_write_timeout_ms (3000ms)
        await self.start_proxy(
            "--stream-idle-timeout-ms", "300", "--downstream-write-timeout-ms", "3000"
        )
        event_count = 4096
        event_bytes = 4096
        raw_req = request(
            self.port,
            chat_body("burst_stream", event_count=event_count, event_bytes=event_bytes),
        )

        sock = await asyncio.to_thread(RawBlockingSocket, self.port, rcvbuf=4096)
        try:
            await asyncio.to_thread(sock.send_all, raw_req)
            status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
            self.assert_stream_head(status, headers)
            first = await asyncio.to_thread(sock.read_chunk, timeout=3.0)
            self.assertEqual(first, expected_burst_event(0, event_bytes))

            # Establish a positive, incomplete plateau FIRST so FluxGate is definitely stalled
            # inside downstream write before we start the measured >stream_idle_timeout_ms pause.
            plateau_val = None
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                s1 = await self.mock_stats()
                if s1["active_connections"] == 1 and 0 < s1["burst_events_written"] < event_count:
                    await asyncio.sleep(0.2)
                    s2 = await self.mock_stats()
                    if (
                        s2["active_connections"] == 1
                        and s2["burst_events_written"] == s1["burst_events_written"] < event_count
                    ):
                        plateau_val = s2["burst_events_written"]
                        break
                else:
                    await asyncio.sleep(0.03)
            self.assertIsNotNone(plateau_val, f"Failed to establish write stall plateau: {await self.mock_stats()!r}")

            # Hold completely stalled for 550ms (> 300ms stream_idle_timeout_ms).
            await asyncio.sleep(0.55)
            after_pause = await self.mock_stats()
            self.assertEqual(after_pause["active_connections"], 1)
            self.assertEqual(after_pause["burst_events_written"], plateau_val)
            mid_proxy = await self.proxy_stats()
            self.assertEqual(mid_proxy["in_flight"], 1)
            self.assertEqual(mid_proxy["close_reasons"]["stream_idle_timeout"], 0)

            # Resume reading and verify exact byte-for-byte completion + terminal ordering.
            def drain_rest():
                received = 1
                saw_done = False
                while True:
                    chunk = sock.read_chunk(timeout=5.0)
                    if chunk is None:
                        raise AssertionError(f"premature EOF during recovery at seq={received}")
                    if chunk == b"":
                        break
                    if saw_done:
                        raise AssertionError("unexpected chunk after [DONE]")
                    if chunk == DONE:
                        if received != event_count:
                            raise AssertionError(f"premature [DONE] at seq={received}")
                        saw_done = True
                        continue
                    if chunk != expected_burst_event(received, event_bytes):
                        raise AssertionError(f"byte mismatch at seq={received}")
                    received += 1
                return received, saw_done

            received, saw_done = await asyncio.wait_for(asyncio.to_thread(drain_rest), 20)
            self.assertEqual(received, event_count)
            self.assertTrue(saw_done)
        finally:
            sock.close()

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["normal_completion"], 1)
        self.assertEqual(stats["close_reasons"]["stream_idle_timeout"], 0)
        self.assertEqual(stats["close_reasons"]["downstream_write_timeout"], 0)

    async def test_downstream_write_timeout_on_frozen_consumer(self):
        await self.start_proxy(
            "--downstream-write-timeout-ms", "400", "--stream-idle-timeout-ms", "5000"
        )
        event_count = 4096
        event_bytes = 4096
        raw_req = request(
            self.port,
            chat_body("burst_stream", event_count=event_count, event_bytes=event_bytes),
        )

        sock = await asyncio.to_thread(RawBlockingSocket, self.port, rcvbuf=4096)
        try:
            await asyncio.to_thread(sock.send_all, raw_req)
            status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
            self.assert_stream_head(status, headers)
            first = await asyncio.to_thread(sock.read_chunk, timeout=3.0)
            self.assertIsNotNone(first)

            # Freeze completely (keep socket open, do not read) until write timeout fires.
            stats = await poll_until(
                self.proxy_stats,
                lambda s: s["close_reasons"]["downstream_write_timeout"] == 1 and s["in_flight"] == 0,
                timeout=3.0,
            )
            self.assertEqual(stats["close_reasons"]["stream_idle_timeout"], 0)

            mstats = await poll_until(
                self.mock_stats,
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout=2.0,
            )
            self.assertLess(mstats["burst_events_written"], event_count)

            # Drain whatever the kernel buffered before FluxGate closed: must NOT contain [DONE] or 0\r\n\r\n.
            tail = await asyncio.to_thread(sock.read_all_remaining, timeout=2.0)
            self.assertNotIn(DONE, tail)
            self.assertFalse(tail.endswith(b"0\r\n\r\n"))
        finally:
            sock.close()

    async def test_client_disconnect_pre_ttft_cancels_upstream(self):
        await self.start_proxy("--first-response-timeout-ms", "10000")
        raw_req = request(self.port, chat_body("delay_headers", delay_ms=10000))
        reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
        try:
            writer.write(raw_req)
            await asyncio.wait_for(writer.drain(), 2)
            await poll_until(
                self.mock_stats,
                lambda s: s["entered_streams"] == 1 and s["active_connections"] == 1,
                timeout=2.0,
            )
            t0 = time.monotonic()
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), 1)
            await poll_until(
                self.mock_stats,
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout=1.5,
            )
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.0)
        finally:
            if not writer.is_closing():
                writer.close()
            del reader

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["client_disconnected"], 1)

    async def test_client_disconnect_post_role_cancels_upstream(self):
        await self.start_proxy("--stream-idle-timeout-ms", "10000")
        raw_req = request(self.port, chat_body("role_then_stall", stall_ms=10000))
        reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
        try:
            writer.write(raw_req)
            await asyncio.wait_for(writer.drain(), 2)
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            first = await asyncio.wait_for(read_chunk(reader), 2)
            self.assertEqual(event_json(first)["choices"][0]["delta"], {"role": "assistant"})

            await poll_until(
                self.mock_stats,
                lambda s: s["entered_streams"] == 1 and s["active_connections"] == 1,
                timeout=2.0,
            )
            t0 = time.monotonic()
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), 1)
            await poll_until(
                self.mock_stats,
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout=1.5,
            )
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.0)
        finally:
            if not writer.is_closing():
                writer.close()

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["client_disconnected"], 1)

    async def test_pipelined_trailing_bytes_path_a_and_path_b_no_cpu_spin(self):
        await self.start_proxy("--stream-idle-timeout-ms", "5000")

        # Path A: trailing pipelined request coalesced in the same TCP write as POST body.
        coalesced = (
            request(self.port, chat_body("role_then_stall", stall_ms=500, content="path-a-ok"))
            + b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        async with connection(self.port, coalesced) as (reader, _):
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            role_chunk = await asyncio.wait_for(read_chunk(reader), 2)
            self.assertEqual(event_json(role_chunk)["choices"][0]["delta"], {"role": "assistant"})
            cpu_before = get_process_cpu_seconds(self.proxy_process.pid)
            t_start = time.monotonic()
            content_chunk = await asyncio.wait_for(read_chunk(reader), 3)
            self.assertEqual(event_json(content_chunk)["choices"][0]["delta"], {"content": "path-a-ok"})
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), DONE)
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), b"")
            wall_a = time.monotonic() - t_start
            cpu_delta_a = get_process_cpu_seconds(self.proxy_process.pid) - cpu_before
            self.assertGreaterEqual(wall_a, 0.35, f"Path A window too short: {wall_a:.3f}s")
            self.assertLess(cpu_delta_a, 0.15, f"Path A busy-spun: cpu_delta={cpu_delta_a:.3f}s")

        # Path A disconnect check: coalesced bytes were discarded from flat_buffer, so kernel
        # disconnect detection remains active (deterministic buffer test also in lifecycle_test.cpp).
        coalesced_disc = (
            request(self.port, chat_body("role_then_stall", stall_ms=10000))
            + b"EXTRA_COALESCED_BYTES"
        )
        reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
        try:
            writer.write(coalesced_disc)
            await asyncio.wait_for(writer.drain(), 2)
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            await asyncio.wait_for(read_chunk(reader), 2)
            await poll_until(
                self.mock_stats,
                lambda s: s["entered_streams"] == 2 and s["active_connections"] == 1,
                timeout=2.0,
            )
            t0 = time.monotonic()
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), 1)
            await poll_until(
                self.mock_stats,
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout=1.5,
            )
            self.assertLess(time.monotonic() - t0, 1.0)
        finally:
            if not writer.is_closing():
                writer.close()

        # Path B: unexpected bytes sent onto the socket AFTER POST body during upstream wait.
        # Use RawBlockingSocket (explicit local receive buffer) so buffered terminal chunks are
        # validated BEFORE observing any Linux post-terminator TCP RST (Spec 002 §1.3).
        raw_req_b = request(self.port, chat_body("role_then_stall", stall_ms=600, content="path-b-ok"))
        sock_b = await asyncio.to_thread(RawBlockingSocket, self.port, rcvbuf=65536)
        try:
            await asyncio.to_thread(sock_b.send_all, raw_req_b)
            status_b, headers_b = await asyncio.to_thread(sock_b.read_head, timeout=2.0)
            self.assert_stream_head(status_b, headers_b)
            role_chunk = await asyncio.to_thread(sock_b.read_chunk, timeout=2.0)
            self.assertEqual(event_json(role_chunk)["choices"][0]["delta"], {"role": "assistant"})
            await poll_until(
                self.mock_stats,
                lambda s: s["entered_streams"] == 3 and s["active_connections"] == 1,
                timeout=2.0,
            )
            # Inject kernel-resident trailing bytes while FluxGate is waiting on upstream.
            await asyncio.to_thread(sock_b.send_all, b"UNEXPECTED_PIPELINED_BYTES\r\n")

            cpu_before = get_process_cpu_seconds(self.proxy_process.pid)
            t_start = time.monotonic()

            def read_path_b_tail():
                content = sock_b.read_chunk(timeout=3.0, allow_post_terminator_reset=True)
                done = sock_b.read_chunk(timeout=2.0, allow_post_terminator_reset=True)
                term = sock_b.read_chunk(timeout=2.0, allow_post_terminator_reset=True)
                return content, done, term

            content_chunk, done_chunk, term_chunk = await asyncio.wait_for(
                asyncio.to_thread(read_path_b_tail), 5.0
            )
            wall_b = time.monotonic() - t_start
            cpu_delta_b = get_process_cpu_seconds(self.proxy_process.pid) - cpu_before
            self.assertEqual(event_json(content_chunk)["choices"][0]["delta"], {"content": "path-b-ok"})
            self.assertEqual(done_chunk, DONE)
            self.assertEqual(term_chunk, b"")
            self.assertGreaterEqual(wall_b, 0.40, f"Path B window too short: {wall_b:.3f}s")
            self.assertLess(cpu_delta_b, 0.15, f"Path B busy-spun: cpu_delta={cpu_delta_b:.3f}s")
        finally:
            sock_b.close()

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["normal_completion"], 2)
        self.assertEqual(stats["close_reasons"]["client_disconnected"], 1)

    async def test_slow_consumer_backpressure_stall_and_recovery(self):
        # Generous timeouts so backpressure stalls and recovers cleanly without tripping timeout.
        await self.start_proxy(
            "--downstream-write-timeout-ms", "10000", "--stream-idle-timeout-ms", "10000"
        )
        event_count = 4096
        event_bytes = 4096
        raw_req = request(
            self.port,
            chat_body("burst_stream", event_count=event_count, event_bytes=event_bytes),
        )

        sock = await asyncio.to_thread(RawBlockingSocket, self.port, rcvbuf=4096)
        try:
            await asyncio.to_thread(sock.send_all, raw_req)
            status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
            self.assert_stream_head(status, headers)
            first = await asyncio.to_thread(sock.read_chunk, timeout=3.0)
            self.assertEqual(first, expected_burst_event(0, event_bytes))

            # Confirm sustained stall: burst_events_written stops advancing across >=300ms while < event_count.
            stalled = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                s1 = await self.mock_stats()
                if s1["active_connections"] == 1 and 0 < s1["burst_events_written"] < event_count:
                    await asyncio.sleep(0.35)
                    s2 = await self.mock_stats()
                    if (
                        s2["active_connections"] == 1
                        and s2["burst_events_written"] == s1["burst_events_written"] < event_count
                    ):
                        stalled = True
                        break
                else:
                    await asyncio.sleep(0.05)
            self.assertTrue(stalled, f"Mock did not stall under slow consumer: {await self.mock_stats()!r}")

            # Resume reading and verify ALL 4096 events match exact expected bytes + exact terminal order.
            def drain_and_verify():
                seq = 1
                saw_done = False
                while True:
                    chunk = sock.read_chunk(timeout=5.0)
                    if chunk is None:
                        raise AssertionError(f"truncated at seq={seq}")
                    if chunk == b"":
                        break
                    if saw_done:
                        raise AssertionError("unexpected chunk after [DONE]")
                    if chunk == DONE:
                        if seq != event_count:
                            raise AssertionError(f"premature [DONE] at seq={seq}")
                        saw_done = True
                        continue
                    expected = expected_burst_event(seq, event_bytes)
                    if chunk != expected:
                        raise AssertionError(
                            f"byte mismatch at seq={seq}: len={len(chunk)} vs {len(expected)}"
                        )
                    seq += 1
                return seq, saw_done

            seq, saw_done = await asyncio.wait_for(asyncio.to_thread(drain_and_verify), 20)
            self.assertEqual(seq, event_count)
            self.assertTrue(saw_done)
        finally:
            sock.close()

        mstats = await poll_until(
            self.mock_stats,
            lambda s: s["active_connections"] == 0 and s["completed_streams"] == 1,
        )
        self.assertEqual(mstats["burst_events_written"], event_count)
        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["close_reasons"]["normal_completion"], 1)

    async def test_admission_rpm_burst_isolation_and_hop_by_hop_auth(self):
        # Low rate (6 RPM = 1 token / 10s) eliminates scheduling jitter.
        await self.start_proxy("--rpm-limit", "6", "--rpm-burst", "2", "--max-in-flight", "16")

        # key-a: 2 burst requests succeed, immediate 3rd gets 429 without hitting upstream.
        hdr_a = {"Authorization": "Bearer key-a"}
        for _ in range(2):
            self.stream_events(await self.chat("basic", headers=hdr_a))
        resp3 = await self.chat("basic", headers=hdr_a)
        err3 = self.assert_json(resp3, 429)
        self.assertEqual(err3["error"]["type"], "rate_limit_error")
        self.assertEqual(err3["error"]["code"], "rpm_limit_exceeded")
        self.assertGreaterEqual(int(resp3.headers["retry-after"]), 1)
        self.assertEqual(len(self.mock.requests), 2)

        # Distinct key-b succeeds independently.
        self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer key-b"}))
        self.assertEqual(len(self.mock.requests), 3)

        # Hop-by-hop Connection: authorization strips credential -> falls back to anonymous bucket.
        hop_resp = await self.chat(
            "basic",
            headers={"Authorization": "Bearer key-a", "Connection": "close, AuThOrIzAtIoN"},
        )
        self.stream_events(hop_resp)
        self.assertEqual(len(self.mock.requests), 4)
        self.assertNotIn("authorization", self.mock.requests[-1].headers)

        # Second anonymous request (no Authorization header) consumes anonymous bucket's 2nd token.
        self.stream_events(await self.chat("basic"))
        # Third anonymous request hits 429!
        anon_429 = await self.chat("basic")
        self.assertEqual(self.assert_json(anon_429, 429)["error"]["code"], "rpm_limit_exceeded")

        # Literal `Bearer __anonymous__` MUST NOT collide with tagged anonymous bucket.
        self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer __anonymous__"}))

        # Malformed Bearer headers -> 400 Bad Request, never hit upstream or consume RPM.
        for bad_hdr in (
            {"Authorization": "Bearer"},
            {"Authorization": "Bearer   "},
            {"Authorization": "Bearer two tokens"},
            {"Authorization": "Bearer a,b"},
        ):
            with self.subTest(bad_hdr=bad_hdr):
                bad_resp = await self.chat("basic", headers=bad_hdr)
                self.assertEqual(self.assert_json(bad_resp, 400)["error"]["type"], "invalid_request_error")

        # Duplicate effective Authorization headers -> 400 Bad Request.
        dup_raw = (
            f"POST {CHAT} HTTP/1.1\r\n"
            f"Host: {HOST}:{self.port}\r\n"
            "Authorization: Bearer dup-1\r\n"
            "Authorization: Bearer dup-2\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(chat_body())}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii") + chat_body()
        dup_resp = await exchange(self.port, dup_raw)
        self.assertEqual(self.assert_json(dup_resp, 400)["error"]["type"], "invalid_request_error")

        stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(stats["rejected_rpm_total"], 2)
        self.assertEqual(stats["close_reasons"]["rate_limited"], 2)
        self.assertEqual(stats["close_reasons"]["request_rejected"], 5)

    async def test_chunked_trailers_cannot_alter_admission_identity_or_forwarded_auth(self):
        # P2-4 regression (Boost 1.83 vs 1.92 trailer-merge protection):
        # Header Authorization must be snapshotted before chunked trailers are parsed.
        await self.start_proxy("--rpm-limit", "6", "--rpm-burst", "1", "--max-in-flight", "8")
        body = chat_body("basic")
        chunked_with_auth_trailers = (
            f"POST {CHAT} HTTP/1.1\r\n"
            f"Host: {HOST}:{self.port}\r\n"
            "Content-Type: application/json\r\n"
            "Authorization: Bearer hdr-key\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n\r\n"
            f"{len(body):x}\r\n"
        ).encode("ascii") + body + (
            b"\r\n0\r\n"
            b"Authorization: Bearer trailer-key\r\n"
            b"Connection: authorization\r\n\r\n"
        )
        self.stream_events(await exchange(self.port, chunked_with_auth_trailers))
        self.assertEqual(len(self.mock.requests), 1)
        self.assertEqual(self.mock.requests[0].headers.get("authorization"), "Bearer hdr-key")

        # hdr-key's single burst token is now spent -> immediate 2nd hdr-key gets 429!
        second_hdr = await self.chat("basic", headers={"Authorization": "Bearer hdr-key"})
        self.assertEqual(self.assert_json(second_hdr, 429)["error"]["code"], "rpm_limit_exceeded")
        self.assertEqual(len(self.mock.requests), 1)

        # trailer-key was NOT charged -> succeeds cleanly!
        self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer trailer-key"}))
        self.assertEqual(len(self.mock.requests), 2)

    async def test_admission_max_in_flight_and_rpm_non_consumption(self):
        await self.start_proxy(
            "--max-in-flight", "2", "--max-in-flight-per-key", "1", "--rpm-limit", "6", "--rpm-burst", "2"
        )
        gate_a = uuid.uuid4().hex
        gate_b = uuid.uuid4().hex
        req_a = request(
            self.port,
            chat_body("lockstep", events=1, step_timeout_ms=5000, lockstep_id=gate_a),
            headers={"Authorization": "Bearer key-a"},
        )
        req_b = request(
            self.port,
            chat_body("lockstep", events=1, step_timeout_ms=5000, lockstep_id=gate_b),
            headers={"Authorization": "Bearer key-b"},
        )

        async with connection(self.port, req_a) as (ra, _):
            self.assert_stream_head(*await asyncio.wait_for(read_head(ra), 2))
            ca = await asyncio.wait_for(read_chunk(ra), 2)
            gen_a = int(re.fullmatch(r"chatcmpl-lockstep-g([0-9]+)-0", event_json(ca)["id"])[1])

            # Per-key max_in_flight=1 rejects 2nd concurrent key-a without burning key-a's 2nd RPM token.
            per_key_429 = await self.chat("basic", headers={"Authorization": "Bearer key-a"})
            err_pk = self.assert_json(per_key_429, 429)
            self.assertEqual(err_pk["error"]["code"], "max_in_flight_exceeded")
            self.assertEqual(per_key_429.headers["retry-after"], "1")

            async with connection(self.port, req_b) as (rb, _):
                self.assert_stream_head(*await asyncio.wait_for(read_head(rb), 2))
                cb = await asyncio.wait_for(read_chunk(rb), 2)
                gen_b = int(re.fullmatch(r"chatcmpl-lockstep-g([0-9]+)-0", event_json(cb)["id"])[1])

                mid_stats = await self.proxy_stats()
                self.assertEqual(mid_stats["in_flight"], 2)
                self.assertEqual(mid_stats["peak_in_flight"], 2)

                # Global max_in_flight=2 rejects key-c without contacting upstream or burning key-c's RPM!
                global_429 = await self.chat("basic", headers={"Authorization": "Bearer key-c"})
                err_g = self.assert_json(global_429, 429)
                self.assertEqual(err_g["error"]["code"], "max_in_flight_exceeded")
                self.assertEqual(global_429.headers["retry-after"], "1")
                self.assertEqual(len(self.mock.requests), 2)

                await self.control("lockstep/ack", {"id": gate_b, "generation": gen_b, "seq": 0})
                self.assertEqual(await asyncio.wait_for(read_chunk(rb), 2), DONE)
                self.assertEqual(await asyncio.wait_for(read_chunk(rb), 2), b"")

            # Release ONLY gate_b; verify partial recovery (in_flight == 1 while gate_a stays open!).
            await poll_until(self.proxy_stats, lambda s: s["in_flight"] == 1)

            # While gate_a is STILL active, key-c MUST succeed for BOTH full burst RPM tokens
            # (proving partial capacity recovery AND that the earlier in-flight 429 did not burn RPM!).
            for _ in range(2):
                self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer key-c"}))
            third_c = await self.chat("basic", headers={"Authorization": "Bearer key-c"})
            self.assertEqual(self.assert_json(third_c, 429)["error"]["code"], "rpm_limit_exceeded")

            # Only now release gate_a.
            await self.control("lockstep/ack", {"id": gate_a, "generation": gen_a, "seq": 0})
            self.assertEqual(await asyncio.wait_for(read_chunk(ra), 2), DONE)
            self.assertEqual(await asyncio.wait_for(read_chunk(ra), 2), b"")

        await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )

        # key-a also still had its 2nd burst token unburned by the per-key in-flight 429!
        self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer key-a"}))

        final_stats = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        self.assertEqual(final_stats["rejected_in_flight_total"], 2)
        self.assertEqual(final_stats["rejected_rpm_total"], 1)

    async def test_warmed_fault_storm_resource_recovery(self):
        max_in_flight = 4
        # Generous separation between harness sync (~10-50ms) and gateway timeouts (600ms)
        # prevents loaded ASan CI runners from misclassifying held streams or disconnects as timeouts.
        await self.start_proxy(
            "--max-in-flight",
            str(max_in_flight),
            "--rpm-limit",
            "6",
            "--rpm-burst",
            "2",
            "--request-read-timeout-ms",
            "300",
            "--first-response-timeout-ms",
            "600",
            "--stream-idle-timeout-ms",
            "600",
            "--downstream-write-timeout-ms",
            "450",
        )

        # 1. Warmup request + quiescent baseline capture
        self.stream_events(await self.chat("basic", headers={"Authorization": "Bearer warmup-key"}))
        baseline = await poll_until(
            self.proxy_stats,
            lambda s: s["active_connections"] == 1 and s["in_flight"] == 0,
        )
        await poll_until(self.mock_stats, lambda s: s["active_connections"] == 0)
        baseline_fds = baseline["open_fds"]
        self.assertIsInstance(baseline_fds, int)
        self.assertGreater(baseline_fds, 0)
        base_reasons = dict(baseline["close_reasons"])
        expected_deltas = {k: 0 for k in EXPECTED_CLOSE_REASONS}

        # 2. Upstream 429 relay (4 requests, distinct keys) -> normal_completion
        for i in range(4):
            resp = await self.chat(
                "upstream_error", status=429, headers={"Authorization": f"Bearer storm-u429-{i}"}
            )
            self.assertEqual(resp.status, 429)
            self.assertEqual(resp.headers["retry-after"], "30")
            expected_deltas["normal_completion"] += 1

        # 3. Local 429 RPM limit exceeded (2 pass + 4 rejected on one key)
        for idx in range(6):
            resp = await self.chat("basic", headers={"Authorization": "Bearer storm-rpm-key"})
            if idx < 2:
                self.stream_events(resp)
                expected_deltas["normal_completion"] += 1
            else:
                self.assertEqual(self.assert_json(resp, 429)["error"]["code"], "rpm_limit_exceeded")
                expected_deltas["rate_limited"] += 1

        # 4. Local 429 max_in_flight exceeded (open 4 locksteps concurrently + 3 overflow)
        lock_gates = [uuid.uuid4().hex for _ in range(max_in_flight)]
        lock_writers = []

        async def open_lockstep(i, gid):
            r, w = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
            lock_writers.append(w)
            w.write(
                request(
                    self.port,
                    chat_body("lockstep", events=1, step_timeout_ms=5000, lockstep_id=gid),
                    headers={"Authorization": f"Bearer storm-hold-{i}"},
                )
            )
            await asyncio.wait_for(w.drain(), 2)
            self.assert_stream_head(*await asyncio.wait_for(read_head(r), 2))
            c = await asyncio.wait_for(read_chunk(r), 2)
            gen = int(re.fullmatch(r"chatcmpl-lockstep-g([0-9]+)-0", event_json(c)["id"])[1])
            return gid, gen, r, w

        open_tasks = []
        try:
            open_tasks = [asyncio.create_task(open_lockstep(i, g)) for i, g in enumerate(lock_gates)]
            opened = await asyncio.gather(*open_tasks)
            await poll_until(self.proxy_stats, lambda s: s["in_flight"] == max_in_flight)
            expected_deltas["normal_completion"] += max_in_flight

            for i in range(3):
                resp = await self.chat("basic", headers={"Authorization": f"Bearer storm-over-{i}"})
                self.assertEqual(self.assert_json(resp, 429)["error"]["code"], "max_in_flight_exceeded")
                expected_deltas["rate_limited"] += 1

            async def finish_lockstep(gid, gen, r):
                await self.control("lockstep/ack", {"id": gid, "generation": gen, "seq": 0})
                self.assertEqual(await asyncio.wait_for(read_chunk(r), 2), DONE)
                self.assertEqual(await asyncio.wait_for(read_chunk(r), 2), b"")

            await asyncio.gather(*(finish_lockstep(gid, gen, r) for gid, gen, r, _ in opened))
        finally:
            for task in open_tasks:
                if not task.done():
                    task.cancel()
            if open_tasks:
                await asyncio.gather(*open_tasks, return_exceptions=True)
            for w in lock_writers:
                w.close()
                try:
                    await asyncio.wait_for(w.wait_closed(), 1)
                except (asyncio.TimeoutError, OSError):
                    pass

        # 5. 408 request_read_timeout (4 concurrent silent connections)
        async def silent_408():
            async with connection(self.port) as (r, _):
                resp = await asyncio.wait_for(read_response(r), 2)
                self.assert_json(resp, 408)

        await asyncio.gather(*(silent_408() for _ in range(4)))
        expected_deltas["request_read_timeout"] += 4

        # 6. 504 upstream_timeout (4 concurrent delay_headers)
        async def delay_504(i):
            resp = await self.chat(
                "delay_headers", delay_ms=3000, headers={"Authorization": f"Bearer storm-504-{i}"}, timeout=3
            )
            self.assert_json(resp, 504)

        await asyncio.gather(*(delay_504(i) for i in range(4)))
        expected_deltas["upstream_timeout"] += 4

        # 7. stream_idle_timeout (4 concurrent role_then_stall)
        async def idle_timeout(i):
            resp = await self.chat(
                "role_then_stall", stall_ms=3000, headers={"Authorization": f"Bearer storm-idle-{i}"}, timeout=3
            )
            self.stream_events(resp, complete=False, done=False)

        await asyncio.gather(*(idle_timeout(i) for i in range(4)))
        expected_deltas["stream_idle_timeout"] += 4

        # 8. midstream_abort (4 requests) -> upstream_error
        for i in range(4):
            resp = await self.chat(
                "midstream_abort", headers={"Authorization": f"Bearer storm-abort-{i}"}
            )
            self.stream_events(resp, complete=False, done=False)
            expected_deltas["upstream_error"] += 1

        # 9. oversized_event (2 requests) -> event_overflow
        for i in range(2):
            resp = await self.chat(
                "oversized_event", headers={"Authorization": f"Bearer storm-ovf-{i}"}
            )
            self.stream_events(resp, complete=False, done=False)
            expected_deltas["event_overflow"] += 1

        # 10. Frozen slow-consumer write timeout (3 sequential burst_streams) -> downstream_write_timeout
        for i in range(3):
            before_wt = (await self.proxy_stats())["close_reasons"]["downstream_write_timeout"]
            sock = await asyncio.to_thread(RawBlockingSocket, self.port, rcvbuf=4096)
            try:
                raw_req = request(
                    self.port,
                    chat_body("burst_stream", event_count=4096, event_bytes=4096),
                    headers={"Authorization": f"Bearer storm-wt-{i}"},
                )
                await asyncio.to_thread(sock.send_all, raw_req)
                status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
                self.assert_stream_head(status, headers)
                await asyncio.to_thread(sock.read_chunk, timeout=3.0)
                await poll_until(
                    self.proxy_stats,
                    lambda s, target=before_wt + 1: s["close_reasons"]["downstream_write_timeout"] >= target,
                    timeout=3.0,
                )
            finally:
                sock.close()
            expected_deltas["downstream_write_timeout"] += 1

        # 11. Pre-TTFT client disconnects (3) + Post-role client disconnects (3) -> client_disconnected
        await poll_until(self.mock_stats, lambda s: s["active_connections"] == 0)
        for i in range(3):
            entered_before = (await self.mock_stats())["entered_streams"]
            disc_before = (await self.proxy_stats())["close_reasons"]["client_disconnected"]
            r, w = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
            try:
                w.write(
                    request(
                        self.port,
                        chat_body("delay_headers", delay_ms=10000),
                        headers={"Authorization": f"Bearer storm-dpre-{i}"},
                    )
                )
                await asyncio.wait_for(w.drain(), 2)
                await poll_until(
                    self.mock_stats,
                    lambda s, target=entered_before + 1: s["entered_streams"] >= target,
                    timeout=2.0,
                )
                w.close()
                await asyncio.wait_for(w.wait_closed(), 1)
                await poll_until(self.mock_stats, lambda s: s["active_connections"] == 0, timeout=1.5)
                await poll_until(
                    self.proxy_stats,
                    lambda s, target=disc_before + 1: s["close_reasons"]["client_disconnected"] == target,
                    timeout=1.5,
                )
            finally:
                if not w.is_closing():
                    w.close()
                del r
            expected_deltas["client_disconnected"] += 1

        for i in range(3):
            entered_before = (await self.mock_stats())["entered_streams"]
            disc_before = (await self.proxy_stats())["close_reasons"]["client_disconnected"]
            r, w = await asyncio.wait_for(asyncio.open_connection(HOST, self.port), 2)
            try:
                w.write(
                    request(
                        self.port,
                        chat_body("role_then_stall", stall_ms=10000),
                        headers={"Authorization": f"Bearer storm-dpost-{i}"},
                    )
                )
                await asyncio.wait_for(w.drain(), 2)
                self.assert_stream_head(*await asyncio.wait_for(read_head(r), 2))
                await asyncio.wait_for(read_chunk(r), 2)
                await poll_until(
                    self.mock_stats,
                    lambda s, target=entered_before + 1: s["entered_streams"] >= target,
                    timeout=2.0,
                )
                w.close()
                await asyncio.wait_for(w.wait_closed(), 1)
                await poll_until(self.mock_stats, lambda s: s["active_connections"] == 0, timeout=1.5)
                await poll_until(
                    self.proxy_stats,
                    lambda s, target=disc_before + 1: s["close_reasons"]["client_disconnected"] == target,
                    timeout=1.5,
                )
            finally:
                if not w.is_closing():
                    w.close()
            expected_deltas["client_disconnected"] += 1

        # 12. Local request_rejected (3 malformed Bearer requests)
        for _ in range(3):
            bad = await self.chat("basic", headers={"Authorization": "Bearer"})
            self.assert_json(bad, 400)
            expected_deltas["request_rejected"] += 1

        total_non_admin = sum(expected_deltas.values())
        self.assertGreaterEqual(total_non_admin, 40)

        # Wait until completely quiescent on both Mock and FluxGate
        await poll_until(self.mock_stats, lambda s: s["active_connections"] == 0, timeout=3.0)
        final = await poll_until(
            self.proxy_stats,
            lambda s: (
                s["active_connections"] == 1
                and s["in_flight"] == 0
                and s["open_fds"] == baseline_fds
                and sum(s["close_reasons"].values()) - sum(base_reasons.values()) == total_non_admin
            ),
            timeout=5.0,
        )

        self.assertEqual(final["active_connections"], 1)
        self.assertEqual(final["in_flight"], 0)
        self.assertLessEqual(final["peak_in_flight"], max_in_flight)
        self.assertEqual(final["open_fds"], baseline_fds)

        actual_deltas = {k: final["close_reasons"][k] - base_reasons[k] for k in EXPECTED_CLOSE_REASONS}
        self.assertEqual(actual_deltas, expected_deltas)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--fluxgate-bin", default=FLUXGATE_BIN)
    parser.add_argument("--self-test-helpers", action="store_true")
    options, remaining = parser.parse_known_args()
    FLUXGATE_BIN = options.fluxgate_bin
    if not (options.self_test_helpers or FLUXGATE_BIN or "-h" in remaining or "--help" in remaining):
        parser.error("provide --fluxgate-bin PATH, FLUXGATE_BIN or --self-test-helpers")
    suites = (
        ["LifecycleHelperTests"]
        if options.self_test_helpers
        else ["LifecycleBackpressureTests"]
    )
    unittest.main(argv=[sys.argv[0], *remaining], defaultTest=suites)
