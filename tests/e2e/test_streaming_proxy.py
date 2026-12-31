"""Week 1 wire tests. Run with -B and --fluxgate-bin PATH or --self-test-helpers.

Pass unittest selectors after the options, e.g. StreamingProxyTests.test_lockstep.
Only the server is imported from the mock. Framing and expectations live here.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass
import gzip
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
MIXED_TYPE = "TEXT/EVENT-STREAM ; charset=utf-8"
DONE = b"data: [DONE]\n\n"
SSE_HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
CHUNKED_POST = (b"POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n")
FLUXGATE_BIN = os.environ.get("FLUXGATE_BIN")


def chat_body(scenario="basic", **params):
    return json.dumps({
        "model": "mock-" + scenario,
        "stream": True,
        "messages": [{"role": "user", "content": "hello"}],
        "mock": {"scenario": scenario, **params},
    }).encode()


def request(port, body=None, *, path=CHAT, headers=None, header_bytes=None):
    method = "GET" if body is None else "POST"
    fields = {"Host": f"{HOST}:{port}", "Connection": "close"}
    if body is not None:
        fields.update({"Content-Type": "application/json", "Content-Length": str(len(body))})
    fields.update(headers or {})
    head = f"{method} {path} HTTP/1.1\r\n" + "".join(
        f"{key}: {value}\r\n" for key, value in fields.items()
    )
    raw = head.encode("ascii")
    if header_bytes is not None:
        raw += b"X-Pad: "
        count = header_bytes - len(raw) - len(b"\r\n\r\n")
        if count < 1:
            raise ValueError("header budget too small for padding")
        raw += b"a" * count + b"\r\n"
    return raw + b"\r\n" + (body or b"")


async def write_fragments(writer, *parts):
    for part in parts:
        writer.write(part)
        await writer.drain()
        # Give the peer an opportunity to parse each partial chunk delimiter.
        await asyncio.sleep(0.02)


@asynccontextmanager
async def connection(port, raw, *fragments):
    reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, port), 2)
    try:
        writer.write(raw)
        await asyncio.wait_for(writer.drain(), 2)
        if fragments:
            await write_fragments(writer, *fragments)
        yield reader
    finally:
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), 1)
        except (asyncio.TimeoutError, OSError):
            writer.transport.abort()


async def read_head(reader):
    # Deliberately parse only the first response. Leaked 100/103 must be visible.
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
    """Return payload, b'' for exactly 0 CRLF CRLF + EOF, or None for early EOF."""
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
    # One deadline covers all reads, even if a peer keeps trickling single bytes.
    async def run():
        async with connection(port, raw) as reader:
            return await read_response(reader)

    return await asyncio.wait_for(run(), timeout)


def parse_events(body):
    """Keep every field and comment. Never silently discard a leaked partial event."""
    normalized = body.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    frames = normalized.split(b"\n\n")
    if frames.pop():
        raise ValueError("unterminated SSE data")
    return [frame + b"\n\n" for frame in frames]


def event_json(event):
    if not re.fullmatch(rb"data: [^\r\n]+\n\n", event):
        raise ValueError(f"expected one JSON data line: {event[:100]!r}")
    return json.loads(event[6:-2].decode("utf-8"))


def expected_chunk(model, chunk_id, delta, finish_reason=None):
    return {
        "id": chunk_id,
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }


def choice(event):
    return event_json(event)["choices"][0]


def contents(events):
    return [choice(event)["delta"]["content"] for event in events]


class WireCase(unittest.IsolatedAsyncioTestCase):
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
        # The proxy must emit one normalized event per chunk, including comments.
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

    async def check_lockstep(self, port):
        gate_id = uuid.uuid4().hex
        body = chat_body("lockstep", events=5, step_timeout_ms=2000, lockstep_id=gate_id)
        status_path = "lockstep/status?id=" + gate_id

        async def step(reader, seq):
            chunk = await read_chunk(reader)
            self.assertTrue(chunk, f"missing lockstep event {seq}")
            event, = parse_events(chunk)
            self.assertEqual(event, chunk)
            payload = event_json(event)
            self.assertEqual(payload["choices"][0]["delta"]["content"], f"lockstep-{seq}")
            match = re.fullmatch(rf"chatcmpl-lockstep-g([0-9]+)-{seq}", payload["id"])
            self.assertIsNotNone(match)
            generation = int(match[1])
            state = await self.control(status_path)
            self.assertEqual(state["generation"], generation)
            self.assertTrue(state["active"])
            self.assertEqual(state["sent"], list(range(seq + 1)))
            self.assertEqual(state["acked"], list(range(seq)))
            ack = await self.control("lockstep/ack", {
                "id": gate_id, "generation": generation, "seq": seq,
            })
            self.assertEqual(ack["acked"], list(range(seq + 1)))

        async with connection(port, request(port, body)) as reader:
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            for seq in range(5):
                await asyncio.wait_for(step(reader, seq), 2)
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), DONE)
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), b"")
        self.assertTrue((await self.control(status_path))["completed"])

    def check_fragmented(self, events):
        model = "mock-fragmented"
        self.assertEqual([event_json(event) for event in events], [
            expected_chunk(model, "chatcmpl-frag-0", {"role": "assistant", "content": ""}),
            expected_chunk(model, "chatcmpl-frag-1", {"content": "café-αβγ-"}),
            expected_chunk(model, "chatcmpl-frag-2", {"content": "你好世界-"}),
            expected_chunk(model, "chatcmpl-frag-3", {"content": "🚀🎉-done"}),
            expected_chunk(model, "chatcmpl-frag-4", {}, "stop"),
        ])

    def check_large(self, response):
        events = self.stream_events(response)
        self.assertGreater(len(response.body), 8 * 1024 * 1024)
        # The mock stops immediately after crossing 9 MiB, before [DONE].
        total = sum(map(len, events))
        self.assertLessEqual(total - len(events[-1]), 9 * 1024 * 1024)
        self.assertGreater(total, 9 * 1024 * 1024)
        for seq, event in enumerate(events):
            delta = {"content": f"seq={seq:06d}:" + "A" * 3936}
            self.assertEqual(event_json(event), expected_chunk(
                "mock-large_stream", f"chatcmpl-large-{seq}", delta
            ))

    def check_multiline(self, events):
        self.assertEqual(events, [
            b": keep-alive comment\n\n",
            b": leading comment\nevent: message\nid: 42\n"
            b"data: line-one\ndata: line-two\ndata: line-three\n\n",
            b'data: {"id":"chatcmpl-multi-cr","object":"chat.completion.chunk",'
            b'"created":1700000000,"model":"mock-multiline_data","choices":'
            b'[{"index":0,"delta":{"content":"cr-terminated"},"finish_reason":null}]}\n\n',
        ])


class WireHelperTests(WireCase):
    """Exercise the oracle directly, without starting or substituting for FluxGate."""

    async def direct(self, scenario, **params):
        port = self.mock.port
        return await exchange(port, request(port, chat_body(scenario, **params)))

    def test_stop_proxy_detects_unexpected_exit(self):
        for code in (0, 1):
            with self.subTest(code=code), tempfile.TemporaryFile() as out, \
                    tempfile.TemporaryFile() as err:
                program = ("import sys; print('early output'); print('diagnostic', file=sys.stderr); "
                           f"sys.exit({code})")
                with subprocess.Popen([sys.executable, "-B", "-c", program],
                                      stdout=out, stderr=err) as process:
                    process.wait(timeout=3)
                    with self.assertRaises(AssertionError) as failure:
                        stop_proxy(process, out, err)
                    for detail in (f"returncode={code}", "early output", "diagnostic"):
                        self.assertIn(detail, str(failure.exception))

    async def test_exact_headers(self):
        for size in (1023, 1024, 1025):
            body = chat_body()
            raw = request(self.mock.port, body, header_bytes=size)
            self.assertEqual(raw.index(b"\r\n\r\n") + 4, size)
            self.assertEqual(raw[size:], body)
            self.stream_events(await exchange(self.mock.port, raw))
            self.assertEqual(self.mock.requests[-1].body, body)

    async def test_invalid_chunk_framing(self):
        for wire in (b"0\r\n\r\njunk", b"0\r\n\r\n0\r\n\r\n", b"0\r\n",
                     b"00\r\n\r\n", b"+1\r\nx\r\n", b"1\r\nx!!", b"2\r\nx"):
            with self.subTest(wire=wire):
                reader = asyncio.StreamReader()
                reader.feed_data(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + wire)
                reader.feed_eof()
                with self.assertRaises((ValueError, asyncio.IncompleteReadError)):
                    await asyncio.wait_for(read_response(reader), 1)

    async def test_lockstep(self):
        # Reuse the server to exercise a non-initial generation too.
        await self.check_lockstep(self.mock.port)
        await self.check_lockstep(self.mock.port)

    async def test_fragmented(self):
        response = await self.direct("fragmented", seed=42)
        self.assert_stream_head(response.status, response.headers)
        self.assertTrue(response.complete)
        events = parse_events(response.body)
        self.assertGreater(len(response.chunks), len(events))
        self.assertEqual(events.pop(), DONE)
        self.check_fragmented(events)

    async def test_large_stream(self):
        self.check_large(await self.direct("large_stream"))

    async def test_mixed_line_endings(self):
        response = await self.direct("multiline_data")
        self.assertTrue(response.complete)
        self.assertIn(b"\r\r", response.body)
        events = parse_events(response.body)
        self.assertEqual(events.pop(), DONE)
        self.check_multiline(events)

    async def test_http_vs_sse_truncation(self):
        aborted = await self.direct("midstream_abort")
        frames = self.stream_events(aborted, complete=False, done=False)
        self.assertEqual(contents(frames), ["partial-0", "partial-1"])
        for scenario in ("trailing_incomplete", "oversized_event"):
            response = await self.direct(scenario)
            self.assertTrue(response.complete)
            with self.assertRaisesRegex(ValueError, "unterminated"):
                parse_events(response.body)

    async def test_close_delimited(self):
        response = await self.direct("close_delimited")
        self.assertIsNone(response.chunks)
        self.assertNotIn("content-length", response.headers)
        events = parse_events(response.body)
        self.assertEqual(events.pop(), DONE)
        self.assertEqual(contents(events), ["close-", "delimited"])

    async def test_content_type_override(self):
        response = await self.direct("basic", content_type=MIXED_TYPE)
        self.assertEqual(response.headers["content-type"], MIXED_TYPE)
        self.assertTrue(response.complete)
        self.assertTrue(response.body.endswith(DONE))


class CliTests(unittest.TestCase):
    def test_cli(self):
        for flag, expected in (("--version", 0), ("--help", 0), ("--unknown-option", 2)):
            with self.subTest(flag=flag):
                result = subprocess.run([FLUXGATE_BIN, flag], capture_output=True, timeout=3)
                self.assertEqual(result.returncode, expected, result)


def proxy_output(stdout, stderr):
    stdout.seek(0)
    stderr.seek(0)
    return (f"stdout: {stdout.read().decode(errors='replace')}\n"
            f"stderr: {stderr.read().decode(errors='replace')}")


def stop_proxy(process, stdout, stderr, *, check=True):
    problem = None
    if process.poll() is not None:
        problem = "exited before teardown"
    else:
        process.terminate()
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            problem = "SIGTERM timed out, required SIGKILL"
            process.kill()
    code = process.wait()
    if check and (problem or code != 0):
        raise AssertionError(f"FluxGate {problem or 'failed during shutdown'} (returncode={code})\n"
                             f"{proxy_output(stdout, stderr)}")


class StreamingProxyTests(WireCase):
    async def start_proxy(self, *flags, upstream=None):
        with socket.socket() as reserve:
            reserve.bind((HOST, 0))
            self.port = reserve.getsockname()[1]
        command = [FLUXGATE_BIN, "--listen", f"{HOST}:{self.port}",
                   "--upstream", upstream or self.mock.address, *flags]
        # Files avoid pipe backpressure even if a failing proxy logs continuously.
        cleanup = ExitStack()
        self.addCleanup(cleanup.close)
        stdout = cleanup.enter_context(tempfile.TemporaryFile())
        stderr = cleanup.enter_context(tempfile.TemporaryFile())
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr)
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
            # Wake immediately on process exit, including the Day 0 CLI stub.
            try:
                process.wait(timeout=0.01)
            except subprocess.TimeoutExpired:
                pass
        return False

    async def start_raw_proxy(self, *flags):
        self.connections = asyncio.Queue()

        def accept(reader, writer):
            self.connections.put_nowait((reader, writer))

        server = await asyncio.start_server(accept, HOST, 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        port = server.sockets[0].getsockname()[1]
        return await self.start_proxy(*flags, upstream=f"{HOST}:{port}")

    @asynccontextmanager
    async def raw_chat(self, wire):
        """Control upstream writes and EOF while reading the live downstream socket."""
        body = chat_body()
        async with connection(self.port, request(self.port, body)) as downstream:
            reader, writer = await asyncio.wait_for(self.connections.get(), 2)
            try:
                await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
                self.assertEqual(await asyncio.wait_for(reader.readexactly(len(body)), 2), body)
                writer.write(wire)
                await writer.drain()
                yield downstream, writer
            finally:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 2)

    async def chat(self, scenario="basic", *, timeout=10, **params):
        return await exchange(
            self.port, request(self.port, chat_body(scenario, **params)), timeout=timeout
        )

    async def test_routing(self):
        await self.start_proxy()
        for path, status in (("/healthz", 200), ("/missing", 404), (CHAT, 405)):
            with self.subTest(path=path):
                response = await exchange(self.port, request(self.port, path=path))
                value = self.assert_json(response, status)
                if status == 200:
                    self.assertEqual(response.headers["content-type"], "application/json")
                    self.assertEqual(value, {"status": "ok"})
                elif status == 405:
                    self.assertEqual(response.headers["allow"], "POST")
        response = await exchange(self.port, request(self.port, b"", path="/healthz"))
        self.assert_json(response, 405)
        self.assertEqual(response.headers["allow"], "GET")
        self.assertFalse(self.mock.requests)

    async def test_head_has_no_body(self):
        await self.start_proxy()
        for path, allow in (("/healthz", "GET"), (CHAT, "POST"), ("/missing", None)):
            with self.subTest(path=path):
                raw = f"HEAD {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode()
                async with connection(self.port, raw) as reader:
                    status, headers = await asyncio.wait_for(read_head(reader), 2)
                    self.assertEqual(status, 405 if allow else 404)
                    self.assertEqual(headers.get("allow"), allow)
                    await asyncio.wait_for(require_eof(reader), 2)
        # RFC 9112 §6.3: HEAD must receive zero body bytes on 431 and 400 too.
        prefix = f"HEAD {CHAT} HTTP/1.1\r\nHost: localhost\r\nX-Pad: ".encode()
        oversized_head = prefix + b"a" * (16385 - len(prefix) - 4) + b"\r\n\r\n"
        self.assertEqual(len(oversized_head), 16385)
        bad_cl_head = (f"HEAD {CHAT} HTTP/1.1\r\nHost: localhost\r\n"
                       f"Content-Length: invalid\r\n\r\n").encode()
        for name, raw, expected in (("oversized_431", oversized_head, 431),
                                    ("malformed_400", bad_cl_head, 400)):
            with self.subTest(case=name):
                async with connection(self.port, raw) as reader:
                    status, _ = await asyncio.wait_for(read_head(reader), 2)
                    self.assertEqual(status, expected)
                    await asyncio.wait_for(require_eof(reader), 2)
        self.assertFalse(self.mock.requests)

    async def test_http11_host(self):
        await self.start_proxy()
        line = b"POST /v1/chat/completions HTTP/1.1\r\nContent-Length: 0\r\n"
        invalid = [b"", b"Host: one\r\nhOST: two\r\n"]
        for host in ("", "bad host", "bad\thost", "bad\x01host", "/path", "http://example.com",
                     "user@host", "host/path", "host:", ":80", "host:12:34", "host:+1",
                     "host:65536", "host%xx", "::1", "[bad]", "[::1]x", "[::1]:bad"):
            invalid.append(f"Host: {host}\r\n".encode())
        for fields in invalid:
            with self.subTest(fields=fields):
                response = await exchange(self.port, line + fields + b"\r\n")
                self.assertIn("error", self.assert_json(response, 400))
        self.assertFalse(self.mock.requests)
        for host in ("localhost", "example.com:443", "127.0.0.1:65535", "[::1]", "[::1]:80",
                     "my_service%2D1.example"):
            with self.subTest(host=host):
                raw = request(self.port, chat_body(), headers={"Host": host})
                self.stream_events(await exchange(self.port, raw))

    async def test_http10_rejected_and_upstream_http10_chunked_rejected(self):
        await self.start_proxy()
        post_10 = b"POST /v1/chat/completions HTTP/1.0\r\nContent-Length: 2\r\n\r\n{}"
        resp_post = await exchange(self.port, post_10)
        self.assertEqual(self.assert_json(resp_post, 505)["error"]["type"], "invalid_request_error")
        get_10 = b"GET /healthz HTTP/1.0\r\n\r\n"
        self.assert_json(await exchange(self.port, get_10), 505)
        head_10 = b"HEAD /v1/chat/completions HTTP/1.0\r\n\r\n"
        async with connection(self.port, head_10) as reader:
            status, _ = await asyncio.wait_for(read_head(reader), 2)
            self.assertEqual(status, 505)
            await asyncio.wait_for(require_eof(reader), 2)
        self.assertFalse(self.mock.requests)

        # Upstream HTTP/1.0 carrying Transfer-Encoding: chunked is prohibited (RFC 9112 §6.1).
        await self.start_raw_proxy()
        bad_upstream = (
            b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n9\r\ndata: x\n\n\r\n0\r\n\r\n"
        )
        async with self.raw_chat(bad_upstream) as (reader, _):
            resp = await asyncio.wait_for(read_response(reader), 2)
            self.assertEqual(self.assert_json(resp, 502)["error"]["type"], "gateway_error")

    async def test_request_content_encoding(self):
        await self.start_proxy()
        compressed = gzip.compress(chat_body())
        gzip_req = request(self.port, compressed, headers={"Content-Encoding": "gzip"})
        resp = await exchange(self.port, gzip_req)
        self.assertEqual(self.assert_json(resp, 415)["error"]["type"], "invalid_request_error")
        self.assertFalse(self.mock.requests)

        plain = chat_body()
        id_req = request(self.port, plain, headers={"Content-Encoding": " IDENTITY "})
        self.stream_events(await exchange(self.port, id_req))
        recorded, = self.mock.requests
        self.assertEqual(recorded.body, plain)

    async def test_upstream_405_preserves_allow(self):
        await self.start_raw_proxy()
        wire_keep = (
            b"HTTP/1.1 405 Method Not Allowed\r\nAllow: GET, POST\r\n"
            b"Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
        )
        async with self.raw_chat(wire_keep) as (reader, _):
            resp = await asyncio.wait_for(read_response(reader), 2)
            self.assert_relay(resp, 405, b"{}")
            self.assertEqual(resp.headers["allow"], "GET, POST")

        wire_hop = (
            b"HTTP/1.1 405 Method Not Allowed\r\nConnection: close, Allow\r\n"
            b"Allow: GET, POST\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
        )
        async with self.raw_chat(wire_hop) as (reader, _):
            resp = await asyncio.wait_for(read_response(reader), 2)
            self.assert_relay(resp, 405, b"{}")
            self.assertNotIn("allow", resp.headers)

    async def test_connection_fields(self):
        await self.start_proxy()
        raw = request(self.port, chat_body(), headers={
            "Authorization": "Bearer private", "Accept": "text/event-stream",
            "Connection": "close, aUThorization", "connection": "Accept,\tContent-Type",
        })
        self.stream_events(await exchange(self.port, raw))
        recorded, = self.mock.requests
        for field in ("authorization", "accept", "content-type"):
            self.assertNotIn(field, recorded.headers)

    async def test_fragmented_empty_chunked_request(self):
        await self.start_proxy()
        async with connection(self.port, CHUNKED_POST, b"0\r\n", b"\r", b"\n") as reader:
            self.stream_events(await asyncio.wait_for(read_response(reader), 2))
        recorded, = self.mock.requests
        self.assertEqual(recorded.body, b"")

    async def test_request_body_and_trailers(self):
        await self.start_proxy("--max-request-header-bytes", "65536")
        body = chat_body().ljust(1024 * 1024, b" ")
        chunked = CHUNKED_POST + b"100000\r\n" + body + b"\r\n0\r\nX-End: yes\r\n\r\n"
        for raw in (request(self.port, body), chunked):
            self.stream_events(await exchange(self.port, raw))
            self.assertEqual(self.mock.requests[-1].body, body)
        self.mock.requests.clear()
        oversized = CHUNKED_POST + b"0\r\nX: " + b"x" * 65534 + b"\r\n\r\n"
        response = await exchange(self.port, oversized)
        self.assertIn(response.status, (400, 431))
        self.assertIn("error", self.assert_json(response, response.status))
        self.assertFalse(self.mock.requests)
        health = await exchange(self.port, request(self.port, path="/healthz"))
        self.assertEqual(self.assert_json(health, 200), {"status": "ok"})

    async def test_invalid_upstream_status(self):
        await self.start_raw_proxy()
        final = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
        for status, tail in ((b"099", b""), (b"666", b""), (b"101", b""), (b"101", final)):
            with self.subTest(status=status, tail=tail):
                head = b"HTTP/1.1 " + status + b" Nope\r\nContent-Length: 0\r\n\r\n"
                if status == b"101":
                    head = (b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n"
                            b"Upgrade: websocket\r\n\r\n")
                async with self.raw_chat(head + tail) as (reader, _):
                    # Do not send EOF to rescue a proxy still waiting for a final status.
                    response = await asyncio.wait_for(read_response(reader), 2)
                    self.assertIn("error", self.assert_json(response, 502))

    async def test_fragmented_empty_chunked_response(self):
        await self.start_raw_proxy()
        async with self.raw_chat(SSE_HEAD + b"Transfer-Encoding: chunked\r\n\r\n") as (reader, peer):
            await write_fragments(peer, b"0\r\n", b"\r", b"\n")
            response = await asyncio.wait_for(read_response(reader), 2)
            self.assertEqual(self.stream_events(response, done=False), [])

    async def test_upstream_trailers(self):
        await self.start_raw_proxy("--max-upstream-header-bytes", "65536")
        framing = b"Transfer-Encoding: chunked\r\n\r\n9\r\ndata: x\n\n\r\n0\r\nX: "
        for size in (3, 65534):
            with self.subTest(size=size):
                body = framing + b"x" * size + b"\r\n\r\n"
                async with self.raw_chat(SSE_HEAD + body) as (reader, _):
                    response = await asyncio.wait_for(read_response(reader), 2)
                    frames = self.stream_events(response, complete=size == 3, done=False)
                    self.assertEqual(frames, [b"data: x\n\n"])
                async with self.raw_chat(b"HTTP/1.1 500 Error\r\n" + body) as (reader, _):
                    response = await asyncio.wait_for(read_response(reader), 2)
                    if size == 3:
                        self.assertEqual(response.status, 500)
                        self.assertEqual(response.body, b"data: x\n\n")
                    else:
                        self.assert_json(response, 502)

    async def test_shutdown_with_pending_reads(self):
        shutdown = await self.start_raw_proxy()
        async with connection(self.port, CHUNKED_POST + b"0\r\n") as partial, \
                self.raw_chat(b"") as (waiting, _), \
                self.raw_chat(SSE_HEAD + b"\r\ndata: x\n\n") as (stream, _):
            self.assert_stream_head(*await asyncio.wait_for(read_head(stream), 2))
            self.assertEqual(await asyncio.wait_for(read_chunk(stream), 2), b"data: x\n\n")
            shutdown()
            for reader in (partial, waiting, stream):
                await asyncio.wait_for(require_eof(reader), 2)

    async def test_immediate_cr_while_upstream_pauses(self):
        await self.start_raw_proxy("--max-sse-event-bytes", "10", "--max-read-chunk-bytes", "1")
        async with self.raw_chat(SSE_HEAD + b"\r\ndata: x\r\r") as (reader, peer):
            self.assert_stream_head(*await asyncio.wait_for(read_head(reader), 2))
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), b"data: x\n\n")
            peer.write_eof()
            self.assertEqual(await asyncio.wait_for(read_chunk(reader), 2), b"")

    async def test_exact_cap_cr(self):
        await self.start_raw_proxy("--max-sse-event-bytes", "9", "--max-read-chunk-bytes", "1")
        for tail in (b"\n", b""):
            with self.subTest(tail=tail):
                async with self.raw_chat(SSE_HEAD + b"\r\ndata: x\r\r" + tail) as (reader, peer):
                    peer.write_eof()
                    response = await asyncio.wait_for(read_response(reader), 2)
                    frames = self.stream_events(response, complete=not tail, done=False)
                    self.assertEqual(frames, [] if tail else [b"data: x\n\n"])

    async def test_upstream_connection_fields(self):
        await self.start_raw_proxy()
        wire = (b"HTTP/1.1 429 Too Many Requests\r\nConnection: close, RETRY-after\r\n"
                b"Connection: WWW-Authenticate, Content-Type\r\nRetry-After: 5\r\n"
                b"WWW-Authenticate: Bearer\r\nContent-Type: text/plain\r\nContent-Length: 0\r\n\r\n")
        async with self.raw_chat(wire) as (reader, _):
            response = await asyncio.wait_for(read_response(reader), 2)
            self.assertEqual(response.status, 429)
            for field in ("retry-after", "www-authenticate", "content-type"):
                self.assertNotIn(field, response.headers)

    async def test_bodyless_upstream_response(self):
        await self.start_raw_proxy()
        cases = (
            (204, None, "", None),
            (304, None, "", None),
            (304, "123456", "", "123456"),
            (304, "123456", "Connection: close, Content-Length\r\n", None),
        )
        for code, length, extra, expected_length in cases:
            with self.subTest(code=code, length=length, extra=extra):
                wire = f"HTTP/1.1 {code} Empty\r\n{extra}".encode()
                if length:
                    wire += f"Content-Length: {length}\r\n".encode()
                async with self.raw_chat(wire + b"\r\n") as (reader, _):
                    status, headers = await asyncio.wait_for(read_head(reader), 2)
                    self.assertEqual(status, code)
                    self.assertEqual(headers.get("content-length"), expected_length)
                    self.assertNotIn("transfer-encoding", headers)
                    await asyncio.wait_for(require_eof(reader), 2)

    async def test_close_delimited_error_limit(self):
        await self.start_raw_proxy("--max-error-body-bytes", "1024", "--max-read-chunk-bytes", "7")
        for size in (1023, 1024, 1025):
            with self.subTest(size=size):
                body = b"x" * size
                wire = b"HTTP/1.1 500 Error\r\nContent-Type: text/plain\r\n\r\n" + body
                async with self.raw_chat(wire) as (reader, peer):
                    peer.write_eof()
                    response = await asyncio.wait_for(read_response(reader), 2)
                    if size <= 1024:
                        self.assert_relay(response, 500, body, "text/plain")
                    else:
                        self.assert_json(response, 502)

    async def test_upstream_request(self):
        await self.start_proxy()
        body = ' { "model": "mock-basic", "stream":true, "note":"你好 🚀" }\n'.encode()
        forward = {"Content-Type": "application/json; charset=utf-8",
                   "Authorization": "Bearer test-key", "Accept": "text/event-stream, */*"}
        raw = request(self.port, body, headers={
            **forward, "Accept-Encoding": "gzip", "Connection": "keep-alive",
            "X-Private": "downstream-only",
        })
        self.stream_events(await exchange(self.port, raw))
        recorded, = (await self.control("requests"))["requests"]
        self.assertEqual(recorded["method"], "POST")
        self.assertEqual(recorded["target"], CHAT)
        self.assertEqual(recorded["version"], "HTTP/1.1")
        self.assertEqual(recorded["body_utf8"].encode(), body)
        expected = {**forward, "Host": self.mock.address, "Content-Length": str(len(body)),
                    "Accept-Encoding": "identity", "Connection": "close"}
        for name, value in expected.items():
            self.assertEqual(recorded["headers"][name.lower()], value, name)
        self.assertNotIn("x-private", recorded["headers"])

    async def test_lockstep(self):
        await self.start_proxy()
        await self.check_lockstep(self.port)

    async def test_fragmented(self):
        await self.start_proxy("--max-read-chunk-bytes", "1")
        self.check_fragmented(self.stream_events(await self.chat("fragmented", seed=42)))

    async def test_large_stream(self):
        await self.start_proxy("--max-read-chunk-bytes", "1024")
        self.check_large(await self.chat("large_stream", timeout=30))

    async def test_multiline_data(self):
        await self.start_proxy("--max-read-chunk-bytes", "1")
        self.check_multiline(self.stream_events(await self.chat("multiline_data")))

    async def test_close_delimited(self):
        await self.start_proxy()
        frames = self.stream_events(await self.chat("close_delimited"))
        self.assertEqual(contents(frames), ["close-", "delimited"])

    async def test_trailing_incomplete(self):
        await self.start_proxy()
        frames = self.stream_events(await self.chat("trailing_incomplete"), done=False)
        self.assertEqual(contents(frames), ["complete-first"])

    async def test_midstream_abort(self):
        await self.start_proxy()
        frames = self.stream_events(await self.chat("midstream_abort"), complete=False, done=False)
        self.assertEqual(contents(frames), ["partial-0", "partial-1"])

    async def check_client_limits(self, *, header):
        limit = 1024
        flag = "--max-request-header-bytes" if header else "--max-request-bytes"
        await self.start_proxy(flag, str(limit))
        for size in (limit - 1, limit, limit + 1):
            with self.subTest(size=size):
                self.mock.requests.clear()
                body = chat_body()
                if header:
                    raw = request(self.port, body, header_bytes=size)
                    self.assertEqual(raw.index(b"\r\n\r\n") + 4, size)
                else:
                    body = body.ljust(size, b" ")
                    self.assertEqual(len(body), size)
                    raw = request(self.port, body)
                response = await exchange(self.port, raw)
                if size <= limit:
                    self.stream_events(response)
                    recorded, = self.mock.requests
                    self.assertEqual(recorded.body, body)
                else:
                    self.assertIn(response.status, (431, 400) if header else (413,))
                    self.assert_json(response, response.status)
                    self.assertFalse(self.mock.requests)

    async def test_request_header_limit(self):
        await self.check_client_limits(header=True)

    async def test_request_body_limit(self):
        await self.check_client_limits(header=False)

    async def test_expect_continue(self):
        await self.start_proxy()
        # Advertise a body but keep the write side open without sending any of it.
        raw = request(self.port, b"", headers={"Content-Length": "100", "Expect": "100-continue"})
        self.assert_json(await exchange(self.port, raw, timeout=2), 417)
        self.assertFalse(self.mock.requests)

    async def test_upstream_header_limit(self):
        limit = 2048
        await self.start_proxy("--max-upstream-header-bytes", str(limit))
        for size in (limit - 1, limit, limit + 1):
            with self.subTest(size=size):
                response = await self.chat("oversized_header", header_bytes=size, fragmented=True)
                if size <= limit:
                    self.assertEqual(contents(self.stream_events(response)), ["header-ok"])
                else:
                    self.assert_json(response, 502)

    async def test_event_limit(self):
        limit = 1024
        await self.start_proxy("--max-sse-event-bytes", str(limit))
        for size in (limit - 1, limit, limit + 1):
            with self.subTest(size=size):
                response = await self.chat("oversized_event", event_bytes=size, terminate=True)
                if size <= limit:
                    frame, = self.stream_events(response)
                    self.assertEqual(len(frame), size)
                    self.assertEqual(event_json(frame), {"pad": "x" * (size - 18)})
                else:
                    self.assertEqual(self.stream_events(response, complete=False, done=False), [])

    async def test_unterminated_oversized_event(self):
        await self.start_proxy()
        for count in (0, 1):
            with self.subTest(prefix_events=count):
                response = await self.chat("oversized_event", prefix_events=count)
                frames = self.stream_events(response, complete=False, done=False)
                self.assertEqual(contents(frames), ["prefix-0"] * count)

    def assert_relay(self, response, status, body, media_type="application/json"):
        self.assertEqual(response.status, status)
        self.assertEqual(response.headers["connection"].lower(), "close")
        self.assertEqual(response.headers["content-type"], media_type)
        self.assertEqual(response.headers["content-length"], str(len(body)))
        self.assertNotIn("transfer-encoding", response.headers)
        self.assertNotIn("x-upstream-internal", response.headers)
        self.assertEqual(response.body, body)

    async def test_error_relay(self):
        await self.start_proxy()
        for status, name, value in (
            (401, "www-authenticate", 'Bearer realm="fluxgate", error="invalid_token"'),
            (429, "retry-after", "30"),
        ):
            with self.subTest(status=status):
                response = await self.chat("upstream_error", status=status)
                body = (f'{{"error":{{"message":"mock upstream error {status}",'
                        f'"type":"upstream_error","code":{status}}}}}').encode()
                self.assert_relay(response, status, body)
                self.assertEqual(response.headers[name], value)

    async def test_error_body_limit(self):
        limit = 1024
        await self.start_proxy("--max-error-body-bytes", str(limit))
        for chunked in (False, True):
            for size in (limit - 1, limit, limit + 1):
                with self.subTest(size=size, chunked=chunked):
                    response = await self.chat("upstream_error", status=500,
                                               error_body_bytes=size, chunked=chunked)
                    if size <= limit:
                        prefix = b'{"error":{"message":"mock upstream error 500","pad":"'
                        body = prefix.ljust(size - 3, b"x") + b'"}}'
                        self.assert_relay(response, 500, body)
                    else:
                        self.assert_json(response, 502)

    async def test_oversized_and_truncated_errors(self):
        await self.start_proxy()
        raw = request(self.port, b'{"model":"mock-error-oversized","stream":true}')
        self.assert_json(await exchange(self.port, raw), 502)
        for chunked in (False, True):
            with self.subTest(chunked=chunked):
                response = await self.chat("upstream_error", truncate_body=True, chunked=chunked)
                self.assert_json(response, 502)

    async def test_informational_103(self):
        await self.start_proxy()
        for count in (1, 4, 5):
            with self.subTest(interim_count=count):
                response = await self.chat("informational_103", interim_count=count)
                if count <= 4:
                    self.assertEqual(contents(self.stream_events(response)), ["after-", "interim"])
                    self.assertNotIn("link", response.headers)
                else:
                    self.assert_json(response, 502)

    async def test_content_encoding(self):
        await self.start_proxy()
        self.assert_json(await self.chat("bad_encoding", content_encoding="gzip"), 502)
        response = await self.chat("bad_encoding", content_encoding="IDENTITY")
        self.assertEqual(contents(self.stream_events(response)), ["encoded-stream"])

    async def test_content_type(self):
        await self.start_proxy()
        self.assert_relay(await self.chat("bad_content_type"), 200,
                          b'{"status":"not-sse"}', "text/event-stream-invalid")
        frames = self.stream_events(await self.chat("basic", content_type=MIXED_TYPE))
        self.assertEqual(contents(frames[:-1]), ["", "Hello", ", ", "FluxGate!"])
        self.assertEqual(choice(frames[-1])["finish_reason"], "stop")

    async def test_unreachable_upstream(self):
        # Hold this port without listening so another process cannot claim it.
        with socket.socket() as closed:
            closed.bind((HOST, 0))
            await self.start_proxy(upstream=f"{HOST}:{closed.getsockname()[1]}")
            error = self.assert_json(await self.chat(), 502)["error"]
            self.assertEqual(error["type"], "gateway_error")
            self.assertIsInstance(error["message"], str)
            self.assertTrue(error["message"].strip())

    async def test_openai_sdk(self):
        try:
            import openai
        except ImportError as exc:
            if exc.name != "openai":
                raise
            self.skipTest("openai is not installed")

        await self.start_proxy()
        await self.control("next_scenario", {"scenario": "basic"})

        def consume():
            with openai.OpenAI(base_url=f"http://{HOST}:{self.port}/v1", api_key="test",
                               timeout=5, max_retries=0) as client:
                stream = client.chat.completions.create(
                    model="mock-openai", messages=[{"role": "user", "content": "hi"}], stream=True
                )
                return [chunk.choices[0] for chunk in stream]

        # Keep the mock's event loop running while using the synchronous SDK.
        choices = await asyncio.wait_for(asyncio.to_thread(consume), 10)
        self.assertEqual(choices[0].delta.role, "assistant")
        self.assertEqual("".join(c.delta.content or "" for c in choices), "Hello, FluxGate!")
        self.assertEqual(choices[-1].finish_reason, "stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--fluxgate-bin", default=FLUXGATE_BIN)
    parser.add_argument("--self-test-helpers", action="store_true")
    options, remaining = parser.parse_known_args()
    FLUXGATE_BIN = options.fluxgate_bin
    if not (options.self_test_helpers or FLUXGATE_BIN or "-h" in remaining or "--help" in remaining):
        parser.error("provide --fluxgate-bin PATH, FLUXGATE_BIN or --self-test-helpers")
    suites = ["WireHelperTests"] if options.self_test_helpers else ["CliTests", "StreamingProxyTests"]
    unittest.main(argv=[sys.argv[0], *remaining], defaultTest=suites)
