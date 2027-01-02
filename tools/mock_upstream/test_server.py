"""Self-tests for tools/mock_upstream/server.py over raw TCP sockets."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.mock_upstream.server import (  # noqa: E402
    LockstepGate,
    MockUpstreamServer,
    build_fragmented_http_chunks,
    build_fragmented_wire_writes,
)

LOCKSTEP_CHUNK_ID_RE = re.compile(r"\Achatcmpl-lockstep-g([0-9]+)-([0-9]+)\Z")


def parse_lockstep_chunk_id(chunk_id: str) -> tuple[int, int]:
    match = LOCKSTEP_CHUNK_ID_RE.match(chunk_id)
    if match is None:
        raise AssertionError(f"unexpected lockstep chunk id: {chunk_id!r}")
    return int(match.group(1)), int(match.group(2))


async def send_raw_bytes(
    host: str, port: int, payload: bytes, *, timeout_s: float = 10.0
) -> bytes:
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=timeout_s
    )
    try:
        writer.write(payload)
        await asyncio.wait_for(writer.drain(), timeout=timeout_s)

        chunks: list[bytes] = []
        deadline = time.monotonic() + timeout_s
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("timed out reading raw HTTP response")
            data = await asyncio.wait_for(reader.read(65536), timeout=remaining)
            if not data:
                break
            chunks.append(data)
        return b"".join(chunks)
    finally:
        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
        except (asyncio.TimeoutError, OSError):
            if writer.transport is not None:
                writer.transport.abort()


async def raw_request(
    host: str,
    port: int,
    method: str,
    target: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
    chunked_body: bool = False,
    timeout_s: float = 10.0,
) -> bytes:
    hdrs = {"Host": f"{host}:{port}", "Connection": "close"}
    if headers:
        hdrs.update(headers)
    if chunked_body:
        hdrs["Transfer-Encoding"] = "chunked"
    elif body or method == "POST":
        hdrs.setdefault("Content-Length", str(len(body)))

    head = f"{method} {target} HTTP/1.1\r\n" + "".join(
        f"{k}: {v}\r\n" for k, v in hdrs.items()
    )
    raw_req = (head + "\r\n").encode("ascii")
    if chunked_body:
        if body:
            raw_req += f"{len(body):x}\r\n".encode("ascii") + body + b"\r\n"
        raw_req += b"0\r\n\r\n"
    else:
        raw_req += body
    return await send_raw_bytes(host, port, raw_req, timeout_s=timeout_s)


def split_http_response(raw: bytes) -> tuple[int, dict[str, str], bytes, bytes]:
    """Return (status_code, lower_headers, raw_header_block, body_bytes)."""
    idx = raw.find(b"\r\n\r\n")
    if idx == -1:
        raise AssertionError(f"missing HTTP header terminator in {raw[:120]!r}")
    raw_head = raw[: idx + 4]
    body = raw[idx + 4 :]
    lines = raw_head[:-4].split(b"\r\n")
    status_parts = lines[0].decode("latin-1").split(" ", 2)
    status_code = int(status_parts[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, val = line.split(b":", 1)
        headers[name.decode("latin-1").strip().lower()] = val.decode("latin-1").strip()
    return status_code, headers, raw_head, body


def decode_chunked_chunks(raw_body: bytes) -> tuple[list[bytes], bool]:
    """Decode HTTP/1.1 chunked body strictly.

    Returns (list_of_chunk_payloads, exact_complete_framing).
    Rejects trailing garbage after the terminating `0\\r\\n\\r\\n` chunk.
    """
    pos = 0
    chunks: list[bytes] = []
    n = len(raw_body)
    while pos < n:
        crlf = raw_body.find(b"\r\n", pos)
        if crlf == -1:
            return chunks, False
        size_token = raw_body[pos:crlf].split(b";", 1)[0].strip()
        size = int(size_token, 16)
        pos = crlf + 2
        if size == 0:
            if raw_body[pos : pos + 2] == b"\r\n":
                end_pos = pos + 2
                if end_pos != n:
                    raise AssertionError(
                        f"trailing garbage after terminating chunk: {raw_body[end_pos:]!r}"
                    )
                return chunks, True
            trailer_end = raw_body.find(b"\r\n\r\n", pos)
            if trailer_end == -1:
                return chunks, False
            end_pos = trailer_end + 4
            if end_pos != n:
                raise AssertionError(
                    f"trailing garbage after chunked trailers: {raw_body[end_pos:]!r}"
                )
            return chunks, True
        if pos + size + 2 > n:
            chunks.append(raw_body[pos : min(n, pos + size)])
            return chunks, False
        chunks.append(raw_body[pos : pos + size])
        if raw_body[pos + size : pos + size + 2] != b"\r\n":
            raise AssertionError("missing CRLF after chunk payload")
        pos += size + 2
    return chunks, False


def decode_chunked_body(raw_body: bytes) -> tuple[bytes, bool]:
    chunks, complete = decode_chunked_chunks(raw_body)
    return b"".join(chunks), complete


class _IncrementalChunkClient:
    """Raw HTTP/1.1 streaming test client with bounded reads."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer
        self.buf = bytearray()

    async def read_until(self, marker: bytes, *, timeout_s: float = 2.0) -> bytes:
        deadline = time.monotonic() + timeout_s
        while True:
            idx = self.buf.find(marker)
            if idx != -1:
                end = idx + len(marker)
                out = bytes(self.buf[:end])
                del self.buf[:end]
                return out
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("timed out waiting for marker")
            chunk = await asyncio.wait_for(self.reader.read(4096), timeout=remaining)
            if not chunk:
                raise EOFError("unexpected EOF")
            self.buf.extend(chunk)

    async def read_one_http_chunk(self, *, timeout_s: float = 2.0) -> bytes:
        size_line = await self.read_until(b"\r\n", timeout_s=timeout_s)
        size = int(size_line[:-2].strip(), 16)
        if size == 0:
            await self.read_until(b"\r\n", timeout_s=timeout_s)
            return b""
        deadline = time.monotonic() + timeout_s
        while len(self.buf) < size + 2:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("timed out reading chunk payload")
            chunk = await asyncio.wait_for(self.reader.read(4096), timeout=remaining)
            if not chunk:
                raise EOFError("truncated chunk")
            self.buf.extend(chunk)
        payload = bytes(self.buf[:size])
        if bytes(self.buf[size : size + 2]) != b"\r\n":
            raise AssertionError("missing CRLF after chunk payload")
        del self.buf[: size + 2]
        return payload

    async def close(self) -> None:
        self.writer.close()
        try:
            await asyncio.wait_for(self.writer.wait_closed(), timeout=1.0)
        except (asyncio.TimeoutError, OSError):
            if self.writer.transport is not None:
                self.writer.transport.abort()


class MockUpstreamServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.server = MockUpstreamServer(host="127.0.0.1", port=0)
        await self.server.start()
        self.host = self.server.host
        self.port = self.server.port

    async def asyncTearDown(self) -> None:
        await self.server.stop()

    async def _open_lockstep(
        self, gate_id: str, *, events: int = 3, step_timeout_ms: float = 2000.0
    ) -> _IncrementalChunkClient:
        r, w = await asyncio.open_connection(self.host, self.port)
        c = _IncrementalChunkClient(r, w)
        body = json.dumps(
            {
                "model": "mock-lockstep",
                "mock": {
                    "lockstep_id": gate_id,
                    "events": events,
                    "step_timeout_ms": step_timeout_ms,
                },
            }
        ).encode("utf-8")
        w.write(
            (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: {self.host}:{self.port}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
            + body
        )
        await w.drain()
        return c

    async def test_healthz_and_routing_errors(self) -> None:
        raw = await raw_request(self.host, self.port, "GET", "/healthz")
        status, headers, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-type"], "application/json")
        self.assertEqual(json.loads(body), {"status": "ok"})

        status405, _, _, _ = split_http_response(
            await raw_request(self.host, self.port, "GET", "/v1/chat/completions")
        )
        self.assertEqual(status405, 405)

        status404, _, _, _ = split_http_response(
            await raw_request(self.host, self.port, "GET", "/does-not-exist")
        )
        self.assertEqual(status404, 404)

    async def test_malformed_http_requests_rejected_strictly(self) -> None:
        malformed_cases = [
            # Signed Content-Length
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: +2\r\n\r\n{}",
            # Whitespace before header colon (RFC 9112 §5.1)
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length : 2\r\n\r\n{}",
            # Bare LF inside header field name or value
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nX-Bad\n: 1\r\n\r\n",
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: 2\n\r\n\r\n{}",
            # Unknown transfer coding
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: notchunked\r\n\r\n",
            # Conflicting Transfer-Encoding and Content-Length
            (
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
            ),
            # Conflicting Content-Length values
            (
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 2\r\nContent-Length: 3\r\n\r\n{}"
            ),
            # Negative chunk size
            (
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n-1\r\n0\r\n\r\n"
            ),
            # Leading whitespace in chunk size (RFC 9112 §7.1.1)
            (
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n 2\r\n{}\r\n0\r\n\r\n"
            ),
            # Bare LF in chunk size
            (
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n2\n\r\n{}\r\n0\r\n\r\n"
            ),
        ]
        for payload in malformed_cases:
            raw = await send_raw_bytes(self.host, self.port, payload, timeout_s=3.0)
            status, _, _, _ = split_http_response(raw)
            self.assertEqual(status, 400, f"expected 400 for {payload!r}, got {status}")

    async def test_malformed_control_and_parameter_payloads_return_400(self) -> None:
        bad_ack_bodies = [
            b"[]",
            b'{"seq": null, "generation": 1}',
            b'{"seq": true, "generation": 1}',
            b'{"seq": -1, "generation": 1}',
            b'{"seq": "0", "generation": 1}',
            b'{"seq": 0}',  # missing generation
            b'{"seq": 0, "generation": "1"}',  # string generation in JSON
            b'{"seq": 0, "generation": 0}',  # generation < 1
            b'{"id": 123, "seq": 0, "generation": 1}',
            b"{invalid json",
        ]
        for body in bad_ack_bodies:
            raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/_control/lockstep/ack",
                headers={"Content-Type": "application/json"},
                body=body,
            )
            status, _, _, resp_body = split_http_response(raw)
            self.assertEqual(status, 400, f"expected 400 for {body!r}, got {raw!r}")
            self.assertIn("error", json.loads(resp_body))

        # Empty body and empty JSON object for /_control/next_scenario must return 400.
        for bad_ns in (b"", b"{}", b"[]"):
            raw_ns = await raw_request(
                self.host,
                self.port,
                "POST",
                "/_control/next_scenario",
                headers={"Content-Type": "application/json"},
                body=bad_ns,
            )
            st_ns, _, _, _ = split_http_response(raw_ns)
            self.assertEqual(st_ns, 400, f"expected 400 for next_scenario={bad_ns!r}")

        # Non-finite floats, 401-digit integer timeout OverflowError, and out-of-range mock-error-XXX.
        bad_scenario_requests = [
            (
                {"X-Mock-Scenario": "fragmented", "X-Mock-Delay-Ms": "nan"},
                b"{}",
            ),
            (
                {"X-Mock-Scenario": "fragmented", "X-Mock-Delay-Ms": "inf"},
                b"{}",
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {
                        "model": "mock-lockstep",
                        "mock": {"step_timeout_ms": 10**400},
                    }
                ).encode("utf-8"),
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps({"model": "mock-error-200"}).encode("utf-8"),
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps({"model": "mock-error-999"}).encode("utf-8"),
            ),
            # Huge allocation size parameters must return pre-commit 400 (NB6).
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {
                        "model": "mock-error-500",
                        "mock": {"error_body_bytes": 10**400},
                    }
                ).encode("utf-8"),
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {
                        "model": "mock-large-stream",
                        "mock": {"event_payload_bytes": 10**400},
                    }
                ).encode("utf-8"),
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {
                        "model": "mock-oversized-header",
                        "mock": {"header_bytes": 10**400},
                    }
                ).encode("utf-8"),
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {
                        "model": "mock-oversized-event",
                        "mock": {"event_bytes": 10**400},
                    }
                ).encode("utf-8"),
            ),
        ]
        for hdrs, body in bad_scenario_requests:
            raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers=hdrs,
                body=body,
            )
            st, _, _, resp_body = split_http_response(raw)
            self.assertEqual(st, 400, f"expected 400 for {hdrs!r}/{body[:60]!r}, got {st}")
            self.assertIn("error", json.loads(resp_body))

    async def test_basic_openai_stream_and_request_recording(self) -> None:
        req_body = json.dumps(
            {
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            }
        ).encode("utf-8")
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer sk-test",
            },
            body=req_body,
            chunked_body=True,
        )
        status, headers, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-type"], "text/event-stream; charset=utf-8")
        self.assertEqual(headers["transfer-encoding"], "chunked")

        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        events = [e for e in decoded.decode("utf-8").split("\n\n") if e]
        self.assertEqual(events[-1], "data: [DONE]")
        content = "".join(
            json.loads(e.removeprefix("data: "))["choices"][0]["delta"].get("content", "")
            for e in events[:-1]
        )
        self.assertEqual(content, "Hello, FluxGate!")

        rec_raw = await raw_request(self.host, self.port, "GET", "/_control/requests")
        rec_status, _, _, rec_body = split_http_response(rec_raw)
        self.assertEqual(rec_status, 200)
        recorded = json.loads(rec_body)["requests"]
        self.assertEqual(len(recorded), 1)
        self.assertEqual(recorded[0]["headers"]["authorization"], "Bearer sk-test")
        self.assertEqual(json.loads(recorded[0]["body_utf8"])["model"], "gpt-4o-mini")

    async def test_proxy_safe_body_mock_and_next_scenario_override_consumption(self) -> None:
        # Control via JSON body `mock` object (survives FluxGate header filtering).
        body_payload = json.dumps(
            {
                "model": "mock-oversized-header",
                "mock": {"header_bytes": 512, "fragmented": False},
            }
        ).encode("utf-8")
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=body_payload,
        )
        st, _, raw_head, body = split_http_response(raw)
        self.assertEqual(st, 200)
        self.assertEqual(len(raw_head), 512)
        _, complete = decode_chunked_body(body)
        self.assertTrue(complete)

        # Queued override is consumed by a malformed `mock: []` request (does NOT leak to next).
        q_raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/_control/next_scenario",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"scenario": "upstream_error", "status": 429}).encode("utf-8"),
        )
        self.assertEqual(split_http_response(q_raw)[0], 200)

        bad_req = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=b'{"mock": []}',
        )
        self.assertEqual(split_http_response(bad_req)[0], 400)

        # Subsequent normal request must get basic 200 SSE, NOT the stale 429 override.
        normal_raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"model": "gpt-4o-mini", "stream": True}).encode("utf-8"),
        )
        self.assertEqual(split_http_response(normal_raw)[0], 200)

        # Normal next_scenario override for unmodified OpenAI SDK payloads.
        q_raw2 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/_control/next_scenario",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {"scenario": "upstream_error", "status": 429, "retry_after": "77"}
            ).encode("utf-8"),
        )
        self.assertEqual(split_http_response(q_raw2)[0], 200)

        sdk_raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"model": "gpt-4o-mini", "stream": True}).encode("utf-8"),
        )
        sdk_st, sdk_hdrs, _, _ = split_http_response(sdk_raw)
        self.assertEqual(sdk_st, 429)
        self.assertEqual(sdk_hdrs["retry-after"], "77")

    async def test_lockstep_blocks_until_ack_and_completes(self) -> None:
        gate_id = "gate-complete"

        # Pre-ACK before any active stream MUST be rejected (B1).
        pre_ack = await raw_request(
            self.host,
            self.port,
            "POST",
            "/_control/lockstep/ack",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"id": gate_id, "generation": 1, "seq": 0}).encode("utf-8"),
        )
        self.assertEqual(split_http_response(pre_ack)[0], 409)

        client = await self._open_lockstep(gate_id, events=5, step_timeout_ms=2000.0)
        try:
            header_block = await client.read_until(b"\r\n\r\n")
            self.assertTrue(header_block.startswith(b"HTTP/1.1 200 OK\r\n"))

            stream_gen: int | None = None
            for seq in range(5):
                payload = await client.read_one_http_chunk()
                text = payload.decode("utf-8")
                self.assertTrue(text.startswith("data: ") and text.endswith("\n\n"))
                parsed = json.loads(text[len("data: ") : -2])
                gen, chunk_seq = parse_lockstep_chunk_id(parsed["id"])
                if stream_gen is None:
                    stream_gen = gen
                else:
                    self.assertEqual(gen, stream_gen)
                self.assertEqual(chunk_seq, seq)
                self.assertEqual(
                    parsed["choices"][0]["delta"]["content"], f"lockstep-{seq}"
                )

                # ACKing future unsent sequence seq+1 MUST be rejected (B1).
                future_ack = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/lockstep/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps(
                        {"id": gate_id, "generation": stream_gen, "seq": seq + 1}
                    ).encode("utf-8"),
                )
                self.assertEqual(split_http_response(future_ack)[0], 409)

                # Before acking seq, server MUST NOT send seq+1.
                self.assertEqual(len(client.buf), 0)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(client.reader.read(1), timeout=0.05)

                ack_raw = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/lockstep/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps(
                        {"id": gate_id, "generation": stream_gen, "seq": seq}
                    ).encode("utf-8"),
                )
                self.assertEqual(split_http_response(ack_raw)[0], 200)

            done_chunk = await client.read_one_http_chunk()
            self.assertEqual(done_chunk, b"data: [DONE]\n\n")
            eof_chunk = await client.read_one_http_chunk()
            self.assertEqual(eof_chunk, b"")

            status_raw = await raw_request(
                self.host, self.port, "GET", f"/_control/lockstep/status?id={gate_id}"
            )
            _, _, _, status_body = split_http_response(status_raw)
            st = json.loads(status_body)
            self.assertEqual(st["generation"], stream_gen)
            self.assertEqual(st["sent"], [0, 1, 2, 3, 4])
            self.assertEqual(st["acked"], [0, 1, 2, 3, 4])
            self.assertFalse(st["active"])
            self.assertFalse(st["abandoned"])
            self.assertFalse(st["timed_out"])
            self.assertTrue(st["completed"])
        finally:
            await client.close()

    async def test_lockstep_delayed_ack_rejected_across_disconnect_and_reset(self) -> None:
        # B1 regression: delayed ACK from stream A held 1 byte short across BOTH
        # disconnect and reset MUST NOT release stream B reusing the same gate ID.
        gate_id = "repeat"

        # Part 1: Delayed ACK across disconnect.
        c1 = await self._open_lockstep(gate_id, events=3, step_timeout_ms=2000.0)
        delayed_r: asyncio.StreamReader | None = None
        delayed_w: asyncio.StreamWriter | None = None
        c2: _IncrementalChunkClient | None = None
        try:
            self.assertTrue((await c1.read_until(b"\r\n\r\n")).startswith(b"HTTP/1.1 200"))
            ev0_a = await c1.read_one_http_chunk()
            parsed_a = json.loads(ev0_a.decode("utf-8")[len("data: ") : -2])
            gen_a, _ = parse_lockstep_chunk_id(parsed_a["id"])

            # Concurrent duplicate gate acquisition MUST return 409.
            dup_raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {"model": "mock-lockstep", "mock": {"lockstep_id": gate_id}}
                ).encode("utf-8"),
            )
            self.assertEqual(split_http_response(dup_raw)[0], 409)

            # Begin sending A's ACK request, holding the final body byte!
            ack_body_a = json.dumps(
                {"id": gate_id, "generation": gen_a, "seq": 0}
            ).encode("utf-8")
            ack_head_a = (
                f"POST /_control/lockstep/ack HTTP/1.1\r\n"
                f"Host: {self.host}:{self.port}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(ack_body_a)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
            delayed_r, delayed_w = await asyncio.open_connection(self.host, self.port)
            delayed_w.write(ack_head_a + ack_body_a[:-1])
            await delayed_w.drain()

            # Disconnect A and wait for A's gate to retire.
            await c1.close()
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if not self.server.get_lockstep_status(gate_id)["active"]:
                    break
                await asyncio.sleep(0.01)
            self.assertFalse(self.server.get_lockstep_status(gate_id)["active"])

            # Open stream B on the SAME gate_id and receive event 0 (strictly newer generation).
            c2 = await self._open_lockstep(gate_id, events=3, step_timeout_ms=2000.0)
            self.assertTrue((await c2.read_until(b"\r\n\r\n")).startswith(b"HTTP/1.1 200"))
            ev0_b = await c2.read_one_http_chunk()
            parsed_b = json.loads(ev0_b.decode("utf-8")[len("data: ") : -2])
            gen_b, _ = parse_lockstep_chunk_id(parsed_b["id"])
            self.assertGreater(gen_b, gen_a)

            # Complete A's delayed ACK: MUST return 409 Conflict and MUST NOT release B!
            delayed_w.write(ack_body_a[-1:])
            await delayed_w.drain()
            delayed_resp = await asyncio.wait_for(delayed_r.read(4096), timeout=2.0)
            self.assertEqual(split_http_response(delayed_resp)[0], 409)

            self.assertEqual(len(c2.buf), 0)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(c2.reader.read(1), timeout=0.06)

            # Part 2: Reset MUST actively abort owner B and still reject stale B ACKs on C!
            reset_raw = await raw_request(
                self.host,
                self.port,
                "POST",
                f"/_control/lockstep/reset?id={gate_id}",
            )
            self.assertEqual(split_http_response(reset_raw)[0], 200)

            # Owner B's connection MUST now observe EOF/reset (retired immediately).
            try:
                tail = await asyncio.wait_for(c2.reader.read(1024), timeout=1.0)
                self.assertEqual(tail, b"")
            except ConnectionResetError:
                pass
            await c2.close()
            c2 = None

            # Open stream C with same gate_id -> generation > gen_b; B's stale ACK returns 409.
            c3 = await self._open_lockstep(gate_id, events=2, step_timeout_ms=2000.0)
            try:
                self.assertTrue(
                    (await c3.read_until(b"\r\n\r\n")).startswith(b"HTTP/1.1 200")
                )
                ev0_c = await c3.read_one_http_chunk()
                parsed_c = json.loads(ev0_c.decode("utf-8")[len("data: ") : -2])
                gen_c, _ = parse_lockstep_chunk_id(parsed_c["id"])
                self.assertGreater(gen_c, gen_b)

                stale_b_ack = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/lockstep/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps(
                        {"id": gate_id, "generation": gen_b, "seq": 0}
                    ).encode("utf-8"),
                )
                self.assertEqual(split_http_response(stale_b_ack)[0], 409)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(c3.reader.read(1), timeout=0.06)
            finally:
                await c3.close()
        finally:
            await c1.close()
            if c2 is not None:
                await c2.close()
            if delayed_w is not None:
                delayed_w.close()
                await delayed_w.wait_closed()

    async def test_lockstep_simultaneous_eof_takes_precedence_over_ack(self) -> None:
        gate_id = "gate-eof-race"
        c = await self._open_lockstep(gate_id, events=1, step_timeout_ms=2000.0)
        try:
            self.assertTrue((await c.read_until(b"\r\n\r\n")).startswith(b"HTTP/1.1 200"))
            ev0 = await c.read_one_http_chunk()
            parsed = json.loads(ev0.decode("utf-8")[len("data: ") : -2])
            gen, _ = parse_lockstep_chunk_id(parsed["id"])

            # Half-close write side before/concurrently with ACK: server must see EOF.
            c.writer.write_eof()
            await asyncio.sleep(0.02)
            ack_raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/_control/lockstep/ack",
                headers={"Content-Type": "application/json"},
                body=json.dumps({"id": gate_id, "generation": gen, "seq": 0}).encode(
                    "utf-8"
                ),
            )
            self.assertEqual(split_http_response(ack_raw)[0], 409)
            rem = await asyncio.wait_for(c.reader.read(4096), timeout=1.0)
            self.assertNotIn(b"[DONE]", rem)
        finally:
            await c.close()

    async def test_lockstep_eof_during_ack_cleanup_aborts_without_advancing(self) -> None:
        # B4 deterministic unit regression: inject EOF strictly inside eof_task's
        # CancelledError cleanup (after ack_task has already won FIRST_COMPLETED).
        class _EofDuringCancelReader(asyncio.StreamReader):
            async def read(self, n: int = -1) -> bytes:
                try:
                    return await super().read(n)
                except asyncio.CancelledError:
                    self.feed_eof()
                    raise

        reader = _EofDuringCancelReader()
        gate = LockstepGate(generation=1, active=True)
        gate.register_sent(0)

        wait_task = asyncio.create_task(gate.wait_ack(0, 2.0, reader))
        await asyncio.sleep(0)  # Let wait_ack start both ack_task and eof_task.
        gate.ack(0, 1)

        outcome = await asyncio.wait_for(wait_task, timeout=1.0)
        self.assertTrue(reader.at_eof())
        self.assertEqual(outcome, "disconnected")
        self.assertTrue(gate.abandoned)

        # B4 real TCP regression: send ACK via HTTP, yield 5 loop ticks, then write_eof
        # on both 1-event and 2-event streams (Codex reproduction ordering).
        for events in (1, 2):
            saw_abandoned = 0
            for trial in range(10):
                gate_id = f"gate-cleanup-eof-{events}-{trial}"
                c = await self._open_lockstep(gate_id, events=events, step_timeout_ms=2000.0)
                try:
                    self.assertTrue(
                        (await c.read_until(b"\r\n\r\n")).startswith(b"HTTP/1.1 200")
                    )
                    ev0 = await c.read_one_http_chunk()
                    parsed = json.loads(ev0.decode("utf-8")[len("data: ") : -2])
                    gen, _ = parse_lockstep_chunk_id(parsed["id"])

                    ack_task = asyncio.create_task(
                        raw_request(
                            self.host,
                            self.port,
                            "POST",
                            "/_control/lockstep/ack",
                            headers={"Content-Type": "application/json"},
                            body=json.dumps(
                                {"id": gate_id, "generation": gen, "seq": 0}
                            ).encode("utf-8"),
                        )
                    )
                    for _ in range(5):
                        await asyncio.sleep(0)
                    c.writer.write_eof()
                    await ack_task
                    rem = await asyncio.wait_for(c.reader.read(4096), timeout=1.0)
                    st = self.server.get_lockstep_status(gate_id)
                    if st["abandoned"]:
                        saw_abandoned += 1
                        self.assertNotIn(b"[DONE]", rem)
                        self.assertNotIn(b"lockstep-1", rem)
                        self.assertFalse(st["completed"])
                    else:
                        self.assertTrue(st["completed"])
                finally:
                    await c.close()
            self.assertGreater(
                saw_abandoned,
                0,
                f"expected EOF-during-cleanup to abort at least one {events}-event trial",
            )

    async def test_lockstep_timeout_aborts_without_final_chunk(self) -> None:
        gate_id = "gate-timeout"
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "lockstep",
                "X-Mock-Lockstep-Id": gate_id,
                "X-Mock-Events": "3",
                "X-Mock-Step-Timeout-Ms": "80",
            },
            body=b"{}",
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertFalse(complete)
        self.assertIn(b"lockstep-0", decoded)
        self.assertNotIn(b"lockstep-1", decoded)
        self.assertNotIn(b"[DONE]", decoded)

        st = self.server.get_lockstep_status(gate_id)
        self.assertFalse(st["active"])
        self.assertTrue(st["timed_out"])
        self.assertFalse(st["completed"])

    async def test_fragmented_guarantees_utf8_and_delimiter_splits(self) -> None:
        for req_headers, req_body in (
            (
                {
                    "X-Mock-Scenario": "fragmented",
                    "X-Mock-Seed": "42",
                    "X-Mock-Delay-Ms": "0",
                },
                b"{}",
            ),
            (
                {"Content-Type": "application/json"},
                json.dumps(
                    {"model": "mock-fragmented", "mock": {"seed": 42, "delay_ms": 0}}
                ).encode("utf-8"),
            ),
        ):
            raw1 = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers=req_headers,
                body=req_body,
            )
            raw2 = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers=req_headers,
                body=req_body,
            )
            self.assertEqual(raw1, raw2)

            status, _, _, body = split_http_response(raw1)
            self.assertEqual(status, 200)
            http_chunks, complete = decode_chunked_chunks(body)
            self.assertTrue(complete)

            has_split_utf8 = False
            for chunk in http_chunks:
                try:
                    chunk.decode("utf-8")
                except UnicodeDecodeError:
                    has_split_utf8 = True
                    break
            self.assertTrue(has_split_utf8, "expected multi-byte UTF-8 split across HTTP chunks")

            self.assertFalse(
                any(b"\r\r" in c for c in http_chunks),
                "expected \\r\\r to be split across HTTP chunks",
            )
            decoded = b"".join(http_chunks)
            self.assertIn(b"\r\r", decoded)
            self.assertIn(b"\r\n\r\n", decoded)
            self.assertIn(b"\n\n", decoded)

            text = decoded.decode("utf-8")
            normalized = text.replace("\r\n", "\n").replace("\r", "\n")
            events = [e for e in normalized.split("\n\n") if e]
            self.assertEqual(events[-1], "data: [DONE]")
            reassembled = "".join(
                json.loads(ev.removeprefix("data: "))["choices"][0]["delta"].get("content", "")
                for ev in events[:-1]
            )
            self.assertEqual(reassembled, "café-αβγ-你好世界-🚀🎉-done")

        http_payloads, mandatory_sse_cuts = build_fragmented_http_chunks(
            "mock-fragmented", seed=42
        )
        self.assertGreater(len(http_payloads), 10)
        chunk_boundaries: set[int] = set()
        acc = 0
        for p in http_payloads:
            acc += len(p)
            chunk_boundaries.add(acc)
        self.assertTrue(mandatory_sse_cuts.issubset(chunk_boundaries))

        headers = MockUpstreamServer._sse_chunked_headers()
        wire_writes = build_fragmented_wire_writes(
            headers,
            "mock-fragmented",
            seed=42,
            min_chunk=1,
            max_chunk=7,
        )
        self.assertTrue(all(1 <= len(w) <= 7 for w in wire_writes))
        wire_boundaries: set[int] = set()
        w_acc = 0
        for w in wire_writes:
            w_acc += len(w)
            wire_boundaries.add(w_acc)
        self.assertIn(5, wire_boundaries)
        self.assertIn(len(headers) - 2, wire_boundaries)
        self.assertIn(w_acc - 3, wire_boundaries)

        cr_chunk_idx = next(
            i
            for i in range(len(http_payloads) - 1)
            if http_payloads[i].endswith(b"\r") and http_payloads[i + 1].startswith(b"\r")
        )
        self.assertGreaterEqual(cr_chunk_idx, 0)

        reader, writer = await asyncio.open_connection(self.host, self.port)
        try:
            req = (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: {self.host}:{self.port}\r\n"
                f"Content-Length: 2\r\n"
                f"X-Mock-Scenario: fragmented\r\n"
                f"X-Mock-Seed: 42\r\n"
                f"X-Mock-Delay-Ms: 0.2\r\n"
                f"Connection: close\r\n\r\n{{}}"
            ).encode("ascii")
            writer.write(req)
            await writer.drain()
            read_count = 0
            while await asyncio.wait_for(reader.read(4096), timeout=5.0):
                read_count += 1
            self.assertGreater(read_count, 10)
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_large_stream_exceeds_8_mib_and_every_event_valid(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "large_stream"},
            body=b"{}",
            timeout_s=15.0,
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertGreater(len(decoded), 8 * 1024 * 1024)

        raw_events = decoded.split(b"\n\n")
        self.assertEqual(raw_events[-1], b"")
        raw_events = raw_events[:-1]
        self.assertEqual(raw_events[-1], b"data: [DONE]")

        data_events = raw_events[:-1]
        self.assertGreater(len(data_events), 1000)
        for seq, ev in enumerate(data_events):
            self.assertLessEqual(len(ev) + 2, 8192)
            self.assertTrue(ev.startswith(b"data: "))
            parsed = json.loads(ev[len(b"data: ") :].decode("utf-8"))
            content = parsed["choices"][0]["delta"]["content"]
            self.assertTrue(
                content.startswith(f"seq={seq:06d}:"),
                f"sequence break at {seq}: {content[:32]!r}",
            )

    async def test_multiline_data(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "multiline_data"},
            body=b"{}",
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertIn(b": keep-alive comment\r\n\r\n", decoded)
        self.assertIn(b"event: message\n", decoded)
        self.assertIn(b"id: 42\r\n", decoded)
        self.assertIn(b"data: line-one\r\n", decoded)
        self.assertIn(b"data: line-two\n", decoded)
        self.assertIn(b"data: line-three\r", decoded)
        self.assertIn(b"cr-terminated", decoded)
        self.assertIn(b"\r\r", decoded)
        self.assertTrue(decoded.endswith(b"data: [DONE]\n\n"))

    async def test_oversized_event_completes_http_framing_independently(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"model": "mock-oversized-event"}).encode("utf-8"),
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertEqual(len(decoded), 70000)
        self.assertTrue(decoded.startswith(b"data: "))
        self.assertNotIn(b"\n\n", decoded)
        self.assertNotIn(b"\r\r", decoded)
        self.assertNotIn(b"[DONE]", decoded)

        raw_prefixed = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {
                    "model": "mock-oversized-event",
                    "mock": {"prefix_events": 1, "event_bytes": 1024},
                }
            ).encode("utf-8"),
        )
        st_p, _, _, body_p = split_http_response(raw_prefixed)
        self.assertEqual(st_p, 200)
        dec_p, comp_p = decode_chunked_body(body_p)
        self.assertTrue(comp_p)
        self.assertIn(b"prefix-0", dec_p)
        self.assertNotIn(b"[DONE]", dec_p)

        for exact_size in (255, 256, 257):
            raw_b = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "mock-oversized-event",
                        "mock": {"event_bytes": exact_size, "terminate": True},
                    }
                ).encode("utf-8"),
            )
            st_b, _, _, body_b = split_http_response(raw_b)
            self.assertEqual(st_b, 200)
            dec_b, comp_b = decode_chunked_body(body_b)
            self.assertTrue(comp_b)
            self.assertTrue(dec_b.endswith(b"data: [DONE]\n\n"))
            first_event = dec_b[: -len(b"data: [DONE]\n\n")]
            self.assertEqual(len(first_event), exact_size)

    async def test_oversized_header_exact_raw_bytes_fragmented(self) -> None:
        for target in (511, 512, 513, 16383, 16384, 16385):
            raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "mock-oversized-header",
                        "mock": {
                            "header_bytes": target,
                            "fragmented": True,
                            "delay_ms": 0,
                        },
                    }
                ).encode("utf-8"),
            )
            status, _, raw_head, body = split_http_response(raw)
            self.assertEqual(status, 200)
            self.assertEqual(len(raw_head), target)
            decoded, complete = decode_chunked_body(body)
            self.assertTrue(complete)
            self.assertIn(b"header-ok", decoded)

    async def test_upstream_error_variants_and_truncation_edge_cases(self) -> None:
        raw_401 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            body=json.dumps({"model": "mock-error-401"}).encode("utf-8"),
        )
        st_401, hdr_401, _, body_401 = split_http_response(raw_401)
        self.assertEqual(st_401, 401)
        self.assertIn("Bearer", hdr_401["www-authenticate"])
        self.assertEqual(int(hdr_401["content-length"]), len(body_401))

        raw_429 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "upstream_error",
                "X-Mock-Status": "429",
                "X-Mock-Retry-After": "45",
            },
            body=b"{}",
        )
        st_429, hdr_429, _, _ = split_http_response(raw_429)
        self.assertEqual(st_429, 429)
        self.assertEqual(hdr_429["retry-after"], "45")

        raw_over = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            body=json.dumps({"model": "mock-error-oversized"}).encode("utf-8"),
        )
        st_over, hdr_over, _, body_over = split_http_response(raw_over)
        self.assertEqual(st_over, 500)
        self.assertEqual(len(body_over), 70000)
        self.assertEqual(int(hdr_over["content-length"]), 70000)
        self.assertIn("error", json.loads(body_over))

        # 1-byte truncated error body must send 0 bytes (< Content-Length: 1).
        raw_trunc_1 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "upstream_error",
                "X-Mock-Status": "500",
                "X-Mock-Error-Body-Bytes": "1",
                "X-Mock-Truncate-Body": "true",
            },
            body=b"{}",
        )
        st_t1, hdr_t1, _, body_t1 = split_http_response(raw_trunc_1)
        self.assertEqual(st_t1, 500)
        self.assertEqual(int(hdr_t1["content-length"]), 1)
        self.assertEqual(len(body_t1), 0)

        raw_trunc = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "upstream_error",
                "X-Mock-Status": "500",
                "X-Mock-Error-Body-Bytes": "500",
                "X-Mock-Truncate-Body": "true",
            },
            body=b"{}",
        )
        st_trunc, hdr_trunc, _, body_trunc = split_http_response(raw_trunc)
        self.assertEqual(st_trunc, 500)
        self.assertEqual(int(hdr_trunc["content-length"]), 500)
        self.assertLess(len(body_trunc), 500)

        # Zero-byte chunked truncated error must NOT emit a second HTTP response.
        raw_zero_chunked = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "upstream_error",
                "X-Mock-Status": "500",
                "X-Mock-Error-Body-Bytes": "0",
                "X-Mock-Chunked": "true",
                "X-Mock-Truncate-Body": "true",
            },
            body=b"{}",
        )
        st_zc, hdr_zc, _, body_zc = split_http_response(raw_zero_chunked)
        self.assertEqual(st_zc, 500)
        self.assertEqual(hdr_zc["transfer-encoding"], "chunked")
        self.assertEqual(body_zc, b"")
        self.assertNotIn(b"HTTP/1.1 400", raw_zero_chunked)

        # Zero-byte Content-Length cannot be truncated -> pre-commit 400.
        raw_zero_cl = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "upstream_error",
                "X-Mock-Status": "500",
                "X-Mock-Error-Body-Bytes": "0",
                "X-Mock-Truncate-Body": "true",
            },
            body=b"{}",
        )
        self.assertEqual(split_http_response(raw_zero_cl)[0], 400)

    async def test_informational_103_single_and_multiple(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "informational_103",
                "X-Mock-Interim-Count": "5",
            },
            body=b"{}",
        )
        cursor = raw
        for _ in range(5):
            st, hdrs, _, rest = split_http_response(cursor)
            self.assertEqual(st, 103)
            self.assertIn("link", hdrs)
            cursor = rest

        final_st, final_hdrs, _, final_body = split_http_response(cursor)
        self.assertEqual(final_st, 200)
        self.assertEqual(final_hdrs["content-type"], "text/event-stream; charset=utf-8")
        decoded, complete = decode_chunked_body(final_body)
        self.assertTrue(complete)
        self.assertIn(b"after-", decoded)
        self.assertIn(b"interim", decoded)
        self.assertIn(b"data: [DONE]", decoded)

    async def test_bad_encoding_and_bad_content_type(self) -> None:
        raw_enc = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "bad_encoding"},
            body=b"{}",
        )
        st_enc, hdr_enc, _, body_enc = split_http_response(raw_enc)
        self.assertEqual(st_enc, 200)
        self.assertEqual(hdr_enc["content-encoding"], "gzip")
        _, complete = decode_chunked_body(body_enc)
        self.assertTrue(complete)

        raw_ct = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "bad_content_type"},
            body=b"{}",
        )
        st_ct, hdr_ct, _, body_ct = split_http_response(raw_ct)
        self.assertEqual(st_ct, 200)
        self.assertEqual(hdr_ct["content-type"], "text/event-stream-invalid")
        self.assertEqual(json.loads(body_ct), {"status": "not-sse"})

    async def test_midstream_abort_has_exact_two_events_and_no_final_chunk(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={
                "X-Mock-Scenario": "midstream_abort",
                "X-Mock-Delay-Ms": "0",
            },
            body=b"{}",
        )
        status, headers, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        self.assertEqual(headers["transfer-encoding"], "chunked")
        decoded, complete = decode_chunked_body(body)
        self.assertFalse(complete)
        self.assertNotIn(b"[DONE]", decoded)

        raw_events = decoded.split(b"\n\n")
        self.assertEqual(raw_events[-1], b"")
        events = raw_events[:-1]
        self.assertEqual(len(events), 2)
        contents = [
            json.loads(ev.removeprefix(b"data: ").decode("utf-8"))["choices"][0]["delta"][
                "content"
            ]
            for ev in events
        ]
        self.assertEqual(contents, ["partial-0", "partial-1"])

    async def test_chunked_decoder_rejects_trailing_garbage(self) -> None:
        with self.assertRaises(AssertionError):
            decode_chunked_body(b"1\r\na\r\n0\r\n\r\nextra")

    async def test_close_delimited_and_trailing_incomplete(self) -> None:
        raw_close = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "close_delimited"},
            body=b"{}",
        )
        st_c, hdr_c, _, body_c = split_http_response(raw_close)
        self.assertEqual(st_c, 200)
        self.assertNotIn("transfer-encoding", hdr_c)
        self.assertNotIn("content-length", hdr_c)
        self.assertIn(b"close-", body_c)
        self.assertIn(b"delimited", body_c)
        self.assertTrue(body_c.endswith(b"data: [DONE]\n\n"))

        raw_trail = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "trailing_incomplete"},
            body=b"{}",
        )
        st_t, _, _, body_t = split_http_response(raw_trail)
        self.assertEqual(st_t, 200)
        dec_t, complete_t = decode_chunked_body(body_t)
        self.assertTrue(complete_t)
        self.assertIn(b"complete-first", dec_t)
        self.assertTrue(dec_t.endswith(b'data: {"truncated":true'))

    async def test_stop_race_on_immediate_accept_leaves_no_live_handlers(self) -> None:
        # B3 regression: open_connection immediately followed by stop() must finish
        # fast with zero active tasks/channels and reject subsequent /healthz on that socket.
        for _ in range(25):
            isolated = MockUpstreamServer(host="127.0.0.1", port=0)
            await isolated.start()
            reader, writer = await asyncio.open_connection(isolated.host, isolated.port)
            try:
                start_t = time.monotonic()
                await asyncio.wait_for(isolated.stop(), timeout=1.0)
                elapsed = time.monotonic() - start_t
                self.assertLess(elapsed, 0.5)
                self.assertEqual(len(isolated._active_tasks), 0)
                self.assertEqual(len(isolated._active_channels), 0)

                # Verify that socket cannot still be served after stop() returns.
                try:
                    writer.write(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    resp = await asyncio.wait_for(reader.read(1024), timeout=0.5)
                    self.assertEqual(resp, b"")
                except (ConnectionResetError, BrokenPipeError, OSError):
                    pass
            finally:
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
                except (asyncio.TimeoutError, OSError):
                    pass

    async def test_shutdown_under_stalled_reader_backpressure_does_not_hang(self) -> None:
        isolated = MockUpstreamServer(host="127.0.0.1", port=0)
        await isolated.start()

        stalled_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            stalled_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            stalled_sock.settimeout(2.0)

            def open_and_stall() -> bytes:
                stalled_sock.connect((isolated.host, isolated.port))
                body = json.dumps({"model": "mock-large-stream"}).encode("utf-8")
                req = (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {isolated.host}:{isolated.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii") + body
                stalled_sock.sendall(req)
                return stalled_sock.recv(17)

            first_bytes = await asyncio.wait_for(
                asyncio.to_thread(open_and_stall), timeout=3.0
            )
            self.assertTrue(first_bytes.startswith(b"HTTP/1.1 200 OK"))

            await asyncio.sleep(0.1)

            start_t = time.monotonic()
            await asyncio.wait_for(isolated.stop(), timeout=2.0)
            elapsed = time.monotonic() - start_t
            self.assertLess(elapsed, 2.0)
            self.assertEqual(len(isolated._active_tasks), 0)
            self.assertEqual(len(isolated._active_channels), 0)
        finally:
            stalled_sock.close()

    async def test_cli_subprocess_startup_and_stalled_sigterm_shutdown(self) -> None:
        server_script = REPO_ROOT / "tools" / "mock_upstream" / "server.py"
        with tempfile.TemporaryDirectory() as tmpdir:
            port_file = Path(tmpdir) / "port.txt"
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-B",
                    str(server_script),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "0",
                    "--port-file",
                    str(port_file),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            stalled_sock: socket.socket | None = None
            try:
                assert proc.stdout is not None
                line = await asyncio.wait_for(
                    asyncio.to_thread(proc.stdout.readline), timeout=5.0
                )
                self.assertTrue(
                    line.startswith("LISTENING 127.0.0.1:"),
                    f"unexpected startup line: {line!r}",
                )
                port = int(line.strip().rsplit(":", 1)[1])
                self.assertEqual(int(port_file.read_text(encoding="utf-8").strip()), port)

                raw = await raw_request("127.0.0.1", port, "GET", "/healthz")
                status, _, _, body = split_http_response(raw)
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body), {"status": "ok"})

                stalled_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                stalled_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                stalled_sock.connect(("127.0.0.1", port))
                req_body = json.dumps({"model": "mock-large-stream"}).encode("utf-8")
                stalled_sock.sendall(
                    (
                        f"POST /v1/chat/completions HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{port}\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(req_body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    + req_body
                )
                stalled_sock.settimeout(2.0)
                self.assertTrue(stalled_sock.recv(17).startswith(b"HTTP/1.1 200 OK"))
                await asyncio.sleep(0.1)

                proc.send_signal(signal.SIGTERM)
                exit_code = await asyncio.wait_for(
                    asyncio.to_thread(proc.wait), timeout=3.0
                )
                self.assertEqual(exit_code, 0)
            finally:
                if stalled_sock is not None:
                    stalled_sock.close()
                if proc.poll() is None:
                    proc.kill()
                    await asyncio.to_thread(proc.wait)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()

    async def _get_stats(self) -> dict[str, object]:
        raw = await raw_request(self.host, self.port, "GET", "/_control/stats")
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        return json.loads(body)

    async def _wait_stats(self, predicate, *, timeout_s: float = 2.0) -> dict[str, object]:
        deadline = time.monotonic() + timeout_s
        last: dict[str, object] = {}
        while time.monotonic() < deadline:
            last = await self._get_stats()
            if predicate(last):
                return last
            await asyncio.sleep(0.01)
        self.fail(f"stats predicate not satisfied within {timeout_s}s; last={last!r}")

    async def test_stats_excludes_control_and_healthz(self) -> None:
        stats0 = await self._get_stats()
        self.assertEqual(stats0["active_connections"], 0)
        self.assertEqual(stats0["total_connections"], 0)
        self.assertEqual(stats0["entered_streams"], 0)
        self.assertEqual(stats0["completed_streams"], 0)
        self.assertEqual(stats0["aborted_streams"], 0)
        self.assertEqual(stats0["burst_events_written"], 0)
        self.assertEqual(stats0["scenarios"], {})

        raw = await raw_request(self.host, self.port, "GET", "/healthz")
        self.assertEqual(split_http_response(raw)[0], 200)
        raw_req = await raw_request(self.host, self.port, "GET", "/_control/requests")
        self.assertEqual(split_http_response(raw_req)[0], 200)

        stats1 = await self._get_stats()
        self.assertEqual(stats1["active_connections"], 0)
        self.assertEqual(stats1["total_connections"], 0)

        chat_raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"model": "mock-basic"}).encode("utf-8"),
        )
        self.assertEqual(split_http_response(chat_raw)[0], 200)
        stats2 = await self._wait_stats(lambda s: s["active_connections"] == 0 and s["completed_streams"] == 1)
        self.assertEqual(stats2["total_connections"], 1)
        self.assertEqual(stats2["entered_streams"], 1)
        self.assertEqual(stats2["aborted_streams"], 0)
        self.assertEqual(stats2["scenarios"], {"basic": 1})

    async def test_delay_headers_complete_and_early_disconnect(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {"model": "mock-delay-headers", "mock": {"delay_ms": 40}}
            ).encode("utf-8"),
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertIn(b"delayed-headers-ok", decoded)
        self.assertIn(b"data: [DONE]\n\n", decoded)

        # Early disconnect during delay_headers
        r, w = await asyncio.open_connection(self.host, self.port)
        try:
            payload = json.dumps(
                {"model": "mock-delay-headers", "mock": {"delay_ms": 5000}}
            ).encode("utf-8")
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + payload
            )
            await w.drain()
            await self._wait_stats(lambda s: s["entered_streams"] == 2 and s["active_connections"] == 1)
            t0 = time.monotonic()
            w.close()
            await w.wait_closed()
            stats = await self._wait_stats(
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout_s=1.0,
            )
            self.assertLess(time.monotonic() - t0, 1.0)
            self.assertIsNotNone(stats["last_abort_monotonic"])
            self.assertEqual(stats["completed_streams"], 1)
            self.assertEqual(stats["scenarios"], {"delay_headers": 2})
        finally:
            if not w.is_closing():
                w.close()
            del r

    async def test_role_then_stall_complete_and_early_disconnect(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {"model": "mock-role-then-stall", "mock": {"stall_ms": 40, "content": "resumed"}}
            ).encode("utf-8"),
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        chunks, complete = decode_chunked_chunks(body)
        self.assertTrue(complete)
        self.assertEqual(len(chunks), 3)
        role_evt = json.loads(chunks[0][6:-2].decode("utf-8"))
        self.assertEqual(role_evt["choices"][0]["delta"], {"role": "assistant"})
        content_evt = json.loads(chunks[1][6:-2].decode("utf-8"))
        self.assertEqual(content_evt["choices"][0]["delta"], {"content": "resumed"})
        self.assertEqual(chunks[2], b"data: [DONE]\n\n")

        # Early disconnect right after receiving role event
        r, w = await asyncio.open_connection(self.host, self.port)
        client = _IncrementalChunkClient(r, w)
        try:
            payload = json.dumps(
                {"model": "mock-role-then-stall", "mock": {"stall_ms": 5000}}
            ).encode("utf-8")
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + payload
            )
            await w.drain()
            head = await client.read_until(b"\r\n\r\n")
            self.assertTrue(head.startswith(b"HTTP/1.1 200 OK\r\n"))
            first_chunk = await client.read_one_http_chunk()
            self.assertEqual(
                json.loads(first_chunk[6:-2].decode("utf-8"))["choices"][0]["delta"],
                {"role": "assistant"},
            )
            await self._wait_stats(lambda s: s["entered_streams"] == 2)
            t0 = time.monotonic()
            await client.close()
            stats = await self._wait_stats(
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout_s=1.0,
            )
            self.assertLess(time.monotonic() - t0, 1.0)
            self.assertEqual(stats["completed_streams"], 1)
        finally:
            await client.close()

    async def test_slow_error_body_complete_and_early_disconnect(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {
                    "model": "mock-slow-error-body",
                    "mock": {"status": 503, "stall_ms": 40, "total_bytes": 100, "initial_bytes": 10},
                }
            ).encode("utf-8"),
        )
        status, headers, _, body = split_http_response(raw)
        self.assertEqual(status, 503)
        self.assertEqual(headers["content-length"], "100")
        self.assertEqual(len(body), 100)
        self.assertIsInstance(json.loads(body.decode("utf-8")), dict)

        r, w = await asyncio.open_connection(self.host, self.port)
        client = _IncrementalChunkClient(r, w)
        try:
            payload = json.dumps(
                {"model": "mock-slow-error-body", "mock": {"stall_ms": 5000}}
            ).encode("utf-8")
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + payload
            )
            await w.drain()
            head = await client.read_until(b"\r\n\r\n")
            self.assertTrue(head.startswith(b"HTTP/1.1 500 "))
            await self._wait_stats(lambda s: s["entered_streams"] == 2)
            await client.close()
            stats = await self._wait_stats(
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout_s=1.0,
            )
            self.assertEqual(stats["completed_streams"], 1)
        finally:
            await client.close()

    async def test_delayed_103_complete_and_early_disconnect(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {"model": "mock-delayed-103", "mock": {"interim_count": 2, "interim_delay_ms": 20}}
            ).encode("utf-8"),
        )
        self.assertEqual(raw.count(b"HTTP/1.1 103 Early Hints\r\n"), 2)
        self.assertIn(b"HTTP/1.1 200 OK\r\n", raw)

        r, w = await asyncio.open_connection(self.host, self.port)
        try:
            payload = json.dumps(
                {"model": "mock-delayed-103", "mock": {"interim_count": 3, "interim_delay_ms": 2000}}
            ).encode("utf-8")
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + payload
            )
            await w.drain()
            await self._wait_stats(lambda s: s["entered_streams"] == 2)
            w.close()
            await w.wait_closed()
            stats = await self._wait_stats(
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout_s=1.0,
            )
            self.assertEqual(stats["completed_streams"], 1)
        finally:
            if not w.is_closing():
                w.close()
            del r

    async def test_burst_stream_complete_and_backpressure_abort(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {"model": "mock-burst-stream", "mock": {"event_count": 16, "event_bytes": 512}}
            ).encode("utf-8"),
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        chunks, complete = decode_chunked_chunks(body)
        self.assertTrue(complete)
        self.assertEqual(len(chunks), 17)
        for seq in range(16):
            self.assertEqual(len(chunks[seq]), 512)
            obj = json.loads(chunks[seq][6:-2].decode("utf-8"))
            self.assertTrue(obj["choices"][0]["delta"]["content"].startswith(f"seq={seq:06d}:"))
        self.assertEqual(chunks[16], b"data: [DONE]\n\n")
        stats = await self._wait_stats(lambda s: s["active_connections"] == 0 and s["completed_streams"] == 1)
        self.assertEqual(stats["burst_events_written"], 16)

        # Backpressure stall with small SO_RCVBUF then abort
        raw_reset = await raw_request(self.host, self.port, "POST", "/_control/reset")
        self.assertEqual(split_http_response(raw_reset)[0], 200)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            sock.settimeout(2.0)

            def open_and_read_first_event() -> tuple[bytes, bytes]:
                sock.connect((self.host, self.port))
                req_body = json.dumps(
                    {"model": "mock-burst-stream", "mock": {"event_count": 4096, "event_bytes": 4096}}
                ).encode("utf-8")
                sock.sendall(
                    (
                        f"POST /v1/chat/completions HTTP/1.1\r\n"
                        f"Host: {self.host}:{self.port}\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(req_body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    + req_body
                )
                buf = bytearray()
                while b"\r\n\r\n" not in buf:
                    data = sock.recv(4096)
                    if not data:
                        raise EOFError("premature EOF reading headers")
                    buf.extend(data)
                idx = buf.index(b"\r\n\r\n") + 4
                head = bytes(buf[:idx])
                del buf[:idx]
                while b"\r\n" not in buf:
                    data = sock.recv(4096)
                    if not data:
                        raise EOFError("premature EOF reading chunk size")
                    buf.extend(data)
                size_idx = buf.index(b"\r\n")
                chunk_size = int(buf[:size_idx], 16)
                del buf[: size_idx + 2]
                while len(buf) < chunk_size + 2:
                    data = sock.recv(4096)
                    if not data:
                        raise EOFError("premature EOF reading first chunk")
                    buf.extend(data)
                return head, bytes(buf[:chunk_size])

            head, first_chunk = await asyncio.wait_for(
                asyncio.to_thread(open_and_read_first_event), timeout=3.0
            )
            self.assertTrue(head.startswith(b"HTTP/1.1 200 OK"))
            self.assertEqual(len(first_chunk), 4096)
            self.assertIn(b"seq=000000:", first_chunk)

            # Poll until a positive, incomplete, active plateau is established.
            plateau_ok = False
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                s1 = await self._get_stats()
                if (
                    s1["active_connections"] == 1
                    and s1["aborted_streams"] == 0
                    and 0 < s1["burst_events_written"] < 4096
                ):
                    await asyncio.sleep(0.25)
                    s2 = await self._get_stats()
                    if (
                        s2["active_connections"] == 1
                        and s2["aborted_streams"] == 0
                        and s2["burst_events_written"] == s1["burst_events_written"] < 4096
                    ):
                        plateau_ok = True
                        break
                else:
                    await asyncio.sleep(0.03)
            self.assertTrue(plateau_ok, f"burst did not stall cleanly: {await self._get_stats()!r}")

            sock.close()
            final_stats = await self._wait_stats(
                lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 1,
                timeout_s=2.0,
            )
            self.assertEqual(final_stats["completed_streams"], 0)
            self.assertGreater(final_stats["burst_events_written"], 0)
            self.assertLess(final_stats["burst_events_written"], 4096)
        finally:
            sock.close()

    async def test_control_reset_aborts_active_stream_without_polluting_new_generation(self) -> None:
        r, w = await asyncio.open_connection(self.host, self.port)
        try:
            payload = json.dumps(
                {"model": "mock-delay-headers", "mock": {"delay_ms": 5000}}
            ).encode("utf-8")
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + payload
            )
            await w.drain()
            before = await self._wait_stats(lambda s: s["active_connections"] == 1)

            reset_raw = await raw_request(self.host, self.port, "POST", "/_control/reset")
            reset_status, _, _, reset_body = split_http_response(reset_raw)
            self.assertEqual(reset_status, 200)
            reset_json = json.loads(reset_body)
            self.assertGreater(reset_json["generation"], before["generation"])

            after = await self._get_stats()
            self.assertEqual(after["generation"], reset_json["generation"])
            self.assertEqual(after["active_connections"], 0)
            self.assertEqual(after["total_connections"], 0)
            self.assertEqual(after["entered_streams"], 0)
            self.assertEqual(after["completed_streams"], 0)
            self.assertEqual(after["aborted_streams"], 0)
            self.assertEqual(after["scenarios"], {})
        finally:
            w.close()
            try:
                await asyncio.wait_for(w.wait_closed(), timeout=0.5)
            except (asyncio.TimeoutError, OSError):
                pass
            del r

    async def test_control_reset_does_not_abort_new_generation_stream_during_cleanup(self) -> None:
        # P1-1 regression: start an active lockstep stream whose cleanup yields across a barrier,
        # trigger reset_all(), and concurrently launch a new-generation stream during that await.
        client = await self._open_lockstep("reset-race", events=2, step_timeout_ms=5000)
        try:
            await client.read_until(b"\r\n\r\n")
            await client.read_one_http_chunk()
            await self._wait_stats(lambda s: s["active_connections"] == 1)

            gate = self.server._lockstep_gates["reset-race"]
            orig_task = gate.owner_task
            assert orig_task is not None
            release_cleanup = asyncio.Event()
            entered_cleanup = asyncio.Event()

            async def barrier_owner() -> None:
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    entered_cleanup.set()
                    await release_cleanup.wait()
                    raise

            barrier_task = asyncio.create_task(barrier_owner())
            await asyncio.sleep(0)
            gate.owner_task = barrier_task

            reset_task = asyncio.create_task(self.server.reset_all())
            await asyncio.wait_for(entered_cleanup.wait(), timeout=2.0)

            # While reset_all() is awaiting old-generation cleanup, open and HOLD a brand-new
            # lockstep stream so it stays in `_active_data_streams` across reset_all() completion.
            # Against the old buggy reset_all(), this active stream would be aborted!
            new_client = await self._open_lockstep("post-reset-active", events=1, step_timeout_ms=5000)
            try:
                head = await new_client.read_until(b"\r\n\r\n")
                self.assertTrue(head.startswith(b"HTTP/1.1 200 OK"))
                first_chunk = await new_client.read_one_http_chunk()
                chunk_obj = json.loads(first_chunk[6:-2].decode("utf-8"))
                gen, seq = parse_lockstep_chunk_id(chunk_obj["id"])
                self.assertEqual(seq, 0)
                await self._wait_stats(lambda s: s["active_connections"] == 1)

                # Release the old cleanup barrier and let reset_all() finish while new_client is active!
                release_cleanup.set()
                await asyncio.wait_for(reset_task, timeout=2.0)
                if not orig_task.done():
                    orig_task.cancel()
                    await asyncio.gather(orig_task, return_exceptions=True)

                # New-generation stream MUST still be alive and un-aborted after reset_all()!
                mid = await self._get_stats()
                self.assertEqual(mid["active_connections"], 1)
                self.assertEqual(mid["aborted_streams"], 0)
                self.assertEqual(mid["total_connections"], 1)

                # Acknowledge the new-generation lockstep stream and confirm clean completion.
                ack_raw = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/lockstep/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"id": "post-reset-active", "generation": gen, "seq": 0}).encode("utf-8"),
                )
                self.assertEqual(split_http_response(ack_raw)[0], 200)
                self.assertEqual(await new_client.read_one_http_chunk(), b"data: [DONE]\n\n")
                self.assertEqual(await new_client.read_one_http_chunk(), b"")
            finally:
                await new_client.close()

            stats = await self._wait_stats(lambda s: s["active_connections"] == 0)
            self.assertEqual(stats["total_connections"], 1)
            self.assertEqual(stats["completed_streams"], 1)
            self.assertEqual(stats["aborted_streams"], 0)
            self.assertEqual(stats["scenarios"], {"lockstep": 1})
        finally:
            await client.close()

    async def test_custom_sse_text_hex_base64_prefix_and_fragment(self) -> None:
        import base64

        f0 = 'data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}\n\n'
        f1_raw = b'data: {"bad":"\x00\xff"}\n\n'
        f2_raw = b"data: [DONE]\n\n"
        payload = {
            "model": "mock-custom-sse",
            "mock": {
                "prefix_hex": "efbbbf",
                "frames": [
                    f0,
                    {"hex": f1_raw.hex()},
                    {"base64": base64.b64encode(f2_raw).decode("ascii")},
                ],
                "fragment": True,
                "seed": 1234,
                "min_chunk": 1,
                "max_chunk": 5,
            },
        }
        raw1 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(payload).encode("utf-8"),
        )
        raw2 = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(payload).encode("utf-8"),
        )
        self.assertEqual(raw1, raw2)
        status, headers, _, body = split_http_response(raw1)
        self.assertEqual(status, 200)
        self.assertEqual(headers["transfer-encoding"].lower(), "chunked")
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertEqual(decoded, b"\xef\xbb\xbf" + f0.encode("utf-8") + f1_raw + f2_raw)

    async def test_custom_sse_barriers_control_and_generation_isolation(self) -> None:
        gate_id = "custom-barrier-1"
        body = json.dumps(
            {
                "model": "mock-custom-sse",
                "mock": {
                    "gate_id": gate_id,
                    "barrier": True,
                    "step_timeout_ms": 3000,
                    "frames": [
                        "data: frame-0\n\n",
                        ":sync\n\n",
                        "data: [DONE]\n\n",
                    ],
                },
            }
        ).encode("utf-8")

        r, w = await asyncio.open_connection(self.host, self.port)
        client = _IncrementalChunkClient(r, w)
        try:
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + body
            )
            await w.drain()

            head = await client.read_until(b"\r\n\r\n")
            self.assertTrue(head.startswith(b"HTTP/1.1 200 OK"))
            c0 = await client.read_one_http_chunk()
            self.assertEqual(c0, b"data: frame-0\n\n")

            # Discover generation via /_control/custom/status without inspecting content.
            st_raw = await raw_request(
                self.host, self.port, "GET", f"/_control/custom/status?id={gate_id}"
            )
            st_code, _, _, st_body = split_http_response(st_raw)
            self.assertEqual(st_code, 200)
            st = json.loads(st_body)
            self.assertTrue(st["active"])
            self.assertEqual(st["sent"], [0])
            self.assertEqual(st["acked"], [])
            gen = st["generation"]
            self.assertIsInstance(gen, int)

            # Duplicate active gate_id must return 409 Conflict.
            dup_raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=body,
            )
            self.assertEqual(split_http_response(dup_raw)[0], 409)

            # Stale generation and unsent seq must return 409.
            for bad in (
                {"id": gate_id, "generation": gen + 1, "seq": 0},
                {"id": gate_id, "generation": gen, "seq": 1},
            ):
                resp = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/custom/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps(bad).encode("utf-8"),
                )
                self.assertEqual(split_http_response(resp)[0], 409)

            # Verify frame 1 is still gated before ACK.
            with self.assertRaises(asyncio.TimeoutError):
                await client.read_one_http_chunk(timeout_s=0.05)

            for seq, expected in ((0, b":sync\n\n"), (1, b"data: [DONE]\n\n")):
                ack_raw = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/custom/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"id": gate_id, "generation": gen, "seq": seq}).encode("utf-8"),
                )
                self.assertEqual(split_http_response(ack_raw)[0], 200)
                self.assertEqual(await client.read_one_http_chunk(), expected)

            # Ack final frame 2 and verify clean 0\r\n\r\n termination.
            ack2 = await raw_request(
                self.host,
                self.port,
                "POST",
                "/_control/custom/ack",
                headers={"Content-Type": "application/json"},
                body=json.dumps({"id": gate_id, "generation": gen, "seq": 2}).encode("utf-8"),
            )
            self.assertEqual(split_http_response(ack2)[0], 200)
            self.assertEqual(await client.read_one_http_chunk(), b"")

            st_final = json.loads(
                split_http_response(
                    await raw_request(
                        self.host, self.port, "GET", f"/_control/custom/status?id={gate_id}"
                    )
                )[3]
            )
            self.assertFalse(st_final["active"])
            self.assertTrue(st_final["completed"])
            self.assertEqual(st_final["sent"], [0, 1, 2])
            self.assertEqual(st_final["acked"], [0, 1, 2])
        finally:
            await client.close()

    async def test_custom_sse_abort_mid_chunk_and_validation(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps(
                {
                    "model": "mock-custom-sse",
                    "mock": {
                        "stream_id": "abort-custom-1",
                        "frames": ["data: ok\n\n", "data: secret\n\n", "data: [DONE]\n\n"],
                        "abort_after_frames": 2,
                        "abort_mid_chunk": True,
                    },
                }
            ).encode("utf-8"),
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        chunks, complete = decode_chunked_chunks(body)
        self.assertFalse(complete)
        self.assertEqual(chunks[:2], [b"data: ok\n\n", b"data: secret\n\n"])
        self.assertIn(b"truncated", body)

        aborts_raw = await raw_request(
            self.host, self.port, "GET", "/_control/aborts?stream_id=abort-custom-1"
        )
        aborts_status, _, _, aborts_body = split_http_response(aborts_raw)
        self.assertEqual(aborts_status, 200)
        aborts_json = json.loads(aborts_body)
        self.assertEqual(aborts_json["stream_id"], "abort-custom-1")
        self.assertIsInstance(aborts_json["aborted_at_monotonic"], float)

        # Invalid custom_sse configs must return 400 pre-commit.
        for bad_mock in (
            {"frames": []},
            {"frames": [{"text": "a", "hex": "61"}]},
            {"frames": [{"hex": "zz"}]},
            {"frames": [{"base64": "not-valid-b64!"}]},
            {"frames": ["a"], "abort_after_frames": 5},
        ):
            bad_raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps({"model": "mock-custom-sse", "mock": bad_mock}).encode("utf-8"),
            )
            self.assertEqual(split_http_response(bad_raw)[0], 400)

    async def test_bench_stream_determinism_and_cross_boundary_patterns(self) -> None:
        patterns = ["SECRET_TOKEN_ALPHA_01", "APIKEY_BETA_99887766"]

        async def fetch(mode: str) -> list[str]:
            raw = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "mock-bench-stream",
                        "mock": {
                            "mode": mode,
                            "seed": 777,
                            "event_count": 32,
                            "chunk_chars": 16,
                            "pattern_every": 4,
                            "patterns": patterns,
                        },
                    }
                ).encode("utf-8"),
            )
            status, _, _, body = split_http_response(raw)
            self.assertEqual(status, 200)
            chunks, complete = decode_chunked_chunks(body)
            self.assertTrue(complete)
            self.assertEqual(chunks[-1], b"data: [DONE]\n\n")
            deltas: list[str] = []
            for ch in chunks[:-1]:
                obj = json.loads(ch[6:-2].decode("utf-8"))
                content = obj["choices"][0]["delta"].get("content")
                if content:
                    deltas.append(content)
            return deltas

        clean_1 = await fetch("clean")
        clean_2 = await fetch("clean")
        rich_1 = await fetch("pattern_rich")
        rich_2 = await fetch("pattern_rich")

        self.assertEqual(clean_1, clean_2)
        self.assertEqual(rich_1, rich_2)
        self.assertEqual(len(clean_1), 32)
        self.assertEqual(len(rich_1), 32)
        self.assertEqual([len(x) for x in clean_1], [16] * 32)
        self.assertEqual([len(x) for x in rich_1], [16] * 32)

        clean_full = "".join(clean_1)
        rich_full = "".join(rich_1)
        for pat in patterns:
            self.assertNotIn(pat, clean_full)
            self.assertIn(pat, rich_full)
            # Every pattern length > 16 so it must span across events, never inside a single chunk.
            self.assertTrue(all(pat not in piece for piece in rich_1))

    async def test_per_stream_abort_timestamps_for_concurrent_cancellations(self) -> None:
        # Python 3.9+ compatible event rendezvous (avoiding Python 3.11+ asyncio.Barrier).
        stalled_count = 0
        both_stalled = asyncio.Event()
        allow_b_close = asyncio.Event()

        async def open_and_cancel(stream_id: str, *, first: bool) -> float:
            nonlocal stalled_count
            r, w = await asyncio.open_connection(self.host, self.port)
            client = _IncrementalChunkClient(r, w)
            try:
                body = json.dumps(
                    {
                        "model": "mock-bench-stream",
                        "mock": {
                            "stream_id": stream_id,
                            "mode": "clean",
                            "event_count": 8,
                            "stall_after_events": 1,
                            "stall_ms": 5000,
                        },
                    }
                ).encode("utf-8")
                w.write(
                    (
                        f"POST /v1/chat/completions HTTP/1.1\r\n"
                        f"Host: {self.host}:{self.port}\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    + body
                )
                await w.drain()
                await client.read_until(b"\r\n\r\n")
                await client.read_one_http_chunk()  # role
                await client.read_one_http_chunk()  # first content event -> now stalled
                stalled_count += 1
                if stalled_count == 2:
                    both_stalled.set()
                await both_stalled.wait()
                if not first:
                    await allow_b_close.wait()
                    await asyncio.sleep(0.015)
                t_close = time.monotonic()
                await client.close()
                if first:
                    await self._wait_stats(lambda s: "stream-a" in s["abort_timestamps"])
                    allow_b_close.set()
                return t_close
            except Exception:
                await client.close()
                raise

        t_a, t_b = await asyncio.gather(
            open_and_cancel("stream-a", first=True),
            open_and_cancel("stream-b", first=False),
        )
        stats = await self._wait_stats(
            lambda s: s["active_connections"] == 0 and s["aborted_streams"] == 2
        )
        aborts = stats["abort_timestamps"]
        self.assertIn("stream-a", aborts)
        self.assertIn("stream-b", aborts)
        self.assertGreaterEqual(aborts["stream-a"], t_a)
        self.assertGreaterEqual(aborts["stream-b"], t_b)
        self.assertGreater(aborts["stream-b"], aborts["stream-a"])

        # Verify GET /_control/aborts exposes all entries and reset clears them.
        all_raw = await raw_request(self.host, self.port, "GET", "/_control/aborts")
        self.assertEqual(split_http_response(all_raw)[0], 200)
        all_aborts = json.loads(split_http_response(all_raw)[3])
        self.assertEqual(set(all_aborts["aborts"].keys()), {"stream-a", "stream-b"})

        reset_raw = await raw_request(self.host, self.port, "POST", "/_control/reset")
        self.assertEqual(split_http_response(reset_raw)[0], 200)
        after_reset = json.loads(
            split_http_response(
                await raw_request(self.host, self.port, "GET", "/_control/aborts")
            )[3]
        )
        self.assertEqual(after_reset["aborts"], {})

    async def test_blocked_drain_aborts_promptly_on_peer_shutdown(self) -> None:
        """Regression for B6: barrier custom_sse and default-watermark bench_stream must abort on EOF during drain()."""
        for label, payload in (
            (
                "barrier_custom_sse",
                {
                    "model": "mock-custom-sse",
                    "mock": {
                        "stream_id": "b6-custom",
                        "gate_id": "b6-custom-gate",
                        "barrier": True,
                        "step_timeout_ms": 50,
                        "frames": ["data: " + ("x" * (4 * 1024 * 1024)) + "\n\n"],
                    },
                },
            ),
            (
                "default_watermark_bench_stream",
                {
                    "model": "mock-bench-stream",
                    "mock": {
                        "stream_id": "b6-bench",
                        "mode": "clean",
                        "event_count": 1024,
                        "chunk_chars": 4096,
                    },
                },
            ),
            (
                "abort_raw_hex_tail_custom_sse",
                {
                    "model": "mock-custom-sse",
                    "mock": {
                        "stream_id": "b6-abort-raw",
                        "frames": ["data: ok\n\n"],
                        "finish_http": False,
                        "abort_raw_hex": ("78" * (4 * 1024 * 1024)),
                    },
                },
            ),
        ):
            with self.subTest(case=label):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                sock.settimeout(3.0)
                try:
                    await asyncio.to_thread(sock.connect, (self.host, self.port))
                    body = json.dumps(payload).encode("utf-8")
                    req = (
                        f"POST /v1/chat/completions HTTP/1.1\r\n"
                        f"Host: {self.host}:{self.port}\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii") + body
                    await asyncio.to_thread(sock.sendall, req)
                    # Read headers only, then half-close write side without draining body!
                    head = bytearray()
                    while b"\r\n\r\n" not in head:
                        chunk = await asyncio.to_thread(sock.recv, 256)
                        self.assertTrue(chunk)
                        head.extend(chunk)
                    sock.shutdown(socket.SHUT_WR)

                    sid = payload["mock"]["stream_id"]
                    stats = await self._wait_stats(
                        lambda s, k=sid: s["active_connections"] == 0 and k in s["abort_timestamps"],
                        timeout_s=1.5,
                    )
                    self.assertIn(sid, stats["abort_timestamps"])
                finally:
                    sock.close()

    async def test_precommit_validation_overflow_surrogate_and_bench_budget(self) -> None:
        """Regression for B7 & B8: overflow delay_ms, surrogate stream_id, and oversized bench_stream return 400."""
        # Huge integer delay_ms -> 400 (not uncaught OverflowError).
        huge_delay = (
            b'{"model":"mock-custom-sse","mock":{"frames":[{"text":"data: a\\n\\n","delay_ms":'
            + (b"1" + b"0" * 400)
            + b"}]}}"
        )
        raw_delay = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=huge_delay,
        )
        self.assertEqual(split_http_response(raw_delay)[0], 400)

        # Lone surrogate in stream_id -> 400 and does NOT poison /_control/stats or /_control/aborts.
        bad_sid = b'{"model":"mock-basic","mock":{"stream_id":"\\ud800"}}'
        raw_sid = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=bad_sid,
        )
        self.assertEqual(split_http_response(raw_sid)[0], 400)
        self.assertEqual(
            split_http_response(await raw_request(self.host, self.port, "GET", "/_control/stats"))[0],
            200,
        )
        self.assertEqual(
            split_http_response(await raw_request(self.host, self.port, "GET", "/_control/aborts"))[0],
            200,
        )

        # Oversized bench_stream model, huge seed, escaped control-char model, or surrogate scenario -> 400.
        raw_surr_scen = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=b'{"mock":{"scenario":"\\ud800"}}',
        )
        self.assertEqual(split_http_response(raw_surr_scen)[0], 400)
        self.assertEqual(
            split_http_response(await raw_request(self.host, self.port, "GET", "/_control/stats"))[0],
            200,
        )

        for bad_bench in (
            {"model": "mock-bench-stream", "mock": {"event_count": 100000, "chunk_chars": 4096}},
            {"model": "m" * 512, "mock": {"scenario": "bench_stream", "event_count": 4}},
            {"model": "mock-bench-stream", "mock": {"seed": 10**400, "event_count": 100000, "chunk_chars": 1}},
            {"model": "\x01" * 256, "mock": {"scenario": "bench_stream", "event_count": 24000, "chunk_chars": 1}},
            {"model": "mock-bench-stream", "mock": {"sndbuf": 100}},
        ):
            raw_b = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(bad_bench).encode("utf-8"),
            )
            self.assertEqual(split_http_response(raw_b)[0], 400)

        # Regression for B3: close_delimited cannot simulate abnormal HTTP truncation or barrier timeout (400 pre-commit).
        for bad_close_abort in (
            {"frames": ["data: pass\n\n", "data: word\n\n"], "close_delimited": True, "abort_after_frames": 1},
            {"frames": ["data: pass\n\n"], "close_delimited": True, "finish_http": False},
            {"frames": ["data: pass\n\n"], "close_delimited": True, "abort_mid_chunk": True},
            {"frames": ["data: pass\n\n"], "close_delimited": True, "abort_raw_hex": "deadbeef"},
            {"frames": ["data: pass\n\n"], "close_delimited": True, "abort_raw_hex": ""},
            {"frames": ["data: pass\n\n"], "close_delimited": True, "abort_raw_hex": "   "},
            {"frames": ["data: pass\n\n", "data: word\n\n"], "close_delimited": True, "barrier": True},
            {
                "frames": [{"text": "data: pass\n\n", "barrier": True}, "data: word\n\n"],
                "close_delimited": True,
            },
        ):
            raw_ca = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps({"model": "mock-custom-sse", "mock": bad_close_abort}).encode("utf-8"),
            )
            self.assertEqual(split_http_response(raw_ca)[0], 400)

    async def test_custom_gate_reset_and_reacquire_increments_generation(self) -> None:
        gate_id = "custom-reset-reuse"
        body = json.dumps(
            {
                "model": "mock-custom-sse",
                "mock": {
                    "gate_id": gate_id,
                    "barrier": True,
                    "step_timeout_ms": 4000,
                    "frames": ["data: f0\n\n", "data: [DONE]\n\n"],
                },
            }
        ).encode("utf-8")

        async def open_stream() -> _IncrementalChunkClient:
            r, w = await asyncio.open_connection(self.host, self.port)
            c = _IncrementalChunkClient(r, w)
            w.write(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\n"
                    f"Host: {self.host}:{self.port}\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("ascii")
                + body
            )
            await w.drain()
            await c.read_until(b"\r\n\r\n")
            self.assertEqual(await c.read_one_http_chunk(), b"data: f0\n\n")
            return c

        c1 = await open_stream()
        try:
            st1 = json.loads(
                split_http_response(
                    await raw_request(self.host, self.port, "GET", f"/_control/custom/status?id={gate_id}")
                )[3]
            )
            gen1 = st1["generation"]
            self.assertTrue(st1["active"])

            # Reset the active custom gate -> aborts stream 1.
            rst = await raw_request(self.host, self.port, "POST", f"/_control/custom/reset?id={gate_id}")
            self.assertEqual(split_http_response(rst)[0], 200)
            await self._wait_stats(lambda s: s["active_connections"] == 0)
        finally:
            await c1.close()

        # Reacquire the same gate_id -> must get a strictly newer generation and reject old gen1.
        c2 = await open_stream()
        try:
            st2 = json.loads(
                split_http_response(
                    await raw_request(self.host, self.port, "GET", f"/_control/custom/status?id={gate_id}")
                )[3]
            )
            gen2 = st2["generation"]
            self.assertGreater(gen2, gen1)
            stale_ack = await raw_request(
                self.host,
                self.port,
                "POST",
                "/_control/custom/ack",
                headers={"Content-Type": "application/json"},
                body=json.dumps({"id": gate_id, "generation": gen1, "seq": 0}).encode("utf-8"),
            )
            self.assertEqual(split_http_response(stale_ack)[0], 409)
            for seq in (0, 1):
                ok_ack = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/custom/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"id": gate_id, "generation": gen2, "seq": seq}).encode("utf-8"),
                )
                self.assertEqual(split_http_response(ok_ack)[0], 200)
                if seq == 0:
                    self.assertEqual(await c2.read_one_http_chunk(), b"data: [DONE]\n\n")
            self.assertEqual(await c2.read_one_http_chunk(), b"")
        finally:
            await c2.close()

    async def test_custom_gate_clears_events_and_bounds_inactive_history(self) -> None:
        from tools.mock_upstream.server import MAX_INACTIVE_GATES

        total_gates = MAX_INACTIVE_GATES + 12
        for idx in range(total_gates):
            gid = f"bounded-gate-{idx}"
            body = json.dumps(
                {
                    "model": "mock-custom-sse",
                    "mock": {
                        "gate_id": gid,
                        "barrier": True,
                        "step_timeout_ms": 2000,
                        "frames": ["data: f0\n\n", "data: [DONE]\n\n"],
                    },
                }
            ).encode("utf-8")
            r, w = await asyncio.open_connection(self.host, self.port)
            client = _IncrementalChunkClient(r, w)
            try:
                w.write(
                    (
                        f"POST /v1/chat/completions HTTP/1.1\r\n"
                        f"Host: {self.host}:{self.port}\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    + body
                )
                await w.drain()
                await client.read_until(b"\r\n\r\n")
                self.assertEqual(await client.read_one_http_chunk(), b"data: f0\n\n")
                st = json.loads(
                    split_http_response(
                        await raw_request(self.host, self.port, "GET", f"/_control/custom/status?id={gid}")
                    )[3]
                )
                gen = st["generation"]
                self.assertEqual(
                    split_http_response(
                        await raw_request(
                            self.host,
                            self.port,
                            "POST",
                            "/_control/custom/ack",
                            headers={"Content-Type": "application/json"},
                            body=json.dumps({"id": gid, "generation": gen, "seq": 0}).encode("utf-8"),
                        )
                    )[0],
                    200,
                )
                self.assertEqual(await client.read_one_http_chunk(), b"data: [DONE]\n\n")
                self.assertEqual(
                    split_http_response(
                        await raw_request(
                            self.host,
                            self.port,
                            "POST",
                            "/_control/custom/ack",
                            headers={"Content-Type": "application/json"},
                            body=json.dumps({"id": gid, "generation": gen, "seq": 1}).encode("utf-8"),
                        )
                    )[0],
                    200,
                )
                self.assertEqual(await client.read_one_http_chunk(), b"")
            finally:
                await client.close()

        await self._wait_stats(lambda s: s["active_connections"] == 0)
        self.assertLessEqual(len(self.server._custom_gates), MAX_INACTIVE_GATES)
        for gate in self.server._custom_gates.values():
            self.assertFalse(gate.active)
            self.assertEqual(gate.events, {})

    async def test_fragmented_custom_sse_counts_custom_events_written(self) -> None:
        await raw_request(self.host, self.port, "POST", "/_control/reset")
        body = json.dumps(
            {
                "model": "mock-custom-sse",
                "mock": {
                    "frames": ["data: first\n\n", "data: [DONE]\n\n"],
                    "fragment": True,
                    "seed": 7,
                    "min_chunk": 1,
                    "max_chunk": 3,
                },
            }
        ).encode("utf-8")
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=body,
        )
        self.assertEqual(split_http_response(raw)[0], 200)
        st = await self._wait_stats(lambda s: s["active_connections"] == 0)
        self.assertEqual(st["custom_events_written"], 2)


if __name__ == "__main__":
    unittest.main()
