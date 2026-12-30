#!/usr/bin/env python3
"""Deterministic, zero-dependency asyncio raw-TCP Mock SSE Upstream for FluxGate.

Speaks raw HTTP/1.1 over TCP so tests can control exact HTTP framing, header sizes,
arbitrary byte fragmentation, lockstep per-event gating, informational 1xx headers,
non-SSE/error responses, and abnormal mid-stream TCP aborts.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import deque
from dataclasses import dataclass, field
import json
import random
import signal
import socket
import sys
from typing import Any
from urllib.parse import parse_qs, urlsplit


HTTP_STATUS_REASONS: dict[int, str] = {
    100: "Continue",
    102: "Processing",
    103: "Early Hints",
    200: "OK",
    400: "Bad Request",
    401: "Unauthorized",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    413: "Payload Too Large",
    417: "Expectation Failed",
    429: "Too Many Requests",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    502: "Bad Gateway",
    503: "Service Unavailable",
    504: "Gateway Timeout",
}

FINAL_HTTP_CHUNK = b"0\r\n\r\n"
MAX_INCOMING_HEADER_BYTES = 2 * 1024 * 1024
MAX_INCOMING_BODY_BYTES = 16 * 1024 * 1024
MAX_RECORDED_REQUESTS = 64


@dataclass(frozen=True)
class HttpRequest:
    method: str
    target: str
    path: str
    query: dict[str, list[str]]
    version: str
    headers: dict[str, str]
    raw_headers: list[tuple[str, str]]
    body: bytes

    def header(self, name: str, default: str | None = None) -> str | None:
        return self.headers.get(name.lower(), default)

    def header_int(self, name: str, default: int, *, minimum: int | None = None) -> int:
        raw = self.header(name)
        if raw is None:
            return default
        value = int(raw.strip())
        if minimum is not None and value < minimum:
            raise ValueError(f"header {name} must be >= {minimum}, got {value}")
        return value

    def header_float(
        self, name: str, default: float, *, minimum: float | None = None
    ) -> float:
        raw = self.header(name)
        if raw is None:
            return default
        value = float(raw.strip())
        if minimum is not None and value < minimum:
            raise ValueError(f"header {name} must be >= {minimum}, got {value}")
        return value

    def header_bool(self, name: str, default: bool) -> bool:
        raw = self.header(name)
        if raw is None:
            return default
        normalized = raw.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
        raise ValueError(f"invalid boolean for header {name}: {raw!r}")

    def to_record(self) -> dict[str, Any]:
        return {
            "method": self.method,
            "target": self.target,
            "path": self.path,
            "version": self.version,
            "headers": dict(self.headers),
            "raw_headers": [[k, v] for k, v in self.raw_headers],
            "body_utf8": self.body.decode("utf-8", errors="replace"),
            "body_len": len(self.body),
        }


@dataclass
class LockstepGate:
    events: dict[int, asyncio.Event] = field(default_factory=dict)
    sent: list[int] = field(default_factory=list)
    acked: list[int] = field(default_factory=list)
    timed_out: bool = False
    completed: bool = False

    def ack(self, seq: int) -> None:
        ev = self.events.setdefault(seq, asyncio.Event())
        if seq not in self.acked:
            self.acked.append(seq)
        ev.set()

    async def wait_ack(self, seq: int, timeout_s: float) -> bool:
        ev = self.events.setdefault(seq, asyncio.Event())
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout_s)
            return True
        except asyncio.TimeoutError:
            self.timed_out = True
            return False

    def to_dict(self, gate_id: str) -> dict[str, Any]:
        return {
            "id": gate_id,
            "sent": list(self.sent),
            "acked": list(self.acked),
            "timed_out": self.timed_out,
            "completed": self.completed,
        }


class BufferedSocketReader:
    """Minimal raw HTTP/1.1 reader over asyncio.StreamReader without 64 KiB line caps."""

    def __init__(self, reader: asyncio.StreamReader) -> None:
        self._reader = reader
        self._buf = bytearray()

    async def _fill(self) -> bool:
        chunk = await self._reader.read(8192)
        if not chunk:
            return False
        self._buf.extend(chunk)
        return True

    async def read_until(self, delimiter: bytes, max_bytes: int) -> bytes:
        while True:
            idx = self._buf.find(delimiter)
            if idx != -1:
                end = idx + len(delimiter)
                if end > max_bytes:
                    raise ValueError("delimiter exceeds max_bytes")
                out = bytes(self._buf[:end])
                del self._buf[:end]
                return out
            if len(self._buf) > max_bytes:
                raise ValueError("buffered bytes exceed max_bytes before delimiter")
            if not await self._fill():
                raise EOFError("unexpected EOF while reading delimiter")

    async def read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            if not await self._fill():
                raise EOFError(f"unexpected EOF: wanted {n} bytes, got {len(self._buf)}")
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out


def encode_http_chunk(data: bytes) -> bytes:
    if not data:
        raise ValueError("encode_http_chunk requires non-empty payload")
    return f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n"


def status_reason(code: int) -> str:
    return HTTP_STATUS_REASONS.get(code, "Status")


def set_tcp_nodelay(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass


def make_openai_chunk_json(
    *,
    content: str | None = None,
    role: str | None = None,
    finish_reason: str | None = None,
    model: str = "mock-model",
    chunk_id: str = "chatcmpl-mock",
    created: int = 1700000000,
) -> str:
    delta: dict[str, Any] = {}
    if role is not None:
        delta["role"] = role
    if content is not None:
        delta["content"] = content
    payload = {
        "id": chunk_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }
        ],
    }
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def build_exact_size_headers(
    target_bytes: int,
    *,
    status_code: int = 200,
    extra_headers: list[tuple[str, str]] | None = None,
) -> bytes:
    """Build an HTTP/1.1 header block whose exact raw wire byte length equals target_bytes.

    Includes the status line, all header lines, and the terminating CRLF CRLF.
    """
    lines = [
        f"HTTP/1.1 {status_code} {status_reason(status_code)}".encode("ascii"),
        b"Content-Type: text/event-stream; charset=utf-8",
        b"Cache-Control: no-cache",
        b"Connection: close",
        b"Transfer-Encoding: chunked",
    ]
    if extra_headers:
        for k, v in extra_headers:
            lines.append(f"{k}: {v}".encode("ascii"))

    prefix = b"\r\n".join(lines) + b"\r\n"
    final_pad_name = b"X-Mock-Pad: "
    terminator = b"\r\n\r\n"
    min_size = len(prefix) + len(final_pad_name) + len(terminator)
    if target_bytes < min_size:
        raise ValueError(
            f"target_bytes ({target_bytes}) is smaller than minimum header block ({min_size})"
        )

    remaining = target_bytes - min_size
    parts = [prefix]
    idx = 0
    while remaining >= 1024:
        header_name = f"X-Pad-{idx:03d}: ".encode("ascii")
        chunk_val_len = 1000
        line_len = len(header_name) + chunk_val_len + 2
        if remaining < line_len:
            break
        parts.append(header_name + (b"a" * chunk_val_len) + b"\r\n")
        remaining -= line_len
        idx += 1

    parts.append(final_pad_name + (b"a" * remaining) + terminator)
    raw = b"".join(parts)
    assert len(raw) == target_bytes
    return raw


def build_exact_size_json_error(target_bytes: int, status_code: int) -> bytes:
    """Build a valid JSON error body whose exact UTF-8 byte length equals target_bytes."""
    prefix = f'{{"error":{{"message":"mock upstream error {status_code}","pad":"'.encode(
        "ascii"
    )
    suffix = b'"}}'
    min_len = len(prefix) + len(suffix)
    if target_bytes >= min_len:
        pad = b"x" * (target_bytes - min_len)
        body = prefix + pad + suffix
        assert len(body) == target_bytes
        return body

    if target_bytes >= 2:
        body = b"{" + (b" " * (target_bytes - 2)) + b"}"
        assert len(body) == target_bytes
        return body

    return b"x" * target_bytes


def build_fragmented_sse_events(model: str = "mock-fragmented") -> list[bytes]:
    """Deterministic SSE events exercising ASCII, 2/3/4-byte UTF-8, and mixed delimiters."""
    ev0 = (
        "data: "
        + make_openai_chunk_json(
            role="assistant", content="", model=model, chunk_id="chatcmpl-frag-0"
        )
        + "\r\n\r\n"
    ).encode("utf-8")
    ev1 = (
        "data: "
        + make_openai_chunk_json(
            content="café-αβγ-", model=model, chunk_id="chatcmpl-frag-1"
        )
        + "\n\n"
    ).encode("utf-8")
    ev2 = (
        "data: "
        + make_openai_chunk_json(
            content="你好世界-", model=model, chunk_id="chatcmpl-frag-2"
        )
        + "\r\r"
    ).encode("utf-8")
    ev3 = (
        "data: "
        + make_openai_chunk_json(
            content="🚀🎉-done", model=model, chunk_id="chatcmpl-frag-3"
        )
        + "\r\n\r\n"
    ).encode("utf-8")
    ev4 = (
        "data: "
        + make_openai_chunk_json(
            finish_reason="stop", model=model, chunk_id="chatcmpl-frag-4"
        )
        + "\r\n\r\n"
    ).encode("utf-8")
    ev5 = b"data: [DONE]\n\n"
    return [ev0, ev1, ev2, ev3, ev4, ev5]


def build_multiline_sse_events(model: str = "mock-multiline_data") -> list[bytes]:
    """Deterministic SSE events with comments, mixed CRLF/LF/CR, and multiple data: lines."""
    return [
        b": keep-alive comment\r\n\r\n",
        (
            ": leading comment\r"
            "event: message\n"
            "id: 42\r\n"
            "data: line-one\r\n"
            "data: line-two\n"
            "data: line-three\r"
            "\r\n"
        ).encode("utf-8"),
        (
            "data: "
            + make_openai_chunk_json(
                content="cr-terminated", model=model, chunk_id="chatcmpl-multi-cr"
            )
            + "\r\r"
        ).encode("utf-8"),
        b"data: [DONE]\n\n",
    ]


async def read_http_request(reader: asyncio.StreamReader) -> HttpRequest | None:
    buffered = BufferedSocketReader(reader)
    try:
        header_block = await buffered.read_until(b"\r\n\r\n", MAX_INCOMING_HEADER_BYTES)
    except EOFError:
        return None

    lines = header_block[:-4].split(b"\r\n")
    if not lines:
        raise ValueError("empty HTTP request")

    request_line_parts = lines[0].decode("latin-1").split(" ")
    if len(request_line_parts) != 3:
        raise ValueError(f"malformed HTTP request line: {lines[0]!r}")
    method, target, version = request_line_parts

    headers: dict[str, str] = {}
    raw_headers: list[tuple[str, str]] = []
    for raw_line in lines[1:]:
        if b":" not in raw_line:
            raise ValueError(f"malformed header line: {raw_line!r}")
        name_b, val_b = raw_line.split(b":", 1)
        name = name_b.decode("latin-1").strip()
        val = val_b.decode("latin-1").strip()
        raw_headers.append((name, val))
        lower = name.lower()
        if lower in headers:
            headers[lower] = f"{headers[lower]}, {val}"
        else:
            headers[lower] = val

    body = b""
    te = headers.get("transfer-encoding", "").lower()
    if "chunked" in te:
        body_parts: list[bytes] = []
        total = 0
        while True:
            size_line = await buffered.read_until(b"\r\n", 1024)
            size_str = size_line[:-2].split(b";", 1)[0].strip()
            chunk_size = int(size_str, 16)
            if chunk_size == 0:
                while True:
                    trailer = await buffered.read_until(b"\r\n", 4096)
                    if trailer == b"\r\n":
                        break
                break
            total += chunk_size
            if total > MAX_INCOMING_BODY_BYTES:
                raise ValueError("incoming chunked request body too large")
            chunk_data = await buffered.read_exact(chunk_size)
            crlf = await buffered.read_exact(2)
            if crlf != b"\r\n":
                raise ValueError("missing CRLF after chunk body")
            body_parts.append(chunk_data)
        body = b"".join(body_parts)
    elif "content-length" in headers:
        content_length = int(headers["content-length"].strip())
        if content_length < 0 or content_length > MAX_INCOMING_BODY_BYTES:
            raise ValueError(f"invalid Content-Length: {content_length}")
        if content_length > 0:
            body = await buffered.read_exact(content_length)

    parsed_url = urlsplit(target)
    return HttpRequest(
        method=method,
        target=target,
        path=parsed_url.path,
        query=parse_qs(parsed_url.query, keep_blank_values=True),
        version=version,
        headers=headers,
        raw_headers=raw_headers,
        body=body,
    )


async def write_json_response(
    writer: asyncio.StreamWriter,
    status_code: int,
    payload: Any,
    *,
    extra_headers: list[tuple[str, str]] | None = None,
) -> None:
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    headers = [
        f"HTTP/1.1 {status_code} {status_reason(status_code)}",
        "Content-Type: application/json",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    if extra_headers:
        for k, v in extra_headers:
            headers.append(f"{k}: {v}")
    raw = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii") + body
    writer.write(raw)
    await writer.drain()


async def write_fragmented_bytes(
    writer: asyncio.StreamWriter,
    payload: bytes,
    *,
    seed: int,
    min_chunk: int,
    max_chunk: int,
    delay_ms: float,
) -> None:
    rng = random.Random(seed)
    pos = 0
    total = len(payload)
    delay_s = delay_ms / 1000.0
    while pos < total:
        step = rng.randint(min_chunk, max_chunk)
        end = min(total, pos + step)
        writer.write(payload[pos:end])
        await writer.drain()
        pos = end
        if pos < total:
            if delay_s > 0:
                await asyncio.sleep(delay_s)
            else:
                await asyncio.sleep(0)


KNOWN_SCENARIOS = {
    "basic",
    "openai",
    "lockstep",
    "fragmented",
    "large_stream",
    "multiline_data",
    "oversized_event",
    "oversized_header",
    "upstream_error",
    "informational_103",
    "bad_encoding",
    "bad_content_type",
    "midstream_abort",
    "close_delimited",
    "trailing_incomplete",
}

MODEL_SCENARIO_ALIASES = {
    "large-stream": "large_stream",
    "multiline-data": "multiline_data",
    "oversized-event": "oversized_event",
    "oversized-header": "oversized_header",
    "upstream-error": "upstream_error",
    "informational-103": "informational_103",
    "103": "informational_103",
    "bad-encoding": "bad_encoding",
    "bad-content-type": "bad_content_type",
    "midstream-abort": "midstream_abort",
    "close-delimited": "close_delimited",
    "trailing-incomplete": "trailing_incomplete",
}


class MockUpstreamServer:
    """Asyncio raw TCP Mock SSE Upstream server."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._host = host
        self._requested_port = port
        self._server: asyncio.AbstractServer | None = None
        self._bound_host: str = host
        self._bound_port: int = port
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._lockstep_gates: dict[str, LockstepGate] = {}
        self.requests: deque[HttpRequest] = deque(maxlen=MAX_RECORDED_REQUESTS)

    @property
    def host(self) -> str:
        return self._bound_host

    @property
    def port(self) -> int:
        return self._bound_port

    @property
    def address(self) -> str:
        return f"{self._bound_host}:{self._bound_port}"

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._spawn_connection,
            host=self._host,
            port=self._requested_port,
            reuse_address=True,
            limit=2 * 1024 * 1024,
        )
        sockets = self._server.sockets
        if sockets:
            sockname = sockets[0].getsockname()
            self._bound_host = str(sockname[0])
            self._bound_port = int(sockname[1])

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        tasks = list(self._active_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

    def ack_lockstep(self, gate_id: str, seq: int) -> LockstepGate:
        gate = self._lockstep_gates.setdefault(gate_id, LockstepGate())
        gate.ack(seq)
        return gate

    def reset_lockstep(self, gate_id: str | None = None) -> None:
        if gate_id is None:
            self._lockstep_gates.clear()
        else:
            self._lockstep_gates.pop(gate_id, None)

    def get_lockstep_status(self, gate_id: str) -> dict[str, Any]:
        gate = self._lockstep_gates.get(gate_id)
        if gate is None:
            return {
                "id": gate_id,
                "sent": [],
                "acked": [],
                "timed_out": False,
                "completed": False,
            }
        return gate.to_dict(gate_id)

    def _acquire_lockstep_gate(self, gate_id: str) -> LockstepGate:
        existing = self._lockstep_gates.get(gate_id)
        if existing is None or existing.completed or existing.timed_out:
            gate = LockstepGate()
            self._lockstep_gates[gate_id] = gate
            return gate
        return existing

    def _spawn_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.create_task(self._handle_connection(reader, writer))
        self._active_tasks.add(task)
        task.add_done_callback(self._active_tasks.discard)

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            set_tcp_nodelay(writer)
            req = await read_http_request(reader)
            if req is None:
                return
            await self._dispatch(req, writer)
        except (
            EOFError,
            BrokenPipeError,
            ConnectionResetError,
            ConnectionAbortedError,
            asyncio.CancelledError,
        ):
            pass
        except ValueError as exc:
            try:
                await write_json_response(
                    writer, 400, {"error": {"message": str(exc), "type": "bad_request"}}
                )
            except OSError:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass

    async def _dispatch(self, req: HttpRequest, writer: asyncio.StreamWriter) -> None:
        if req.path == "/healthz":
            if req.method != "GET":
                await write_json_response(
                    writer,
                    405,
                    {"error": {"message": "method not allowed", "type": "invalid_request"}},
                )
                return
            await write_json_response(writer, 200, {"status": "ok"})
            return

        if req.path.startswith("/_control/"):
            await self._handle_control(req, writer)
            return

        if req.path == "/v1/chat/completions":
            if req.method != "POST":
                await write_json_response(
                    writer,
                    405,
                    {"error": {"message": "method not allowed", "type": "invalid_request"}},
                )
                return
            self.requests.append(req)
            await self._handle_chat_completions(req, writer)
            return

        await write_json_response(
            writer,
            404,
            {"error": {"message": f"unknown path: {req.path}", "type": "not_found"}},
        )

    async def _handle_control(
        self, req: HttpRequest, writer: asyncio.StreamWriter
    ) -> None:
        if req.path == "/_control/lockstep/ack" and req.method == "POST":
            gate_id = "default"
            seq: int | None = None
            if req.body:
                payload = json.loads(req.body.decode("utf-8"))
                gate_id = str(payload.get("id", gate_id))
                if "seq" in payload:
                    seq = int(payload["seq"])
            if "id" in req.query and req.query["id"]:
                gate_id = req.query["id"][0]
            if "seq" in req.query and req.query["seq"]:
                seq = int(req.query["seq"][0])
            if seq is None:
                await write_json_response(
                    writer, 400, {"error": {"message": "missing seq"}}
                )
                return
            gate = self.ack_lockstep(gate_id, seq)
            await write_json_response(writer, 200, gate.to_dict(gate_id))
            return

        if req.path == "/_control/lockstep/status" and req.method == "GET":
            gate_id = req.query.get("id", ["default"])[0]
            await write_json_response(writer, 200, self.get_lockstep_status(gate_id))
            return

        if req.path == "/_control/lockstep/reset" and req.method == "POST":
            gate_id = req.query.get("id", [None])[0]
            self.reset_lockstep(gate_id)
            await write_json_response(writer, 200, {"status": "reset", "id": gate_id})
            return

        if req.path == "/_control/requests" and req.method == "GET":
            await write_json_response(
                writer, 200, {"requests": [r.to_record() for r in self.requests]}
            )
            return

        if req.path == "/_control/reset" and req.method == "POST":
            self.requests.clear()
            self.reset_lockstep(None)
            await write_json_response(writer, 200, {"status": "reset"})
            return

        await write_json_response(
            writer, 404, {"error": {"message": f"unknown control endpoint: {req.path}"}}
        )

    def _resolve_scenario(self, req: HttpRequest) -> tuple[str, str, int | None]:
        """Return (scenario_name, model_name, inferred_error_status)."""
        model = "mock-model"
        if req.body:
            try:
                parsed = json.loads(req.body.decode("utf-8"))
                if isinstance(parsed, dict) and isinstance(parsed.get("model"), str):
                    model = parsed["model"]
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass

        header_scenario = req.header("x-mock-scenario")
        if header_scenario is not None and header_scenario.strip():
            raw_scenario = header_scenario.strip().lower()
            scenario = MODEL_SCENARIO_ALIASES.get(raw_scenario, raw_scenario)
            return scenario, model, None

        lower_model = model.strip().lower()
        candidate = lower_model[5:] if lower_model.startswith("mock-") else lower_model

        if candidate == "error-oversized":
            return "upstream_error", model, 500
        if candidate.startswith("error-"):
            code_part = candidate[6:]
            if code_part.isdigit():
                return "upstream_error", model, int(code_part)

        normalized = MODEL_SCENARIO_ALIASES.get(candidate, candidate)
        if normalized in KNOWN_SCENARIOS:
            return normalized, model, None

        return "basic", model, None

    async def _handle_chat_completions(
        self, req: HttpRequest, writer: asyncio.StreamWriter
    ) -> None:
        scenario, model, inferred_status = self._resolve_scenario(req)

        if scenario in {"basic", "openai"}:
            await self._scenario_basic(writer, model)
        elif scenario == "lockstep":
            await self._scenario_lockstep(req, writer, model)
        elif scenario == "fragmented":
            await self._scenario_fragmented(req, writer, model)
        elif scenario == "large_stream":
            await self._scenario_large_stream(req, writer, model)
        elif scenario == "multiline_data":
            await self._scenario_multiline_data(writer, model)
        elif scenario == "oversized_event":
            await self._scenario_oversized_event(req, writer, model)
        elif scenario == "oversized_header":
            await self._scenario_oversized_header(req, writer, model)
        elif scenario == "upstream_error":
            await self._scenario_upstream_error(req, writer, model, inferred_status)
        elif scenario == "informational_103":
            await self._scenario_informational_103(req, writer, model)
        elif scenario == "bad_encoding":
            await self._scenario_bad_encoding(req, writer)
        elif scenario == "bad_content_type":
            await self._scenario_bad_content_type(req, writer)
        elif scenario == "midstream_abort":
            await self._scenario_midstream_abort(req, writer, model)
        elif scenario == "close_delimited":
            await self._scenario_close_delimited(writer, model)
        elif scenario == "trailing_incomplete":
            await self._scenario_trailing_incomplete(writer, model)
        else:
            await write_json_response(
                writer,
                400,
                {
                    "error": {
                        "message": f"unknown mock scenario: {scenario}",
                        "type": "invalid_scenario",
                    }
                },
            )

    @staticmethod
    def _sse_chunked_headers() -> bytes:
        return (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/event-stream; charset=utf-8\r\n"
            b"Cache-Control: no-cache\r\n"
            b"Connection: close\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"\r\n"
        )

    async def _scenario_basic(self, writer: asyncio.StreamWriter, model: str) -> None:
        writer.write(self._sse_chunked_headers())
        await writer.drain()

        chunks = [
            make_openai_chunk_json(
                role="assistant", content="", model=model, chunk_id="chatcmpl-basic"
            ),
            make_openai_chunk_json(content="Hello", model=model, chunk_id="chatcmpl-basic"),
            make_openai_chunk_json(content=", ", model=model, chunk_id="chatcmpl-basic"),
            make_openai_chunk_json(
                content="FluxGate!", model=model, chunk_id="chatcmpl-basic"
            ),
            make_openai_chunk_json(
                finish_reason="stop", model=model, chunk_id="chatcmpl-basic"
            ),
        ]
        for payload in chunks:
            writer.write(encode_http_chunk(f"data: {payload}\n\n".encode("utf-8")))
            await writer.drain()

        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_lockstep(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        gate_id = req.header("x-mock-lockstep-id", "default") or "default"
        event_count = req.header_int("x-mock-events", 5, minimum=1)
        step_timeout_ms = req.header_float("x-mock-step-timeout-ms", 5000.0, minimum=10.0)
        step_timeout_s = step_timeout_ms / 1000.0

        gate = self._acquire_lockstep_gate(gate_id)

        writer.write(self._sse_chunked_headers())
        await writer.drain()

        for seq in range(event_count):
            event_json = make_openai_chunk_json(
                content=f"lockstep-{seq}",
                role="assistant" if seq == 0 else None,
                model=model,
                chunk_id=f"chatcmpl-lockstep-{seq}",
            )
            sse_bytes = f"data: {event_json}\n\n".encode("utf-8")
            gate.sent.append(seq)
            writer.write(encode_http_chunk(sse_bytes))
            await writer.drain()

            acked = await gate.wait_ack(seq, step_timeout_s)
            if not acked:
                # Abort without terminating chunk or [DONE] so deadlock is immediately visible.
                return

        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()
        gate.completed = True

    async def _scenario_fragmented(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        seed = req.header_int("x-mock-seed", 42)
        min_chunk = req.header_int("x-mock-min-chunk", 1, minimum=1)
        max_chunk = req.header_int("x-mock-max-chunk", 7, minimum=min_chunk)
        delay_ms = req.header_float("x-mock-delay-ms", 0.5, minimum=0.0)

        sse_stream = b"".join(build_fragmented_sse_events(model))

        # Slice the decoded SSE stream into small HTTP chunks so multi-byte UTF-8 and
        # SSE delimiters are split across HTTP chunk boundaries as well as TCP writes.
        chunk_rng = random.Random(seed ^ 0x5A5A5A5A)
        wire_parts = [self._sse_chunked_headers()]
        pos = 0
        while pos < len(sse_stream):
            http_chunk_len = chunk_rng.randint(5, 19)
            end = min(len(sse_stream), pos + http_chunk_len)
            wire_parts.append(encode_http_chunk(sse_stream[pos:end]))
            pos = end
        wire_parts.append(FINAL_HTTP_CHUNK)
        full_wire = b"".join(wire_parts)

        await write_fragmented_bytes(
            writer,
            full_wire,
            seed=seed,
            min_chunk=min_chunk,
            max_chunk=max_chunk,
            delay_ms=delay_ms,
        )

    async def _scenario_large_stream(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        total_bytes = req.header_int(
            "x-mock-total-bytes", 9 * 1024 * 1024, minimum=1024
        )
        event_payload_bytes = req.header_int(
            "x-mock-event-payload-bytes", 4096, minimum=64
        )

        writer.write(self._sse_chunked_headers())
        await writer.drain()

        pad_base = "A" * max(1, event_payload_bytes - 160)
        sent_decoded_bytes = 0
        seq = 0
        while sent_decoded_bytes <= total_bytes:
            content = f"seq={seq:06d}:{pad_base}"
            event_json = make_openai_chunk_json(
                content=content,
                model=model,
                chunk_id=f"chatcmpl-large-{seq}",
            )
            sse_event = f"data: {event_json}\n\n".encode("utf-8")
            writer.write(encode_http_chunk(sse_event))
            sent_decoded_bytes += len(sse_event)
            seq += 1
            if seq % 16 == 0:
                await writer.drain()

        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_multiline_data(
        self, writer: asyncio.StreamWriter, model: str
    ) -> None:
        writer.write(self._sse_chunked_headers())
        await writer.drain()

        for event_bytes in build_multiline_sse_events(model):
            writer.write(encode_http_chunk(event_bytes))
            await writer.drain()

        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_oversized_event(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        event_bytes = req.header_int("x-mock-event-bytes", 70000, minimum=18)
        prefix_events = req.header_int("x-mock-prefix-events", 0, minimum=0)
        terminate = req.header_bool("x-mock-terminate", False)

        writer.write(self._sse_chunked_headers())
        await writer.drain()

        for i in range(prefix_events):
            ev_json = make_openai_chunk_json(
                content=f"prefix-{i}", model=model, chunk_id=f"chatcmpl-prefix-{i}"
            )
            writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await writer.drain()

        slice_size = 4096
        if terminate:
            prefix = b'data: {"pad":"'
            suffix = b'"}\n\n'
            pad_len = event_bytes - len(prefix) - len(suffix)
            if pad_len < 0:
                raise ValueError("x-mock-event-bytes too small for terminated event")
            writer.write(encode_http_chunk(prefix))
            await writer.drain()
            remaining = pad_len
            while remaining > 0:
                chunk_len = min(slice_size, remaining)
                writer.write(encode_http_chunk(b"x" * chunk_len))
                await writer.drain()
                remaining -= chunk_len
            writer.write(encode_http_chunk(suffix))
            writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
            writer.write(FINAL_HTTP_CHUNK)
            await writer.drain()
        else:
            prefix = b"data: "
            writer.write(encode_http_chunk(prefix))
            await writer.drain()
            remaining = event_bytes - len(prefix)
            while remaining > 0:
                chunk_len = min(slice_size, remaining)
                writer.write(encode_http_chunk(b"x" * chunk_len))
                await writer.drain()
                remaining -= chunk_len

    async def _scenario_oversized_header(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        header_bytes = req.header_int("x-mock-header-bytes", 16385, minimum=153)
        fragmented = req.header_bool("x-mock-fragmented", True)
        seed = req.header_int("x-mock-seed", 7)
        delay_ms = req.header_float("x-mock-delay-ms", 0.2, minimum=0.0)

        raw_headers = build_exact_size_headers(header_bytes, status_code=200)
        if fragmented:
            await write_fragmented_bytes(
                writer,
                raw_headers,
                seed=seed,
                min_chunk=1,
                max_chunk=37,
                delay_ms=delay_ms,
            )
        else:
            writer.write(raw_headers)
            await writer.drain()

        ev_json = make_openai_chunk_json(
            content="header-ok", model=model, chunk_id="chatcmpl-header"
        )
        writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_upstream_error(
        self,
        req: HttpRequest,
        writer: asyncio.StreamWriter,
        model: str,
        inferred_status: int | None,
    ) -> None:
        default_status = inferred_status if inferred_status is not None else 500
        status_code = req.header_int("x-mock-status", default_status, minimum=400)
        content_type = req.header("x-mock-content-type", "application/json") or "application/json"
        truncate_body = req.header_bool("x-mock-truncate-body", False)
        use_chunked = req.header_bool("x-mock-chunked", False)

        default_body_bytes = 70000 if model.strip().lower() == "mock-error-oversized" else None
        raw_body_bytes_hdr = req.header("x-mock-error-body-bytes")
        body_bytes_target = (
            int(raw_body_bytes_hdr.strip())
            if raw_body_bytes_hdr is not None
            else default_body_bytes
        )

        if body_bytes_target is not None:
            body = build_exact_size_json_error(body_bytes_target, status_code)
        else:
            body = json.dumps(
                {
                    "error": {
                        "message": f"mock upstream error {status_code}",
                        "type": "upstream_error",
                        "code": status_code,
                    }
                },
                separators=(",", ":"),
            ).encode("utf-8")

        header_lines = [
            f"HTTP/1.1 {status_code} {status_reason(status_code)}",
            f"Content-Type: {content_type}",
            "Connection: close",
            "X-Upstream-Internal: secret-debug-header",
        ]

        www_auth = req.header("x-mock-www-authenticate")
        if www_auth is None and status_code == 401:
            www_auth = 'Bearer realm="fluxgate", error="invalid_token"'
        if www_auth is not None:
            header_lines.append(f"WWW-Authenticate: {www_auth}")

        retry_after = req.header("x-mock-retry-after")
        if retry_after is None and status_code == 429:
            retry_after = "30"
        if retry_after is not None:
            header_lines.append(f"Retry-After: {retry_after}")

        if use_chunked:
            header_lines.append("Transfer-Encoding: chunked")
        else:
            header_lines.append(f"Content-Length: {len(body)}")

        writer.write(("\r\n".join(header_lines) + "\r\n\r\n").encode("ascii"))
        await writer.drain()

        if truncate_body:
            half = max(1, len(body) // 2)
            if use_chunked:
                writer.write(encode_http_chunk(body[:half]))
            else:
                writer.write(body[:half])
            await writer.drain()
            return

        if use_chunked:
            for pos in range(0, len(body), 4096):
                writer.write(encode_http_chunk(body[pos : pos + 4096]))
                await writer.drain()
            writer.write(FINAL_HTTP_CHUNK)
            await writer.drain()
        else:
            for pos in range(0, len(body), 8192):
                writer.write(body[pos : pos + 8192])
                await writer.drain()

    async def _scenario_informational_103(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        interim_count = req.header_int("x-mock-interim-count", 1, minimum=1)
        interim_status = req.header_int("x-mock-interim-status", 103, minimum=100)
        if interim_status > 199:
            raise ValueError(f"interim status must be 1xx, got {interim_status}")

        for i in range(interim_count):
            interim = (
                f"HTTP/1.1 {interim_status} {status_reason(interim_status)}\r\n"
                f"Link: </hint-{i}.css>; rel=preload; as=style\r\n"
                "\r\n"
            ).encode("ascii")
            writer.write(interim)
            await writer.drain()

        writer.write(self._sse_chunked_headers())
        await writer.drain()

        for i, text in enumerate(("after-", "interim")):
            ev_json = make_openai_chunk_json(
                content=text, model=model, chunk_id=f"chatcmpl-103-{i}"
            )
            writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await writer.drain()

        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_bad_encoding(
        self, req: HttpRequest, writer: asyncio.StreamWriter
    ) -> None:
        encoding = req.header("x-mock-content-encoding", "gzip") or "gzip"
        headers = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/event-stream; charset=utf-8\r\n"
            f"Content-Encoding: {encoding}\r\n"
            "Cache-Control: no-cache\r\n"
            "Connection: close\r\n"
            "Transfer-Encoding: chunked\r\n"
            "\r\n"
        ).encode("ascii")
        ev_json = make_openai_chunk_json(
            content="encoded-stream", model="mock-bad_encoding", chunk_id="chatcmpl-enc"
        )
        writer.write(headers)
        writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        writer.write(encode_http_chunk(b"data: [DONE]\n\n"))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()

    async def _scenario_bad_content_type(
        self, req: HttpRequest, writer: asyncio.StreamWriter
    ) -> None:
        content_type = (
            req.header("x-mock-content-type", "text/event-stream-invalid")
            or "text/event-stream-invalid"
        )
        body = b'{"status":"not-sse"}'
        headers = (
            "HTTP/1.1 200 OK\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")
        writer.write(headers + body)
        await writer.drain()

    async def _scenario_midstream_abort(
        self, req: HttpRequest, writer: asyncio.StreamWriter, model: str
    ) -> None:
        event_count = req.header_int("x-mock-events", 2, minimum=1)
        delay_ms = req.header_float("x-mock-delay-ms", 5.0, minimum=0.0)

        writer.write(self._sse_chunked_headers())
        await writer.drain()

        for seq in range(event_count):
            ev_json = make_openai_chunk_json(
                content=f"partial-{seq}", model=model, chunk_id=f"chatcmpl-abort-{seq}"
            )
            writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await writer.drain()
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
        # Intentionally return without writing FINAL_HTTP_CHUNK or data: [DONE].

    async def _scenario_close_delimited(
        self, writer: asyncio.StreamWriter, model: str
    ) -> None:
        headers = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/event-stream; charset=utf-8\r\n"
            b"Cache-Control: no-cache\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )
        writer.write(headers)
        await writer.drain()

        for seq, text in enumerate(("close-", "delimited")):
            ev_json = make_openai_chunk_json(
                content=text, model=model, chunk_id=f"chatcmpl-close-{seq}"
            )
            writer.write(f"data: {ev_json}\n\n".encode("utf-8"))
            await writer.drain()

        writer.write(b"data: [DONE]\n\n")
        await writer.drain()

    async def _scenario_trailing_incomplete(
        self, writer: asyncio.StreamWriter, model: str
    ) -> None:
        writer.write(self._sse_chunked_headers())
        await writer.drain()

        ev_json = make_openai_chunk_json(
            content="complete-first", model=model, chunk_id="chatcmpl-trail-0"
        )
        writer.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        writer.write(encode_http_chunk(b'data: {"truncated":true'))
        writer.write(FINAL_HTTP_CHUNK)
        await writer.drain()


async def run_server_cli(host: str, port: int, port_file: str | None) -> None:
    server = MockUpstreamServer(host=host, port=port)
    await server.start()

    if port_file:
        with open(port_file, "w", encoding="utf-8") as fh:
            fh.write(f"{server.port}\n")

    print(f"LISTENING {server.address}", flush=True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await stop_event.wait()
    finally:
        await server.stop()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="FluxGate deterministic raw-TCP Mock SSE Upstream server"
    )
    parser.add_argument(
        "--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1)"
    )
    parser.add_argument(
        "--port", type=int, default=9000, help="Bind port, 0 for ephemeral (default: 9000)"
    )
    parser.add_argument(
        "--port-file",
        default=None,
        help="Optional file path to write the bound port once listening",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        asyncio.run(run_server_cli(args.host, args.port, args.port_file))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
