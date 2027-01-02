#!/usr/bin/env python3
"""Deterministic, zero-dependency asyncio raw-TCP Mock SSE Upstream for FluxGate.

Speaks raw HTTP/1.1 over TCP so tests can control exact HTTP framing, header sizes,
guaranteed multi-byte UTF-8 and SSE delimiter fragmentation, exclusive generation-bound
lockstep per-event gating, informational 1xx headers, non-SSE/error responses, and
abnormal mid-stream TCP aborts.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
from collections import deque
from dataclasses import dataclass, field
import json
import math
import random
import re
import signal
import socket
import sys
import time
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
    409: "Conflict",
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
MAX_ABORT_TIMESTAMPS = 65536
MAX_INACTIVE_GATES = 128
MAX_CUSTOM_SSE_TOTAL_BYTES = 32 * 1024 * 1024
MAX_BENCH_STREAM_BYTES = 32 * 1024 * 1024
MAX_BENCH_CACHE_ENTRIES = 64
MAX_BENCH_CACHE_BYTES = 32 * 1024 * 1024
MAX_MODEL_NAME_BYTES = 256

DEFAULT_BENCH_PATTERNS: tuple[str, ...] = (
    "SECRET_TOKEN_ALPHA_01",
    "APIKEY_BETA_99887766",
    "INTERNAL_KEY_GAMMA_42",
    "CREDENTIAL_DELTA_7788",
    "PRIVATE_SIGN_EPSILON",
    "AUTH_BEARER_ZETA_0099",
    "SESSION_SALT_ETA_1234",
    "TOKEN_OMEGA_55443322",
)

# Strict full-string anchors (\A...\Z) so trailing bare LF never matches `$`.
# RFC 9110 §5.6.2 token characters (tchar).
HEADER_NAME_RE = re.compile(r"\A[!#$%&'*+\-.^_`|~0-9A-Za-z]+\Z")
DECIMAL_UINT_RE = re.compile(r"\A[0-9]+\Z")
HEX_UINT_RE = re.compile(r"\A[0-9A-Fa-f]+\Z")
HTTP_VERSION_RE = re.compile(r"\AHTTP/1\.[01]\Z")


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


class ScenarioParams:
    """Resolve scenario parameters across X-Mock-* headers, JSON body `mock`, and overrides.

    Priority (highest to lowest):
      1. Explicit `X-Mock-*` request header (direct mock tests)
      2. JSON request body `"mock": { ... }` object (preserved end-to-end through FluxGate)
      3. Queued override from `POST /_control/next_scenario` (for fixed-payload SDK clients)
      4. Caller-supplied default
    """

    def __init__(
            self,
            req: HttpRequest,
            body_mock: dict[str, Any],
            control_override: dict[str, Any],
    ) -> None:
        self._req = req
        self._body_mock = body_mock
        self._override = control_override

    def _raw_lookup(self, header_name: str, key: str) -> tuple[bool, Any]:
        hdr = self._req.header(header_name)
        if hdr is not None:
            return True, hdr
        if key in self._body_mock and self._body_mock[key] is not None:
            return True, self._body_mock[key]
        if key in self._override and self._override[key] is not None:
            return True, self._override[key]
        return False, None

    def get_str(
            self, header_name: str, key: str, default: str | None = None
    ) -> str | None:
        found, raw = self._raw_lookup(header_name, key)
        if not found:
            return default
        if not isinstance(raw, str):
            raise ValueError(f"parameter {key!r} must be a string")
        return raw

    def get_int(
            self,
            header_name: str,
            key: str,
            default: int,
            *,
            minimum: int | None = None,
            maximum: int | None = None,
    ) -> int:
        found, raw = self._raw_lookup(header_name, key)
        if not found:
            value = default
        else:
            if isinstance(raw, bool):
                raise ValueError(f"parameter {key!r} must be an integer, not bool")
            if isinstance(raw, int):
                value = raw
            elif isinstance(raw, str):
                stripped = raw.strip(" \t")
                if not stripped:
                    raise ValueError(f"parameter {key!r} must be an integer")
                value = int(stripped)
            else:
                raise ValueError(f"parameter {key!r} must be an integer")
        if minimum is not None and value < minimum:
            raise ValueError(f"parameter {key!r} must be >= {minimum}, got {value}")
        if maximum is not None and value > maximum:
            raise ValueError(f"parameter {key!r} must be <= {maximum}, got {value}")
        return value

    def get_optional_int(
            self,
            header_name: str,
            key: str,
            default: int | None = None,
            *,
            minimum: int | None = None,
            maximum: int | None = None,
    ) -> int | None:
        found, _ = self._raw_lookup(header_name, key)
        if not found:
            if default is not None:
                if minimum is not None and default < minimum:
                    raise ValueError(f"parameter {key!r} must be >= {minimum}, got {default}")
                if maximum is not None and default > maximum:
                    raise ValueError(f"parameter {key!r} must be <= {maximum}, got {default}")
            return default
        return self.get_int(header_name, key, 0, minimum=minimum, maximum=maximum)

    def get_float(
            self,
            header_name: str,
            key: str,
            default: float,
            *,
            minimum: float | None = None,
    ) -> float:
        found, raw = self._raw_lookup(header_name, key)
        if not found:
            value = default
        else:
            if isinstance(raw, bool):
                raise ValueError(f"parameter {key!r} must be a number, not bool")
            if isinstance(raw, (int, float)):
                try:
                    value = float(raw)
                except OverflowError as exc:
                    raise ValueError(f"parameter {key!r} overflows finite float") from exc
            elif isinstance(raw, str):
                stripped = raw.strip(" \t")
                try:
                    value = float(stripped)
                except (ValueError, OverflowError) as exc:
                    raise ValueError(f"parameter {key!r} must be a finite number") from exc
            else:
                raise ValueError(f"parameter {key!r} must be a number")
        if not math.isfinite(value):
            raise ValueError(f"parameter {key!r} must be finite, got {value!r}")
        if minimum is not None and value < minimum:
            raise ValueError(f"parameter {key!r} must be >= {minimum}, got {value}")
        return value

    def get_bool(self, header_name: str, key: str, default: bool) -> bool:
        found, raw = self._raw_lookup(header_name, key)
        if not found:
            return default
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            normalized = raw.strip(" \t").lower()
            if normalized in {"1", "true", "yes", "on"}:
                return True
            if normalized in {"0", "false", "no", "off"}:
                return False
        raise ValueError(f"invalid boolean for parameter {key!r}: {raw!r}")

    def get_list(self, key: str, default: list[Any] | None = None) -> list[Any] | None:
        if key in self._body_mock and self._body_mock[key] is not None:
            raw = self._body_mock[key]
        elif key in self._override and self._override[key] is not None:
            raw = self._override[key]
        else:
            return default
        if not isinstance(raw, list):
            raise ValueError(f"parameter {key!r} must be a list")
        return raw


class ResponseChannel:
    """Thin StreamWriter wrapper tracking response commitment and bounded shutdown."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        self.committed = False

    @property
    def writer(self) -> asyncio.StreamWriter:
        return self._writer

    def write(self, data: bytes) -> None:
        if data:
            self.committed = True
            self._writer.write(data)

    async def drain(self) -> None:
        await self._writer.drain()

    def abort(self) -> None:
        transport = self._writer.transport
        if transport is not None:
            transport.abort()
        else:
            self._writer.close()

    async def close_bounded(
            self, *, force_abort: bool = False, timeout_s: float = 1.0
    ) -> None:
        if force_abort:
            self.abort()
            return
        try:
            self._writer.close()
            await asyncio.wait_for(self._writer.wait_closed(), timeout=timeout_s)
        except (asyncio.TimeoutError, OSError, asyncio.CancelledError):
            self.abort()


class LockstepConflictError(Exception):
    """Raised on lockstep ownership, generation, or unsent-sequence conflicts."""


@dataclass
class LockstepGate:
    generation: int
    owner_task: asyncio.Task[None] | None = None
    owner_channel: ResponseChannel | None = None
    events: dict[int, asyncio.Event] = field(default_factory=dict)
    sent: list[int] = field(default_factory=list)
    acked: list[int] = field(default_factory=list)
    active: bool = True
    abandoned: bool = False
    timed_out: bool = False
    completed: bool = False

    def register_sent(self, seq: int) -> None:
        """Register seq before writing it to TCP so fast ACK-before-wait is accepted."""
        self.events[seq] = asyncio.Event()
        self.sent.append(seq)

    def ack(self, seq: int, generation: int) -> None:
        if not self.active:
            raise LockstepConflictError("lockstep gate is not active")
        if generation != self.generation:
            raise LockstepConflictError(
                f"stale lockstep generation {generation}; active generation is {self.generation}"
            )
        ev = self.events.get(seq)
        if ev is None:
            raise LockstepConflictError(f"sequence {seq} has not been sent yet")
        if seq not in self.acked:
            self.acked.append(seq)
        ev.set()

    async def wait_ack(
            self,
            seq: int,
            timeout_s: float,
            reader: asyncio.StreamReader,
            *,
            eof_task: asyncio.Task[None] | None = None,
    ) -> str:
        """Wait for seq ACK while also observing peer disconnect.

        Prioritizes disconnect over simultaneous ACK so a half-closed/disconnected
        peer does not spuriously advance the stream. When `eof_task` is provided by
        the caller, reuses that single EOF observer without spawning a second
        concurrent `reader.read(1)` and without cancelling the caller's task.
        Returns one of: "acked", "timeout", "disconnected".
        """
        ev = self.events[seq]
        if reader.at_eof() or (eof_task is not None and eof_task.done()):
            self.abandoned = True
            return "disconnected"
        if ev.is_set():
            return "acked"

        ack_task = asyncio.create_task(ev.wait())
        owns_eof = eof_task is None
        active_eof_task: asyncio.Task[Any] = (
            asyncio.create_task(reader.read(1)) if owns_eof else eof_task
        )
        try:
            done, pending = await asyncio.wait(
                {ack_task, active_eof_task},
                timeout=timeout_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            to_cancel = [t for t in pending if t is ack_task or owns_eof]
            for task in to_cancel:
                task.cancel()
            if to_cancel:
                await asyncio.gather(*to_cancel, return_exceptions=True)

            if not done:
                self.timed_out = True
                return "timeout"
            # Disconnect takes strict precedence if EOF arrived before, with, or during cleanup.
            if (active_eof_task in done and not active_eof_task.cancelled()) or reader.at_eof():
                self.abandoned = True
                return "disconnected"
            if ack_task in done and not ack_task.cancelled():
                return "acked"
            self.abandoned = True
            return "disconnected"
        finally:
            cleanup: list[asyncio.Task[Any]] = []
            if not ack_task.done():
                ack_task.cancel()
                cleanup.append(ack_task)
            if owns_eof:
                if not active_eof_task.done():
                    active_eof_task.cancel()
                # Always retrieve any exception from an owned eof_task even if already done.
                cleanup.append(active_eof_task)
            if cleanup:
                await asyncio.gather(*cleanup, return_exceptions=True)

    def to_dict(self, gate_id: str) -> dict[str, Any]:
        return {
            "id": gate_id,
            "generation": self.generation,
            "sent": list(self.sent),
            "acked": list(self.acked),
            "active": self.active,
            "abandoned": self.abandoned,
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


def slice_with_mandatory_splits(
        data: bytes,
        mandatory_offsets: set[int],
        *,
        seed: int,
        min_step: int,
        max_step: int,
) -> list[bytes]:
    """Slice `data` into deterministic chunks while guaranteeing every offset in mandatory_offsets."""
    total = len(data)
    valid_cuts = sorted(o for o in mandatory_offsets if 0 < o < total)
    rng = random.Random(seed)
    chunks: list[bytes] = []
    pos = 0
    cut_idx = 0
    while pos < total:
        while cut_idx < len(valid_cuts) and valid_cuts[cut_idx] <= pos:
            cut_idx += 1
        next_mandatory = valid_cuts[cut_idx] if cut_idx < len(valid_cuts) else total
        step = rng.randint(min_step, max_step)
        end = min(total, pos + step, next_mandatory)
        chunks.append(data[pos:end])
        pos = end
    return chunks


def build_fragmented_http_chunks(
        model: str,
        *,
        seed: int,
) -> tuple[list[bytes], set[int]]:
    """Build deterministic HTTP chunk payloads that are guaranteed to split UTF-8 and SSE delimiters.

    Returns (http_chunk_payloads, mandatory_sse_offsets).
    """
    sse_stream = b"".join(build_fragmented_sse_events(model))
    mandatory: set[int] = set()

    # Guaranteed splits inside 2-byte, 3-byte, and 4-byte UTF-8 sequences.
    for token, inner_offset in (
            ("é".encode("utf-8"), 1),  # 2-byte UTF-8 (split 1 | 1)
            ("你".encode("utf-8"), 1),  # 3-byte UTF-8 (split 1 | 2)
            ("界".encode("utf-8"), 2),  # 3-byte UTF-8 (split 2 | 1)
            ("🚀".encode("utf-8"), 2),  # 4-byte UTF-8 (split 2 | 2)
            ("🎉".encode("utf-8"), 1),  # 4-byte UTF-8 (split 1 | 3)
    ):
        idx = sse_stream.find(token)
        if idx != -1:
            mandatory.add(idx + inner_offset)

    # Guaranteed splits inside \r\n\r\n, \n\n, and \r\r event delimiters.
    for delim, inner_offset in (
            (b"\r\n\r\n", 1),  # \r | \n\r\n
            (b"\r\n\r\n", 3),  # \r\n\r | \n
            (b"\n\n", 1),  # \n | \n
            (b"\r\r", 1),  # \r | \r
    ):
        idx = sse_stream.find(delim)
        if idx != -1:
            mandatory.add(idx + inner_offset)

    payloads = slice_with_mandatory_splits(
        sse_stream,
        mandatory,
        seed=seed ^ 0x5A5A5A5A,
        min_step=5,
        max_step=19,
    )
    return payloads, mandatory


def build_fragmented_wire_writes(
        headers: bytes,
        model: str,
        *,
        seed: int,
        min_chunk: int,
        max_chunk: int,
) -> list[bytes]:
    """Build deterministic wire write slices guaranteeing splits across headers, framing, UTF-8, and delimiters."""
    http_payloads, mandatory_sse_cuts = build_fragmented_http_chunks(model, seed=seed)
    wire_parts = [headers]
    mandatory_wire_cuts: set[int] = set()

    # Guaranteed splits inside HTTP headers (status line and terminating CRLF CRLF).
    mandatory_wire_cuts.add(5)
    if len(headers) >= 2:
        mandatory_wire_cuts.add(len(headers) - 2)

    cursor = len(headers)
    sse_cursor = 0
    for idx, payload in enumerate(http_payloads):
        encoded = encode_http_chunk(payload)
        if idx == 0:
            # Split inside the first HTTP chunk size line (hex | \r\n).
            size_crlf = encoded.find(b"\r\n")
            if size_crlf > 0:
                mandatory_wire_cuts.add(cursor + size_crlf + 1)
        wire_parts.append(encoded)
        cursor += len(encoded)
        sse_cursor += len(payload)
        if sse_cursor in mandatory_sse_cuts:
            mandatory_wire_cuts.add(cursor)

    # Split inside final chunk 0\r\n\r\n.
    mandatory_wire_cuts.add(cursor + 2)
    wire_parts.append(FINAL_HTTP_CHUNK)
    full_wire = b"".join(wire_parts)

    return slice_with_mandatory_splits(
        full_wire,
        mandatory_wire_cuts,
        seed=seed,
        min_step=min_chunk,
        max_step=max_chunk,
    )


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
    if not lines or not lines[0]:
        raise ValueError("empty HTTP request")

    if b"\r" in lines[0] or b"\n" in lines[0]:
        raise ValueError("bare CR/LF in request line")

    request_line_parts = lines[0].decode("latin-1").split(" ")
    if len(request_line_parts) != 3:
        raise ValueError(f"malformed HTTP request line: {lines[0]!r}")
    method, target, version = request_line_parts
    if not method or not HEADER_NAME_RE.match(method):
        raise ValueError(f"invalid HTTP method: {method!r}")
    if not target:
        raise ValueError("empty HTTP request target")
    if not HTTP_VERSION_RE.match(version):
        raise ValueError(f"unsupported HTTP version: {version!r}")

    headers: dict[str, str] = {}
    raw_headers: list[tuple[str, str]] = []
    content_lengths: list[int] = []
    transfer_encodings: list[str] = []

    for raw_line in lines[1:]:
        if b"\r" in raw_line or b"\n" in raw_line:
            raise ValueError("bare CR/LF in header line")
        if b":" not in raw_line:
            raise ValueError(f"malformed header line: {raw_line!r}")
        name_b, val_b = raw_line.split(b":", 1)
        # RFC 9112 §5.1: no whitespace allowed between field-name and colon.
        name = name_b.decode("latin-1")
        if not HEADER_NAME_RE.match(name):
            raise ValueError(f"invalid header field name: {name!r}")
        val = val_b.decode("latin-1").strip(" \t")
        raw_headers.append((name, val))
        lower = name.lower()
        if lower == "content-length":
            for part in val.split(","):
                token = part.strip(" \t")
                if not DECIMAL_UINT_RE.match(token):
                    raise ValueError(f"invalid Content-Length value: {val!r}")
                content_lengths.append(int(token))
        elif lower == "transfer-encoding":
            tokens = [t.strip(" \t").lower() for t in val.split(",") if t.strip(" \t")]
            if not tokens:
                raise ValueError("empty Transfer-Encoding header")
            transfer_encodings.extend(tokens)

        if lower in headers:
            headers[lower] = f"{headers[lower]}, {val}"
        else:
            headers[lower] = val

    if transfer_encodings and content_lengths:
        raise ValueError("conflicting Transfer-Encoding and Content-Length headers")

    body = b""
    if transfer_encodings:
        if transfer_encodings != ["chunked"]:
            raise ValueError(f"unsupported Transfer-Encoding: {transfer_encodings!r}")
        body_parts: list[bytes] = []
        total = 0
        while True:
            size_line = await buffered.read_until(b"\r\n", 1024)
            raw_size_line = size_line[:-2]
            if b"\r" in raw_size_line or b"\n" in raw_size_line:
                raise ValueError("bare CR/LF in chunk size line")
            # RFC 9112 §7.1.1: no leading whitespace before chunk-size hex digits;
            # optional BWS is only allowed before a `;chunk-ext` delimiter.
            if b";" in raw_size_line:
                size_bytes = raw_size_line.split(b";", 1)[0].rstrip(b" \t")
            else:
                size_bytes = raw_size_line
            try:
                size_token = size_bytes.decode("ascii")
            except UnicodeDecodeError as exc:
                raise ValueError("non-ASCII chunk size") from exc
            if not HEX_UINT_RE.match(size_token):
                raise ValueError(f"invalid chunk size: {size_token!r}")
            chunk_size = int(size_token, 16)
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
    elif content_lengths:
        if len(set(content_lengths)) != 1:
            raise ValueError(f"conflicting Content-Length values: {content_lengths!r}")
        content_length = content_lengths[0]
        if content_length > MAX_INCOMING_BODY_BYTES:
            raise ValueError(f"Content-Length exceeds limit: {content_length}")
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
        channel: ResponseChannel,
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
    channel.write(raw)
    await channel.drain()


async def write_slices(
        channel: ResponseChannel,
        slices: list[bytes],
        *,
        delay_ms: float,
) -> None:
    delay_s = delay_ms / 1000.0
    last_idx = len(slices) - 1
    for idx, piece in enumerate(slices):
        channel.write(piece)
        await channel.drain()
        if idx < last_idx:
            if delay_s > 0:
                await asyncio.sleep(delay_s)
            else:
                await asyncio.sleep(0)


async def _wait_for_eof(reader: asyncio.StreamReader) -> None:
    """Resolve only when the peer closes the connection (EOF) or errors."""
    while not reader.at_eof():
        try:
            data = await reader.read(1)
        except (OSError, EOFError, ConnectionError):
            return
        if not data:
            return


async def wait_delay_or_disconnect(
        reader: asyncio.StreamReader,
        delay_s: float,
) -> str:
    """Wait up to delay_s while detecting peer EOF/disconnect immediately.

    Returns "elapsed" if delay_s passed while connected, or "disconnected" on peer EOF/error.
    Guarantees cleanup/cancellation of any background read task in `finally:`.
    """
    if reader.at_eof():
        return "disconnected"
    if delay_s <= 0:
        await asyncio.sleep(0)
        return "disconnected" if reader.at_eof() else "elapsed"

    eof_task = asyncio.create_task(_wait_for_eof(reader))
    try:
        done, pending = await asyncio.wait(
            {eof_task},
            timeout=delay_s,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        if done or reader.at_eof():
            return "disconnected"
        return "elapsed"
    finally:
        if not eof_task.done():
            eof_task.cancel()
            await asyncio.gather(eof_task, return_exceptions=True)


class _DataStreamTracker:
    """Tracks one data-plane `/v1/chat/completions` connection with exact-once outcome."""

    def __init__(
            self,
            server: MockUpstreamServer,
            stream_id: int,
            generation: int,
    ) -> None:
        self._server = server
        self._stream_id = stream_id
        self._generation = generation
        self._client_stream_id: str | None = None
        self._entered = False
        self._outcome: str | None = None
        self._closed = False

    def set_client_stream_id(self, client_stream_id: str | None) -> None:
        self._client_stream_id = client_stream_id

    def record_scenario(self, scenario: str) -> None:
        if self._generation == self._server._stats_generation:
            self._server._scenario_counts[scenario] = (
                self._server._scenario_counts.get(scenario, 0) + 1
            )

    def mark_entered(self) -> None:
        if self._entered:
            return
        self._entered = True
        if self._generation == self._server._stats_generation:
            self._server._entered_streams += 1

    def mark_completed(self) -> None:
        if self._outcome is not None:
            return
        self._outcome = "completed"
        if self._generation == self._server._stats_generation:
            self._server._completed_streams += 1

    def mark_aborted(self) -> None:
        if self._outcome is not None:
            return
        self._outcome = "aborted"
        if self._generation == self._server._stats_generation:
            ts = time.monotonic()
            self._server._aborted_streams += 1
            self._server._last_abort_monotonic = ts
            if self._client_stream_id is not None:
                self._server._record_abort_timestamp(self._client_stream_id, ts)

    def record_burst_event(self) -> None:
        if self._generation == self._server._stats_generation:
            self._server._burst_events_written += 1

    def record_custom_event(self) -> None:
        if self._generation == self._server._stats_generation:
            self._server._custom_events_written += 1

    def record_bench_event(self) -> None:
        if self._generation == self._server._stats_generation:
            self._server._bench_events_written += 1

    def record_interim_response(self) -> None:
        if self._generation == self._server._stats_generation:
            self._server._interim_responses_sent += 1

    def finish(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._outcome is None:
            self.mark_aborted()
        self._server._active_data_streams.pop(self._stream_id, None)


@dataclass(frozen=True)
class _CustomFrame:
    data: bytes
    delay_ms: float = 0.0
    barrier: bool | None = None


def _validate_utf8_str(value: str, label: str) -> bytes:
    """Validate that `value` encodes cleanly as strict UTF-8 (rejects lone surrogates)."""
    try:
        return value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{label} contains invalid UTF-8 / lone surrogate: {exc}") from exc


def _decode_custom_bytes(
        *,
        text: Any = None,
        hex_str: Any = None,
        b64_str: Any = None,
        label: str,
) -> bytes:
    provided = sum(1 for v in (text, hex_str, b64_str) if v is not None)
    if provided != 1:
        raise ValueError(f"{label} must specify exactly one of 'text', 'hex', or 'base64'")
    if text is not None:
        if not isinstance(text, str):
            raise ValueError(f"{label} 'text' must be a string")
        return _validate_utf8_str(text, f"{label} 'text'")
    if hex_str is not None:
        if not isinstance(hex_str, str):
            raise ValueError(f"{label} 'hex' must be a string")
        try:
            return bytes.fromhex(hex_str)
        except ValueError as exc:
            raise ValueError(f"{label} has invalid hex: {exc}") from exc
    if not isinstance(b64_str, str):
        raise ValueError(f"{label} 'base64' must be a string")
    try:
        return base64.b64decode(b64_str, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError(f"{label} has invalid base64: {exc}") from exc


def build_bench_stream_chunks(
        *,
        mode: str,
        seed: int,
        event_count: int,
        chunk_chars: int,
        pattern_every: int,
        include_role: bool,
        patterns: tuple[str, ...],
        model: str,
) -> tuple[bytes, ...]:
    """Deterministically build pre-encoded HTTP chunks for `bench_stream`.

    `clean` and `pattern_rich` share the exact same event_count and per-event
    character length (`chunk_chars`). In `pattern_rich`, patterns are spliced
    across event boundaries at deterministic offsets.
    """
    if mode not in {"clean", "pattern_rich"}:
        raise ValueError(f"bench_stream mode must be 'clean' or 'pattern_rich', got {mode!r}")

    rng = random.Random(seed)
    total_chars = event_count * chunk_chars
    # Deterministic lowercase-only vocabulary (clean relative to uppercase benchmark patterns).
    clean_words = (
        "alpha ", "bravo ", "charlie ", "delta ", "echo ", "foxtrot ",
        "golf ", "hotel ", "india ", "juliet ", "kilo ", "lima ",
        "mike ", "november ", "oscar ", "papa ", "quebec ", "romeo ",
        "sierra ", "tango ", "uniform ", "victor ", "whiskey ", "xray ",
        "yankee ", "zulu ",
    )
    parts: list[str] = []
    acc = 0
    while acc < total_chars:
        word = clean_words[rng.randrange(len(clean_words))]
        parts.append(word)
        acc += len(word)
    chars = list("".join(parts)[:total_chars])

    if mode == "pattern_rich" and patterns:
        eligible = [p for p in patterns if p and len(p) <= total_chars]
        if eligible:
            # Place patterns across event boundaries every `pattern_every` events,
            # guaranteeing no overlap with previously spliced patterns.
            min_next_start = 0
            p_idx = 0
            for ev in range(1, event_count):
                if ev % pattern_every != 0:
                    continue
                pat = eligible[p_idx % len(eligible)]
                p_idx += 1
                boundary = ev * chunk_chars
                if len(pat) == 1:
                    start = boundary
                else:
                    # Place across boundary: at least 1 char before and 1 char at/after boundary.
                    left = rng.randint(1, min(len(pat) - 1, boundary))
                    start = boundary - left
                end = start + len(pat)
                if start < min_next_start or end > total_chars:
                    continue
                chars[start:end] = list(pat)
                min_next_start = end + 1

    full_text = "".join(chars)
    encoded_frames: list[bytes] = []
    if include_role:
        role_json = make_openai_chunk_json(
            role="assistant",
            content="",
            model=model,
            chunk_id=f"chatcmpl-bench-{seed}-role",
        )
        encoded_frames.append(encode_http_chunk(f"data: {role_json}\n\n".encode("utf-8")))

    for seq in range(event_count):
        piece = full_text[seq * chunk_chars : (seq + 1) * chunk_chars]
        ev_json = make_openai_chunk_json(
            content=piece,
            model=model,
            chunk_id=f"chatcmpl-bench-{seed}-{seq:06d}",
        )
        encoded_frames.append(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))

    finish_json = make_openai_chunk_json(
        finish_reason="stop",
        model=model,
        chunk_id=f"chatcmpl-bench-{seed}-fin",
    )
    encoded_frames.append(encode_http_chunk(f"data: {finish_json}\n\n".encode("utf-8")))
    encoded_frames.append(encode_http_chunk(b"data: [DONE]\n\n"))
    return tuple(encoded_frames)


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
    "delayed_103",
    "bad_encoding",
    "bad_content_type",
    "midstream_abort",
    "close_delimited",
    "trailing_incomplete",
    "delay_headers",
    "role_then_stall",
    "slow_error_body",
    "burst_stream",
    "custom_sse",
    "bench_stream",
}

MODEL_SCENARIO_ALIASES = {
    "large-stream": "large_stream",
    "multiline-data": "multiline_data",
    "oversized-event": "oversized_event",
    "oversized-header": "oversized_header",
    "upstream-error": "upstream_error",
    "informational-103": "informational_103",
    "103": "informational_103",
    "delayed-103": "delayed_103",
    "bad-encoding": "bad_encoding",
    "bad-content-type": "bad_content_type",
    "midstream-abort": "midstream_abort",
    "close-delimited": "close_delimited",
    "trailing-incomplete": "trailing_incomplete",
    "delay-headers": "delay_headers",
    "role-then-stall": "role_then_stall",
    "slow-error-body": "slow_error_body",
    "burst-stream": "burst_stream",
    "custom-sse": "custom_sse",
    "bench-stream": "bench_stream",
}


class MockUpstreamServer:
    """Asyncio raw TCP Mock SSE Upstream server."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._host = host
        self._requested_port = port
        self._server: asyncio.AbstractServer | None = None
        self._bound_host: str = host
        self._bound_port: int = port
        self._closing: bool = False
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._active_channels: set[ResponseChannel] = set()
        self._lockstep_gates: dict[str, LockstepGate] = {}
        self._next_lockstep_generation: int = 0
        self._custom_gates: dict[str, LockstepGate] = {}
        self._next_custom_generation: int = 0
        self._next_scenarios: deque[dict[str, Any]] = deque()
        self.requests: deque[HttpRequest] = deque(maxlen=MAX_RECORDED_REQUESTS)
        # Data-plane-only (/v1/chat/completions) diagnostics state.
        self._stats_generation: int = 1
        self._next_stream_id: int = 0
        self._active_data_streams: dict[int, tuple[asyncio.Task[None] | None, ResponseChannel]] = {}
        self._total_connections: int = 0
        self._entered_streams: int = 0
        self._completed_streams: int = 0
        self._aborted_streams: int = 0
        self._burst_events_written: int = 0
        self._custom_events_written: int = 0
        self._bench_events_written: int = 0
        self._interim_responses_sent: int = 0
        self._last_abort_monotonic: float | None = None
        self._abort_timestamps: dict[str, float] = {}
        self._scenario_counts: dict[str, int] = {}
        self._bench_cache: dict[tuple[Any, ...], tuple[tuple[bytes, ...], int]] = {}
        self._bench_cache_bytes: int = 0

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
        self._closing = False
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

    async def _drain_active_connections(self) -> None:
        while self._active_channels or self._active_tasks:
            for channel in list(self._active_channels):
                channel.abort()
            tasks = list(self._active_tasks)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            # Let any already-queued accept callbacks fire and immediately abort on _closing.
            await asyncio.sleep(0)

    async def stop(self) -> None:
        self._closing = True
        if self._server is not None:
            self._server.close()
            if hasattr(self._server, "abort_clients"):
                self._server.abort_clients()

        # Yield once before the drain loop so accept callbacks queued right before
        # server.close() execute and hit `_if self._closing: abort()`.
        await asyncio.sleep(0)
        await self._drain_active_connections()

        if self._server is not None:
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=2.0)
            except asyncio.TimeoutError:
                await self._drain_active_connections()
            self._server = None

        await self._drain_active_connections()

    def enqueue_next_scenario(self, override: dict[str, Any]) -> None:
        self._next_scenarios.append(dict(override))

    def ack_lockstep(self, gate_id: str, seq: int, generation: int) -> LockstepGate:
        gate = self._lockstep_gates.get(gate_id)
        if gate is None or not gate.active:
            raise LockstepConflictError(f"no active lockstep gate for id {gate_id!r}")
        gate.ack(seq, generation)
        return gate

    async def reset_lockstep(self, gate_id: str | None = None) -> None:
        """Retire and abort any active lockstep owners before removing target gate(s)."""
        if gate_id is None:
            targets = list(self._lockstep_gates.items())
            self._lockstep_gates.clear()
        else:
            gate = self._lockstep_gates.pop(gate_id, None)
            targets = [(gate_id, gate)] if gate is not None else []

        owner_tasks: list[asyncio.Task[None]] = []
        current_task = asyncio.current_task()
        for _, gate in targets:
            if gate.active:
                gate.active = False
                gate.abandoned = True
                if gate.owner_channel is not None:
                    gate.owner_channel.abort()
                if (
                        gate.owner_task is not None
                        and gate.owner_task is not current_task
                        and not gate.owner_task.done()
                ):
                    gate.owner_task.cancel()
                    owner_tasks.append(gate.owner_task)
        if owner_tasks:
            await asyncio.gather(*owner_tasks, return_exceptions=True)

    def _record_abort_timestamp(self, client_stream_id: str, ts: float) -> None:
        if (
            client_stream_id not in self._abort_timestamps
            and len(self._abort_timestamps) >= MAX_ABORT_TIMESTAMPS
        ):
            oldest = next(iter(self._abort_timestamps))
            del self._abort_timestamps[oldest]
        self._abort_timestamps[client_stream_id] = ts

    def ack_custom(self, gate_id: str, seq: int, generation: int) -> LockstepGate:
        gate = self._custom_gates.get(gate_id)
        if gate is None or not gate.active:
            raise LockstepConflictError(f"no active custom gate for id {gate_id!r}")
        gate.ack(seq, generation)
        return gate

    async def reset_custom(self, gate_id: str | None = None) -> None:
        """Retire and abort any active custom_sse gate owners before removing target gate(s)."""
        if gate_id is None:
            targets = list(self._custom_gates.items())
            self._custom_gates.clear()
        else:
            gate = self._custom_gates.pop(gate_id, None)
            targets = [(gate_id, gate)] if gate is not None else []

        owner_tasks: list[asyncio.Task[None]] = []
        current_task = asyncio.current_task()
        for _, gate in targets:
            if gate.active:
                gate.active = False
                gate.abandoned = True
                if gate.owner_channel is not None:
                    gate.owner_channel.abort()
                if (
                        gate.owner_task is not None
                        and gate.owner_task is not current_task
                        and not gate.owner_task.done()
                ):
                    gate.owner_task.cancel()
                    owner_tasks.append(gate.owner_task)
        if owner_tasks:
            await asyncio.gather(*owner_tasks, return_exceptions=True)

    def get_custom_status(self, gate_id: str) -> dict[str, Any]:
        gate = self._custom_gates.get(gate_id)
        if gate is None:
            return {
                "id": gate_id,
                "generation": None,
                "sent": [],
                "acked": [],
                "active": False,
                "abandoned": False,
                "timed_out": False,
                "completed": False,
            }
        return gate.to_dict(gate_id)

    @staticmethod
    def _prune_inactive_gates(gates: dict[str, LockstepGate]) -> None:
        inactive_ids = [gid for gid, g in gates.items() if not g.active]
        overflow = len(inactive_ids) - MAX_INACTIVE_GATES
        for gid in inactive_ids[: max(0, overflow)]:
            gates.pop(gid, None)

    def _acquire_exclusive_custom_gate(
            self, gate_id: str, channel: ResponseChannel
    ) -> LockstepGate:
        existing = self._custom_gates.get(gate_id)
        if existing is not None and existing.active:
            raise LockstepConflictError(
                f"custom gate {gate_id!r} is already owned by an active stream"
            )
        self._custom_gates.pop(gate_id, None)
        self._prune_inactive_gates(self._custom_gates)
        self._next_custom_generation += 1
        gate = LockstepGate(
            generation=self._next_custom_generation,
            owner_task=asyncio.current_task(),
            owner_channel=channel,
            active=True,
        )
        self._custom_gates[gate_id] = gate
        return gate

    def get_aborts(self, stream_id: str | None = None) -> dict[str, Any]:
        if stream_id is not None:
            return {
                "generation": self._stats_generation,
                "stream_id": stream_id,
                "aborted_at_monotonic": self._abort_timestamps.get(stream_id),
            }
        return {
            "generation": self._stats_generation,
            "aborts": dict(self._abort_timestamps),
        }

    def get_stats(self) -> dict[str, Any]:
        """Return data-plane-only (/v1/chat/completions) live stats."""
        return {
            "generation": self._stats_generation,
            "active_connections": len(self._active_data_streams),
            "total_connections": self._total_connections,
            "entered_streams": self._entered_streams,
            "completed_streams": self._completed_streams,
            "aborted_streams": self._aborted_streams,
            "burst_events_written": self._burst_events_written,
            "custom_events_written": self._custom_events_written,
            "bench_events_written": self._bench_events_written,
            "interim_responses_sent": self._interim_responses_sent,
            "last_abort_monotonic": self._last_abort_monotonic,
            "abort_timestamps": dict(self._abort_timestamps),
            "scenarios": dict(self._scenario_counts),
        }

    async def reset_all(self) -> None:
        """Reset stats, requests, queued overrides, and abort active data-plane streams."""
        # Detach all prior-generation state synchronously before the first await so
        # any new POST arriving during cancellation belongs strictly to the new generation.
        self._stats_generation += 1
        self.requests.clear()
        self._next_scenarios.clear()
        self._total_connections = 0
        self._entered_streams = 0
        self._completed_streams = 0
        self._aborted_streams = 0
        self._burst_events_written = 0
        self._custom_events_written = 0
        self._bench_events_written = 0
        self._interim_responses_sent = 0
        self._last_abort_monotonic = None
        self._abort_timestamps.clear()
        self._scenario_counts.clear()

        prior_entries = list(self._active_data_streams.values())
        self._active_data_streams.clear()
        prior_gates = list(self._lockstep_gates.values()) + list(self._custom_gates.values())
        self._lockstep_gates.clear()
        self._custom_gates.clear()

        current_task = asyncio.current_task()
        tasks_to_await: list[asyncio.Task[None]] = []
        seen_tasks: set[asyncio.Task[None]] = set()

        for gate in prior_gates:
            if gate.active:
                gate.active = False
                gate.abandoned = True
                if gate.owner_channel is not None:
                    gate.owner_channel.abort()
                if (
                        gate.owner_task is not None
                        and gate.owner_task is not current_task
                        and not gate.owner_task.done()
                        and gate.owner_task not in seen_tasks
                ):
                    gate.owner_task.cancel()
                    seen_tasks.add(gate.owner_task)
                    tasks_to_await.append(gate.owner_task)

        for owner_task, owner_channel in prior_entries:
            owner_channel.abort()
            if (
                    owner_task is not None
                    and owner_task is not current_task
                    and not owner_task.done()
                    and owner_task not in seen_tasks
            ):
                owner_task.cancel()
                seen_tasks.add(owner_task)
                tasks_to_await.append(owner_task)

        if tasks_to_await:
            await asyncio.gather(*tasks_to_await, return_exceptions=True)

    def _begin_data_stream(self, channel: ResponseChannel) -> _DataStreamTracker:
        self._next_stream_id += 1
        stream_id = self._next_stream_id
        generation = self._stats_generation
        self._active_data_streams[stream_id] = (asyncio.current_task(), channel)
        self._total_connections += 1
        return _DataStreamTracker(self, stream_id, generation)

    def get_lockstep_status(self, gate_id: str) -> dict[str, Any]:
        gate = self._lockstep_gates.get(gate_id)
        if gate is None:
            return {
                "id": gate_id,
                "generation": None,
                "sent": [],
                "acked": [],
                "active": False,
                "abandoned": False,
                "timed_out": False,
                "completed": False,
            }
        return gate.to_dict(gate_id)

    def _acquire_exclusive_lockstep_gate(
            self, gate_id: str, channel: ResponseChannel
    ) -> LockstepGate:
        existing = self._lockstep_gates.get(gate_id)
        if existing is not None and existing.active:
            raise LockstepConflictError(
                f"lockstep gate {gate_id!r} is already owned by an active stream"
            )
        self._next_lockstep_generation += 1
        gate = LockstepGate(
            generation=self._next_lockstep_generation,
            owner_task=asyncio.current_task(),
            owner_channel=channel,
            active=True,
        )
        self._lockstep_gates[gate_id] = gate
        return gate

    def _spawn_connection(
            self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        # Synchronously reject connections accepted during shutdown so stop()
        # never returns while late connection callbacks remain live.
        if self._closing:
            transport = writer.transport
            if transport is not None:
                transport.abort()
            else:
                writer.close()
            return

        # Register transport ownership synchronously BEFORE task scheduling so
        # immediate stop() always sees and aborts the connection.
        channel = ResponseChannel(writer)
        self._active_channels.add(channel)
        task = asyncio.create_task(self._handle_connection(reader, channel))
        self._active_tasks.add(task)

        def _cleanup_done(done_task: asyncio.Task[None]) -> None:
            self._active_tasks.discard(done_task)
            if channel in self._active_channels:
                self._active_channels.discard(channel)
                channel.abort()

        task.add_done_callback(_cleanup_done)

    async def _handle_connection(
            self, reader: asyncio.StreamReader, channel: ResponseChannel
    ) -> None:
        force_abort = False
        try:
            set_tcp_nodelay(channel.writer)
            req = await read_http_request(reader)
            if req is None:
                return
            await self._dispatch(req, reader, channel)
        except (
                EOFError,
                BrokenPipeError,
                ConnectionResetError,
                ConnectionAbortedError,
                asyncio.CancelledError,
        ):
            force_abort = True
        except LockstepConflictError as exc:
            if not channel.committed:
                try:
                    await write_json_response(
                        channel,
                        409,
                        {"error": {"message": str(exc), "type": "conflict"}},
                    )
                except OSError:
                    force_abort = True
            else:
                force_abort = True
        except ValueError as exc:
            if not channel.committed:
                try:
                    await write_json_response(
                        channel,
                        400,
                        {"error": {"message": str(exc), "type": "bad_request"}},
                    )
                except OSError:
                    force_abort = True
            else:
                force_abort = True
        finally:
            self._active_channels.discard(channel)
            await channel.close_bounded(force_abort=force_abort or self._closing)

    async def _dispatch(
            self,
            req: HttpRequest,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
    ) -> None:
        if req.path == "/healthz":
            if req.method != "GET":
                await write_json_response(
                    channel,
                    405,
                    {"error": {"message": "method not allowed", "type": "invalid_request"}},
                )
                return
            await write_json_response(channel, 200, {"status": "ok"})
            return

        if req.path.startswith("/_control/"):
            await self._handle_control(req, channel)
            return

        if req.path == "/v1/chat/completions":
            if req.method != "POST":
                await write_json_response(
                    channel,
                    405,
                    {"error": {"message": "method not allowed", "type": "invalid_request"}},
                )
                return
            self.requests.append(req)
            tracker = self._begin_data_stream(channel)
            try:
                await self._handle_chat_completions(req, reader, channel, tracker)
            finally:
                tracker.finish()
            return

        await write_json_response(
            channel,
            404,
            {"error": {"message": f"unknown path: {req.path}", "type": "not_found"}},
        )

    @staticmethod
    def _parse_json_object(body: bytes, *, require_non_empty: bool = False) -> dict[str, Any]:
        if not body:
            if require_non_empty:
                raise ValueError("JSON payload must be a non-empty object")
            return {}
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"invalid JSON payload: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("JSON payload must be an object")
        if require_non_empty and not parsed:
            raise ValueError("JSON payload must be a non-empty object")
        return parsed

    @staticmethod
    def _parse_strict_int_param(
            *,
            json_value: Any,
            query_value: str | None,
            name: str,
            minimum: int = 0,
    ) -> int:
        if query_value is not None:
            if not DECIMAL_UINT_RE.match(query_value):
                raise ValueError(f"{name} query parameter must be an unsigned integer")
            result = int(query_value)
        elif json_value is not None:
            if isinstance(json_value, bool) or not isinstance(json_value, int):
                raise ValueError(f"{name} must be a JSON integer")
            result = json_value
        else:
            raise ValueError(f"missing {name}")
        if result < minimum:
            raise ValueError(f"{name} must be >= {minimum}")
        return result

    async def _handle_control(
            self, req: HttpRequest, channel: ResponseChannel
    ) -> None:
        if req.path == "/_control/lockstep/ack" and req.method == "POST":
            payload = self._parse_json_object(req.body)
            gate_id: Any = payload.get("id", "default")
            if "id" in req.query and req.query["id"]:
                gate_id = req.query["id"][0]
            if not isinstance(gate_id, str) or not gate_id:
                raise ValueError("id must be a non-empty string")

            query_seq = req.query["seq"][0] if "seq" in req.query and req.query["seq"] else None
            seq = self._parse_strict_int_param(
                json_value=payload.get("seq"),
                query_value=query_seq,
                name="seq",
                minimum=0,
            )

            query_gen = (
                req.query["generation"][0]
                if "generation" in req.query and req.query["generation"]
                else None
            )
            generation = self._parse_strict_int_param(
                json_value=payload.get("generation"),
                query_value=query_gen,
                name="generation",
                minimum=1,
            )

            gate = self.ack_lockstep(gate_id, seq, generation)
            await write_json_response(channel, 200, gate.to_dict(gate_id))
            return

        if req.path == "/_control/lockstep/status" and req.method == "GET":
            gate_id = req.query.get("id", ["default"])[0]
            await write_json_response(channel, 200, self.get_lockstep_status(gate_id))
            return

        if req.path == "/_control/lockstep/reset" and req.method == "POST":
            gate_id = req.query.get("id", [None])[0]
            await self.reset_lockstep(gate_id)
            await write_json_response(channel, 200, {"status": "reset", "id": gate_id})
            return

        if req.path == "/_control/custom/ack" and req.method == "POST":
            payload = self._parse_json_object(req.body)
            gate_id: Any = payload.get("id", "default")
            if "id" in req.query and req.query["id"]:
                gate_id = req.query["id"][0]
            if not isinstance(gate_id, str) or not gate_id:
                raise ValueError("id must be a non-empty string")

            query_seq = req.query["seq"][0] if "seq" in req.query and req.query["seq"] else None
            seq = self._parse_strict_int_param(
                json_value=payload.get("seq"),
                query_value=query_seq,
                name="seq",
                minimum=0,
            )

            query_gen = (
                req.query["generation"][0]
                if "generation" in req.query and req.query["generation"]
                else None
            )
            generation = self._parse_strict_int_param(
                json_value=payload.get("generation"),
                query_value=query_gen,
                name="generation",
                minimum=1,
            )

            gate = self.ack_custom(gate_id, seq, generation)
            await write_json_response(channel, 200, gate.to_dict(gate_id))
            return

        if req.path == "/_control/custom/status" and req.method == "GET":
            gate_id = req.query.get("id", ["default"])[0]
            await write_json_response(channel, 200, self.get_custom_status(gate_id))
            return

        if req.path == "/_control/custom/reset" and req.method == "POST":
            gate_id = req.query.get("id", [None])[0]
            await self.reset_custom(gate_id)
            await write_json_response(channel, 200, {"status": "reset", "id": gate_id})
            return

        if req.path == "/_control/aborts" and req.method == "GET":
            stream_id = req.query.get("stream_id", [None])[0]
            await write_json_response(channel, 200, self.get_aborts(stream_id))
            return

        if req.path == "/_control/next_scenario" and req.method == "POST":
            override = self._parse_json_object(req.body, require_non_empty=True)
            self.enqueue_next_scenario(override)
            await write_json_response(
                channel,
                200,
                {"status": "queued", "queued_count": len(self._next_scenarios)},
            )
            return

        if req.path == "/_control/requests" and req.method == "GET":
            await write_json_response(
                channel, 200, {"requests": [r.to_record() for r in self.requests]}
            )
            return

        if req.path == "/_control/stats" and req.method == "GET":
            await write_json_response(channel, 200, self.get_stats())
            return

        if req.path == "/_control/reset" and req.method == "POST":
            await self.reset_all()
            await write_json_response(
                channel,
                200,
                {"status": "reset", "generation": self._stats_generation},
            )
            return

        await write_json_response(
            channel, 404, {"error": {"message": f"unknown control endpoint: {req.path}"}}
        )

    def _resolve_request_context(
            self, req: HttpRequest
    ) -> tuple[str, str, int | None, ScenarioParams]:
        """Return (scenario_name, model_name, inferred_error_status, params)."""
        # Consume any queued override at the start of this request so a malformed body
        # does not unexpectedly leak the override onto a later request.
        control_override = self._next_scenarios.popleft() if self._next_scenarios else {}

        model = "mock-model"
        body_mock: dict[str, Any] = {}
        if req.body:
            try:
                parsed = json.loads(req.body.decode("utf-8"))
                if isinstance(parsed, dict):
                    if isinstance(parsed.get("model"), str):
                        model = parsed["model"]
                    raw_mock = parsed.get("mock")
                    if raw_mock is not None:
                        if not isinstance(raw_mock, dict):
                            raise ValueError("body 'mock' field must be a JSON object")
                        body_mock = raw_mock
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass

        params = ScenarioParams(req, body_mock, control_override)

        explicit_scenario = params.get_str("x-mock-scenario", "scenario")
        if explicit_scenario is not None and explicit_scenario.strip():
            raw_scenario = explicit_scenario.strip().lower()
            scenario = MODEL_SCENARIO_ALIASES.get(raw_scenario, raw_scenario)
            return scenario, model, None, params

        lower_model = model.strip().lower()
        candidate = lower_model[5:] if lower_model.startswith("mock-") else lower_model

        if candidate == "error-oversized":
            return "upstream_error", model, 500, params
        if candidate.startswith("error-"):
            code_part = candidate[6:]
            if DECIMAL_UINT_RE.match(code_part):
                inferred = int(code_part)
                if not (400 <= inferred <= 599):
                    raise ValueError(
                        f"mock error model status must be in 400..599, got {inferred}"
                    )
                return "upstream_error", model, inferred, params

        normalized = MODEL_SCENARIO_ALIASES.get(candidate, candidate)
        if normalized in KNOWN_SCENARIOS:
            return normalized, model, None, params

        return "basic", model, None, params

    async def _handle_chat_completions(
            self,
            req: HttpRequest,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            tracker: _DataStreamTracker,
    ) -> None:
        scenario, model, inferred_status, params = self._resolve_request_context(req)
        _validate_utf8_str(scenario, "scenario")
        client_stream_id = params.get_str("x-mock-stream-id", "stream_id")
        if client_stream_id is not None:
            if not client_stream_id or len(client_stream_id) > 256:
                raise ValueError("stream_id must be a non-empty string of at most 256 chars")
            _validate_utf8_str(client_stream_id, "stream_id")
            tracker.set_client_stream_id(client_stream_id)
        if scenario in KNOWN_SCENARIOS:
            tracker.record_scenario(scenario)

        if scenario in {"basic", "openai"}:
            content_type = params.get_str("x-mock-content-type", "content_type")
            tracker.mark_entered()
            await self._scenario_basic(channel, model, content_type)
            tracker.mark_completed()
        elif scenario == "lockstep":
            await self._scenario_lockstep(reader, channel, model, params, tracker)
        elif scenario == "fragmented":
            tracker.mark_entered()
            await self._scenario_fragmented(channel, model, params)
            tracker.mark_completed()
        elif scenario == "large_stream":
            tracker.mark_entered()
            await self._scenario_large_stream(channel, model, params)
            tracker.mark_completed()
        elif scenario == "multiline_data":
            tracker.mark_entered()
            await self._scenario_multiline_data(channel, model)
            tracker.mark_completed()
        elif scenario == "oversized_event":
            await self._scenario_oversized_event(channel, model, params, tracker)
        elif scenario == "oversized_header":
            tracker.mark_entered()
            await self._scenario_oversized_header(channel, model, params)
            tracker.mark_completed()
        elif scenario == "upstream_error":
            await self._scenario_upstream_error(
                channel, model, inferred_status, params, tracker
            )
        elif scenario in {"informational_103", "delayed_103"}:
            await self._scenario_informational_103(
                reader,
                channel,
                model,
                params,
                tracker,
                delayed_default=(scenario == "delayed_103"),
            )
        elif scenario == "bad_encoding":
            tracker.mark_entered()
            await self._scenario_bad_encoding(channel, params)
            tracker.mark_completed()
        elif scenario == "bad_content_type":
            tracker.mark_entered()
            await self._scenario_bad_content_type(channel, params)
            tracker.mark_completed()
        elif scenario == "midstream_abort":
            tracker.mark_entered()
            await self._scenario_midstream_abort(channel, model, params)
            tracker.mark_aborted()
        elif scenario == "close_delimited":
            tracker.mark_entered()
            await self._scenario_close_delimited(channel, model)
            tracker.mark_completed()
        elif scenario == "trailing_incomplete":
            tracker.mark_entered()
            await self._scenario_trailing_incomplete(channel, model)
            tracker.mark_completed()
        elif scenario == "delay_headers":
            await self._scenario_delay_headers(reader, channel, model, params, tracker)
        elif scenario == "role_then_stall":
            await self._scenario_role_then_stall(reader, channel, model, params, tracker)
        elif scenario == "slow_error_body":
            await self._scenario_slow_error_body(reader, channel, params, tracker)
        elif scenario == "burst_stream":
            await self._scenario_burst_stream(reader, channel, model, params, tracker)
        elif scenario == "custom_sse":
            await self._scenario_custom_sse(reader, channel, params, tracker)
        elif scenario == "bench_stream":
            await self._scenario_bench_stream(reader, channel, model, params, tracker)
        else:
            await write_json_response(
                channel,
                400,
                {
                    "error": {
                        "message": f"unknown mock scenario: {scenario}",
                        "type": "invalid_scenario",
                    }
                },
            )
            tracker.mark_aborted()

    @staticmethod
    def _sse_chunked_headers(content_type: str | None = None) -> bytes:
        media_type = content_type or "text/event-stream; charset=utf-8"
        if not media_type.isascii() or not media_type.isprintable():
            raise ValueError("invalid content_type")
        return (
            "HTTP/1.1 200 OK\r\n"
            f"Content-Type: {media_type}\r\n"
            "Cache-Control: no-cache\r\n"
            "Connection: close\r\n"
            "Transfer-Encoding: chunked\r\n"
            "\r\n"
        ).encode("ascii")

    async def _scenario_basic(
            self, channel: ResponseChannel, model: str, content_type: str | None = None
    ) -> None:
        channel.write(self._sse_chunked_headers(content_type))
        await channel.drain()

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
            channel.write(encode_http_chunk(f"data: {payload}\n\n".encode("utf-8")))
            await channel.drain()

        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_lockstep(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        gate_id = params.get_str("x-mock-lockstep-id", "lockstep_id", "default") or "default"
        event_count = params.get_int(
            "x-mock-events", "events", 5, minimum=1, maximum=100000
        )
        step_timeout_ms = params.get_float(
            "x-mock-step-timeout-ms", "step_timeout_ms", 5000.0, minimum=10.0
        )
        step_timeout_s = step_timeout_ms / 1000.0

        gate = self._acquire_exclusive_lockstep_gate(gate_id, channel)
        try:
            channel.write(self._sse_chunked_headers())
            await channel.drain()
            tracker.mark_entered()

            for seq in range(event_count):
                if reader.at_eof():
                    gate.abandoned = True
                    tracker.mark_aborted()
                    return
                event_json = make_openai_chunk_json(
                    content=f"lockstep-{seq}",
                    role="assistant" if seq == 0 else None,
                    model=model,
                    chunk_id=f"chatcmpl-lockstep-g{gate.generation}-{seq}",
                )
                sse_bytes = f"data: {event_json}\n\n".encode("utf-8")
                gate.register_sent(seq)
                channel.write(encode_http_chunk(sse_bytes))
                await channel.drain()

                outcome = await gate.wait_ack(seq, step_timeout_s, reader)
                if outcome != "acked" or reader.at_eof():
                    if outcome == "acked":
                        gate.abandoned = True
                    tracker.mark_aborted()
                    return

            if reader.at_eof():
                gate.abandoned = True
                tracker.mark_aborted()
                return
            channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
            channel.write(FINAL_HTTP_CHUNK)
            await channel.drain()
            gate.completed = True
            tracker.mark_completed()
        finally:
            gate.active = False
            gate.owner_task = None
            gate.owner_channel = None
            if not gate.completed and not gate.timed_out:
                gate.abandoned = True
            if not gate.completed:
                tracker.mark_aborted()

    async def _scenario_fragmented(
            self,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
    ) -> None:
        seed = params.get_int("x-mock-seed", "seed", 42)
        min_chunk = params.get_int(
            "x-mock-min-chunk", "min_chunk", 1, minimum=1, maximum=65536
        )
        max_chunk = params.get_int(
            "x-mock-max-chunk", "max_chunk", 7, minimum=min_chunk, maximum=65536
        )
        delay_ms = params.get_float("x-mock-delay-ms", "delay_ms", 0.5, minimum=0.0)

        slices = build_fragmented_wire_writes(
            self._sse_chunked_headers(),
            model,
            seed=seed,
            min_chunk=min_chunk,
            max_chunk=max_chunk,
        )
        await write_slices(channel, slices, delay_ms=delay_ms)

    async def _scenario_large_stream(
            self,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
    ) -> None:
        total_bytes = params.get_int(
            "x-mock-total-bytes",
            "total_bytes",
            9 * 1024 * 1024,
            minimum=1024,
            maximum=256 * 1024 * 1024,
        )
        event_payload_bytes = params.get_int(
            "x-mock-event-payload-bytes",
            "event_payload_bytes",
            4096,
            minimum=64,
            maximum=4 * 1024 * 1024,
        )

        channel.write(self._sse_chunked_headers())
        await channel.drain()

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
            channel.write(encode_http_chunk(sse_event))
            sent_decoded_bytes += len(sse_event)
            seq += 1
            if seq % 16 == 0:
                await channel.drain()

        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_multiline_data(
            self, channel: ResponseChannel, model: str
    ) -> None:
        channel.write(self._sse_chunked_headers())
        await channel.drain()

        for event_bytes in build_multiline_sse_events(model):
            channel.write(encode_http_chunk(event_bytes))
            await channel.drain()

        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_oversized_event(
            self,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        event_bytes = params.get_int(
            "x-mock-event-bytes",
            "event_bytes",
            70000,
            minimum=18,
            maximum=16 * 1024 * 1024,
        )
        prefix_events = params.get_int(
            "x-mock-prefix-events", "prefix_events", 0, minimum=0, maximum=10000
        )
        terminate = params.get_bool("x-mock-terminate", "terminate", False)
        abort_http = params.get_bool("x-mock-abort-http", "abort_http", False)

        # Validate exact layout pre-commit.
        if terminate:
            prefix = b'data: {"pad":"'
            suffix = b'"}\n\n'
            pad_len = event_bytes - len(prefix) - len(suffix)
            if pad_len < 0:
                raise ValueError("event_bytes too small for terminated event")
        else:
            prefix = b"data: "
            suffix = b""
            pad_len = event_bytes - len(prefix)

        channel.write(self._sse_chunked_headers())
        await channel.drain()
        tracker.mark_entered()

        for i in range(prefix_events):
            ev_json = make_openai_chunk_json(
                content=f"prefix-{i}", model=model, chunk_id=f"chatcmpl-prefix-{i}"
            )
            channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await channel.drain()

        slice_size = 4096
        channel.write(encode_http_chunk(prefix))
        await channel.drain()
        remaining = pad_len
        while remaining > 0:
            chunk_len = min(slice_size, remaining)
            channel.write(encode_http_chunk(b"x" * chunk_len))
            await channel.drain()
            remaining -= chunk_len

        if suffix:
            channel.write(encode_http_chunk(suffix))
            channel.write(encode_http_chunk(b"data: [DONE]\n\n"))

        # Complete HTTP framing cleanly by default so SSE overflow is strictly independent
        # from HTTP truncation (unlike `midstream_abort`).
        if not abort_http:
            channel.write(FINAL_HTTP_CHUNK)
            await channel.drain()
            tracker.mark_completed()
        else:
            tracker.mark_aborted()

    async def _scenario_oversized_header(
            self,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
    ) -> None:
        header_bytes = params.get_int(
            "x-mock-header-bytes",
            "header_bytes",
            16385,
            minimum=153,
            maximum=4 * 1024 * 1024,
        )
        fragmented = params.get_bool("x-mock-fragmented", "fragmented", True)
        seed = params.get_int("x-mock-seed", "seed", 7)
        delay_ms = params.get_float("x-mock-delay-ms", "delay_ms", 0.2, minimum=0.0)

        # Build and validate exact header block BEFORE committing any bytes.
        raw_headers = build_exact_size_headers(header_bytes, status_code=200)
        if fragmented:
            slices = slice_with_mandatory_splits(
                raw_headers,
                {len(raw_headers) - 2},
                seed=seed,
                min_step=1,
                max_step=37,
            )
            await write_slices(channel, slices, delay_ms=delay_ms)
        else:
            channel.write(raw_headers)
            await channel.drain()

        ev_json = make_openai_chunk_json(
            content="header-ok", model=model, chunk_id="chatcmpl-header"
        )
        channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_upstream_error(
            self,
            channel: ResponseChannel,
            model: str,
            inferred_status: int | None,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        default_status = inferred_status if inferred_status is not None else 500
        status_code = params.get_int(
            "x-mock-status", "status", default_status, minimum=400, maximum=599
        )
        content_type = (
                params.get_str("x-mock-content-type", "content_type", "application/json")
                or "application/json"
        )
        truncate_body = params.get_bool("x-mock-truncate-body", "truncate_body", False)
        use_chunked = params.get_bool("x-mock-chunked", "chunked", False)

        default_body_bytes = 70000 if model.strip().lower() == "mock-error-oversized" else None
        body_bytes_target = params.get_optional_int(
            "x-mock-error-body-bytes",
            "error_body_bytes",
            default_body_bytes,
            minimum=0,
            maximum=16 * 1024 * 1024,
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

        if truncate_body and not use_chunked and len(body) == 0:
            raise ValueError("cannot truncate a zero-length Content-Length error body")

        header_lines = [
            f"HTTP/1.1 {status_code} {status_reason(status_code)}",
            f"Content-Type: {content_type}",
            "Connection: close",
            "X-Upstream-Internal: secret-debug-header",
        ]

        www_auth = params.get_str("x-mock-www-authenticate", "www_authenticate")
        if www_auth is None and status_code == 401:
            www_auth = 'Bearer realm="fluxgate", error="invalid_token"'
        if www_auth is not None:
            header_lines.append(f"WWW-Authenticate: {www_auth}")

        retry_after = params.get_str("x-mock-retry-after", "retry_after")
        if retry_after is None and status_code == 429:
            retry_after = "30"
        if retry_after is not None:
            header_lines.append(f"Retry-After: {retry_after}")

        if use_chunked:
            header_lines.append("Transfer-Encoding: chunked")
        else:
            header_lines.append(f"Content-Length: {len(body)}")

        channel.write(("\r\n".join(header_lines) + "\r\n\r\n").encode("ascii"))
        await channel.drain()
        tracker.mark_entered()

        if truncate_body:
            # Always send strictly fewer bytes than declared (for len == 1, send 0 bytes).
            partial_len = len(body) // 2
            if partial_len > 0:
                partial = body[:partial_len]
                if use_chunked:
                    channel.write(encode_http_chunk(partial))
                else:
                    channel.write(partial)
                await channel.drain()
            # Intentionally close without completing Content-Length or FINAL_HTTP_CHUNK.
            tracker.mark_aborted()
            return

        if use_chunked:
            for pos in range(0, len(body), 4096):
                channel.write(encode_http_chunk(body[pos: pos + 4096]))
                await channel.drain()
            channel.write(FINAL_HTTP_CHUNK)
            await channel.drain()
        else:
            for pos in range(0, len(body), 8192):
                channel.write(body[pos: pos + 8192])
                await channel.drain()
        tracker.mark_completed()

    async def _scenario_informational_103(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
            *,
            delayed_default: bool = False,
    ) -> None:
        default_count = 3 if delayed_default else 1
        default_delay = 250.0 if delayed_default else 0.0
        interim_count = params.get_int(
            "x-mock-interim-count", "interim_count", default_count, minimum=1, maximum=1000
        )
        interim_status = params.get_int(
            "x-mock-interim-status", "interim_status", 103, minimum=100, maximum=199
        )
        interim_delay_ms = params.get_float(
            "x-mock-interim-delay-ms", "interim_delay_ms", default_delay, minimum=0.0
        )
        delay_s = interim_delay_ms / 1000.0

        tracker.mark_entered()

        for i in range(interim_count):
            if delay_s > 0:
                if await wait_delay_or_disconnect(reader, delay_s) != "elapsed":
                    tracker.mark_aborted()
                    return
            interim = (
                f"HTTP/1.1 {interim_status} {status_reason(interim_status)}\r\n"
                f"Link: </hint-{i}.css>; rel=preload; as=style\r\n"
                "\r\n"
            ).encode("ascii")
            channel.write(interim)
            await channel.drain()
            tracker.record_interim_response()

        if delay_s > 0:
            if await wait_delay_or_disconnect(reader, delay_s) != "elapsed":
                tracker.mark_aborted()
                return

        channel.write(self._sse_chunked_headers())
        await channel.drain()

        for i, text in enumerate(("after-", "interim")):
            ev_json = make_openai_chunk_json(
                content=text, model=model, chunk_id=f"chatcmpl-103-{i}"
            )
            channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await channel.drain()

        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()
        tracker.mark_completed()

    async def _scenario_bad_encoding(
            self, channel: ResponseChannel, params: ScenarioParams
    ) -> None:
        encoding = (
                params.get_str("x-mock-content-encoding", "content_encoding", "gzip") or "gzip"
        )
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
        channel.write(headers)
        channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_bad_content_type(
            self, channel: ResponseChannel, params: ScenarioParams
    ) -> None:
        content_type = (
                params.get_str(
                    "x-mock-content-type", "content_type", "text/event-stream-invalid"
                )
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
        channel.write(headers + body)
        await channel.drain()

    async def _scenario_midstream_abort(
            self,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
    ) -> None:
        event_count = params.get_int(
            "x-mock-events", "events", 2, minimum=1, maximum=100000
        )
        delay_ms = params.get_float("x-mock-delay-ms", "delay_ms", 5.0, minimum=0.0)

        channel.write(self._sse_chunked_headers())
        await channel.drain()

        for seq in range(event_count):
            ev_json = make_openai_chunk_json(
                content=f"partial-{seq}", model=model, chunk_id=f"chatcmpl-abort-{seq}"
            )
            channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
            await channel.drain()
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
        # Intentionally return without writing FINAL_HTTP_CHUNK or data: [DONE].

    async def _scenario_close_delimited(
            self, channel: ResponseChannel, model: str
    ) -> None:
        headers = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/event-stream; charset=utf-8\r\n"
            b"Cache-Control: no-cache\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )
        channel.write(headers)
        await channel.drain()

        for seq, text in enumerate(("close-", "delimited")):
            ev_json = make_openai_chunk_json(
                content=text, model=model, chunk_id=f"chatcmpl-close-{seq}"
            )
            channel.write(f"data: {ev_json}\n\n".encode("utf-8"))
            await channel.drain()

        channel.write(b"data: [DONE]\n\n")
        await channel.drain()

    async def _scenario_trailing_incomplete(
            self, channel: ResponseChannel, model: str
    ) -> None:
        channel.write(self._sse_chunked_headers())
        await channel.drain()

        ev_json = make_openai_chunk_json(
            content="complete-first", model=model, chunk_id="chatcmpl-trail-0"
        )
        channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        channel.write(encode_http_chunk(b'data: {"truncated":true'))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()

    async def _scenario_delay_headers(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        delay_ms = params.get_float("x-mock-delay-ms", "delay_ms", 1000.0, minimum=0.0)
        tracker.mark_entered()

        if await wait_delay_or_disconnect(reader, delay_ms / 1000.0) != "elapsed":
            tracker.mark_aborted()
            return

        channel.write(self._sse_chunked_headers())
        ev_json = make_openai_chunk_json(
            content="delayed-headers-ok", model=model, chunk_id="chatcmpl-delay-0"
        )
        channel.write(encode_http_chunk(f"data: {ev_json}\n\n".encode("utf-8")))
        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()
        tracker.mark_completed()

    async def _scenario_role_then_stall(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        stall_ms = params.get_float("x-mock-stall-ms", "stall_ms", 1000.0, minimum=0.0)
        content = params.get_str("x-mock-content", "content", "after-stall") or "after-stall"

        channel.write(self._sse_chunked_headers())
        role_json = make_openai_chunk_json(
            role="assistant", model=model, chunk_id="chatcmpl-role-stall-0"
        )
        channel.write(encode_http_chunk(f"data: {role_json}\n\n".encode("utf-8")))
        await channel.drain()
        tracker.mark_entered()

        if await wait_delay_or_disconnect(reader, stall_ms / 1000.0) != "elapsed":
            tracker.mark_aborted()
            return

        content_json = make_openai_chunk_json(
            content=content, model=model, chunk_id="chatcmpl-role-stall-1"
        )
        channel.write(encode_http_chunk(f"data: {content_json}\n\n".encode("utf-8")))
        channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
        channel.write(FINAL_HTTP_CHUNK)
        await channel.drain()
        tracker.mark_completed()

    async def _scenario_slow_error_body(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        status_code = params.get_int(
            "x-mock-status", "status", 500, minimum=400, maximum=599
        )
        stall_ms = params.get_float("x-mock-stall-ms", "stall_ms", 1000.0, minimum=0.0)
        total_bytes = params.get_int(
            "x-mock-total-bytes", "total_bytes", 100, minimum=20, maximum=1048576
        )
        initial_bytes = params.get_int(
            "x-mock-initial-bytes",
            "initial_bytes",
            10,
            minimum=1,
            maximum=total_bytes - 1,
        )

        body = build_exact_size_json_error(total_bytes, status_code)
        headers = (
            f"HTTP/1.1 {status_code} {status_reason(status_code)}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")
        channel.write(headers + body[:initial_bytes])
        await channel.drain()
        tracker.mark_entered()

        if await wait_delay_or_disconnect(reader, stall_ms / 1000.0) != "elapsed":
            tracker.mark_aborted()
            return

        channel.write(body[initial_bytes:])
        await channel.drain()
        tracker.mark_completed()

    async def _scenario_burst_stream(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        event_count = params.get_int(
            "x-mock-event-count", "event_count", 4096, minimum=1, maximum=200000
        )
        event_bytes = params.get_int(
            "x-mock-event-bytes", "event_bytes", 4096, minimum=128, maximum=65536
        )
        write_high = params.get_int(
            "x-mock-write-high-water",
            "write_high_water",
            16384,
            minimum=1024,
            maximum=1048576,
        )
        write_low = params.get_int(
            "x-mock-write-low-water",
            "write_low_water",
            min(4096, write_high),
            minimum=0,
            maximum=write_high,
        )
        if event_count * event_bytes > 128 * 1024 * 1024:
            raise ValueError("burst_stream total payload exceeds 128 MiB safety cap")

        # Validate exact event_bytes layout pre-commit.
        sample_json = make_openai_chunk_json(
            content="seq=000000:",
            model=model,
            chunk_id="chatcmpl-burst-000000",
        )
        base_len = len(f"data: {sample_json}\n\n".encode("utf-8"))
        if event_bytes < base_len:
            raise ValueError(
                f"event_bytes ({event_bytes}) is smaller than minimum burst event ({base_len})"
            )
        pad = "B" * (event_bytes - base_len)

        transport = channel.writer.transport
        if transport is not None:
            transport.set_write_buffer_limits(high=write_high, low=write_low)

        channel.write(self._sse_chunked_headers())
        await channel.drain()
        tracker.mark_entered()

        eof_task = asyncio.create_task(_wait_for_eof(reader))
        async def drain_or_eof(*, is_terminal: bool = False) -> bool:
            """Drain channel while racing against peer EOF; returns False if disconnected."""
            if eof_task.done() or reader.at_eof():
                return False
            if transport is not None and transport.get_write_buffer_size() >= write_high:
                drain_task = asyncio.create_task(channel.drain())
                try:
                    done, _ = await asyncio.wait(
                        {drain_task, eof_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if eof_task in done and drain_task not in done:
                        drain_task.cancel()
                        await asyncio.gather(drain_task, return_exceptions=True)
                        return False
                    await drain_task
                finally:
                    if not drain_task.done():
                        drain_task.cancel()
                    await asyncio.gather(drain_task, return_exceptions=True)
            else:
                await channel.drain()
            # On the terminal [DONE] + 0\r\n\r\n write, once drain() completes cleanly,
            # a prompt peer FIN/close after receiving the final chunk is normal completion.
            if is_terminal:
                return True
            return not (eof_task.done() or reader.at_eof())

        try:
            for seq in range(event_count):
                if eof_task.done() or reader.at_eof():
                    tracker.mark_aborted()
                    return
                ev_json = make_openai_chunk_json(
                    content=f"seq={seq:06d}:{pad}",
                    model=model,
                    chunk_id=f"chatcmpl-burst-{seq:06d}",
                )
                sse_event = f"data: {ev_json}\n\n".encode("utf-8")
                channel.write(encode_http_chunk(sse_event))
                if not await drain_or_eof():
                    tracker.mark_aborted()
                    return
                tracker.record_burst_event()

            channel.write(encode_http_chunk(b"data: [DONE]\n\n"))
            channel.write(FINAL_HTTP_CHUNK)
            if not await drain_or_eof(is_terminal=True):
                tracker.mark_aborted()
                return
            tracker.mark_completed()
        finally:
            if not eof_task.done():
                eof_task.cancel()
            await asyncio.gather(eof_task, return_exceptions=True)

    @staticmethod
    def _sse_close_delimited_headers(content_type: str | None = None) -> bytes:
        media_type = content_type or "text/event-stream; charset=utf-8"
        if not media_type.isascii() or not media_type.isprintable():
            raise ValueError("invalid content_type")
        return (
            "HTTP/1.1 200 OK\r\n"
            f"Content-Type: {media_type}\r\n"
            "Cache-Control: no-cache\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")

    async def _scenario_custom_sse(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        raw_frames = params.get_list("frames")
        if raw_frames is None or not raw_frames:
            raise ValueError("custom_sse requires a non-empty 'frames' list")
        if len(raw_frames) > 100000:
            raise ValueError("custom_sse supports at most 100000 frames")

        default_barrier = params.get_bool("x-mock-barrier", "barrier", False)
        gate_id = (
            params.get_str("x-mock-gate-id", "gate_id")
            or params.get_str("x-mock-custom-id", "custom_id")
            or "default"
        )
        _validate_utf8_str(gate_id, "gate_id")
        step_timeout_ms = params.get_float(
            "x-mock-step-timeout-ms", "step_timeout_ms", 5000.0, minimum=10.0
        )
        step_timeout_s = step_timeout_ms / 1000.0

        content_type = params.get_str("x-mock-content-type", "content_type")
        close_delimited = params.get_bool("x-mock-close-delimited", "close_delimited", False)
        finish_http = params.get_bool("x-mock-finish-http", "finish_http", True)
        abort_after_frames = params.get_optional_int(
            "x-mock-abort-after-frames",
            "abort_after_frames",
            None,
            minimum=0,
            maximum=len(raw_frames),
        )
        abort_mid_chunk = params.get_bool("x-mock-abort-mid-chunk", "abort_mid_chunk", False)
        abort_raw_hex = params.get_str("x-mock-abort-raw-hex", "abort_raw_hex")
        abort_raw_bytes = b""
        if abort_raw_hex is not None:
            try:
                abort_raw_bytes = bytes.fromhex(abort_raw_hex)
            except ValueError as exc:
                raise ValueError(f"invalid abort_raw_hex: {exc}") from exc

        prefix_text = params.get_str("x-mock-prefix-text", "prefix_text")
        prefix_hex = params.get_str("x-mock-prefix-hex", "prefix_hex")
        prefix_b64 = params.get_str("x-mock-prefix-base64", "prefix_base64")
        prefix_bytes = b""
        if any(v is not None for v in (prefix_text, prefix_hex, prefix_b64)):
            prefix_bytes = _decode_custom_bytes(
                text=prefix_text, hex_str=prefix_hex, b64_str=prefix_b64, label="prefix"
            )

        fragment = params.get_bool("x-mock-fragment", "fragment", False)
        seed = params.get_int("x-mock-seed", "seed", 42)
        min_chunk = params.get_int("x-mock-min-chunk", "min_chunk", 1, minimum=1, maximum=65536)
        max_chunk = params.get_int(
            "x-mock-max-chunk", "max_chunk", 7, minimum=min_chunk, maximum=65536
        )
        delay_ms = params.get_float("x-mock-delay-ms", "delay_ms", 0.0, minimum=0.0)
        sndbuf = params.get_optional_int(
            "x-mock-sndbuf", "sndbuf", None, minimum=4096, maximum=16777216
        )
        write_high = params.get_optional_int(
            "x-mock-write-high-water", "write_high_water", None, minimum=1024, maximum=1048576
        )
        write_low = params.get_optional_int(
            "x-mock-write-low-water", "write_low_water", None, minimum=0, maximum=1048576
        )
        if write_high is not None:
            if write_low is None:
                write_low = min(4096, write_high)
            elif write_low > write_high:
                raise ValueError("write_low_water must be <= write_high_water")

        parsed_frames: list[_CustomFrame] = []
        total_bytes = len(prefix_bytes) + len(abort_raw_bytes)
        for idx, item in enumerate(raw_frames):
            if isinstance(item, str):
                data = _validate_utf8_str(item, f"frames[{idx}]")
                parsed_frames.append(_CustomFrame(data=data))
            elif isinstance(item, dict):
                data = _decode_custom_bytes(
                    text=item.get("text"),
                    hex_str=item.get("hex"),
                    b64_str=item.get("base64"),
                    label=f"frames[{idx}]",
                )
                raw_delay = item.get("delay_ms", 0.0)
                if isinstance(raw_delay, bool) or not isinstance(raw_delay, (int, float)):
                    raise ValueError(f"frames[{idx}].delay_ms must be a finite number")
                try:
                    f_delay = float(raw_delay)
                except OverflowError as exc:
                    raise ValueError(f"frames[{idx}].delay_ms overflows finite float") from exc
                if not math.isfinite(f_delay) or f_delay < 0.0:
                    raise ValueError(f"frames[{idx}].delay_ms must be >= 0")
                raw_barrier = item.get("barrier", None)
                if raw_barrier is not None and not isinstance(raw_barrier, bool):
                    raise ValueError(f"frames[{idx}].barrier must be a boolean")
                parsed_frames.append(
                    _CustomFrame(data=data, delay_ms=f_delay, barrier=raw_barrier)
                )
            else:
                raise ValueError(f"frames[{idx}] must be a string or object")
            total_bytes += len(parsed_frames[-1].data)
            if total_bytes > MAX_CUSTOM_SSE_TOTAL_BYTES:
                raise ValueError("custom_sse total frame bytes exceed 32 MiB cap")

        should_abort = (not finish_http) or (abort_after_frames is not None)
        frames_to_send = (
            parsed_frames[:abort_after_frames]
            if abort_after_frames is not None
            else parsed_frames
        )
        frame_has_barrier = [
            (f.barrier if f.barrier is not None else default_barrier) for f in frames_to_send
        ]
        any_barrier = any(frame_has_barrier)
        if close_delimited and (
            should_abort or abort_mid_chunk or (abort_raw_hex is not None) or any_barrier
        ):
            raise ValueError(
                "close_delimited cannot be combined with abort_after_frames, "
                "finish_http=false, abort_mid_chunk, abort_raw_hex, or barrier "
                "because TCP EOF signals normal HTTP completion on close-delimited responses"
            )

        headers = (
            self._sse_close_delimited_headers(content_type)
            if close_delimited
            else self._sse_chunked_headers(content_type)
        )

        gate: LockstepGate | None = None
        if any_barrier:
            gate = self._acquire_exclusive_custom_gate(gate_id, channel)

        transport = channel.writer.transport
        if transport is not None and sndbuf is not None:
            sock = transport.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
                except OSError:
                    pass
        if transport is not None and write_high is not None and write_low is not None:
            transport.set_write_buffer_limits(high=write_high, low=write_low)

        # Single shared EOF observer for the entire stream (both barrier and non-barrier paths).
        eof_task = asyncio.create_task(_wait_for_eof(reader))

        async def drain_or_eof(*, is_terminal: bool = False) -> bool:
            if eof_task.done() or reader.at_eof():
                return False
            if transport is None or transport.get_write_buffer_size() > 0:
                drain_task = asyncio.create_task(channel.drain())
                try:
                    done, _ = await asyncio.wait(
                        {drain_task, eof_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if eof_task in done and drain_task not in done:
                        drain_task.cancel()
                        await asyncio.gather(drain_task, return_exceptions=True)
                        return False
                    await drain_task
                finally:
                    if not drain_task.done():
                        drain_task.cancel()
                    await asyncio.gather(drain_task, return_exceptions=True)
            else:
                await channel.drain()
            if is_terminal:
                return True
            return not (eof_task.done() or reader.at_eof())

        async def sleep_or_eof(delay_s: float) -> bool:
            if eof_task.done() or reader.at_eof():
                return False
            if delay_s <= 0.0:
                await asyncio.sleep(0)
                return not (eof_task.done() or reader.at_eof())
            done, _ = await asyncio.wait(
                {eof_task},
                timeout=delay_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            return not (done or eof_task.done() or reader.at_eof())

        try:
            # Fast whole-stream fragmented path (no per-frame barriers or per-frame delays).
            if fragment and not any_barrier and all(f.delay_ms == 0.0 for f in frames_to_send):
                sse_parts: list[bytes] = []
                frame_sse_ends: list[int] = []
                sse_cursor = 0
                pending_prefix = prefix_bytes
                for frame in frames_to_send:
                    payload = pending_prefix + frame.data
                    pending_prefix = b""
                    if payload:
                        sse_parts.append(payload)
                        sse_cursor += len(payload)
                        frame_sse_ends.append(sse_cursor)
                if pending_prefix:
                    sse_parts.append(pending_prefix)
                    sse_cursor += len(pending_prefix)
                full_sse = b"".join(sse_parts)
                wire_parts = [headers]
                frame_wire_ends: list[int] = []
                wire_cursor = len(headers)
                if full_sse:
                    if close_delimited:
                        wire_parts.append(full_sse)
                        for sse_end in frame_sse_ends:
                            frame_wire_ends.append(wire_cursor + sse_end)
                    else:
                        http_chunks = slice_with_mandatory_splits(
                            full_sse,
                            set(),
                            seed=seed ^ 0x5A5A5A5A,
                            min_step=1,
                            max_step=max(19, max_chunk * 3),
                        )
                        sse_pos = 0
                        ev_cursor = 0
                        for payload in http_chunks:
                            encoded = encode_http_chunk(payload)
                            hdr_len = len(encoded) - len(payload) - 2
                            chunk_start = wire_cursor
                            wire_parts.append(encoded)
                            wire_cursor += len(encoded)
                            sse_next = sse_pos + len(payload)
                            while ev_cursor < len(frame_sse_ends) and frame_sse_ends[ev_cursor] <= sse_next:
                                rel = frame_sse_ends[ev_cursor] - sse_pos
                                frame_wire_ends.append(chunk_start + hdr_len + rel)
                                ev_cursor += 1
                            sse_pos = sse_next
                if should_abort:
                    if abort_raw_bytes:
                        wire_parts.append(abort_raw_bytes)
                    elif abort_mid_chunk and not close_delimited:
                        wire_parts.append(b'20\r\ndata: {"truncated"')
                elif not close_delimited:
                    wire_parts.append(FINAL_HTTP_CHUNK)

                full_wire = b"".join(wire_parts)
                slices = slice_with_mandatory_splits(
                    full_wire,
                    set(),
                    seed=seed,
                    min_step=min_chunk,
                    max_step=max_chunk,
                )
                tracker.mark_entered()
                delay_s = delay_ms / 1000.0
                last_idx = len(slices) - 1
                wire_written = 0
                ev_recorded = 0
                for idx, piece in enumerate(slices):
                    if eof_task is not None and (eof_task.done() or reader.at_eof()):
                        tracker.mark_aborted()
                        return
                    channel.write(piece)
                    if not await drain_or_eof(is_terminal=(not should_abort and idx == last_idx)):
                        tracker.mark_aborted()
                        return
                    wire_written += len(piece)
                    while ev_recorded < len(frame_wire_ends) and wire_written >= frame_wire_ends[ev_recorded]:
                        tracker.record_custom_event()
                        ev_recorded += 1
                    if idx < last_idx:
                        if delay_s > 0:
                            if not await sleep_or_eof(delay_s):
                                tracker.mark_aborted()
                                return
                        else:
                            await asyncio.sleep(0)
                if should_abort:
                    tracker.mark_aborted()
                else:
                    tracker.mark_completed()
                return

            # Frame-by-frame path (supports barriers, per-frame delays, fragmentation, and aborts).
            channel.write(headers)
            if not await drain_or_eof():
                tracker.mark_aborted()
                return
            tracker.mark_entered()

            pending_prefix = prefix_bytes
            for seq, frame in enumerate(frames_to_send):
                if reader.at_eof() or (eof_task is not None and eof_task.done()):
                    if gate is not None:
                        gate.abandoned = True
                    tracker.mark_aborted()
                    return
                wait_ms = frame.delay_ms if frame.delay_ms > 0.0 else (
                    delay_ms if (seq > 0 and not fragment) else 0.0
                )
                if wait_ms > 0.0:
                    if not await sleep_or_eof(wait_ms / 1000.0):
                        if gate is not None:
                            gate.abandoned = True
                        tracker.mark_aborted()
                        return

                payload = pending_prefix + frame.data
                pending_prefix = b""

                if gate is not None:
                    gate.register_sent(seq)

                if payload:
                    wire = payload if close_delimited else encode_http_chunk(payload)
                    if fragment:
                        frame_slices = slice_with_mandatory_splits(
                            wire,
                            set(),
                            seed=seed + seq,
                            min_step=min_chunk,
                            max_step=max_chunk,
                        )
                        for idx, piece in enumerate(frame_slices):
                            channel.write(piece)
                            if not await drain_or_eof():
                                if gate is not None:
                                    gate.abandoned = True
                                tracker.mark_aborted()
                                return
                            if idx + 1 < len(frame_slices) and delay_ms > 0.0:
                                if not await sleep_or_eof(delay_ms / 1000.0):
                                    if gate is not None:
                                        gate.abandoned = True
                                    tracker.mark_aborted()
                                    return
                    else:
                        channel.write(wire)
                        if not await drain_or_eof():
                            if gate is not None:
                                gate.abandoned = True
                            tracker.mark_aborted()
                            return
                    tracker.record_custom_event()

                if gate is not None and frame_has_barrier[seq]:
                    outcome = await gate.wait_ack(seq, step_timeout_s, reader, eof_task=eof_task)
                    if outcome != "acked" or reader.at_eof() or eof_task.done():
                        if outcome == "acked":
                            gate.abandoned = True
                        tracker.mark_aborted()
                        return

            if pending_prefix:
                wire = pending_prefix if close_delimited else encode_http_chunk(pending_prefix)
                channel.write(wire)
                if not await drain_or_eof():
                    tracker.mark_aborted()
                    return

            if should_abort:
                if abort_raw_bytes:
                    channel.write(abort_raw_bytes)
                    await drain_or_eof()
                elif abort_mid_chunk and not close_delimited:
                    channel.write(b'20\r\ndata: {"truncated"')
                    await drain_or_eof()
                tracker.mark_aborted()
                return

            if not close_delimited:
                channel.write(FINAL_HTTP_CHUNK)
                if not await drain_or_eof(is_terminal=True):
                    tracker.mark_aborted()
                    return

            if gate is not None:
                gate.completed = True
            tracker.mark_completed()
        finally:
            if eof_task is not None:
                if not eof_task.done():
                    eof_task.cancel()
                await asyncio.gather(eof_task, return_exceptions=True)
            if gate is not None:
                gate.active = False
                gate.owner_task = None
                gate.owner_channel = None
                gate.events.clear()
                if not gate.completed and not gate.timed_out:
                    gate.abandoned = True
                if not gate.completed:
                    tracker.mark_aborted()
                self._prune_inactive_gates(self._custom_gates)

    async def _scenario_bench_stream(
            self,
            reader: asyncio.StreamReader,
            channel: ResponseChannel,
            model: str,
            params: ScenarioParams,
            tracker: _DataStreamTracker,
    ) -> None:
        mode = params.get_str("x-mock-bench-mode", "mode", "clean") or "clean"
        if mode not in {"clean", "pattern_rich"}:
            raise ValueError(f"bench_stream mode must be 'clean' or 'pattern_rich', got {mode!r}")
        seed = params.get_int(
            "x-mock-seed",
            "seed",
            20270301,
            minimum=-(1 << 63),
            maximum=(1 << 63) - 1,
        )
        event_count = params.get_int(
            "x-mock-event-count", "event_count", 64, minimum=1, maximum=100000
        )
        chunk_chars = params.get_int(
            "x-mock-chunk-chars", "chunk_chars", 16, minimum=1, maximum=4096
        )
        pattern_every = params.get_int(
            "x-mock-pattern-every", "pattern_every", 8, minimum=1, maximum=100000
        )
        interval_ms = params.get_float("x-mock-interval-ms", "interval_ms", 0.0, minimum=0.0)
        initial_delay_ms = params.get_float(
            "x-mock-initial-delay-ms", "initial_delay_ms", 0.0, minimum=0.0
        )
        stall_after_events = params.get_optional_int(
            "x-mock-stall-after-events",
            "stall_after_events",
            None,
            minimum=0,
            maximum=event_count,
        )
        stall_ms = params.get_float("x-mock-stall-ms", "stall_ms", 0.0, minimum=0.0)
        include_role = params.get_bool("x-mock-include-role", "include_role", True)
        sndbuf = params.get_optional_int(
            "x-mock-sndbuf", "sndbuf", None, minimum=4096, maximum=16777216
        )
        write_high = params.get_optional_int(
            "x-mock-write-high-water", "write_high_water", None, minimum=1024, maximum=1048576
        )
        write_low = params.get_optional_int(
            "x-mock-write-low-water", "write_low_water", None, minimum=0, maximum=1048576
        )
        if write_high is not None:
            if write_low is None:
                write_low = min(4096, write_high)
            elif write_low > write_high:
                raise ValueError("write_low_water must be <= write_high_water")

        model_bytes = _validate_utf8_str(model, "model")
        if len(model_bytes) > MAX_MODEL_NAME_BYTES:
            raise ValueError(f"bench_stream model exceeds {MAX_MODEL_NAME_BYTES} UTF-8 bytes")

        raw_patterns = params.get_list("patterns")
        if raw_patterns is None:
            patterns = DEFAULT_BENCH_PATTERNS
        else:
            if len(raw_patterns) > 4096:
                raise ValueError("bench_stream accepts at most 4096 patterns")
            checked: list[str] = []
            patterns_total_bytes = 0
            for idx, pat in enumerate(raw_patterns):
                if not isinstance(pat, str) or not pat:
                    raise ValueError(f"patterns[{idx}] must be a non-empty string")
                pat_len = len(_validate_utf8_str(pat, f"patterns[{idx}]"))
                if pat_len > 1024:
                    raise ValueError(f"patterns[{idx}] exceeds 1024 UTF-8 bytes")
                patterns_total_bytes += pat_len
                if patterns_total_bytes > 1024 * 1024:
                    raise ValueError("bench_stream total pattern bytes exceed 1 MiB cap")
                checked.append(pat)
            patterns = tuple(checked)

        # Pre-generation byte budget: account for exact JSON-escaped model length,
        # bounded 64-bit seed digits, and worst-case JSON escaping (\u00XX = 6 bytes/char).
        model_json_bytes = len(json.dumps(model, ensure_ascii=False).encode("utf-8"))
        est_per_event = chunk_chars * 6 + model_json_bytes + 200
        est_total_bytes = (event_count + 3) * est_per_event
        if est_total_bytes > MAX_BENCH_STREAM_BYTES:
            raise ValueError(
                f"bench_stream estimated payload ({est_total_bytes} bytes) exceeds "
                f"{MAX_BENCH_STREAM_BYTES} byte cap"
            )

        cache_key = (
            mode,
            seed,
            event_count,
            chunk_chars,
            pattern_every,
            include_role,
            patterns,
            model,
        )
        cached = self._bench_cache.get(cache_key)
        if cached is not None:
            encoded_frames = cached[0]
        else:
            encoded_frames = build_bench_stream_chunks(
                mode=mode,
                seed=seed,
                event_count=event_count,
                chunk_chars=chunk_chars,
                pattern_every=pattern_every,
                include_role=include_role,
                patterns=patterns,
                model=model,
            )
            key_bytes = (
                sum(len(p.encode("utf-8")) for p in patterns)
                + len(model_bytes)
                + len(mode)
                + 128
            )
            total_entry_bytes = key_bytes + sum(len(chunk) for chunk in encoded_frames)
            if total_entry_bytes <= MAX_BENCH_CACHE_BYTES:
                while self._bench_cache and (
                    len(self._bench_cache) >= MAX_BENCH_CACHE_ENTRIES
                    or self._bench_cache_bytes + total_entry_bytes > MAX_BENCH_CACHE_BYTES
                ):
                    oldest_key = next(iter(self._bench_cache))
                    _, evicted_bytes = self._bench_cache.pop(oldest_key)
                    self._bench_cache_bytes -= evicted_bytes
                self._bench_cache[cache_key] = (encoded_frames, total_entry_bytes)
                self._bench_cache_bytes += total_entry_bytes

        transport = channel.writer.transport
        if transport is not None and sndbuf is not None:
            sock = transport.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
                except OSError:
                    pass
        if transport is not None and write_high is not None and write_low is not None:
            transport.set_write_buffer_limits(high=write_high, low=write_low)

        tracker.mark_entered()
        if initial_delay_ms > 0.0:
            if await wait_delay_or_disconnect(reader, initial_delay_ms / 1000.0) != "elapsed":
                tracker.mark_aborted()
                return

        channel.write(self._sse_chunked_headers())
        await channel.drain()

        eof_task = asyncio.create_task(_wait_for_eof(reader))

        async def drain_or_eof(*, is_terminal: bool = False) -> bool:
            if eof_task.done() or reader.at_eof():
                return False
            if transport is None or transport.get_write_buffer_size() > 0:
                drain_task = asyncio.create_task(channel.drain())
                try:
                    done, _ = await asyncio.wait(
                        {drain_task, eof_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if eof_task in done and drain_task not in done:
                        drain_task.cancel()
                        await asyncio.gather(drain_task, return_exceptions=True)
                        return False
                    await drain_task
                finally:
                    if not drain_task.done():
                        drain_task.cancel()
                    await asyncio.gather(drain_task, return_exceptions=True)
            else:
                await channel.drain()
            if is_terminal:
                return True
            return not (eof_task.done() or reader.at_eof())

        async def sleep_or_eof(delay_s: float) -> bool:
            if eof_task.done() or reader.at_eof():
                return False
            if delay_s <= 0.0:
                await asyncio.sleep(0)
                return not (eof_task.done() or reader.at_eof())
            done, _ = await asyncio.wait(
                {eof_task},
                timeout=delay_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            return not (done or eof_task.done() or reader.at_eof())

        interval_s = interval_ms / 1000.0
        stall_s = stall_ms / 1000.0
        content_sent = 0
        role_offset = 1 if include_role else 0
        content_end_idx = role_offset + event_count
        try:
            if stall_after_events == 0 and stall_s > 0.0:
                if not await sleep_or_eof(stall_s):
                    tracker.mark_aborted()
                    return

            for idx, frame_chunk in enumerate(encoded_frames):
                if eof_task.done() or reader.at_eof():
                    tracker.mark_aborted()
                    return
                channel.write(frame_chunk)
                if not await drain_or_eof():
                    tracker.mark_aborted()
                    return
                tracker.record_bench_event()
                if role_offset <= idx < content_end_idx:
                    content_sent += 1
                    if stall_after_events is not None and content_sent == stall_after_events and stall_s > 0.0:
                        if not await sleep_or_eof(stall_s):
                            tracker.mark_aborted()
                            return
                    if interval_s > 0.0 and content_sent < event_count:
                        if not await sleep_or_eof(interval_s):
                            tracker.mark_aborted()
                            return

            channel.write(FINAL_HTTP_CHUNK)
            if not await drain_or_eof(is_terminal=True):
                tracker.mark_aborted()
                return
            tracker.mark_completed()
        finally:
            if not eof_task.done():
                eof_task.cancel()
            await asyncio.gather(eof_task, return_exceptions=True)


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
