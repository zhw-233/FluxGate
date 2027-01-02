"""Week 3 independent Python differential oracle, WHATWG SSE wire parser, and redaction E2E suite.

Run with -B and --fluxgate-bin PATH or --self-test-helpers.
Pass unittest selectors after the options, e.g.
RedactionDiffTests.test_barrier_synchronized_holdback_contrast.

Iron Rule #2: zero shared parsing or AC matching logic with C++.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import random
import re
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, Sequence
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.mock_upstream.server import MockUpstreamServer  # noqa: E402

HOST = "127.0.0.1"
CHAT = "/v1/chat/completions"
SSE_TYPE = "text/event-stream; charset=utf-8"
DONE_EVENT = b"data: [DONE]\n\n"
FLUXGATE_BIN = os.environ.get("FLUXGATE_BIN")

EXPECTED_CLOSE_REASONS_W3 = (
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
    "redaction_error",
    "downstream_error",
    "server_stopped",
    "internal_error",
)


# ---------------------------------------------------------------------------
# Independent Full-Text Python Reference Oracle (Zero AC / Automaton Logic)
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
    """Canonical leftmost-longest non-overlapping exact UTF-8 reference oracle.

    Scans concatenated plain UTF-8 bytes from i = 0; at the earliest index i where
    one or more patterns match, selects the longest pattern p starting at i, emits
    `replacement`, and advances i += len(p); otherwise emits the UTF-8 scalar at i.
    """
    data = text.encode("utf-8")
    rep_bytes = replacement.encode("utf-8")
    # Deduplicate and order strictly descending by UTF-8 byte length.
    unique_pats = sorted(
        {p.encode("utf-8") for p in patterns if p},
        key=len,
        reverse=True,
    )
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
            if i + step > n:
                raise ValueError("truncated UTF-8 scalar")
            out.extend(data[i : i + step])
            i += step
    return out.decode("utf-8")


# ---------------------------------------------------------------------------
# Independent WHATWG SSE Wire Parser
# ---------------------------------------------------------------------------


@dataclass
class ParsedSseEvent:
    raw_bytes: bytes
    comments: list[str] = field(default_factory=list)
    data_lines: list[str] = field(default_factory=list)
    event: str | None = None
    event_id: str | None = None
    retry: str | None = None
    has_any_field: bool = False

    @property
    def data_payload(self) -> str | None:
        if not self.data_lines:
            return None
        return "\n".join(self.data_lines)


def parse_single_sse_frame(raw_frame: bytes, *, strip_bom: bool = False) -> ParsedSseEvent:
    """Parse one complete raw SSE wire frame per WHATWG SSE rules.

    Validates strict UTF-8 decoding and blank-line termination.
    """
    payload = raw_frame
    if strip_bom and payload.startswith(b"\xef\xbb\xbf"):
        payload = payload[3:]

    # Validate strict UTF-8 on every emitted wire frame.
    text = payload.decode("utf-8")
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    if not normalized.endswith("\n\n"):
        raise ValueError(f"SSE frame missing blank-line terminator: {raw_frame!r}")

    body = normalized[:-2]
    ev = ParsedSseEvent(raw_bytes=raw_frame)
    for line in body.split("\n"):
        if line == "":
            continue
        if line.startswith(":"):
            ev.comments.append(line[1:])
            continue
        ev.has_any_field = True
        if ":" in line:
            field_name, value = line.split(":", 1)
            if value.startswith(" "):
                value = value[1:]
        else:
            field_name, value = line, ""

        if field_name == "data":
            ev.data_lines.append(value)
        elif field_name == "event":
            ev.event = value
        elif field_name == "id":
            ev.event_id = value
        elif field_name == "retry":
            ev.retry = value
        # Unknown field names are ignored per WHATWG SSE.
    return ev


def parse_sse_wire_stream(body: bytes, *, allow_incomplete_tail: bool = False) -> list[ParsedSseEvent]:
    """Split a full decoded SSE body into parsed WHATWG events."""
    if not body:
        return []
    work = body
    # Strip at most one UTF-8 BOM strictly at byte 0 of the stream (never after leading blank lines).
    if work.startswith(b"\xef\xbb\xbf"):
        work = work[3:]
    normalized = work.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    parts = normalized.split(b"\n\n")
    tail = parts.pop()
    # Allow extra trailing idle blank lines (`\n\n\n`) per WHATWG SSE, while rejecting non-empty partial events.
    if tail.strip(b"\n") and not allow_incomplete_tail:
        raise ValueError(f"unterminated trailing SSE bytes: {tail!r}")
    events: list[ParsedSseEvent] = []
    for part in parts:
        stripped = part.lstrip(b"\n")
        if not stripped:
            continue
        frame_bytes = stripped + b"\n\n"
        events.append(parse_single_sse_frame(frame_bytes, strip_bom=False))
    return events


# ---------------------------------------------------------------------------
# Raw HTTP/1.1 Async & Blocking Wire Helpers
# ---------------------------------------------------------------------------


def request(port: int, body: bytes | None = None, *, method: str | None = None, path: str = CHAT, headers: dict[str, str] | None = None) -> bytes:
    verb = method or ("GET" if body is None else "POST")
    fields = {"Host": f"{HOST}:{port}", "Connection": "close"}
    if body is not None:
        fields.update({"Content-Type": "application/json", "Content-Length": str(len(body))})
    fields.update(headers or {})
    head = f"{verb} {path} HTTP/1.1\r\n" + "".join(
        f"{key}: {value}\r\n" for key, value in fields.items()
    )
    return (head + "\r\n").encode("ascii") + (body or b"")


def chat_body(scenario: str = "basic", **params: Any) -> bytes:
    return json.dumps(
        {
            "model": "mock-" + scenario,
            "stream": True,
            "messages": [{"role": "user", "content": "hello"}],
            "mock": {"scenario": scenario, **params},
        },
        ensure_ascii=False,
    ).encode("utf-8")


def make_chunk_sse(
    *,
    content: str | None = None,
    role: str | None = None,
    finish_reason: str | None = None,
    usage: dict[str, Any] | None = None,
    index: int = 0,
    chunk_id: str = "chatcmpl-diff",
    model: str = "mock-diff",
    created: int = 1700000000,
    extra_delta: dict[str, Any] | None = None,
    ensure_ascii: bool = False,
    meta_lines: Sequence[str] = (),
    multiline_data: bool = False,
    eol: str = "\n",
) -> str:
    delta: dict[str, Any] = {}
    if role is not None:
        delta["role"] = role
    if content is not None:
        delta["content"] = content
    if extra_delta:
        delta.update(extra_delta)
    payload: dict[str, Any] = {
        "id": chunk_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": index, "delta": delta, "finish_reason": finish_reason}],
    }
    if usage is not None:
        payload["usage"] = usage
    dumped = json.dumps(payload, separators=(",", ":"), ensure_ascii=ensure_ascii)
    lines = list(meta_lines)
    if multiline_data:
        # Split strictly outside JSON string literals (at top-level `,"choices":`)
        # so WHATWG '\n'-joining of multiple `data:` lines remains valid RFC 8259 JSON.
        split_at = dumped.find(',"choices":')
        if split_at != -1:
            lines.append(f"data: {dumped[:split_at + 1]}")
            lines.append(f"data: {dumped[split_at + 1:]}")
        else:
            lines.append(f"data: {dumped}")
    else:
        lines.append(f"data: {dumped}")
    return eol.join(lines) + eol + eol


def make_usage_sse(
    usage: dict[str, Any] | None = None,
    *,
    empty_choices: bool = True,
    chunk_id: str = "chatcmpl-diff",
    model: str = "mock-diff",
    created: int = 1700000000,
    meta_lines: Sequence[str] = (),
    eol: str = "\n",
) -> str:
    payload: dict[str, Any] = {
        "id": chunk_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "usage": usage or {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
    }
    if empty_choices:
        payload["choices"] = []
    dumped = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    lines = list(meta_lines) + [f"data: {dumped}"]
    return eol.join(lines) + eol + eol


@asynccontextmanager
async def connection(port: int, raw: bytes = b""):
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


async def read_head(reader: asyncio.StreamReader) -> tuple[int, dict[str, str]]:
    head = await reader.readuntil(b"\r\n\r\n")
    status, *lines = head[:-4].decode("latin-1").split("\r\n")
    match = re.fullmatch(r"HTTP/1\.1 ([0-9]{3}) [^\r\n]*", status)
    if not match:
        raise ValueError(f"invalid HTTP/1.1 status: {status!r}")
    headers: dict[str, str] = {}
    for line in lines:
        name, value = line.split(":", 1)
        name = name.lower()
        if name in headers:
            raise ValueError(f"duplicate response header: {name}")
        headers[name] = value.strip(" \t")
    if "transfer-encoding" in headers and "content-length" in headers:
        raise ValueError("conflicting HTTP framing")
    return int(match[1]), headers


async def require_eof(reader: asyncio.StreamReader) -> None:
    if await reader.read(1):
        raise ValueError("trailing bytes after HTTP message")


async def _read_chunk_with_partial(reader: asyncio.StreamReader) -> tuple[bytes | None, bytes]:
    """Return (payload, b'') for a complete chunk, (b'', b'') for canonical 0 CRLF CRLF + EOF,
    or (None, partial_bytes) on early EOF so partial leaked payloads are never discarded.
    """
    line = await reader.readline()
    if not line:
        return None, b""
    if not line.endswith(b"\r\n"):
        return None, line
    if not re.fullmatch(rb"[0-9a-fA-F]+\r\n", line):
        raise ValueError(f"invalid chunk size: {line!r}")
    size = int(line, 16)
    if size == 0 and line != b"0\r\n":
        raise ValueError("noncanonical final chunk")
    try:
        data = await reader.readexactly(size)
    except asyncio.IncompleteReadError as exc:
        return None, exc.partial or line
    try:
        crlf = await reader.readexactly(2)
    except asyncio.IncompleteReadError as exc:
        return None, (data + exc.partial) or line
    if crlf != b"\r\n":
        raise ValueError("missing chunk CRLF")
    if size == 0:
        await require_eof(reader)
    return data, b""


async def read_chunk(reader: asyncio.StreamReader) -> bytes | None:
    """Return payload, b'' for exact 0 CRLF CRLF + EOF, or None for early EOF."""
    data, _ = await _read_chunk_with_partial(reader)
    return data


@dataclass
class Response:
    status: int
    headers: dict[str, str]
    body: bytes
    chunks: list[bytes] | None = None
    complete: bool = True
    partial_tail: bytes = b""


async def read_response(reader: asyncio.StreamReader) -> Response:
    status, headers = await read_head(reader)
    if "transfer-encoding" in headers:
        if headers["transfer-encoding"].lower() != "chunked":
            raise ValueError("unsupported Transfer-Encoding")
        chunks: list[bytes] = []
        while True:
            chunk, partial = await _read_chunk_with_partial(reader)
            if chunk is None:
                return Response(
                    status,
                    headers,
                    b"".join(chunks) + partial,
                    chunks,
                    False,
                    partial,
                )
            if chunk == b"":
                return Response(status, headers, b"".join(chunks), chunks, True, b"")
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


async def exchange(port: int, raw: bytes, timeout: float = 10.0) -> Response:
    async def run() -> Response:
        async with connection(port, raw) as (reader, _):
            return await read_response(reader)

    return await asyncio.wait_for(run(), timeout)


class RawBlockingSocket:
    """Raw blocking TCP socket with SO_RCVBUF configured before connect()."""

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
        headers: dict[str, str] = {}
        for line in lines:
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip(" \t")
        return int(match[1]), headers

    def read_chunk(self, *, timeout: float = 5.0) -> bytes | None:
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
            return b""
        payload = self.read_exact(size, timeout=timeout)
        if self.read_exact(2, timeout=timeout) != b"\r\n":
            raise ValueError("missing chunk CRLF")
        return payload

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def proxy_output(stdout: Any, stderr: Any) -> str:
    stdout.seek(0)
    stderr.seek(0)
    return (
        f"stdout: {stdout.read().decode(errors='replace')}\n"
        f"stderr: {stderr.read().decode(errors='replace')}"
    )


def stop_proxy(process: subprocess.Popen[bytes], stdout: Any, stderr: Any, *, check: bool = True) -> None:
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


async def poll_until(fetch: Any, predicate: Any, *, timeout: float = 3.0, interval: float = 0.015) -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await fetch()
        if predicate(last):
            return last
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not satisfied within {timeout}s; last={last!r}")


# ---------------------------------------------------------------------------
# Seeded Differential Fuzz Case Generator
# ---------------------------------------------------------------------------


@dataclass
class FuzzStreamCase:
    seed: int
    frames: list[Any]
    prefix_hex: str | None
    full_text: str
    expect_role: bool
    expect_finish: bool
    expect_usage: bool
    expect_done: bool
    expected_comment_only_count: int
    expected_metadata_only_count: int
    expected_event_names: list[str]
    expected_ids: list[str]
    expected_retries: list[str]
    fragment: bool
    min_chunk: int
    max_chunk: int


def generate_fuzz_case(
    seed: int,
    patterns: Sequence[str],
    *,
    allow_surrogates: bool = True,
    allow_nul: bool = True,
) -> FuzzStreamCase:
    """Deterministically build a complex SSE stream mixing patterns, UTF-8, escapes, and metadata."""
    rng = random.Random(seed)
    alphabet_pieces = [
        "hello ", "world ", "pass", "word", "abc", "xyz ",
        "你好", "世界", "敏感", "🚀", "😀", "café", "αβγ",
        "\t", "\n", '"quote"', "\\slash\\",
    ]
    if allow_nul:
        alphabet_pieces.append("\x00")
    if allow_surrogates:
        alphabet_pieces.append("🎉🔥")

    # Build a rich plain-text string with embedded patterns, partial prefixes, and UTF-8.
    segments: list[str] = []
    target_segments = rng.randint(6, 22)
    for _ in range(target_segments):
        roll = rng.random()
        if roll < 0.35:
            segments.append(rng.choice(patterns))
        elif roll < 0.55:
            pat = rng.choice(patterns)
            if len(pat) > 1:
                segments.append(pat[: rng.randint(1, len(pat) - 1)])
            else:
                segments.append(pat)
        else:
            segments.append(rng.choice(alphabet_pieces))
    full_text = "".join(segments)

    # Split full_text across random SSE content events (including 1-char splits and multi-char splits).
    # Note: JSON strings are valid UTF-8 codepoint sequences, so split on str indices.
    content_pieces: list[str] = []
    pos = 0
    while pos < len(full_text):
        step = rng.choice([1, 1, 2, 3, 4, 7, 11])
        content_pieces.append(full_text[pos : pos + step])
        pos += step

    frames: list[Any] = []
    prefix_hex = "efbbbf" if rng.random() < 0.25 else None
    expect_role = rng.random() < 0.75
    combine_finish = rng.random() < 0.4 and len(content_pieces) >= 1
    expect_finish = rng.random() < 0.85 or combine_finish
    expect_usage = rng.random() < 0.5
    usage_on_finish = expect_finish and expect_usage and (rng.random() < 0.4)
    expect_done = rng.random() < 0.85
    chunk_index = rng.choice([0, 0, 0, 1])

    comment_only_count = 0
    metadata_only_count = 0
    expected_event_names: list[str] = []
    expected_ids: list[str] = []
    expected_retries: list[str] = []

    def random_eol() -> str:
        return rng.choice(["\n", "\r\n", "\r"])

    if expect_role:
        role_with_empty = rng.random() < 0.6
        frames.append(
            make_chunk_sse(
                role="assistant",
                content="" if role_with_empty else None,
                index=chunk_index,
                chunk_id=f"chatcmpl-s{seed}",
                model="mock-fuzz",
                eol=random_eol(),
            )
        )

    last_content_idx = len(content_pieces) - 1
    for idx, piece in enumerate(content_pieces):
        # Randomly insert comment-only or metadata-only frames mid-stream.
        # Use one consistent EOL per blank-line boundary so '\r' + '\n' never collapses into CRLF.
        if rng.random() < 0.22:
            eol = random_eol()
            frames.append(f": keepalive-{seed}-{idx}{eol}{eol}")
            comment_only_count += 1
        if rng.random() < 0.15:
            ev_name = f"ping-{idx}"
            eol = random_eol()
            frames.append(f"event: {ev_name}{eol}retry: 1500{eol}{eol}")
            metadata_only_count += 1

        meta: list[str] = []
        if rng.random() < 0.18:
            meta.append(f": inline-comment-{idx}")
        if rng.random() < 0.2:
            ev_n = f"delta-{idx}"
            meta.append(f"event: {ev_n}")
            expected_event_names.append(ev_n)
        if rng.random() < 0.2:
            id_v = f"id-{seed}-{idx}"
            meta.append(f"id: {id_v}")
            expected_ids.append(id_v)
        if rng.random() < 0.15:
            rt_v = str(1000 + idx)
            meta.append(f"retry: {rt_v}")
            expected_retries.append(rt_v)

        is_combined_finish = combine_finish and idx == last_content_idx
        # Use ensure_ascii=True frequently to generate \uXXXX escapes & UTF-16 surrogate pairs!
        use_ascii_escapes = rng.random() < 0.55
        use_multiline = rng.random() < 0.3

        # Occasionally inject \u00XX escapes even inside ASCII characters (e.g. "pass" + "\u0077ord").
        if not use_multiline and rng.random() < 0.35 and piece and piece.isascii():
            # Escape one random ASCII char as \u00XX inside the serialized JSON string.
            esc_pos = rng.randrange(len(piece))
            ch = piece[esc_pos]
            base_json = json.dumps(
                {
                    "id": f"chatcmpl-s{seed}",
                    "object": "chat.completion.chunk",
                    "created": 1700000000,
                    "model": "mock-fuzz",
                    "choices": [
                        {
                            "index": chunk_index,
                            "delta": {"content": "__MARKER__"},
                            "finish_reason": "stop" if is_combined_finish else None,
                        }
                    ],
                    **(
                        {"usage": {"prompt_tokens": 5, "completion_tokens": 7, "total_tokens": 12}}
                        if (is_combined_finish and usage_on_finish)
                        else {}
                    ),
                },
                separators=(",", ":"),
                ensure_ascii=True,
            )
            encoded_prefix = json.dumps(piece[:esc_pos])[1:-1]
            encoded_suffix = json.dumps(piece[esc_pos + 1 :])[1:-1]
            escaped_piece = f"{encoded_prefix}\\u{ord(ch):04x}{encoded_suffix}"
            dumped = base_json.replace("__MARKER__", escaped_piece, 1)
            eol = random_eol()
            frames.append(eol.join(meta + [f"data: {dumped}"]) + eol + eol)
        else:
            frames.append(
                make_chunk_sse(
                    content=piece,
                    finish_reason="stop" if is_combined_finish else None,
                    usage=(
                        {"prompt_tokens": 5, "completion_tokens": 7, "total_tokens": 12}
                        if (is_combined_finish and usage_on_finish)
                        else None
                    ),
                    index=chunk_index,
                    chunk_id=f"chatcmpl-s{seed}",
                    model="mock-fuzz",
                    ensure_ascii=use_ascii_escapes,
                    meta_lines=meta,
                    multiline_data=use_multiline,
                    eol=random_eol(),
                )
            )

    if expect_finish and not combine_finish:
        frames.append(
            make_chunk_sse(
                finish_reason="stop",
                usage=(
                    {"prompt_tokens": 5, "completion_tokens": 7, "total_tokens": 12}
                    if usage_on_finish
                    else None
                ),
                index=chunk_index,
                chunk_id=f"chatcmpl-s{seed}",
                model="mock-fuzz",
                eol=random_eol(),
            )
        )

    if expect_usage and not usage_on_finish:
        frames.append(
            make_usage_sse(
                empty_choices=(rng.random() < 0.7),
                chunk_id=f"chatcmpl-s{seed}",
                model="mock-fuzz",
                eol=random_eol(),
            )
        )

    if expect_done:
        done_meta: list[str] = []
        if rng.random() < 0.25:
            ev_n = "done-ev"
            done_meta.append(f"event: {ev_n}")
            expected_event_names.append(ev_n)
        eol = random_eol()
        frames.append(eol.join(done_meta + ["data: [DONE]"]) + eol + eol)

    return FuzzStreamCase(
        seed=seed,
        frames=frames,
        prefix_hex=prefix_hex,
        full_text=full_text,
        expect_role=expect_role,
        expect_finish=expect_finish,
        expect_usage=expect_usage,
        expect_done=expect_done,
        expected_comment_only_count=comment_only_count,
        expected_metadata_only_count=metadata_only_count,
        expected_event_names=expected_event_names,
        expected_ids=expected_ids,
        expected_retries=expected_retries,
        fragment=True,
        min_chunk=1,
        max_chunk=rng.choice([3, 5, 9, 17]),
    )


# ---------------------------------------------------------------------------
# Self-Tests for Independent Oracle & WHATWG SSE Wire Parser
# ---------------------------------------------------------------------------


def strict_json_loads(payload: str) -> Any:
    """Parse JSON while rejecting duplicate object keys at any nesting level."""

    def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in pairs:
            if key in out:
                raise ValueError(f"duplicate JSON object key: {key!r}")
            out[key] = value
        return out

    return json.loads(payload, object_pairs_hook=_no_duplicate_keys)


def assert_fail_closed_response(
    tc: unittest.TestCase,
    resp: Response,
    *,
    expected_text: str,
    allow_prior_done: bool = False,
    forbidden_raw: Sequence[bytes] = (b"pass", b"smuggled"),
    label: str = "",
) -> None:
    """Strictly verify a fail-closed truncated response against leaks and unexpected partial tails."""
    prefix = f"{label}: " if label else ""
    tc.assertFalse(resp.complete, f"{prefix}must abort without 0 CRLF CRLF")
    tc.assertEqual(
        resp.partial_tail,
        b"",
        f"{prefix}unexpected incomplete HTTP chunk tail: {resp.partial_tail!r}",
    )
    for needle in forbidden_raw:
        tc.assertNotIn(needle, resp.body, f"{prefix}leaked forbidden raw bytes {needle!r}")
    if not allow_prior_done:
        tc.assertNotIn(b"[DONE]", resp.body, f"{prefix}must not emit [DONE]")
    try:
        events = parse_sse_wire_stream(resp.body, allow_incomplete_tail=False)
    except (ValueError, UnicodeDecodeError) as exc:
        tc.fail(f"{prefix}unexpected incomplete or malformed SSE payload on abort: {exc}")
    pieces: list[str] = []
    for ev in events:
        if ev.data_payload is None or ev.data_payload == "[DONE]":
            continue
        try:
            obj = strict_json_loads(ev.data_payload)
        except ValueError as exc:
            tc.fail(f"{prefix}invalid JSON in emitted event: {exc}")
        tc.assertIsInstance(obj, dict, f"{prefix}emitted payload must be a JSON object")
        has_choices = "choices" in obj
        choices = obj.get("choices")
        if has_choices:
            tc.assertIsInstance(choices, list, f"{prefix}choices must be a list when present: {obj!r}")
        usage = obj.get("usage")
        if usage is not None:
            tc.assertIsInstance(usage, dict, f"{prefix}usage must be an object when non-null: {obj!r}")
        if isinstance(choices, list) and len(choices) == 1:
            ch0 = choices[0]
            tc.assertIsInstance(ch0, dict, f"{prefix}choice must be object")
            delta = ch0.get("delta")
            tc.assertIsInstance(delta, dict, f"{prefix}delta must be object")
            for dkey, dval in delta.items():
                if dval is not None:
                    tc.assertIn(dkey, ("role", "content"), f"{prefix}unsupported delta field {dkey!r}: {obj!r}")
                    tc.assertIsInstance(dval, str, f"{prefix}delta.{dkey} must be string: {obj!r}")
            finish_reason = ch0.get("finish_reason")
            if finish_reason is not None:
                tc.assertIsInstance(finish_reason, str, f"{prefix}finish_reason must be string: {obj!r}")
            content = delta.get("content")
            if content is not None:
                pieces.append(content)
        elif usage is not None and (not has_choices or choices == []):
            pass
        else:
            tc.fail(f"{prefix}unexpected emitted JSON envelope on abort: {obj!r}")
    decoded_text = "".join(pieces)
    tc.assertEqual(
        decoded_text,
        expected_text,
        f"{prefix}exact safe decoded text mismatch: got {decoded_text!r}, want {expected_text!r}",
    )


class RedactionHelperTests(unittest.TestCase):
    def test_oracle_canonical_leftmost_longest_cases(self) -> None:
        self.assertEqual(oracle_redact_text("ax", ["ab"], "***"), "ax")
        self.assertEqual(oracle_redact_text("abd", ["ab", "abc", "bd"], "***"), "***d")
        self.assertEqual(oracle_redact_text("abc", ["ab", "bc"], "***"), "***c")
        self.assertEqual(oracle_redact_text("abce", ["abcd", "bc"], "***"), "a***e")
        self.assertEqual(oracle_redact_text("abcd", ["abcd", "bc"], "***"), "***")
        self.assertEqual(oracle_redact_text("abcd", ["abc", "abcd"], "***"), "***")
        self.assertEqual(oracle_redact_text("abcx", ["abc", "abcd"], "***"), "***x")
        self.assertEqual(oracle_redact_text("aaa", ["a", "aa"], "***"), "******")
        # Deletion, expansion, multi-byte UTF-8, embedded NUL.
        self.assertEqual(oracle_redact_text("你好敏感词😀", ["敏感词"], ""), "你好😀")
        self.assertEqual(oracle_redact_text("a\x00b", ["a"], "🚀"), "🚀\x00b")

    def test_whatwg_sse_wire_parser(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            b": keepalive\r\n\r\n"
            b"event: custom\nid: 7\rretry: 2000\r\n: ignored\ndata: line1\ndata:  line2\ndata\n\n"
            b"data: [DONE]\n\n"
        )
        events = parse_sse_wire_stream(raw)
        self.assertEqual(len(events), 3)
        self.assertFalse(events[0].has_any_field)
        self.assertEqual(events[0].comments, [" keepalive"])

        self.assertEqual(events[1].event, "custom")
        self.assertEqual(events[1].event_id, "7")
        self.assertEqual(events[1].retry, "2000")
        # Leading single space stripped after colon; second space preserved; colonless `data` -> empty line.
        self.assertEqual(events[1].data_payload, "line1\n line2\n")

        self.assertEqual(events[2].data_payload, "[DONE]")

        with self.assertRaises(ValueError):
            parse_sse_wire_stream(b"data: incomplete")
        with self.assertRaises(UnicodeDecodeError):
            parse_single_sse_frame(b"data: \xff\n\n")
        # Trailing idle blank lines are valid per WHATWG SSE.
        trailing_blank = parse_sse_wire_stream(b"data: [DONE]\n\n\n")
        self.assertEqual(len(trailing_blank), 1)
        self.assertEqual(trailing_blank[0].data_payload, "[DONE]")
        # A non-byte-0 BOM after a leading newline MUST NOT be stripped into a `data:` field.
        non_byte0_bom = parse_sse_wire_stream(b"\n\xef\xbb\xbfdata: hidden\n\n")
        self.assertEqual(len(non_byte0_bom), 1)
        self.assertIsNone(non_byte0_bom[0].data_payload)

    def test_read_response_retains_incomplete_chunk_payload(self) -> None:
        """Regression for B3: partial HTTP chunk payloads before EOF must remain in response.body."""
        ok_ev = b'data: {"choices":[{"index":0,"delta":{"content":"ok-"},"finish_reason":null}]}\n\n'
        leak_ev = b'data: {"choices":[{"index":0,"delta":{"content":"pass"},"finish_reason":null}]}\n\n'
        wire = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/event-stream; charset=utf-8\r\n"
            b"Cache-Control: no-cache\r\n"
            b"Connection: close\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
            + f"{len(ok_ev):x}\r\n".encode("ascii")
            + ok_ev
            + b"\r\n"
            + f"{len(leak_ev):x}\r\n".encode("ascii")
            + leak_ev
            # Deliberately omit trailing chunk CRLF before EOF!
        )

        async def run() -> Response:
            reader = asyncio.StreamReader()
            reader.feed_data(wire)
            reader.feed_eof()
            return await read_response(reader)

        resp = asyncio.run(run())
        self.assertFalse(resp.complete)
        self.assertEqual(resp.partial_tail, leak_ev)
        self.assertIn(b"pass", resp.body)

        # Truncated chunk-size headers (e.g. `0\r\n` or `15\r\n` followed by EOF) must retain non-empty partial_tail.
        head = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/event-stream; charset=utf-8\r\n"
            b"Cache-Control: no-cache\r\n"
            b"Connection: close\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
        )
        for truncated_hdr in (b"0\r\n", b"15\r\n"):
            with self.subTest(truncated_hdr=truncated_hdr):
                async def run_hdr(raw_hdr: bytes = truncated_hdr) -> Response:
                    r = asyncio.StreamReader()
                    r.feed_data(head + raw_hdr)
                    r.feed_eof()
                    return await read_response(r)

                r_hdr = asyncio.run(run_hdr())
                self.assertFalse(r_hdr.complete)
                self.assertEqual(r_hdr.partial_tail, truncated_hdr)

    def test_verifier_rejects_swapped_finish_and_usage_order(self) -> None:
        """Regression for B4: verifier must enforce StreamingContent -> Finished -> UsageSeen -> DoneSeen."""
        c0 = make_chunk_sse(content="hi").encode("utf-8")
        fin = make_chunk_sse(finish_reason="stop").encode("utf-8")
        usg = make_usage_sse().encode("utf-8")
        case = FuzzStreamCase(
            seed=1017,
            frames=[],
            prefix_hex=None,
            full_text="hi",
            expect_role=False,
            expect_finish=True,
            expect_usage=True,
            expect_done=True,
            expected_comment_only_count=0,
            expected_metadata_only_count=0,
            expected_event_names=[],
            expected_ids=[],
            expected_retries=[],
            fragment=False,
            min_chunk=1,
            max_chunk=7,
        )
        headers = {
            "content-type": SSE_TYPE,
            "cache-control": "no-cache",
            "connection": "close",
            "transfer-encoding": "chunked",
        }
        good_chunks = [c0, fin, usg, DONE_EVENT]
        bad_swapped = [c0, usg, fin, DONE_EVENT]  # usage BEFORE finish_reason!
        bad_role_after_fin = [c0, fin, make_chunk_sse(role="assistant").encode("utf-8"), usg, DONE_EVENT]
        bad_empty_after_usg = [c0, fin, usg, make_chunk_sse(content="").encode("utf-8"), DONE_EVENT]
        dummy = RedactionDiffTests()
        dummy.verify_redacted_stream_response(
            Response(200, headers, b"".join(good_chunks), good_chunks, True),
            case=case,
            expected_text="hi",
            max_sse_event_bytes=65536,
            mode_label="unit-good",
        )
        for label, bad_chunks in (
            ("unit-swapped", bad_swapped),
            ("unit-role-after-finish", bad_role_after_fin),
            ("unit-empty-after-usage", bad_empty_after_usg),
            (
                "unit-duplicate-content-key",
                [
                    b'data: {"choices":[{"delta":{"content":"pass","content":"hi"}}]}\n\n',
                    fin,
                    usg,
                    DONE_EVENT,
                ],
            ),
            (
                "unit-bool-delta",
                [
                    c0,
                    b'data: {"choices":[{"delta":false,"finish_reason":"stop"}]}\n\n',
                    usg,
                    DONE_EVENT,
                ],
            ),
            (
                "unit-null-choices-int-usage",
                [
                    c0,
                    fin,
                    b'data: {"choices":null,"usage":1}\n\n',
                    DONE_EVENT,
                ],
            ),
        ):
            with self.subTest(case=label):
                with self.assertRaises(AssertionError):
                    dummy.verify_redacted_stream_response(
                        Response(200, headers, b"".join(bad_chunks), bad_chunks, True),
                        case=case,
                        expected_text="hi",
                        max_sse_event_bytes=65536,
                        mode_label=label,
                    )

        # Regression for B5: fail-closed verifier rejects extra partial-word delta ("pa") and incomplete SSE tail.
        ok_chunk = make_chunk_sse(content="ok-").encode("utf-8")
        pa_chunk = make_chunk_sse(content="pa").encode("utf-8")
        escaped_tail = b'data: {"choices":[{"delta":{"content":"\\u0070ass"}}]}'
        assert_fail_closed_response(
            self,
            Response(200, headers, ok_chunk, [ok_chunk], False, b""),
            expected_text="ok-",
            label="valid-truncated",
        )
        for bad_label, bad_resp in (
            (
                "extra-pa-delta",
                Response(200, headers, ok_chunk + pa_chunk, [ok_chunk, pa_chunk], False, b""),
            ),
            (
                "incomplete-escaped-sse-tail",
                Response(200, headers, ok_chunk + escaped_tail, [ok_chunk, escaped_tail], False, b""),
            ),
            (
                "nonempty-http-partial-tail",
                Response(200, headers, ok_chunk + pa_chunk, [ok_chunk], False, pa_chunk),
            ),
            (
                "multi-choice-escaped-leak",
                Response(
                    200,
                    headers,
                    ok_chunk + b'data: {"choices":[{"delta":{"content":"\\u0070ass"}},{"delta":{}}]}\n\n',
                    [ok_chunk, b'data: {"choices":[{"delta":{"content":"\\u0070ass"}},{"delta":{}}]}\n\n'],
                    False,
                    b"",
                ),
            ),
            (
                "multi-choice-split-pa-ss",
                Response(
                    200,
                    headers,
                    ok_chunk + b'data: {"choices":[{"delta":{"content":"pa"}},{"delta":{"content":"ss"}}]}\n\n',
                    [ok_chunk, b'data: {"choices":[{"delta":{"content":"pa"}},{"delta":{"content":"ss"}}]}\n\n'],
                    False,
                    b"",
                ),
            ),
            (
                "null-choices-int-usage-on-abort",
                Response(
                    200,
                    headers,
                    ok_chunk + b'data: {"choices":null,"usage":1}\n\n',
                    [ok_chunk, b'data: {"choices":null,"usage":1}\n\n'],
                    False,
                    b"",
                ),
            ),
        ):
            with self.subTest(case=bad_label):
                with self.assertRaises(AssertionError):
                    assert_fail_closed_response(
                        self,
                        bad_resp,
                        expected_text="ok-",
                        label=bad_label,
                    )

    def test_fuzz_generator_produces_valid_bounded_sse_json(self) -> None:
        profile_specs = [
            (["ab", "abc", "abcd", "bc", "bd", "password", "pass"], 1000, 30, 65536),
            (["#secret-hash", "敏感词", "password", "🚀🎉", "--dash-pat"], 2000, 30, 65536),
            (["a", "aa", "abc", "你好", "😀"], 3000, 30, 384),
            (["0123456789abcdef", "café-αβγ", "pass", "word"], 4000, 30, 512),
        ]
        for patterns, seed_base, count, max_bytes in profile_specs:
            for seed in range(seed_base, seed_base + count):
                case = generate_fuzz_case(seed, patterns)
                raw_stream = (bytes.fromhex(case.prefix_hex) if case.prefix_hex else b"") + b"".join(
                    f.encode("utf-8") if isinstance(f, str) else bytes.fromhex(f["hex"])
                    for f in case.frames
                )
                for frame in case.frames:
                    raw_len = (
                        len(frame.encode("utf-8"))
                        if isinstance(frame, str)
                        else len(bytes.fromhex(frame["hex"]))
                    )
                    self.assertLessEqual(
                        raw_len, max_bytes, f"seed={seed} input frame exceeds {max_bytes}B: {raw_len}"
                    )
                events = parse_sse_wire_stream(raw_stream)
                reconstructed: list[str] = []
                comment_only = 0
                metadata_only = 0
                for ev in events:
                    if not ev.has_any_field:
                        comment_only += 1
                    elif ev.data_payload is None:
                        metadata_only += 1
                    elif ev.data_payload != "[DONE]":
                        obj = json.loads(ev.data_payload)
                        choices = obj.get("choices")
                        if isinstance(choices, list) and len(choices) == 1:
                            c = choices[0].get("delta", {}).get("content")
                            if isinstance(c, str):
                                reconstructed.append(c)
                self.assertEqual("".join(reconstructed), case.full_text, f"seed={seed}")
                self.assertEqual(comment_only, case.expected_comment_only_count, f"seed={seed}")
                self.assertEqual(metadata_only, case.expected_metadata_only_count, f"seed={seed}")


# ---------------------------------------------------------------------------
# End-to-End Redaction & Differential Test Suite
# ---------------------------------------------------------------------------


class RedactionDiffTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.mock = MockUpstreamServer(host=HOST, port=0)
        await self.mock.start()
        self.addAsyncCleanup(self.mock.stop)

    def assert_json(self, response: Response, status: int) -> dict[str, Any]:
        self.assertEqual(response.status, status)
        self.assertTrue(response.complete)
        self.assertEqual(response.headers["connection"].lower(), "close")
        self.assertEqual(response.headers["content-type"].split(";")[0], "application/json")
        value = json.loads(response.body.decode("utf-8"))
        self.assertIsInstance(value, dict)
        return value

    def assert_stream_head(self, status: int, headers: dict[str, str]) -> None:
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-type"], SSE_TYPE)
        self.assertEqual(headers["cache-control"], "no-cache")
        self.assertEqual(headers["connection"].lower(), "close")
        self.assertEqual(headers["transfer-encoding"].lower(), "chunked")
        self.assertNotIn("content-length", headers)

    async def mock_control(self, path: str, payload: Any = None, *, method: str | None = None) -> dict[str, Any]:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        raw = request(self.mock.port, body, method=method, path="/_control/" + path)
        return self.assert_json(await exchange(self.mock.port, raw, timeout=3.0), 200)

    async def start_proxy_instance(self, *flags: str) -> tuple[int, subprocess.Popen[bytes], Any, Any]:
        with socket.socket() as reserve:
            reserve.bind((HOST, 0))
            port = reserve.getsockname()[1]
        command = [
            FLUXGATE_BIN,
            "--listen",
            f"{HOST}:{port}",
            "--upstream",
            self.mock.address,
            *flags,
        ]
        stack = ExitStack()
        stdout = stack.enter_context(tempfile.TemporaryFile())
        stderr = stack.enter_context(tempfile.TemporaryFile())
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr)
        self.addCleanup(stack.close)
        self.addCleanup(stop_proxy, process, stdout, stderr)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if process.poll() is not None:
                self.fail(
                    f"FluxGate exited early with {process.returncode}\n"
                    f"{proxy_output(stdout, stderr)}"
                )
            try:
                resp = await exchange(port, request(port, path="/healthz"), timeout=0.5)
                if resp.status == 200:
                    return port, process, stdout, stderr
            except OSError:
                await asyncio.sleep(0.02)
        self.fail(f"FluxGate did not listen on {HOST}:{port}\n{proxy_output(stdout, stderr)}")

    async def proxy_stats(self, port: int) -> dict[str, Any]:
        resp = await exchange(port, request(port, path="/stats"), timeout=2.0)
        data = self.assert_json(resp, 200)
        for reason in EXPECTED_CLOSE_REASONS_W3:
            self.assertIn(reason, data["close_reasons"])
        return data

    def verify_redacted_stream_response(
        self,
        response: Response,
        *,
        case: FuzzStreamCase,
        expected_text: str,
        max_sse_event_bytes: int,
        mode_label: str,
    ) -> None:
        ctx = f"[seed={case.seed}, mode={mode_label}]"
        self.assert_stream_head(response.status, response.headers)
        self.assertTrue(response.complete, f"{ctx} expected clean 0 CRLF CRLF completion")
        assert response.chunks is not None

        # Parse every emitted chunk independently and enforce outbound size bound.
        parsed_events: list[ParsedSseEvent] = []
        for idx, chunk in enumerate(response.chunks):
            self.assertLessEqual(
                len(chunk),
                max_sse_event_bytes,
                f"{ctx} outbound chunk[{idx}] ({len(chunk)}B) exceeds max_sse_event_bytes ({max_sse_event_bytes}B)",
            )
            parsed_events.append(parse_single_sse_frame(chunk, strip_bom=(idx == 0)))

        # Also cross-check full body stream parse equals per-chunk parse count.
        stream_events = parse_sse_wire_stream(response.body)
        self.assertEqual(len(parsed_events), len(stream_events), f"{ctx} chunk/event 1:1 mismatch")

        collected_text: list[str] = []
        seen_role = False
        stream_state = "StreamingContent"  # StreamingContent -> Finished -> UsageSeen -> DoneSeen
        finish_count = 0
        usage_count = 0
        done_count = 0
        comment_only_seen = 0
        metadata_only_seen = 0
        observed_event_names: list[str] = []
        observed_ids: list[str] = []
        observed_retries: list[str] = []

        for ev in parsed_events:
            if not ev.has_any_field:
                comment_only_seen += 1
                continue
            if ev.data_payload is None:
                metadata_only_seen += 1
                continue

            if ev.event is not None:
                observed_event_names.append(ev.event)
            if ev.event_id is not None:
                observed_ids.append(ev.event_id)
            if ev.retry is not None:
                observed_retries.append(ev.retry)

            if ev.data_payload == "[DONE]":
                self.assertNotEqual(stream_state, "DoneSeen", f"{ctx} duplicate [DONE]")
                stream_state = "DoneSeen"
                done_count += 1
                continue

            # No data event may appear after [DONE].
            self.assertNotEqual(stream_state, "DoneSeen", f"{ctx} data event emitted after [DONE]")
            try:
                obj = strict_json_loads(ev.data_payload)
            except ValueError as exc:
                self.fail(f"{ctx} invalid/duplicate-key JSON payload: {exc}")
            self.assertIsInstance(obj, dict, f"{ctx} JSON payload must be object")

            has_choices = "choices" in obj
            choices = obj.get("choices")
            if has_choices:
                self.assertIsInstance(choices, list, f"{ctx} choices must be a list when present: {obj!r}")
            usage = obj.get("usage")
            if usage is not None:
                self.assertIsInstance(usage, dict, f"{ctx} usage must be an object when non-null: {obj!r}")

            if isinstance(choices, list) and len(choices) == 1:
                # ANY single-choice frame (including role-only or empty-content) is ONLY valid in StreamingContent!
                self.assertEqual(
                    stream_state,
                    "StreamingContent",
                    f"{ctx} choice frame emitted in state {stream_state}: {obj!r}",
                )
                ch = choices[0]
                self.assertIsInstance(ch, dict, f"{ctx} choices[0] must be object: {obj!r}")
                delta = ch.get("delta")
                self.assertIsInstance(delta, dict, f"{ctx} choices[0].delta must be object: {obj!r}")
                for dkey, dval in delta.items():
                    if dval is not None:
                        self.assertIn(dkey, ("role", "content"), f"{ctx} unsupported delta field {dkey!r}: {obj!r}")
                        self.assertIsInstance(dval, str, f"{ctx} delta.{dkey} must be string: {obj!r}")
                finish_reason = ch.get("finish_reason")
                if finish_reason is not None:
                    self.assertIsInstance(finish_reason, str, f"{ctx} finish_reason must be string: {obj!r}")
                if delta.get("role") == "assistant":
                    seen_role = True
                content = delta.get("content")
                if isinstance(content, str) and content != "":
                    collected_text.append(content)
                if finish_reason is not None:
                    self.assertEqual(delta, {}, f"{ctx} terminal finish_reason frame must have delta={{}}")
                    finish_count += 1
                    if usage is not None:
                        usage_count += 1
                        stream_state = "UsageSeen"
                    else:
                        stream_state = "Finished"
                elif usage is not None:
                    usage_count += 1
            elif usage is not None and (not has_choices or choices == []):
                self.assertIn(
                    stream_state,
                    ("StreamingContent", "Finished"),
                    f"{ctx} usage-only frame emitted in state {stream_state}",
                )
                usage_count += 1
                stream_state = "UsageSeen"
            else:
                self.fail(f"{ctx} unexpected emitted JSON object: {obj!r}")

        actual_text = "".join(collected_text)
        self.assertEqual(actual_text, expected_text, f"{ctx} redacted text mismatch")
        if case.expect_role:
            self.assertTrue(seen_role, f"{ctx} expected role='assistant' to be preserved")
        self.assertEqual(finish_count, 1 if case.expect_finish else 0, f"{ctx} finish_reason count")
        self.assertEqual(usage_count, 1 if case.expect_usage else 0, f"{ctx} usage count")
        self.assertEqual(done_count, 1 if case.expect_done else 0, f"{ctx} [DONE] count")
        self.assertEqual(comment_only_seen, case.expected_comment_only_count, f"{ctx} comment-only count")
        self.assertEqual(metadata_only_seen, case.expected_metadata_only_count, f"{ctx} metadata-only count")

        # Verify attached metadata on data events was never silently dropped.
        for name in case.expected_event_names:
            self.assertIn(name, observed_event_names, f"{ctx} dropped event: {name}")
        for eid in case.expected_ids:
            self.assertIn(eid, observed_ids, f"{ctx} dropped id: {eid}")
        for rt in case.expected_retries:
            self.assertIn(rt, observed_retries, f"{ctx} dropped retry: {rt}")

    async def test_randomized_differential_120_seeded_cases(self) -> None:
        # Prepare a words file exercising BOM, CRLF/LF, unterminated final line, `#`-prefixed literal.
        with tempfile.TemporaryDirectory() as tmpdir:
            words_file = Path(tmpdir) / "dict.txt"
            words_file.write_bytes(
                b"\xef\xbb\xbf"
                b"#secret-hash\r\n"
                b"\n"
                b"\xe6\x95\x8f\xe6\x84\x9f\xe8\xaf\x8d\n"  # 敏感词
                b"password"  # unterminated final line
            )

            # 4 dictionary/replacement profiles x 30 seeds = 120 differential cases (>= 100 required).
            profiles = [
                {
                    "name": "overlapping_ascii",
                    "patterns": ["ab", "abc", "abcd", "bc", "bd", "password", "pass"],
                    "replacement": "***",
                    "max_sse_event_bytes": 65536,
                    "flags": [
                        "--redact-word", "ab",
                        "--redact-word", "abc",
                        "--redact-word", "abcd",
                        "--redact-word", "bc",
                        "--redact-word", "bd",
                        "--redact-word", "password",
                        "--redact-word", "pass",
                    ],
                    "seed_base": 1000,
                    "count": 30,
                },
                {
                    "name": "utf8_deletion_and_words_file",
                    "patterns": ["#secret-hash", "敏感词", "password", "🚀🎉", "--dash-pat"],
                    "replacement": "",
                    "max_sse_event_bytes": 65536,
                    "flags": [
                        "--redact-words-file", str(words_file),
                        "--redact-word", "🚀🎉",
                        "--redact-word", "--dash-pat",
                        "--redact-replacement", "",
                    ],
                    "seed_base": 2000,
                    "count": 30,
                },
                {
                    "name": "expansion_with_tight_event_bound",
                    "patterns": ["a", "aa", "abc", "你好", "😀"],
                    "replacement": "[REDACTED-🔒-0123456789-ABCDEFGHIJKLMNOPQRSTUVWXYZ]",
                    "max_sse_event_bytes": 384,
                    "flags": [
                        "--redact-word", "a",
                        "--redact-word", "aa",
                        "--redact-word", "abc",
                        "--redact-word", "你好",
                        "--redact-word", "😀",
                        "--redact-replacement", "[REDACTED-🔒-0123456789-ABCDEFGHIJKLMNOPQRSTUVWXYZ]",
                        "--max-sse-event-bytes", "384",
                    ],
                    "seed_base": 3000,
                    "count": 30,
                },
                {
                    "name": "long_pattern_and_special_replacement",
                    "patterns": ["0123456789abcdef", "café-αβγ", "pass", "word"],
                    "replacement": "--MASK--",
                    "max_sse_event_bytes": 512,
                    "flags": [
                        "--redact-word", "0123456789abcdef",
                        "--redact-word", "café-αβγ",
                        "--redact-word", "pass",
                        "--redact-word", "word",
                        "--redact-replacement", "--MASK--",
                        "--max-sse-event-bytes", "512",
                    ],
                    "seed_base": 4000,
                    "count": 30,
                },
            ]

            total_cases = 0
            for prof in profiles:
                fixed_port, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode", "fixed", *prof["flags"]
                )
                aware_port, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode", "state-aware", *prof["flags"]
                )
                for offset in range(prof["count"]):
                    seed = prof["seed_base"] + offset
                    with self.subTest(profile=prof["name"], seed=seed):
                        case = generate_fuzz_case(seed, prof["patterns"])
                        expected_text = oracle_redact_text(
                            case.full_text, prof["patterns"], prof["replacement"]
                        )
                        mock_params: dict[str, Any] = {
                            "frames": case.frames,
                            "fragment": case.fragment,
                            "seed": seed,
                            "min_chunk": case.min_chunk,
                            "max_chunk": case.max_chunk,
                        }
                        if case.prefix_hex is not None:
                            mock_params["prefix_hex"] = case.prefix_hex
                        body = chat_body("custom_sse", **mock_params)

                        resp_fixed = await exchange(fixed_port, request(fixed_port, body), timeout=10.0)
                        resp_aware = await exchange(aware_port, request(aware_port, body), timeout=10.0)

                        self.verify_redacted_stream_response(
                            resp_fixed,
                            case=case,
                            expected_text=expected_text,
                            max_sse_event_bytes=prof["max_sse_event_bytes"],
                            mode_label=f"{prof['name']}/fixed",
                        )
                        self.verify_redacted_stream_response(
                            resp_aware,
                            case=case,
                            expected_text=expected_text,
                            max_sse_event_bytes=prof["max_sse_event_bytes"],
                            mode_label=f"{prof['name']}/state-aware",
                        )
                    total_cases += 1

            self.assertGreaterEqual(total_cases, 100)

    async def test_barrier_synchronized_holdback_contrast(self) -> None:
        pattern = "0123456789abcdef"  # L = 16 -> fixed holdback L - 1 = 15 bytes
        frames = [
            *[make_chunk_sse(content="zz", chunk_id=f"c-{i}") for i in range(7)],  # 0..6: 14 bytes
            ":sync\n\n",  # 7: comment marker
            make_chunk_sse(content="zz", chunk_id="c-7"),  # 8: 8th token (16 bytes -> fixed emits 1B "z")
            make_chunk_sse(finish_reason="stop", chunk_id="c-fin"),  # 9
            "data: [DONE]\n\n",  # 10
        ]

        # 1) state-aware: releases event #0 immediately BEFORE event #1 is released!
        aware_port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "state-aware", "--redact-word", pattern
        )
        gid_aware = f"hold-aware-{uuid.uuid4().hex[:8]}"
        body_aware = chat_body(
            "custom_sse",
            gate_id=gid_aware,
            barrier=True,
            step_timeout_ms=4000,
            frames=frames,
        )
        async with connection(aware_port, request(aware_port, body_aware)) as (r, _):
            status, headers = await asyncio.wait_for(read_head(r), 2.0)
            self.assert_stream_head(status, headers)

            # Discover generation via /_control/custom/status without relying on content receipt.
            st = await poll_until(
                lambda: self.mock_control(f"custom/status?id={gid_aware}"),
                lambda s: s["active"] and 0 in s["sent"],
            )
            gen = st["generation"]

            # Frame #0 ("zz") MUST be released immediately by state-aware BEFORE acking seq 0!
            ch0 = await asyncio.wait_for(read_chunk(r), 2.0)
            self.assertIsNotNone(ch0)
            ev0 = parse_single_sse_frame(ch0)
            self.assertEqual(json.loads(ev0.data_payload)["choices"][0]["delta"]["content"], "zz")

            # Verify mock has still ONLY sent seq 0.
            st_check = await self.mock_control(f"custom/status?id={gid_aware}")
            self.assertEqual(st_check["sent"], [0])

            # Ack remaining frames and collect full stream.
            received_text = ["zz"]
            saw_sync = False
            saw_finish = False
            saw_done = False
            for seq in range(len(frames)):
                await self.mock_control("custom/ack", {"id": gid_aware, "generation": gen, "seq": seq})
                if seq + 1 < len(frames):
                    ch = await asyncio.wait_for(read_chunk(r), 2.0)
                    self.assertIsNotNone(ch)
                    ev = parse_single_sse_frame(ch)
                    if not ev.has_any_field:
                        self.assertEqual(ev.comments, ["sync"])
                        saw_sync = True
                    elif ev.data_payload == "[DONE]":
                        saw_done = True
                    else:
                        obj = json.loads(ev.data_payload)
                        delta = obj["choices"][0]["delta"]
                        if "content" in delta:
                            received_text.append(delta["content"])
                        if obj["choices"][0]["finish_reason"] == "stop":
                            saw_finish = True
            self.assertEqual(await asyncio.wait_for(read_chunk(r), 2.0), b"")
            self.assertEqual("".join(received_text), "zz" * 8)
            self.assertTrue(saw_sync and saw_finish and saw_done)

        # 2) fixed: delivers :sync with 0 content bytes received, then releases exactly 1 byte ("z") at 8th token!
        fixed_port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "fixed", "--redact-word", pattern
        )
        gid_fixed = f"hold-fixed-{uuid.uuid4().hex[:8]}"
        body_fixed = chat_body(
            "custom_sse",
            gate_id=gid_fixed,
            barrier=True,
            step_timeout_ms=4000,
            frames=frames,
        )
        async with connection(fixed_port, request(fixed_port, body_fixed)) as (r, _):
            status, headers = await asyncio.wait_for(read_head(r), 2.0)
            self.assert_stream_head(status, headers)

            st = await poll_until(
                lambda: self.mock_control(f"custom/status?id={gid_fixed}"),
                lambda s: s["active"] and 0 in s["sent"],
            )
            gen = st["generation"]

            # Ack frames 0..6 (14 cumulative bytes < L-1=15): fixed holdback holds ALL content!
            for seq in range(7):
                await poll_until(
                    lambda: self.mock_control(f"custom/status?id={gid_fixed}"),
                    lambda s, target=seq: target in s["sent"],
                )
                await self.mock_control("custom/ack", {"id": gid_fixed, "generation": gen, "seq": seq})

            # Frame 7 is `:sync\n\n` — it MUST arrive downstream as the VERY FIRST chunk (0 content bytes received)!
            first_chunk = await asyncio.wait_for(read_chunk(r), 2.0)
            self.assertIsNotNone(first_chunk)
            ev_sync = parse_single_sse_frame(first_chunk)
            self.assertFalse(ev_sync.has_any_field, f"expected :sync before any content, got {first_chunk!r}")
            self.assertEqual(ev_sync.comments, ["sync"])

            # Ack frame 7 (:sync) -> releases frame 8 (8th "zz" -> 16 cumulative bytes -> 16 - 15 = 1 byte "z" released!).
            await self.mock_control("custom/ack", {"id": gid_fixed, "generation": gen, "seq": 7})
            second_chunk = await asyncio.wait_for(read_chunk(r), 2.0)
            self.assertIsNotNone(second_chunk)
            ev_one_byte = parse_single_sse_frame(second_chunk)
            released_piece = json.loads(ev_one_byte.data_payload)["choices"][0]["delta"]["content"]
            self.assertEqual(released_piece, "z", f"fixed holdback must emit exactly 1 byte at L=16, got {released_piece!r}")

            # Verify frame 9 (finish_reason) has NOT been released yet!
            st_mid = await self.mock_control(f"custom/status?id={gid_fixed}")
            self.assertEqual(st_mid["sent"], list(range(9)))

            # Ack frame 8 -> releases frame 9 (finish_reason: "stop") -> flushes remaining 15 bytes FIRST, then finish frame!
            await self.mock_control("custom/ack", {"id": gid_fixed, "generation": gen, "seq": 8})
            flushed_chunk = await asyncio.wait_for(read_chunk(r), 2.0)
            finish_chunk = await asyncio.wait_for(read_chunk(r), 2.0)
            self.assertIsNotNone(flushed_chunk)
            self.assertIsNotNone(finish_chunk)
            flushed_obj = json.loads(parse_single_sse_frame(flushed_chunk).data_payload)
            finish_obj = json.loads(parse_single_sse_frame(finish_chunk).data_payload)
            self.assertEqual(flushed_obj["choices"][0]["delta"]["content"], "z" + "zz" * 7)
            self.assertIsNone(flushed_obj["choices"][0]["finish_reason"])
            self.assertEqual(finish_obj["choices"][0]["delta"], {})
            self.assertEqual(finish_obj["choices"][0]["finish_reason"], "stop")

            # Ack frame 9 -> releases frame 10 ([DONE]); ack frame 10 -> clean 0\r\n\r\n.
            await self.mock_control("custom/ack", {"id": gid_fixed, "generation": gen, "seq": 9})
            self.assertEqual(await asyncio.wait_for(read_chunk(r), 2.0), DONE_EVENT)
            await self.mock_control("custom/ack", {"id": gid_fixed, "generation": gen, "seq": 10})
            self.assertEqual(await asyncio.wait_for(read_chunk(r), 2.0), b"")

    async def test_fail_closed_midstream_abort_never_leaks_held_bytes(self) -> None:
        # state-aware: "ok-" emits immediately, "pass" is held, then mid-chunk TCP abort.
        aware_port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "state-aware", "--redact-word", "password"
        )
        base_aware = await self.proxy_stats(aware_port)
        resp_aware = await exchange(
            aware_port,
            request(
                aware_port,
                chat_body(
                    "custom_sse",
                    frames=[
                        make_chunk_sse(content="ok-"),
                        make_chunk_sse(content="pass"),
                    ],
                    finish_http=False,
                    abort_mid_chunk=True,
                ),
            ),
            timeout=5.0,
        )
        self.assert_stream_head(resp_aware.status, resp_aware.headers)
        assert_fail_closed_response(
            self, resp_aware, expected_text="ok-", label="state-aware-midstream-abort"
        )
        stats_aware = await poll_until(
            lambda: self.proxy_stats(aware_port),
            lambda s: s["in_flight"] == 0 and s["close_reasons"]["upstream_error"] == base_aware["close_reasons"]["upstream_error"] + 1,
        )
        self.assertEqual(
            stats_aware["close_reasons"]["upstream_error"] - base_aware["close_reasons"]["upstream_error"],
            1,
        )

        # fixed: safe prefix > L-1 emits "ok-0123", "456pass" stays in holdback, then mid-chunk abort.
        fixed_port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "fixed", "--redact-word", "password"
        )
        resp_fixed = await exchange(
            fixed_port,
            request(
                fixed_port,
                chat_body(
                    "custom_sse",
                    frames=[
                        make_chunk_sse(content="ok-0123456"),
                        make_chunk_sse(content="pass"),
                    ],
                    finish_http=False,
                    abort_mid_chunk=True,
                ),
            ),
            timeout=5.0,
        )
        self.assert_stream_head(resp_fixed.status, resp_fixed.headers)
        assert_fail_closed_response(
            self, resp_fixed, expected_text="ok-0123", label="fixed-midstream-abort"
        )

    async def test_fail_closed_adversarial_json_envelope_and_incomplete_sse(self) -> None:
        port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "state-aware", "--redact-word", "password"
        )

        safe_then_held = [
            make_chunk_sse(content="ok-"),
            make_chunk_sse(content="pass"),
        ]

        adversarial_cases: list[tuple[str, list[Any], bool]] = [
            ("malformed_json", [*safe_then_held, "data: {not-valid-json\n\n"], False),
            (
                "raw_nul_json",
                [
                    *safe_then_held,
                    {
                        "hex": (
                            b'data: {"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":null}]}\x00junk\n\n'
                        ).hex()
                    },
                ],
                False,
            ),
            (
                "invalid_utf8_bytes",
                [
                    *safe_then_held,
                    {
                        "hex": (
                            b'data: {"choices":[{"index":0,"delta":{"content":"\xff\xfe"},"finish_reason":null}]}\n\n'
                        ).hex()
                    },
                ],
                False,
            ),
            (
                "duplicate_json_keys",
                [
                    *safe_then_held,
                    'data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":null}],"choices":[{"index":0,"delta":{"content":"b"},"finish_reason":null}]}\n\n',
                ],
                False,
            ),
            ("empty_object_premature_flush", [*safe_then_held, "data: {}\n\n"], False),
            ("empty_choices_no_usage", [*safe_then_held, 'data: {"choices":[]}\n\n'], False),
            ("error_object_midstream", [*safe_then_held, 'data: {"error":{"message":"boom"}}\n\n'], False),
            (
                "multi_choice",
                [
                    *safe_then_held,
                    'data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":null},{"index":1,"delta":{"content":"b"},"finish_reason":null}]}\n\n',
                ],
                False,
            ),
            (
                "choice_index_mismatch",
                [*safe_then_held, make_chunk_sse(content="x", index=1)],
                False,
            ),
            (
                "unsupported_delta_tool_calls",
                [
                    *safe_then_held,
                    make_chunk_sse(extra_delta={"tool_calls": [{"id": "call_1", "type": "function"}]}),
                ],
                False,
            ),
            (
                "unsupported_delta_refusal",
                [*safe_then_held, make_chunk_sse(extra_delta={"refusal": "nope"})],
                False,
            ),
            (
                "unsupported_delta_reasoning_content",
                [*safe_then_held, make_chunk_sse(extra_delta={"reasoning_content": "secret"})],
                False,
            ),
            (
                "content_after_finish_reason",
                [
                    make_chunk_sse(content="ok-"),
                    make_chunk_sse(finish_reason="stop"),
                    make_chunk_sse(content="smuggled"),
                ],
                False,
            ),
            (
                "content_after_done",
                [
                    make_chunk_sse(content="ok-"),
                    "data: [DONE]\n\n",
                    make_chunk_sse(content="smuggled"),
                ],
                True,  # [DONE] was legitimately sent before the forbidden post-DONE event
            ),
            (
                "trailing_incomplete_sse",
                [*safe_then_held, 'data: {"choices":[{"index":0,"delta":{"content":"tail"}'],
                False,
            ),
            (
                "invalid_utf8_metadata_before_done",
                [*safe_then_held, {"hex": b"id:\xff\ndata: [DONE]\n\n".hex()}],
                False,
            ),
            (
                "invalid_utf8_comment_only",
                [*safe_then_held, {"hex": b":\xff\n\n".hex()}],
                False,
            ),
            (
                "invalid_utf8_metadata_only",
                [*safe_then_held, {"hex": b"event: \xff\n\n".hex()}],
                False,
            ),
            (
                "non_string_finish_reason_bool",
                [*safe_then_held, 'data: {"choices":[{"delta":{},"finish_reason":false}]}\n\n'],
                False,
            ),
            (
                "non_string_finish_reason_int",
                [*safe_then_held, 'data: {"choices":[{"delta":{},"finish_reason":0}]}\n\n'],
                False,
            ),
            (
                "non_string_finish_reason_obj",
                [*safe_then_held, 'data: {"choices":[{"delta":{},"finish_reason":{}}]}\n\n'],
                False,
            ),
            (
                "non_string_finish_reason_array",
                [*safe_then_held, 'data: {"choices":[{"delta":{},"finish_reason":[]}]}\n\n'],
                False,
            ),
        ]

        for name, frames, allow_prior_done in adversarial_cases:
            with self.subTest(case=name):
                before = await self.proxy_stats(port)
                resp = await exchange(
                    port,
                    request(port, chat_body("custom_sse", frames=frames)),
                    timeout=5.0,
                )
                self.assert_stream_head(resp.status, resp.headers)
                assert_fail_closed_response(
                    self,
                    resp,
                    expected_text="ok-",
                    allow_prior_done=allow_prior_done,
                    label=name,
                )

                after = await poll_until(
                    lambda: self.proxy_stats(port),
                    lambda s: s["in_flight"] == 0
                    and s["close_reasons"]["redaction_error"] == before["close_reasons"]["redaction_error"] + 1,
                    timeout=3.0,
                )
                self.assertEqual(
                    after["close_reasons"]["redaction_error"] - before["close_reasons"]["redaction_error"],
                    1,
                    f"{name}: expected redaction_error delta == 1",
                )

        # Also verify non-string finish_reason fails closed in fixed mode without leaking held "pass".
        fixed_port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "fixed", "--redact-word", "password"
        )
        for label, bad_val in (("bool", "false"), ("int", "0"), ("obj", "{}"), ("arr", "[]")):
            with self.subTest(mode="fixed", finish_reason=label):
                before_f = await self.proxy_stats(fixed_port)
                resp_f = await exchange(
                    fixed_port,
                    request(
                        fixed_port,
                        chat_body(
                            "custom_sse",
                            frames=[
                                make_chunk_sse(content="pass"),
                                f'data: {{"choices":[{{"delta":{{}},"finish_reason":{bad_val}}}]}}\n\n',
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_f.status, resp_f.headers)
                assert_fail_closed_response(
                    self, resp_f, expected_text="", label=f"fixed-bad-finish-{label}"
                )
                await poll_until(
                    lambda: self.proxy_stats(fixed_port),
                    lambda s: s["in_flight"] == 0
                    and s["close_reasons"]["redaction_error"]
                    == before_f["close_reasons"]["redaction_error"] + 1,
                    timeout=3.0,
                )

    async def test_stream_start_bom_edge_cases(self) -> None:
        """Regression for B1 & Antigravity Blocking #1: byte-0 BOM stripped before SSE framing."""
        for mode in ("fixed", "state-aware"):
            with self.subTest(mode=mode):
                port, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode",
                    mode,
                    "--redact-word",
                    "password",
                    "--max-read-chunk-bytes",
                    "1",
                )

                # (A) BOM + LF + valid content event + [DONE]: first event MUST NOT be dropped.
                resp_a = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            prefix_hex="efbbbf0a",
                            frames=[make_chunk_sse(content="password"), "data: [DONE]\n\n"],
                            fragment=True,
                            min_chunk=1,
                            max_chunk=2,
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_a.status, resp_a.headers)
                self.assertTrue(resp_a.complete)
                evs_a = parse_sse_wire_stream(resp_a.body)
                self.assertEqual(len(evs_a), 2)
                self.assertEqual(
                    json.loads(evs_a[0].data_payload)["choices"][0]["delta"]["content"],
                    "***",
                )
                self.assertEqual(evs_a[1].data_payload, "[DONE]")

                # (B) BOM + LF + invalid JSON + [DONE]: MUST fail closed with redaction_error!
                before_b = await self.proxy_stats(port)
                resp_b = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            prefix_hex="efbbbf0a",
                            frames=["data: {invalid}\n\n", "data: [DONE]\n\n"],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_b.status, resp_b.headers)
                self.assertFalse(resp_b.complete)
                self.assertNotIn(b"[DONE]", resp_b.body)
                await poll_until(
                    lambda: self.proxy_stats(port),
                    lambda s: s["in_flight"] == 0
                    and s["close_reasons"]["redaction_error"] == before_b["close_reasons"]["redaction_error"] + 1,
                )

                # (C) Leading LF + non-byte-0 BOM before data: field -> unknown field `\xef\xbb\xbfdata`, ignored!
                resp_c = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            prefix_hex="0aefbbbf",
                            frames=[make_chunk_sse(content="hidden"), "data: [DONE]\n\n"],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_c.status, resp_c.headers)
                self.assertTrue(resp_c.complete)
                evs_c = parse_sse_wire_stream(resp_c.body)
                self.assertEqual(len(evs_c), 1)
                self.assertEqual(evs_c[0].data_payload, "[DONE]")

                # (D) BOM-only empty stream + clean 0\r\n\r\n -> clean empty completion!
                before_d = await self.proxy_stats(port)
                resp_d = await exchange(
                    port,
                    request(
                        port,
                        chat_body("custom_sse", frames=[{"hex": "efbbbf"}]),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_d.status, resp_d.headers)
                self.assertTrue(resp_d.complete)
                self.assertEqual(resp_d.body, b"")
                await poll_until(
                    lambda: self.proxy_stats(port),
                    lambda s: s["in_flight"] == 0
                    and s["close_reasons"]["normal_completion"] == before_d["close_reasons"]["normal_completion"] + 1,
                )

    async def test_unsatisfiable_flush_overflow_never_leaks_held_plaintext(self) -> None:
        """Regression for B1: preflight held tail before releasing any plaintext during terminal flush."""
        compact_held = 'data: {"choices":[{"delta":{"content":"pas😀"}}]}\n\n'
        compact_finish = 'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
        compact_usage = 'data: {"choices":[],"usage":{"total_tokens":1}}\n\n'
        triggers: list[tuple[str, list[str]]] = [
            ("done", [compact_held, "data: [DONE]\n\n"]),
            ("usage", [compact_held, compact_usage, "data: [DONE]\n\n"]),
            ("finish", [compact_held, compact_finish, "data: [DONE]\n\n"]),
            ("clean_eof", [compact_held]),
        ]
        for mode in ("fixed", "state-aware"):
            port, _, _, _ = await self.start_proxy_instance(
                "--redact-mode",
                mode,
                "--redact-word",
                "pas😀word",
                "--max-sse-event-bytes",
                "80",
            )
            for trigger_name, frames in triggers:
                with self.subTest(mode=mode, trigger=trigger_name):
                    before = await self.proxy_stats(port)
                    resp = await exchange(
                        port,
                        request(port, chat_body("custom_sse", frames=frames)),
                        timeout=5.0,
                    )
                    self.assert_stream_head(resp.status, resp.headers)
                    assert_fail_closed_response(
                        self,
                        resp,
                        expected_text="",
                        forbidden_raw=(b"pas", "😀".encode("utf-8"), b"[DONE]"),
                        label=f"b1-{mode}-{trigger_name}",
                    )
                    await poll_until(
                        lambda: self.proxy_stats(port),
                        lambda s: s["in_flight"] == 0
                        and s["close_reasons"]["event_overflow"]
                        == before["close_reasons"]["event_overflow"] + 1,
                    )

    async def test_satisfiable_role_and_metadata_split_succeeds(self) -> None:
        """Regression for B2: split first-frame-only role/metadata before content when stripped frame fits."""
        for mode in ("fixed", "state-aware"):
            with self.subTest(mode=mode, variant="role_split_cap_66"):
                port, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode",
                    mode,
                    "--redact-word",
                    "a",
                    "--redact-replacement",
                    "😀",
                    "--max-sse-event-bytes",
                    "66",
                )
                resp = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            frames=[
                                'data: {"choices":[{"delta":{"role":"assistant","content":"a"}}]}\n\n',
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp.status, resp.headers)
                self.assertTrue(resp.complete)
                assert resp.chunks is not None
                for ch in resp.chunks:
                    self.assertLessEqual(len(ch), 66)
                evs = parse_sse_wire_stream(resp.body)
                self.assertEqual(len(evs), 3)
                d0 = strict_json_loads(evs[0].data_payload)["choices"][0]["delta"]
                d1 = strict_json_loads(evs[1].data_payload)["choices"][0]["delta"]
                self.assertEqual(d0, {"role": "assistant", "content": ""})
                self.assertEqual(d1, {"content": "😀"})
                self.assertEqual(evs[2].data_payload, "[DONE]")

            with self.subTest(mode=mode, variant="metadata_split_cap_53"):
                port_m, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode",
                    mode,
                    "--redact-word",
                    "a",
                    "--redact-replacement",
                    "😀",
                    "--max-sse-event-bytes",
                    "53",
                )
                resp_m = await exchange(
                    port_m,
                    request(
                        port_m,
                        chat_body(
                            "custom_sse",
                            frames=[
                                'id: a\ndata: {"choices":[{"delta":{"content":"a"}}]}\n\n',
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_m.status, resp_m.headers)
                self.assertTrue(resp_m.complete)
                assert resp_m.chunks is not None
                for ch in resp_m.chunks:
                    self.assertLessEqual(len(ch), 53)
                evs_m = parse_sse_wire_stream(resp_m.body)
                self.assertEqual(len(evs_m), 3)
                self.assertEqual(evs_m[0].event_id, "a")
                self.assertEqual(strict_json_loads(evs_m[0].data_payload)["choices"][0]["delta"], {"content": ""})
                self.assertEqual(strict_json_loads(evs_m[1].data_payload)["choices"][0]["delta"], {"content": "😀"})
                self.assertEqual(evs_m[2].data_payload, "[DONE]")

            with self.subTest(mode=mode, variant="unsatisfiable_metadata_fails_closed_cap_51"):
                port_u, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode",
                    mode,
                    "--redact-word",
                    "a",
                    "--redact-replacement",
                    "\x01",
                    "--max-sse-event-bytes",
                    "51",
                )
                before_u = await self.proxy_stats(port_u)
                resp_u = await exchange(
                    port_u,
                    request(
                        port_u,
                        chat_body(
                            "custom_sse",
                            frames=[
                                'id:\ndata: {"choices":[{"delta":{"content":"a"}}]}\n\n',
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assert_stream_head(resp_u.status, resp_u.headers)
                assert_fail_closed_response(
                    self,
                    resp_u,
                    expected_text="",
                    forbidden_raw=(b"id:", b"\\u0001", b"[DONE]"),
                    label=f"b2-unsatisfiable-{mode}",
                )
                await poll_until(
                    lambda: self.proxy_stats(port_u),
                    lambda s: s["in_flight"] == 0
                    and s["close_reasons"]["event_overflow"]
                    == before_u["close_reasons"]["event_overflow"] + 1,
                )

    async def test_unsatisfiable_max_sse_event_bytes_fails_closed_with_event_overflow(self) -> None:
        # 47 bytes cannot fit minimal delta envelope + 1 emoji codepoint.
        port_emoji, _, _, _ = await self.start_proxy_instance(
            "--redact-mode",
            "state-aware",
            "--redact-word",
            "a",
            "--redact-replacement",
            "😀",
            "--max-sse-event-bytes",
            "47",
        )
        before = await self.proxy_stats(port_emoji)
        # Keep the input SSE event <= 47 bytes so SseFramer accepts it and SseJsonRedactor hits EventOverflow!
        # `data: {"choices":[{"delta":{"content":"a"}}]}\n\n` is 47 bytes exact!
        small_input = 'data: {"choices":[{"delta":{"content":"a"}}]}\n\n'
        self.assertEqual(len(small_input.encode("utf-8")), 47)
        resp = await exchange(
            port_emoji,
            request(port_emoji, chat_body("custom_sse", frames=[small_input, "data: [DONE]\n\n"])),
            timeout=5.0,
        )
        self.assert_stream_head(resp.status, resp.headers)
        self.assertFalse(resp.complete)
        self.assertNotIn(b"[DONE]", resp.body)
        after = await poll_until(
            lambda: self.proxy_stats(port_emoji),
            lambda s: s["in_flight"] == 0
            and s["close_reasons"]["event_overflow"] == before["close_reasons"]["event_overflow"] + 1,
        )
        self.assertEqual(
            after["close_reasons"]["event_overflow"] - before["close_reasons"]["event_overflow"],
            1,
        )

        # 13 bytes cannot fit canonical `data: [DONE]\n\n` (14 bytes).
        port_done, _, _, _ = await self.start_proxy_instance(
            "--redact-mode",
            "state-aware",
            "--redact-word",
            "secret",
            "--max-sse-event-bytes",
            "13",
        )
        before_done = await self.proxy_stats(port_done)
        # `data:[DONE]\n\n` is 13 raw bytes (fits SseFramer!), but canonical outbound `data: [DONE]\n\n` is 14 bytes!
        resp_done = await exchange(
            port_done,
            request(port_done, chat_body("custom_sse", frames=["data:[DONE]\n\n"])),
            timeout=5.0,
        )
        self.assert_stream_head(resp_done.status, resp_done.headers)
        self.assertFalse(resp_done.complete)
        after_done = await poll_until(
            lambda: self.proxy_stats(port_done),
            lambda s: s["in_flight"] == 0
            and s["close_reasons"]["event_overflow"] == before_done["close_reasons"]["event_overflow"] + 1,
        )
        self.assertEqual(
            after_done["close_reasons"]["event_overflow"] - before_done["close_reasons"]["event_overflow"],
            1,
        )

    async def test_off_forwards_non_json_and_discards_incomplete_tail(self) -> None:
        port, _, _, _ = await self.start_proxy_instance("--redact-mode", "off")
        body = chat_body("custom_sse", frames=["data: not JSON\r\r", "data: incomplete"])
        response = await exchange(port, request(port, body))
        self.assert_stream_head(response.status, response.headers)
        self.assertTrue(response.complete)
        self.assertEqual(response.chunks, [b"data: not JSON\n\n"])

    async def test_exact_cap_pending_cr_redacted_before_eof_flush(self) -> None:
        frame = make_chunk_sse(content="passwordpas", eol="\r")
        port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode", "state-aware", "--redact-word", "password",
            "--max-sse-event-bytes", str(len(frame.encode())),
        )
        body = chat_body("custom_sse", frames=[frame])
        response = await exchange(port, request(port, body))
        self.assert_stream_head(response.status, response.headers)
        self.assertTrue(response.complete)
        content = [
            json.loads(parse_single_sse_frame(chunk).data_payload)["choices"][0]["delta"]["content"]
            for chunk in response.chunks
        ]
        self.assertEqual(content, ["***", "pas"])

    async def test_flush_ordering_empty_and_combined_finish_reason(self) -> None:
        for mode in ("fixed", "state-aware"):
            with self.subTest(mode=mode):
                port, _, _, _ = await self.start_proxy_instance(
                    "--redact-mode", mode, "--redact-word", "password", "--redact-replacement", "***"
                )

                # (a) Held "pas" -> empty finish_reason: "stop" -> usage -> [DONE]
                resp_a = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            frames=[
                                make_chunk_sse(content="pas"),
                                make_chunk_sse(finish_reason="stop"),
                                make_usage_sse(),
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assertTrue(resp_a.complete)
                evs_a = parse_sse_wire_stream(resp_a.body)
                self.assertEqual(len(evs_a), 4)
                o0 = json.loads(evs_a[0].data_payload)
                o1 = json.loads(evs_a[1].data_payload)
                o2 = json.loads(evs_a[2].data_payload)
                self.assertEqual(o0["choices"][0]["delta"]["content"], "pas")
                self.assertIsNone(o0["choices"][0]["finish_reason"])
                self.assertEqual(o1["choices"][0]["delta"], {})
                self.assertEqual(o1["choices"][0]["finish_reason"], "stop")
                self.assertIn("usage", o2)
                self.assertEqual(evs_a[3].data_payload, "[DONE]")

                # (b) Held "pas" -> combined content "s!" + finish_reason: "stop" -> [DONE]
                resp_b = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            frames=[
                                make_chunk_sse(content="pas"),
                                make_chunk_sse(content="s!", finish_reason="stop"),
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assertTrue(resp_b.complete)
                evs_b = parse_sse_wire_stream(resp_b.body)
                self.assertEqual(evs_b[-1].data_payload, "[DONE]")
                fin_b = json.loads(evs_b[-2].data_payload)
                self.assertEqual(fin_b["choices"][0]["delta"], {})
                self.assertEqual(fin_b["choices"][0]["finish_reason"], "stop")
                content_b = "".join(
                    json.loads(ev.data_payload)["choices"][0]["delta"]["content"]
                    for ev in evs_b[:-2]
                )
                self.assertEqual(content_b, "pass!")

                # (c) Held "pass" -> combined content "word!" + finish_reason: "stop" -> "***!" BEFORE finish!
                resp_c = await exchange(
                    port,
                    request(
                        port,
                        chat_body(
                            "custom_sse",
                            frames=[
                                make_chunk_sse(content="pass"),
                                make_chunk_sse(content="word!", finish_reason="stop"),
                                "data: [DONE]\n\n",
                            ],
                        ),
                    ),
                    timeout=5.0,
                )
                self.assertTrue(resp_c.complete)
                evs_c = parse_sse_wire_stream(resp_c.body)
                self.assertEqual(evs_c[-1].data_payload, "[DONE]")
                fin_c = json.loads(evs_c[-2].data_payload)
                self.assertEqual(fin_c["choices"][0]["delta"], {})
                self.assertEqual(fin_c["choices"][0]["finish_reason"], "stop")
                content_c = "".join(
                    json.loads(ev.data_payload)["choices"][0]["delta"]["content"]
                    for ev in evs_c[:-2]
                )
                self.assertEqual(content_c, "***!")

    async def test_redaction_slow_reader_cancellation_and_write_timeout(self) -> None:
        rep_256 = "R" * 256
        port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode",
            "state-aware",
            "--redact-word",
            "a",
            "--redact-replacement",
            rep_256,
            "--max-sse-event-bytes",
            "512",
            "--downstream-write-timeout-ms",
            "350",
            "--stream-idle-timeout-ms",
            "4000",
        )
        baseline = await self.proxy_stats(port)
        baseline_fds = baseline["open_fds"]

        # 60 events x 200 'a's x 256B replacement ~= 3 MiB expanded (> 6000 split frames), guaranteed to fill loopback buffers!
        expanded_frames = [
            make_chunk_sse(content="a" * 200, chunk_id=f"exp-{i}") for i in range(60)
        ] + ["data: [DONE]\n\n"]

        # 1) Frozen slow reader triggers downstream_write_timeout cleanly & recovers FDs/in_flight.
        before_wt = (await self.proxy_stats(port))["close_reasons"]["downstream_write_timeout"]
        sock = await asyncio.to_thread(RawBlockingSocket, port, rcvbuf=4096)
        try:
            req_wt = request(
                port,
                chat_body(
                    "custom_sse",
                    stream_id="redact-slow-wt",
                    frames=expanded_frames,
                    write_high_water=16384,
                ),
            )
            await asyncio.to_thread(sock.send_all, req_wt)
            status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
            self.assert_stream_head(status, headers)
            first_ch = await asyncio.to_thread(sock.read_chunk, timeout=3.0)
            self.assertIsNotNone(first_ch)
            self.assertLessEqual(len(first_ch), 512)
            # Stop reading and wait for FluxGate write timeout.
            await poll_until(
                lambda: self.proxy_stats(port),
                lambda s: s["in_flight"] == 0
                and s["close_reasons"]["downstream_write_timeout"] == before_wt + 1,
                timeout=4.0,
            )
        finally:
            sock.close()

        await poll_until(lambda: self.mock_control("stats"), lambda s: s["active_connections"] == 0)

        # 2) Active client cancellation midway through expanded multi-frame output.
        # The unexpanded input fits in the mock's socket buffer. Hold it at the
        # last content event so it cannot finish before the client disconnects.
        cancel_frames: list[Any] = list(expanded_frames)
        cancel_frames[-2] = {"text": expanded_frames[-2], "barrier": True}
        sock2 = await asyncio.to_thread(RawBlockingSocket, port, rcvbuf=4096)
        try:
            req_cancel = request(
                port,
                chat_body(
                    "custom_sse",
                    stream_id="redact-slow-cancel",
                    gate_id="redact-slow-cancel",
                    frames=cancel_frames,
                    write_high_water=16384,
                ),
            )
            await asyncio.to_thread(sock2.send_all, req_cancel)
            status2, headers2 = await asyncio.to_thread(sock2.read_head, timeout=3.0)
            self.assert_stream_head(status2, headers2)
            first_ch2 = await asyncio.to_thread(sock2.read_chunk, timeout=3.0)
            self.assertIsNotNone(first_ch2)
            first_delta = json.loads(parse_single_sse_frame(first_ch2).data_payload)["choices"][0]["delta"]
            self.assertRegex(first_delta["content"], r"^R+$")
        finally:
            sock2.close()

        await poll_until(
            lambda: self.mock_control("aborts?stream_id=redact-slow-cancel"),
            lambda d: d["aborted_at_monotonic"] is not None,
            timeout=3.0,
        )
        gate = await self.mock_control("custom/status?id=redact-slow-cancel")
        self.assertTrue(gate["abandoned"])
        self.assertFalse(gate["timed_out"])
        final = await poll_until(
            lambda: self.proxy_stats(port),
            lambda s: s["in_flight"] == 0
            and s["active_connections"] == 1
            and s["open_fds"] == baseline_fds,
            timeout=3.0,
        )
        self.assertEqual(final["open_fds"], baseline_fds)
        self.assertEqual(final["close_reasons"]["downstream_write_timeout"], before_wt + 1)
        self.assertEqual(
            sum(final["close_reasons"][reason] - baseline["close_reasons"][reason]
                for reason in ("client_disconnected", "downstream_error")),
            1,
        )

    async def test_redaction_backpressure_stall_and_resume_with_oracle(self) -> None:
        """Regression for B5 & B4: prove portable upstream backpressure plateau and exact resume under redaction."""
        patterns = ["SECRET_BP_TOKEN_ALPHA_01", "SECRET_BP_TOKEN_BETA_99"]
        replacement = "[REDACTED]"
        event_count = 4096
        chunk_chars = 1024
        body = chat_body(
            "bench_stream",
            mode="pattern_rich",
            seed=20270309,
            event_count=event_count,
            chunk_chars=chunk_chars,
            pattern_every=16,
            patterns=patterns,
            sndbuf=16384,
            write_high_water=16384,
            write_low_water=4096,
        )

        # Capture ground-truth unredacted text directly from Mock to feed our independent oracle.
        direct_resp = await exchange(self.mock.port, request(self.mock.port, body), timeout=20.0)
        self.assertTrue(direct_resp.complete)
        direct_events = parse_sse_wire_stream(direct_resp.body)
        direct_text = "".join(
            json.loads(ev.data_payload)["choices"][0]["delta"].get("content", "")
            for ev in direct_events
            if ev.data_payload and ev.data_payload != "[DONE]"
        )
        expected_redacted = oracle_redact_text(direct_text, patterns, replacement)
        self.assertNotEqual(expected_redacted, direct_text)

        await self.mock_control("reset", method="POST")
        port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode",
            "state-aware",
            "--redact-word",
            patterns[0],
            "--redact-word",
            patterns[1],
            "--redact-replacement",
            replacement,
            "--downstream-write-timeout-ms",
            "10000",
            "--stream-idle-timeout-ms",
            "10000",
        )
        baseline = await self.proxy_stats(port)
        baseline_fds = baseline["open_fds"]

        sock = await asyncio.to_thread(RawBlockingSocket, port, rcvbuf=4096)
        try:
            await asyncio.to_thread(sock.send_all, request(port, body))
            status, headers = await asyncio.to_thread(sock.read_head, timeout=3.0)
            self.assert_stream_head(status, headers)
            first_chunks: list[bytes] = []
            for _ in range(2):
                ch = await asyncio.to_thread(sock.read_chunk, timeout=3.0)
                self.assertIsNotNone(ch)
                first_chunks.append(ch)

            # Stop reading and verify Mock's upstream write progress plateaus well below event_count!
            stalled = False
            plateau_events = 0
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                s1 = await self.mock_control("stats")
                if s1["active_connections"] == 1 and s1["bench_events_written"] > 0:
                    await asyncio.sleep(0.08)
                    s2 = await self.mock_control("stats")
                    if (
                        s2["active_connections"] == 1
                        and s2["completed_streams"] == 0
                        and s2["bench_events_written"] == s1["bench_events_written"]
                        and s2["bench_events_written"] < event_count
                    ):
                        stalled = True
                        plateau_events = s2["bench_events_written"]
                        break
                await asyncio.sleep(0.02)

            self.assertTrue(
                stalled,
                f"Expected Mock upstream to stall under redaction backpressure; stats={await self.mock_control('stats')!r}",
            )
            self.assertLess(plateau_events, event_count)

            # Resume draining the entire stream to clean 0\r\n\r\n completion.
            def drain_rest() -> list[bytes]:
                rest: list[bytes] = []
                while True:
                    c = sock.read_chunk(timeout=10.0)
                    if c is None:
                        raise AssertionError("unexpected premature EOF on resume")
                    if c == b"":
                        break
                    rest.append(c)
                return rest

            rest_chunks = await asyncio.wait_for(asyncio.to_thread(drain_rest), 15.0)
            all_chunks = first_chunks + rest_chunks
            pieces: list[str] = []
            saw_finish = False
            saw_done = False
            for idx, ch in enumerate(all_chunks):
                self.assertLessEqual(len(ch), 65536)
                ev = parse_single_sse_frame(ch, strip_bom=(idx == 0))
                if ev.data_payload == "[DONE]":
                    saw_done = True
                elif ev.data_payload is not None:
                    obj = json.loads(ev.data_payload)
                    ch0 = obj["choices"][0]
                    c = ch0["delta"].get("content")
                    if isinstance(c, str):
                        pieces.append(c)
                    if ch0.get("finish_reason") == "stop":
                        saw_finish = True

            self.assertTrue(saw_finish and saw_done)
            self.assertEqual("".join(pieces), expected_redacted)
        finally:
            sock.close()

        await poll_until(lambda: self.mock_control("stats"), lambda s: s["active_connections"] == 0)
        final = await poll_until(
            lambda: self.proxy_stats(port),
            lambda s: s["in_flight"] == 0
            and s["active_connections"] == 1
            and s["open_fds"] == baseline_fds,
            timeout=3.0,
        )
        self.assertEqual(final["close_reasons"]["normal_completion"], baseline["close_reasons"]["normal_completion"] + 1)

    async def test_openai_python_sdk_redaction_e2e(self) -> None:
        try:
            import openai  # type: ignore[import-not-found]
        except ImportError:
            self.skipTest("openai package not installed in this Python interpreter")

        port, _, _, _ = await self.start_proxy_instance(
            "--redact-mode",
            "state-aware",
            "--redact-word",
            "SECRET_KEY_123",
            "--redact-replacement",
            "[REDACTED]",
        )
        await self.mock_control(
            "next_scenario",
            {
                "scenario": "custom_sse",
                "frames": [
                    make_chunk_sse(role="assistant", content=""),
                    make_chunk_sse(content="Hello SECRET_"),
                    make_chunk_sse(content="KEY_123 world!"),
                    make_chunk_sse(finish_reason="stop"),
                    "data: [DONE]\n\n",
                ],
                "fragment": True,
                "seed": 99,
            },
        )

        def run_sdk() -> tuple[str, str | None]:
            client = openai.OpenAI(
                api_key="test-sdk-key",
                base_url=f"http://{HOST}:{port}/v1",
                max_retries=0,
                timeout=5.0,
            )
            pieces: list[str] = []
            finish: str | None = None
            stream = client.chat.completions.create(
                model="mock-sdk-redact",
                messages=[{"role": "user", "content": "hi"}],
                stream=True,
            )
            for chunk in stream:
                if chunk.choices:
                    delta = chunk.choices[0].delta
                    if delta and delta.content:
                        pieces.append(delta.content)
                    if chunk.choices[0].finish_reason:
                        finish = chunk.choices[0].finish_reason
            return "".join(pieces), finish

        text, finish_reason = await asyncio.wait_for(asyncio.to_thread(run_sdk), 10.0)
        self.assertEqual(text, "Hello [REDACTED] world!")
        self.assertEqual(finish_reason, "stop")

    def test_cli_validation_exit_codes(self) -> None:
        bad_invocations = [
            ["--redact-mode", "off", "--redact-word", "secret"],
            ["--redact-mode", "off", "--redact-replacement", "***"],
            ["--redact-mode", "state-aware"],
            ["--redact-mode", "fixed", "--redact-words-file", "/nonexistent/fluxgate_missing.txt"],
            ["--redact-mode", "invalid-mode", "--redact-word", "secret"],
        ]
        for args in bad_invocations:
            with self.subTest(args=args):
                proc = subprocess.run(
                    [FLUXGATE_BIN, *args],
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                    check=False,
                )
                self.assertEqual(proc.returncode, 2, f"expected exit 2 for {args}, stderr={proc.stderr!r}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--fluxgate-bin", default=FLUXGATE_BIN)
    parser.add_argument("--self-test-helpers", action="store_true")
    options, remaining = parser.parse_known_args()
    FLUXGATE_BIN = options.fluxgate_bin
    if not (options.self_test_helpers or FLUXGATE_BIN or "-h" in remaining or "--help" in remaining):
        parser.error("provide --fluxgate-bin PATH, FLUXGATE_BIN or --self-test-helpers")
    suites = (
        ["RedactionHelperTests"]
        if options.self_test_helpers
        else ["RedactionDiffTests"]
    )
    unittest.main(argv=[sys.argv[0], *remaining], defaultTest=suites)
