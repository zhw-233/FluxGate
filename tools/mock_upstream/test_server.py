"""Self-tests for tools/mock_upstream/server.py over raw TCP sockets."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.mock_upstream.server import MockUpstreamServer  # noqa: E402


async def raw_request(
    host: str,
    port: int,
    method: str,
    target: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
    chunked_body: bool = False,
) -> bytes:
    reader, writer = await asyncio.open_connection(host, port)
    try:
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

        writer.write(raw_req)
        await writer.drain()

        chunks: list[bytes] = []
        while True:
            data = await reader.read(65536)
            if not data:
                break
            chunks.append(data)
        return b"".join(chunks)
    finally:
        writer.close()
        await writer.wait_closed()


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


def decode_chunked_body(raw_body: bytes) -> tuple[bytes, bool]:
    """Decode HTTP/1.1 chunked body. Returns (decoded_bytes, has_terminating_zero_chunk)."""
    pos = 0
    out = bytearray()
    n = len(raw_body)
    while pos < n:
        crlf = raw_body.find(b"\r\n", pos)
        if crlf == -1:
            return bytes(out), False
        size_token = raw_body[pos:crlf].split(b";", 1)[0].strip()
        size = int(size_token, 16)
        pos = crlf + 2
        if size == 0:
            if raw_body[pos : pos + 2] == b"\r\n":
                return bytes(out), True
            trailer_end = raw_body.find(b"\r\n\r\n", pos)
            return bytes(out), trailer_end != -1
        if pos + size + 2 > n:
            out.extend(raw_body[pos : min(n, pos + size)])
            return bytes(out), False
        out.extend(raw_body[pos : pos + size])
        if raw_body[pos + size : pos + size + 2] != b"\r\n":
            raise AssertionError("missing CRLF after chunk payload")
        pos += size + 2
    return bytes(out), False


class MockUpstreamServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.server = MockUpstreamServer(host="127.0.0.1", port=0)
        await self.server.start()
        self.host = self.server.host
        self.port = self.server.port

    async def asyncTearDown(self) -> None:
        await self.server.stop()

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

    async def test_lockstep_blocks_until_ack_and_completes(self) -> None:
        gate_id = "gate-complete"
        reader, writer = await asyncio.open_connection(self.host, self.port)
        try:
            body = json.dumps({"model": "mock-lockstep"}).encode("utf-8")
            req = (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: {self.host}:{self.port}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"X-Mock-Lockstep-Id: {gate_id}\r\n"
                f"X-Mock-Events: 5\r\n"
                f"X-Mock-Step-Timeout-Ms: 2000\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii") + body
            writer.write(req)
            await writer.drain()

            buf = bytearray()

            async def read_until_bytes(marker: bytes) -> bytes:
                while True:
                    idx = buf.find(marker)
                    if idx != -1:
                        end = idx + len(marker)
                        out = bytes(buf[:end])
                        del buf[:end]
                        return out
                    chunk = await asyncio.wait_for(reader.read(4096), timeout=2.0)
                    if not chunk:
                        raise EOFError("unexpected EOF")
                    buf.extend(chunk)

            async def read_one_http_chunk() -> bytes:
                size_line = await read_until_bytes(b"\r\n")
                size = int(size_line[:-2].strip(), 16)
                if size == 0:
                    await read_until_bytes(b"\r\n")
                    return b""
                while len(buf) < size + 2:
                    chunk = await asyncio.wait_for(reader.read(4096), timeout=2.0)
                    if not chunk:
                        raise EOFError("truncated chunk")
                    buf.extend(chunk)
                payload = bytes(buf[:size])
                self.assertEqual(bytes(buf[size : size + 2]), b"\r\n")
                del buf[: size + 2]
                return payload

            header_block = await read_until_bytes(b"\r\n\r\n")
            self.assertTrue(header_block.startswith(b"HTTP/1.1 200 OK\r\n"))

            for seq in range(5):
                payload = await read_one_http_chunk()
                text = payload.decode("utf-8")
                self.assertTrue(text.startswith("data: ") and text.endswith("\n\n"))
                parsed = json.loads(text[len("data: ") : -2])
                self.assertEqual(
                    parsed["choices"][0]["delta"]["content"], f"lockstep-{seq}"
                )

                # Before acking seq, server MUST NOT send seq+1.
                self.assertEqual(len(buf), 0)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(reader.read(1), timeout=0.05)

                ack_raw = await raw_request(
                    self.host,
                    self.port,
                    "POST",
                    "/_control/lockstep/ack",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"id": gate_id, "seq": seq}).encode("utf-8"),
                )
                ack_status, _, _, _ = split_http_response(ack_raw)
                self.assertEqual(ack_status, 200)

            done_chunk = await read_one_http_chunk()
            self.assertEqual(done_chunk, b"data: [DONE]\n\n")
            eof_chunk = await read_one_http_chunk()
            self.assertEqual(eof_chunk, b"")

            status_raw = await raw_request(
                self.host, self.port, "GET", f"/_control/lockstep/status?id={gate_id}"
            )
            _, _, _, status_body = split_http_response(status_raw)
            st = json.loads(status_body)
            self.assertEqual(st["sent"], [0, 1, 2, 3, 4])
            self.assertEqual(st["acked"], [0, 1, 2, 3, 4])
            self.assertFalse(st["timed_out"])
            self.assertTrue(st["completed"])
        finally:
            writer.close()
            await writer.wait_closed()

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
        self.assertTrue(st["timed_out"])
        self.assertFalse(st["completed"])

    async def test_fragmented_deterministic_and_utf8_preserved(self) -> None:
        hdrs = {
            "X-Mock-Scenario": "fragmented",
            "X-Mock-Seed": "42",
            "X-Mock-Delay-Ms": "0",
        }
        raw1 = await raw_request(
            self.host, self.port, "POST", "/v1/chat/completions", headers=hdrs, body=b"{}"
        )
        raw2 = await raw_request(
            self.host, self.port, "POST", "/v1/chat/completions", headers=hdrs, body=b"{}"
        )
        self.assertEqual(raw1, raw2)

        status, _, _, body = split_http_response(raw1)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertIn(b"\r\n\r\n", decoded)
        self.assertIn(b"\n\n", decoded)
        self.assertIn(b"\r\r", decoded)

        text = decoded.decode("utf-8")
        self.assertIn("café-αβγ-", text)
        self.assertIn("你好世界-", text)
        self.assertIn("🚀🎉-done", text)
        self.assertIn("data: [DONE]", text)

        # Verify every fragmented event parses cleanly into OpenAI JSON + [DONE].
        normalized = text.replace("\r\n", "\n").replace("\r", "\n")
        events = [e for e in normalized.split("\n\n") if e]
        self.assertEqual(events[-1], "data: [DONE]")
        reassembled = "".join(
            json.loads(ev.removeprefix("data: "))["choices"][0]["delta"].get("content", "")
            for ev in events[:-1]
        )
        self.assertEqual(reassembled, "café-αβγ-你好世界-🚀🎉-done")

        # Verify real multi-segment wire fragmentation when default delay is active.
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
            while await reader.read(4096):
                read_count += 1
            self.assertGreater(read_count, 10)
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_large_stream_exceeds_8_mib(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "large_stream"},
            body=b"{}",
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertTrue(complete)
        self.assertGreater(len(decoded), 8 * 1024 * 1024)
        self.assertTrue(decoded.endswith(b"data: [DONE]\n\n"))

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

    async def test_oversized_event_unterminated_and_exact_boundaries(self) -> None:
        raw = await raw_request(
            self.host,
            self.port,
            "POST",
            "/v1/chat/completions",
            headers={"X-Mock-Scenario": "oversized_event"},
            body=b"{}",
        )
        status, _, _, body = split_http_response(raw)
        self.assertEqual(status, 200)
        decoded, complete = decode_chunked_body(body)
        self.assertFalse(complete)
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
            headers={
                "X-Mock-Scenario": "oversized_event",
                "X-Mock-Prefix-Events": "1",
                "X-Mock-Event-Bytes": "1024",
            },
            body=b"{}",
        )
        st_p, _, _, body_p = split_http_response(raw_prefixed)
        self.assertEqual(st_p, 200)
        dec_p, comp_p = decode_chunked_body(body_p)
        self.assertFalse(comp_p)
        self.assertIn(b"prefix-0", dec_p)
        self.assertNotIn(b"[DONE]", dec_p)

        for exact_size in (255, 256, 257):
            raw_b = await raw_request(
                self.host,
                self.port,
                "POST",
                "/v1/chat/completions",
                headers={
                    "X-Mock-Scenario": "oversized_event",
                    "X-Mock-Event-Bytes": str(exact_size),
                    "X-Mock-Terminate": "true",
                },
                body=b"{}",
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
                headers={
                    "X-Mock-Scenario": "oversized_header",
                    "X-Mock-Header-Bytes": str(target),
                    "X-Mock-Fragmented": "true",
                    "X-Mock-Delay-Ms": "0",
                },
                body=b"{}",
            )
            status, _, raw_head, body = split_http_response(raw)
            self.assertEqual(status, 200)
            self.assertEqual(len(raw_head), target)
            decoded, complete = decode_chunked_body(body)
            self.assertTrue(complete)
            self.assertIn(b"header-ok", decoded)

    async def test_upstream_error_variants(self) -> None:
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

    async def test_midstream_abort_has_no_final_chunk_or_done(self) -> None:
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
        self.assertIn(b"partial-0", decoded)
        self.assertIn(b"partial-1", decoded)
        self.assertNotIn(b"[DONE]", decoded)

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

    async def test_cli_subprocess_startup_and_shutdown(self) -> None:
        server_script = REPO_ROOT / "tools" / "mock_upstream" / "server.py"
        with tempfile.TemporaryDirectory() as tmpdir:
            port_file = Path(tmpdir) / "port.txt"
            proc = subprocess.Popen(
                [
                    sys.executable,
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
            try:
                assert proc.stdout is not None
                line = await asyncio.to_thread(proc.stdout.readline)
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
            finally:
                proc.send_signal(signal.SIGTERM)
                exit_code = await asyncio.to_thread(proc.wait, 5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()
            self.assertEqual(exit_code, 0)


if __name__ == "__main__":
    unittest.main()
