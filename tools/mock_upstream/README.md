# Mock SSE Upstream (`tools/mock_upstream/`)

Reserved for Week 1 Task `T1.1` (`specs/001-streaming-proxy/tasks.md`): a zero-dependency Python 3 `asyncio` raw TCP server simulating OpenAI-compatible HTTP/1.1 + SSE responses with deterministic pacing, arbitrary TCP byte fragmentation, multi-line `data:` fields, oversized events, upstream HTTP errors, and mid-stream aborts.
