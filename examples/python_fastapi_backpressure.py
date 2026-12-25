#!/usr/bin/env python3
"""Zero-dependency ASGI backpressure example using Sluice AsyncCompletionQueue.

Demonstrates deterministic byte-budgeted & concurrency-limited HTTP admission control
compatible with FastAPI / Starlette / Uvicorn without requiring third-party installs:
  - Fast vs. Slow lane routing via ``ByteGate`` + ``ResourceLane``
  - Zero-polling ``AsyncCompletionQueue.lease()`` & ``.permit()`` async context managers
  - Immediate HTTP 503 + ``Retry-After: 1`` shedding on ``SluiceOverloadedError`` /
    ``SluiceDeadlineExceededError``

Run standalone smoke check:
    python3 examples/python_fastapi_backpressure.py

Run with Uvicorn (optional):
    uvicorn examples.python_fastapi_backpressure:app --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable

from sluice import (
    ByteGate,
    DeadlineMode,
    Engine,
    LaneClass,
    ResourceLane,
    SluiceDeadlineExceededError,
    SluiceOverloadedError,
)
from sluice.asyncio import AsyncCompletionQueue

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


class SluiceBackpressureApp:
    """Minimal ASGI 3.0 application enforcing Sluice byte-budget & concurrency caps."""

    def __init__(
        self,
        *,
        total_bytes: int = 16 * 1024 * 1024,
        fast_reserve_bytes: int = 4 * 1024 * 1024,
        max_inflight: int = 64,
        max_waiters: int = 128,
        queue_deadline_ms: int = 250,
    ) -> None:
        self._engine = Engine(compute_threads=2)
        self._gate = ByteGate(
            self._engine,
            total_bytes=total_bytes,
            fast_reserve_bytes=fast_reserve_bytes,
            max_waiters_total=max_waiters,
            deadline_mode=DeadlineMode.ACTIVE,
        )
        self._lane = ResourceLane(
            self._engine,
            capacity_k=max_inflight,
            max_waiters_total=max_waiters,
            deadline_mode=DeadlineMode.ACTIVE,
        )
        self._queue_deadline_ms = queue_deadline_ms
        self._ac: AsyncCompletionQueue | None = None

    def _get_ac(self) -> AsyncCompletionQueue:
        if self._ac is None or self._ac.closed:
            self._ac = AsyncCompletionQueue()
        return self._ac

    def close(self) -> None:
        if self._ac is not None and not self._ac.closed:
            self._ac.close()
        self._lane.close()
        self._gate.close()
        self._engine.close()

    async def __call__(
        self, scope: dict[str, Any], receive: ASGIReceive, send: ASGISend
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    self._get_ac()
                    await send({"type": "lifespan.startup.complete"})
                elif msg["type"] == "lifespan.shutdown":
                    self.close()
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

        if scope_type != "http":
            return

        path = str(scope.get("path", "/"))
        headers = {k.lower(): v for k, v in scope.get("headers", ())}
        est_bytes = max(1024, int(headers.get(b"content-length", b"4096")))
        cls = LaneClass.SLOW if path.startswith("/heavy") else LaneClass.FAST
        ac = self._get_ac()

        try:
            async with ac.lease(
                self._gate,
                est_bytes,
                cls=cls,
                queue_deadline_ms=self._queue_deadline_ms,
            ) as lease:
                async with ac.permit(
                    self._lane,
                    cls=cls,
                    queue_deadline_ms=self._queue_deadline_ms,
                ) as permit:
                    body = json.dumps(
                        {
                            "ok": True,
                            "path": path,
                            "lane": "slow" if cls == LaneClass.SLOW else "fast",
                            "lease_active": lease.active,
                            "permit_id": permit.permit_id,
                            "gate_stats": self._gate.stats(),
                        }
                    ).encode("utf-8")
                    await send(
                        {
                            "type": "http.response.start",
                            "status": 200,
                            "headers": [(b"content-type", b"application/json")],
                        }
                    )
                    await send({"type": "http.response.body", "body": body})
        except (SluiceOverloadedError, SluiceDeadlineExceededError) as exc:
            body = json.dumps({"error": "overloaded", "detail": str(exc)}).encode("utf-8")
            await send(
                {
                    "type": "http.response.start",
                    "status": 503,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"retry-after", b"1"),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})


async def _run_self_smoke() -> None:
    app = SluiceBackpressureApp(total_bytes=65536, fast_reserve_bytes=16384, max_inflight=4)
    responses: list[dict[str, Any]] = []

    async def fake_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def fake_send(msg: dict[str, Any]) -> None:
        responses.append(msg)

    try:
        await app({"type": "http", "path": "/fast", "headers": []}, fake_receive, fake_send)
        assert responses[0]["status"] == 200
        payload = json.loads(responses[1]["body"].decode("utf-8"))
        assert payload["ok"] is True and payload["lane"] == "fast"
        print("ASGI backpressure smoke OK:", payload["lane"], "permit_id=", payload["permit_id"])
    finally:
        app.close()


if __name__ == "__main__":
    asyncio.run(_run_self_smoke())
