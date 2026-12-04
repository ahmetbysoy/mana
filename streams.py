from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from dataclasses import dataclass
from typing import Awaitable, Callable

import websockets
from websockets.exceptions import ConnectionClosed

from config import Config, utc_now_ms
from models import BookTickerSnapshot, CandleRecord, CandleSource, MarkPriceSnapshot

logger = logging.getLogger("faiz_reis.streams")


@dataclass(slots=True)
class MemoryMarketState:
    latest_book_ticker: BookTickerSnapshot | None = None
    latest_mark_price: MarkPriceSnapshot | None = None
    market_connected: bool = False
    public_connected: bool = False
    last_market_rx_ms: int | None = None
    last_public_rx_ms: int | None = None
    last_mark_rx_ms: int | None = None
    last_book_rx_ms: int | None = None
    last_kline_rx_ms: int | None = None
    market_connects: int = 0
    public_connects: int = 0

    def mark_age_ms(self, now_ms: int | None = None) -> int | None:
        if self.last_mark_rx_ms is None:
            return None
        ref = now_ms if now_ms is not None else utc_now_ms()
        return max(0, ref - self.last_mark_rx_ms)

    def book_age_ms(self, now_ms: int | None = None) -> int | None:
        if self.last_book_rx_ms is None:
            return None
        ref = now_ms if now_ms is not None else utc_now_ms()
        return max(0, ref - self.last_book_rx_ms)

    def kline_age_ms(self, now_ms: int | None = None) -> int | None:
        if self.last_kline_rx_ms is None:
            return None
        ref = now_ms if now_ms is not None else utc_now_ms()
        return max(0, ref - self.last_kline_rx_ms)


ClosedKlineCallback = Callable[[CandleRecord], Awaitable[None]]
StreamEventCallback = Callable[[str, str], Awaitable[None]]


class BinanceStreamManager:
    def __init__(
        self,
        config: Config,
        market_state: MemoryMarketState,
        on_closed_kline: ClosedKlineCallback,
        on_disconnect: StreamEventCallback | None = None,
        on_connect: StreamEventCallback | None = None,
    ) -> None:
        self.config = config
        self.state = market_state
        self.on_closed_kline = on_closed_kline
        self.on_disconnect = on_disconnect
        self.on_connect = on_connect
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        if self._tasks:
            return
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._run_stream("market", self.config.ws_market_url)),
            asyncio.create_task(self._run_stream("public", self.config.ws_public_url)),
        ]

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()
        self.state.market_connected = False
        self.state.public_connected = False

    def _set_connected(self, name: str, connected: bool) -> None:
        if name == "market":
            self.state.market_connected = connected
            if connected:
                self.state.market_connects += 1
        elif name == "public":
            self.state.public_connected = connected
            if connected:
                self.state.public_connects += 1

    async def handle_raw_message(self, stream_name: str, raw: str, rx_ms: int | None = None) -> None:
        now_ms = rx_ms if rx_ms is not None else utc_now_ms()
        payload = json.loads(raw)

        # Defensive handling in case Binance sends an application-level ping object
        if isinstance(payload, dict) and "ping" in payload:
            return

        data = payload.get("data", payload) if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return

        event_type = data.get("e")
        if stream_name == "market":
            self.state.last_market_rx_ms = now_ms
        elif stream_name == "public":
            self.state.last_public_rx_ms = now_ms

        if event_type == "kline":
            self.state.last_kline_rx_ms = now_ms
            k = data.get("k", {})
            if k.get("x") is True:
                candle = CandleRecord.from_ws_kline_event(payload, source=CandleSource.LIVE)
                await self.on_closed_kline(candle)
        elif event_type == "markPriceUpdate":
            self.state.last_mark_rx_ms = now_ms
            self.state.latest_mark_price = MarkPriceSnapshot.from_ws_event(payload, now_ms)
        elif event_type == "bookTicker":
            self.state.last_book_rx_ms = now_ms
            # Strictly in-memory: never written to disk per tick
            self.state.latest_book_ticker = BookTickerSnapshot.from_ws_event(payload, now_ms)

    async def _run_stream(self, name: str, url: str) -> None:
        backoff = self.config.backoff_initial_s

        while not self._stop_event.is_set():
            planned_refresh = False
            try:
                async with websockets.connect(
                    url,
                    ping_interval=self.config.ws_ping_interval_s,
                    ping_timeout=self.config.ws_ping_timeout_s,
                    close_timeout=5.0,
                    max_size=2**20,
                ) as ws:
                    self._set_connected(name, True)
                    backoff = self.config.backoff_initial_s
                    connected_monotonic = time.monotonic()
                    logger.info("WS baglandi hat=%s", name)
                    if self.on_connect is not None:
                        await self.on_connect(name, "connected")

                    while not self._stop_event.is_set():
                        elapsed = time.monotonic() - connected_monotonic
                        if elapsed >= self.config.ws_refresh_interval_s:
                            planned_refresh = True
                            logger.info("WS 24s oncesi planli yenileme hat=%s", name)
                            await ws.close(code=1000, reason="planned_24h_refresh")
                            break

                        remaining_refresh = max(0.5, self.config.ws_refresh_interval_s - elapsed)
                        wait_timeout = min(remaining_refresh, 5.0)
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=wait_timeout)
                        except asyncio.TimeoutError:
                            continue

                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8")

                        # Handle JSON ping if ever received
                        try:
                            maybe_ping = json.loads(raw)
                            if isinstance(maybe_ping, dict) and "ping" in maybe_ping:
                                await ws.send(json.dumps({"pong": maybe_ping["ping"]}))
                                continue
                        except json.JSONDecodeError:
                            continue

                        await self.handle_raw_message(name, raw)

            except asyncio.CancelledError:
                self._set_connected(name, False)
                raise
            except ConnectionClosed as exc:
                self._set_connected(name, False)
                reason = f"ws_closed:{exc.code}"
                logger.warning("WS koptu hat=%s sebep=%s", name, reason)
                if not planned_refresh and self.on_disconnect is not None:
                    await self.on_disconnect(name, reason)
            except Exception as exc:
                self._set_connected(name, False)
                reason = f"ws_error:{type(exc).__name__}"
                logger.warning("WS hata hat=%s detay=%s", name, exc)
                if self.on_disconnect is not None:
                    await self.on_disconnect(name, reason)
            else:
                self._set_connected(name, False)
                if planned_refresh:
                    # Immediate reconnect without penalty backoff on planned 24h refresh
                    continue

            if self._stop_event.is_set():
                break

            jitter = random.uniform(0.0, 0.5)
            sleep_for = min(self.config.backoff_max_s, backoff) + jitter
            logger.info("WS yeniden baglanacak hat=%s bekleme=%.2fs", name, sleep_for)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                pass
            backoff = min(self.config.backoff_max_s, backoff * 2)
