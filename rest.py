from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from config import Config
from models import CandleRecord, CandleSource

logger = logging.getLogger("faiz_reis.rest")


class RateLimitError(Exception):
    def __init__(self, status_code: int, retry_after_s: float, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.retry_after_s = retry_after_s


class BinanceRestClient:
    def __init__(
        self,
        config: Config,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            base_url=config.rest_base_url,
            timeout=config.rest_timeout_s,
            headers={"User-Agent": "faiz-reis-phase1/1.0"},
        )
        self.last_used_weight_1m: int = 0

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        delay = self.config.backoff_initial_s
        last_exc: Exception | None = None

        for attempt in range(1, self.config.rest_max_retries + 1):
            try:
                resp = await self._client.get(path, params=params)
                weight_hdr = resp.headers.get("X-MBX-USED-WEIGHT-1M") or resp.headers.get(
                    "x-mbx-used-weight-1m"
                )
                if weight_hdr and weight_hdr.isdigit():
                    self.last_used_weight_1m = int(weight_hdr)

                if resp.status_code in (418, 429):
                    retry_hdr = resp.headers.get("Retry-After")
                    retry_s = float(retry_hdr) if retry_hdr else min(
                        self.config.backoff_max_s, delay * 2
                    )
                    logger.warning(
                        "REST hiz siniri HTTP=%s bekleme=%.1fs yol=%s",
                        resp.status_code,
                        retry_s,
                        path,
                    )
                    if attempt == self.config.rest_max_retries:
                        raise RateLimitError(
                            resp.status_code,
                            retry_s,
                            f"HTTP {resp.status_code} hiz siniri asildi: {resp.text}",
                        )
                    await asyncio.sleep(retry_s)
                    delay = min(self.config.backoff_max_s, delay * 2)
                    continue

                if resp.status_code >= 500:
                    logger.warning(
                        "REST sunucu hatasi HTTP=%s deneme=%s/%s",
                        resp.status_code,
                        attempt,
                        self.config.rest_max_retries,
                    )
                    if attempt == self.config.rest_max_retries:
                        resp.raise_for_status()
                    await asyncio.sleep(delay)
                    delay = min(self.config.backoff_max_s, delay * 2)
                    continue

                resp.raise_for_status()

                # Proactive throttle if approaching 2400 weight/min ceiling
                if self.last_used_weight_1m >= 2000:
                    logger.warning(
                        "REST weight yuksek (%s/2400), 2sn soguma bekleniyor",
                        self.last_used_weight_1m,
                    )
                    await asyncio.sleep(2.0)

                return resp.json()
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                logger.warning(
                    "REST ag hatasi (%s) deneme=%s/%s bekleme=%.1fs",
                    exc,
                    attempt,
                    self.config.rest_max_retries,
                    delay,
                )
                if attempt == self.config.rest_max_retries:
                    raise
                await asyncio.sleep(delay)
                delay = min(self.config.backoff_max_s, delay * 2)

        assert last_exc is not None
        raise last_exc

    async def get_server_time_ms(self) -> int:
        data = await self._get_json("/fapi/v1/time")
        return int(data["serverTime"])

    async def fetch_klines(
        self,
        symbol: str,
        interval: str,
        limit: int,
        source: CandleSource,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> list[CandleRecord]:
        capped_limit = min(limit, self.config.rest_max_limit)
        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "interval": interval,
            "limit": capped_limit,
        }
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        rows = await self._get_json("/fapi/v1/klines", params=params)
        return [CandleRecord.from_rest_row(symbol, interval, row, source) for row in rows]

    async def fetch_mark_price_klines(
        self,
        symbol: str,
        interval: str,
        limit: int,
        source: CandleSource,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> list[CandleRecord]:
        capped_limit = min(limit, self.config.rest_max_limit)
        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "interval": interval,
            "limit": capped_limit,
        }
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        rows = await self._get_json("/fapi/v1/markPriceKlines", params=params)
        return [CandleRecord.from_rest_row(symbol, interval, row, source) for row in rows]

    async def fetch_closed_range(
        self,
        kind: str,
        symbol: str,
        interval: str,
        source: CandleSource,
        start_time: int,
        end_time: int | None = None,
        server_time_ms: int | None = None,
    ) -> list[CandleRecord]:
        if kind not in ("klines", "mark"):
            raise ValueError(f"Gecersiz kind: {kind}")

        srv_time = server_time_ms if server_time_ms is not None else await self.get_server_time_ms()
        results: list[CandleRecord] = []
        cursor = start_time

        while True:
            if kind == "klines":
                batch = await self.fetch_klines(
                    symbol=symbol,
                    interval=interval,
                    limit=self.config.rest_max_limit,
                    source=source,
                    start_time=cursor,
                    end_time=end_time,
                )
            else:
                batch = await self.fetch_mark_price_klines(
                    symbol=symbol,
                    interval=interval,
                    limit=self.config.rest_max_limit,
                    source=source,
                    start_time=cursor,
                    end_time=end_time,
                )

            if not batch:
                break

            closed = [c for c in batch if c.close_time <= srv_time]
            results.extend(closed)

            if len(batch) < self.config.rest_max_limit:
                break
            next_cursor = batch[-1].open_time + self.config.interval_ms
            if next_cursor <= cursor:
                break
            if end_time is not None and next_cursor > end_time:
                break
            cursor = next_cursor

        return results
