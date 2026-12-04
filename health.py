from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from config import Config, latest_closed_open_ms, ms_to_hm_short, ms_to_iso_short, utc_now_ms
from models import CandleRecord, CandleSource, SystemState, decimal_to_text
from recovery import fetch_single_mark_candle, recover_gaps
from rest import BinanceRestClient
from store import CandleStore
from streams import MemoryMarketState

logger = logging.getLogger("faiz_reis.health")


@dataclass(slots=True)
class HealthSnapshot:
    state: SystemState
    new_positions_forbidden: bool
    last_candle_open_ms: int | None
    last_candle_close: str | None
    last_candle_source: str | None
    mark_age_ms: int | None
    book_age_ms: int | None
    kline_age_ms: int | None
    missing_count: int
    open_outage_id: int | None
    open_outage_reason: str | None
    open_outage_started_ms: int | None
    live_start_ms: int | None
    updated_at_ms: int


def write_runtime_snapshot_atomic(path: Path, snap: HealthSnapshot, market_state: MemoryMarketState) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "pid": os.getpid(),
        "state": snap.state.value,
        "new_positions_forbidden": snap.new_positions_forbidden,
        "last_candle_open_ms": snap.last_candle_open_ms,
        "last_candle_close": snap.last_candle_close,
        "last_candle_source": snap.last_candle_source,
        "last_mark_rx_ms": market_state.last_mark_rx_ms,
        "last_book_rx_ms": market_state.last_book_rx_ms,
        "last_kline_rx_ms": market_state.last_kline_rx_ms,
        "best_bid": decimal_to_text(market_state.latest_book_ticker.best_bid)
        if market_state.latest_book_ticker
        else None,
        "best_ask": decimal_to_text(market_state.latest_book_ticker.best_ask)
        if market_state.latest_book_ticker
        else None,
        "mark_price": decimal_to_text(market_state.latest_mark_price.mark_price)
        if market_state.latest_mark_price
        else None,
        "missing_count": snap.missing_count,
        "open_outage_id": snap.open_outage_id,
        "open_outage_reason": snap.open_outage_reason,
        "open_outage_started_ms": snap.open_outage_started_ms,
        "live_start_ms": snap.live_start_ms,
        "updated_at_ms": snap.updated_at_ms,
    }
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp_path, path)


def format_mobile_status_line(snap: HealthSnapshot) -> str:
    ts = ms_to_iso_short(snap.updated_at_ms)
    yasak = "EVET" if snap.new_positions_forbidden else "HAYIR"
    if snap.last_candle_open_ms is not None and snap.last_candle_close is not None:
        mum_txt = f"{ms_to_hm_short(snap.last_candle_open_ms)}({snap.last_candle_close})"
    else:
        mum_txt = "YOK"

    mp_age = f"{snap.mark_age_ms / 1000:.1f}s" if snap.mark_age_ms is not None else "-"
    bt_age = f"{snap.book_age_ms / 1000:.1f}s" if snap.book_age_ms is not None else "-"
    kesinti = f"#{snap.open_outage_id}({snap.open_outage_reason})" if snap.open_outage_id else "YOK"
    return (
        f"{ts} | {snap.state.value} | YASAK:{yasak} | mum:{mum_txt} | "
        f"yas:mp={mp_age},bt={bt_age} | eksik:{snap.missing_count} | kesinti:{kesinti}"
    )


class HealthCoordinator:
    def __init__(
        self,
        config: Config,
        store: CandleStore,
        rest: BinanceRestClient,
        market_state: MemoryMarketState,
        on_process_candle: Callable[[CandleRecord, CandleRecord], None] | None = None,
        now_fn: Callable[[], int] = utc_now_ms,
    ) -> None:
        self.config = config
        self.store = store
        self.rest = rest
        self.market_state = market_state
        self.on_process_candle = on_process_candle
        self.now_fn = now_fn
        self.state: SystemState = SystemState.ISINIYOR
        self._recovery_lock = asyncio.Lock()
        self._last_heartbeat_ms: int = 0

    @property
    def new_positions_forbidden(self) -> bool:
        return self.state != SystemState.CANLI

    def enter_warmup(self) -> None:
        self.state = SystemState.ISINIYOR

    def enter_live_after_warmup(self, now_ms: int | None = None) -> int:
        ts = now_ms if now_ms is not None else self.now_fn()
        live_start = self.store.set_live_start_once(ts)
        self.state = SystemState.CANLI
        return live_start

    def mark_disconnected(self, reason: str, now_ms: int | None = None) -> None:
        ts = now_ms if now_ms is not None else self.now_fn()
        if self.state != SystemState.KOPUK:
            logger.warning("Durum -> KOPUK sebep=%s", reason)
        self.state = SystemState.KOPUK
        self.store.open_outage(ts, reason)

    async def handle_closed_kline(self, candle: CandleRecord, now_ms: int | None = None) -> str:
        ts = now_ms if now_ms is not None else utc_now_ms()
        mark_candle = await fetch_single_mark_candle(
            config=self.config,
            rest=self.rest,
            open_time_ms=candle.open_time,
            source=CandleSource.LIVE,
        )
        result = self.store.commit_candle_and_process(
            candle=candle,
            mark_candle=mark_candle,
            on_process=self.on_process_candle,
            now_ms=ts,
        )
        logger.info(
            "Mum kapandi open=%s close=%s mark=%s sonuc=%s",
            candle.open_time,
            decimal_to_text(candle.close),
            decimal_to_text(mark_candle.close) if mark_candle else "EKSIK",
            result,
        )
        return result

    def _detect_silence_reason(self, now_ms: int) -> str | None:
        if not self.market_state.market_connected:
            return "ws_market_disconnected"
        if not self.market_state.public_connected:
            return "ws_public_disconnected"

        mark_age = self.market_state.mark_age_ms(now_ms)
        if mark_age is None or mark_age > self.config.silence_threshold_ms:
            return f"silence:markPrice:{mark_age}"

        book_age = self.market_state.book_age_ms(now_ms)
        if book_age is None or book_age > self.config.silence_threshold_ms:
            return f"silence:bookTicker:{book_age}"

        return None

    def _is_close_grace_overdue(self, now_ms: int) -> bool:
        expected_open = latest_closed_open_ms(now_ms, self.config.interval_ms)
        close_boundary = expected_open + self.config.interval_ms
        if now_ms < close_boundary + self.config.kline_close_grace_ms:
            return False

        c = self.store.get_candle("candles", self.config.symbol, self.config.interval, expected_open)
        m = self.store.get_candle("mark_candles", self.config.symbol, self.config.interval, expected_open)
        return c is None or m is None

    async def evaluate_once(self, now_ms: int | None = None) -> HealthSnapshot:
        ts = now_ms if now_ms is not None else self.now_fn()

        if self.state != SystemState.ISINIYOR:
            silence_reason = self._detect_silence_reason(ts)
            if silence_reason is not None:
                self.mark_disconnected(silence_reason, ts)
            elif self.state == SystemState.KOPUK or self._is_close_grace_overdue(ts):
                await self.run_verification_and_recovery(ts)

        snap = self.build_snapshot(ts)
        write_runtime_snapshot_atomic(self.config.runtime_state_path, snap, self.market_state)

        if ts - self._last_heartbeat_ms >= int(self.config.log_heartbeat_s * 1000):
            self._last_heartbeat_ms = ts
            logger.info(format_mobile_status_line(snap))

        return snap

    async def run_verification_and_recovery(self, now_ms: int | None = None) -> bool:
        if self._recovery_lock.locked():
            return False

        async with self._recovery_lock:
            ts = now_ms if now_ms is not None else self.now_fn()
            if self._detect_silence_reason(ts) is not None:
                return False

            self.state = SystemState.DOGRULANIYOR
            logger.info("Durum -> DOGRULANIYOR")
            try:
                rec = await recover_gaps(self.config, self.rest, self.store)
            except Exception as exc:
                logger.warning("Kurtarma basarisiz hata=%s", exc)
                self.mark_disconnected(f"recovery_error:{type(exc).__name__}", ts)
                return False

            # Re-verify streams didn't drop during REST recovery
            post_ts = self.now_fn()
            silence_after = self._detect_silence_reason(post_ts)
            if silence_after is not None:
                self.mark_disconnected(silence_after, post_ts)
                return False

            if not rec.ok or rec.missing_count > 0:
                self.mark_disconnected(f"gaps_remaining:{rec.missing_count}", post_ts)
                return False

            self.store.close_open_outages(post_ts, "RECOVERED")
            self.store.set_live_start_once(post_ts)
            self.state = SystemState.CANLI
            logger.info("Durum -> CANLI (eksik=0, yasak=HAYIR)")
            return True

    def build_snapshot(self, now_ms: int | None = None) -> HealthSnapshot:
        ts = now_ms if now_ms is not None else self.now_fn()
        latest = self.store.get_latest_candle("candles", self.config.symbol, self.config.interval)
        expected_open = latest_closed_open_ms(ts, self.config.interval_ms)
        missing = self.store.count_missing_candles(
            self.config.symbol,
            self.config.interval,
            self.config.interval_ms,
            expected_latest_open_time=expected_open if self.state != SystemState.ISINIYOR else None,
        )
        outage = self.store.get_open_outage()
        return HealthSnapshot(
            state=self.state,
            new_positions_forbidden=self.new_positions_forbidden,
            last_candle_open_ms=latest.open_time if latest else None,
            last_candle_close=decimal_to_text(latest.close) if latest else None,
            last_candle_source=latest.source.value if latest else None,
            mark_age_ms=self.market_state.mark_age_ms(ts),
            book_age_ms=self.market_state.book_age_ms(ts),
            kline_age_ms=self.market_state.kline_age_ms(ts),
            missing_count=missing,
            open_outage_id=outage.id if outage else None,
            open_outage_reason=outage.reason if outage else None,
            open_outage_started_ms=outage.started_at_ms if outage else None,
            live_start_ms=self.store.get_live_start(),
            updated_at_ms=ts,
        )
