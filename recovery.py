from __future__ import annotations

import logging
from dataclasses import dataclass

from config import Config, align_candle_open_ms, latest_closed_open_ms
from models import CandleRecord, CandleSource
from rest import BinanceRestClient
from store import CandleStore

logger = logging.getLogger("faiz_reis.recovery")


@dataclass(frozen=True, slots=True)
class WarmupResult:
    klines_count: int
    mark_klines_count: int
    latest_open_time_ms: int
    server_time_ms: int


@dataclass(frozen=True, slots=True)
class RecoveryResult:
    ok: bool
    missing_count: int
    backfilled_candles: int
    backfilled_mark_candles: int
    expected_latest_open_ms: int
    server_time_ms: int


def filter_closed_candles(
    candles: list[CandleRecord],
    server_time_ms: int,
) -> list[CandleRecord]:
    return [c for c in candles if c.close_time <= server_time_ms]


def verify_contiguous_chain(candles: list[CandleRecord], interval_ms: int) -> list[tuple[int, int]]:
    gaps: list[tuple[int, int]] = []
    if len(candles) < 2:
        return gaps
    ordered = sorted(candles, key=lambda c: c.open_time)
    prev = ordered[0].open_time
    for c in ordered[1:]:
        if c.open_time - prev != interval_ms:
            gaps.append((prev + interval_ms, c.open_time))
        prev = c.open_time
    return gaps


async def perform_warmup(
    config: Config,
    rest: BinanceRestClient,
    store: CandleStore,
) -> WarmupResult:
    server_time_ms = await rest.get_server_time_ms()
    target_count = max(500, config.warmup_candles)
    expected_latest_open = latest_closed_open_ms(server_time_ms, config.interval_ms)
    # Request a couple extra bars so dropping an unclosed trailing bar still leaves >= target_count
    start_time = expected_latest_open - (target_count + 2) * config.interval_ms

    raw_klines = await rest.fetch_closed_range(
        kind="klines",
        symbol=config.symbol,
        interval=config.interval,
        source=CandleSource.WARMUP,
        start_time=start_time,
        server_time_ms=server_time_ms,
    )
    raw_mark = await rest.fetch_closed_range(
        kind="mark",
        symbol=config.symbol,
        interval=config.interval,
        source=CandleSource.WARMUP,
        start_time=start_time,
        server_time_ms=server_time_ms,
    )

    closed_klines = filter_closed_candles(raw_klines, server_time_ms)[-target_count:]
    closed_mark = filter_closed_candles(raw_mark, server_time_ms)[-target_count:]

    if len(closed_klines) < target_count or len(closed_mark) < target_count:
        raise RuntimeError(
            f"Isinma yetersiz mum: klines={len(closed_klines)} mark={len(closed_mark)} hedef={target_count}"
        )

    k_gaps = verify_contiguous_chain(closed_klines, config.interval_ms)
    m_gaps = verify_contiguous_chain(closed_mark, config.interval_ms)
    if k_gaps or m_gaps:
        raise RuntimeError(f"Isinma zincirinde delik var: k={k_gaps} m={m_gaps}")

    if closed_klines[-1].open_time != closed_mark[-1].open_time:
        raise RuntimeError(
            f"Isinma son mum hizasi uyusmuyor: k={closed_klines[-1].open_time} m={closed_mark[-1].open_time}"
        )

    store.store_warmup_batch(closed_klines, closed_mark)
    logger.info(
        "Isinma tamamlandi mum=%s son=%s",
        len(closed_klines),
        closed_klines[-1].open_time,
    )
    return WarmupResult(
        klines_count=len(closed_klines),
        mark_klines_count=len(closed_mark),
        latest_open_time_ms=closed_klines[-1].open_time,
        server_time_ms=server_time_ms,
    )


async def fetch_single_mark_candle(
    config: Config,
    rest: BinanceRestClient,
    open_time_ms: int,
    source: CandleSource,
) -> CandleRecord | None:
    server_time_ms = await rest.get_server_time_ms()
    rows = await rest.fetch_mark_price_klines(
        symbol=config.symbol,
        interval=config.interval,
        limit=2,
        source=source,
        start_time=open_time_ms,
        end_time=open_time_ms + config.interval_ms - 1,
    )
    for item in rows:
        if item.open_time == open_time_ms and item.close_time <= server_time_ms:
            return item
    return None


async def recover_gaps(
    config: Config,
    rest: BinanceRestClient,
    store: CandleStore,
) -> RecoveryResult:
    server_time_ms = await rest.get_server_time_ms()
    expected_latest_open = latest_closed_open_ms(server_time_ms, config.interval_ms)

    backfilled_c: list[CandleRecord] = []
    backfilled_m: list[CandleRecord] = []

    # 1. Fill any internal gaps in candles and mark_candles
    for kind, table_name, bucket in (
        ("klines", "candles", backfilled_c),
        ("mark", "mark_candles", backfilled_m),
    ):
        gaps = store.find_gaps(table_name, config.symbol, config.interval, config.interval_ms)  # type: ignore[arg-type]
        for gap_start, gap_next in gaps:
            fetched = await rest.fetch_closed_range(
                kind=kind,
                symbol=config.symbol,
                interval=config.interval,
                source=CandleSource.BACKFILL,
                start_time=gap_start,
                end_time=gap_next - 1,
                server_time_ms=server_time_ms,
            )
            bucket.extend(fetched)

        # 2. Fill trailing missing closed candles up to expected_latest_open
        latest = store.get_latest_candle(table_name, config.symbol, config.interval)  # type: ignore[arg-type]
        if latest is None:
            start_cursor = align_candle_open_ms(
                expected_latest_open - (config.warmup_candles - 1) * config.interval_ms,
                config.interval_ms,
            )
        else:
            start_cursor = latest.open_time + config.interval_ms

        if start_cursor <= expected_latest_open:
            fetched_tail = await rest.fetch_closed_range(
                kind=kind,
                symbol=config.symbol,
                interval=config.interval,
                source=CandleSource.BACKFILL,
                start_time=start_cursor,
                end_time=expected_latest_open + config.interval_ms - 1,
                server_time_ms=server_time_ms,
            )
            bucket.extend(fetched_tail)

    ins_c = 0
    ins_m = 0
    if backfilled_c or backfilled_m:
        ins_c, ins_m = store.store_backfill_batch(backfilled_c, backfilled_m)

    missing_after = store.count_missing_candles(
        config.symbol,
        config.interval,
        config.interval_ms,
        expected_latest_open_time=expected_latest_open,
    )

    ok = missing_after == 0
    logger.info(
        "Kurtarma taramasi ok=%s backfill_c=%s backfill_m=%s eksik=%s",
        ok,
        ins_c,
        ins_m,
        missing_after,
    )
    return RecoveryResult(
        ok=ok,
        missing_count=missing_after,
        backfilled_candles=ins_c,
        backfilled_mark_candles=ins_m,
        expected_latest_open_ms=expected_latest_open,
        server_time_ms=server_time_ms,
    )
