from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from config import Config
from health import HealthCoordinator, format_mobile_status_line
from main import read_status, run_backup
from models import (
    CandleRecord,
    CandleSource,
    SystemState,
    decimal_to_text,
    parse_decimal,
)
from recovery import perform_warmup
from rest import BinanceRestClient
from store import CandleStore
from streams import BinanceStreamManager, MemoryMarketState


def _rest_row_to_ws_kline(symbol: str, interval: str, row: list[Any], closed: bool = True) -> dict[str, Any]:
    return {
        "stream": f"{symbol.lower()}@kline_{interval}",
        "data": {
            "e": "kline",
            "E": int(row[6]) + 5,
            "s": symbol,
            "k": {
                "t": int(row[0]),
                "T": int(row[6]),
                "s": symbol,
                "i": interval,
                "o": str(row[1]),
                "c": str(row[4]),
                "h": str(row[2]),
                "l": str(row[3]),
                "v": str(row[5]),
                "n": int(row[8]),
                "x": closed,
                "q": str(row[7]),
            },
        },
    }


def _filter_rows_by_params(rows: list[list[Any]], params: httpx.QueryParams) -> list[list[Any]]:
    start_t = int(params["startTime"]) if "startTime" in params else None
    end_t = int(params["endTime"]) if "endTime" in params else None
    limit = int(params.get("limit", "500"))
    out = []
    for r in rows:
        ot = int(r[0])
        if start_t is not None and ot < start_t:
            continue
        if end_t is not None and ot > end_t:
            continue
        out.append(r)
    return out[:limit]


def _make_real_rest_client(
    config: Config,
    klines: list[list[Any]],
    mark_klines: list[list[Any]],
    server_time_ms: int,
    rate_limit_once: bool = False,
) -> BinanceRestClient:
    calls = {"klines": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": server_time_ms})
        if path == "/fapi/v1/klines":
            calls["klines"] += 1
            if rate_limit_once and calls["klines"] == 1:
                return httpx.Response(
                    429,
                    headers={"Retry-After": "0.01", "X-MBX-USED-WEIGHT-1M": "2401"},
                    json={"code": -1003, "msg": "Too many requests"},
                )
            data = _filter_rows_by_params(klines, request.url.params)
            return httpx.Response(200, headers={"X-MBX-USED-WEIGHT-1M": "10"}, json=data)
        if path == "/fapi/v1/markPriceKlines":
            data = _filter_rows_by_params(mark_klines, request.url.params)
            return httpx.Response(200, headers={"X-MBX-USED-WEIGHT-1M": "10"}, json=data)
        return httpx.Response(404, json={"msg": "not found"})

    client = httpx.AsyncClient(
        base_url=config.rest_base_url,
        transport=httpx.MockTransport(handler),
    )
    return BinanceRestClient(config=config, client=client)


def test_decimal_strict_no_float() -> None:
    with pytest.raises(TypeError):
        parse_decimal(51495.7, "close")
    d = parse_decimal("51495.70", "close")
    assert isinstance(d, Decimal)
    assert decimal_to_text(d) == "51495.70"


@pytest.mark.asyncio
async def test_unclosed_kline_rejected(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    unclosed_msg = binance_real["ws_kline_unclosed_15m"]
    with pytest.raises(ValueError, match="Kapanmamış mum"):
        CandleRecord.from_ws_kline_event(unclosed_msg)

    received: list[CandleRecord] = []
    market_state = MemoryMarketState()

    async def on_closed(candle: CandleRecord) -> None:
        received.append(candle)

    mgr = BinanceStreamManager(tmp_config, market_state, on_closed_kline=on_closed)
    await mgr.handle_raw_message("market", json.dumps(unclosed_msg))

    assert received == []
    assert tmp_store.count_candles("candles", "BTCUSDT", "15m") == 0
    assert tmp_store.count_processed("BTCUSDT", "15m") == 0


@pytest.mark.asyncio
async def test_duplicate_real_closed_kline_processed_once(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    # 1. Verify genuine captured closed 1m WS frame parses cleanly
    closed_1m = CandleRecord.from_ws_kline_event(binance_real["ws_kline_closed_1m"])
    assert closed_1m.interval == "1m"
    assert isinstance(closed_1m.close, Decimal)

    # 2. Replay the same real closed 15m candle twice through HealthCoordinator
    klines = binance_real["klines_505"]
    marks = binance_real["mark_klines_505"]
    target_k = klines[-2]  # last closed 15m bar in captured dataset
    target_m = marks[-2]
    srv_time = int(target_k[6]) + 1000

    rest = _make_real_rest_client(tmp_config, [target_k], [target_m], srv_time)
    market_state = MemoryMarketState()
    processed_calls: list[int] = []

    def on_process(c: CandleRecord, m: CandleRecord) -> None:
        processed_calls.append(c.open_time)

    health = HealthCoordinator(
        tmp_config,
        tmp_store,
        rest,
        market_state,
        on_process_candle=on_process,
    )

    ws_payload = _rest_row_to_ws_kline("BTCUSDT", "15m", target_k, closed=True)
    received_candles: list[CandleRecord] = []

    async def on_closed(candle: CandleRecord) -> None:
        received_candles.append(candle)
        await health.handle_closed_kline(candle, now_ms=srv_time)

    mgr = BinanceStreamManager(tmp_config, market_state, on_closed_kline=on_closed)
    raw = json.dumps(ws_payload)
    await mgr.handle_raw_message("market", raw, rx_ms=srv_time)
    await mgr.handle_raw_message("market", raw, rx_ms=srv_time + 50)
    await rest.close()

    assert len(received_candles) == 2
    assert len(processed_calls) == 1
    assert processed_calls[0] == int(target_k[0])
    assert tmp_store.count_candles("candles", "BTCUSDT", "15m") == 1
    assert tmp_store.count_candles("mark_candles", "BTCUSDT", "15m") == 1
    assert tmp_store.count_processed("BTCUSDT", "15m") == 1


def test_crash_mid_processing_no_loss_no_double_record(
    tmp_config: Config,
    binance_real: dict[str, Any],
) -> None:
    row_k = binance_real["klines_505"][-2]
    row_m = binance_real["mark_klines_505"][-2]
    c = CandleRecord.from_rest_row("BTCUSDT", "15m", row_k, CandleSource.LIVE)
    m = CandleRecord.from_rest_row("BTCUSDT", "15m", row_m, CandleSource.LIVE)

    store1 = CandleStore(tmp_config.db_path)
    try:
        def crash_hook(_c: CandleRecord, _m: CandleRecord) -> None:
            raise RuntimeError("Simule surec olumu")

        with pytest.raises(RuntimeError, match="Simule surec olumu"):
            store1.commit_candle_and_process(c, m, on_process=crash_hook)

        # Transaction rolled back completely: neither candle nor processed row remains
        assert store1.count_candles("candles", "BTCUSDT", "15m") == 0
        assert store1.count_processed("BTCUSDT", "15m") == 0
    finally:
        store1.close()

    # Restart on the same DB and replay the closed candle
    store2 = CandleStore(tmp_config.db_path)
    try:
        hits: list[int] = []
        res1 = store2.commit_candle_and_process(
            c, m, on_process=lambda cc, _mm: hits.append(cc.open_time)
        )
        res2 = store2.commit_candle_and_process(
            c, m, on_process=lambda cc, _mm: hits.append(cc.open_time)
        )
        assert res1 == "processed"
        assert res2 == "already_processed"
        assert hits == [c.open_time]
        assert store2.count_candles("candles", "BTCUSDT", "15m") == 1
        assert store2.count_processed("BTCUSDT", "15m") == 1
    finally:
        store2.close()


@pytest.mark.asyncio
async def test_warmup_and_live_start_immutable_across_restarts(
    tmp_config: Config,
    binance_real: dict[str, Any],
) -> None:
    klines = binance_real["klines_505"]
    marks = binance_real["mark_klines_505"]
    # Set server time BEFORE the last unclosed candle's close_time so it MUST be dropped
    last_open = int(klines[-1][0])
    srv_time = last_open + 60_000

    rest = _make_real_rest_client(tmp_config, klines, marks, srv_time)
    store1 = CandleStore(tmp_config.db_path)
    try:
        w = await perform_warmup(tmp_config, rest, store1)
        assert w.klines_count == 500
        assert w.latest_open_time_ms == int(klines[-2][0])
        assert store1.count_candles("candles", "BTCUSDT", "15m") == 500
        assert store1.count_processed("BTCUSDT", "15m") == 0  # Warmup never enters live ledger
        assert store1.get_candle("candles", "BTCUSDT", "15m", last_open) is None

        first_live_start = store1.set_live_start_once(srv_time)
    finally:
        await rest.close()
        store1.close()

    # Restart DB and try setting live_start again with a newer timestamp
    store2 = CandleStore(tmp_config.db_path)
    try:
        second_live_start = store2.set_live_start_once(srv_time + 999_999)
        assert second_live_start == first_live_start
        assert store2.get_live_start() == first_live_start
    finally:
        store2.close()


@pytest.mark.asyncio
async def test_outage_kopuk_dogrulaniyor_canli_and_no_backfill_signal(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    klines = binance_real["klines_505"]
    marks = binance_real["mark_klines_505"]

    # Warmup using indices [0..501] (502 bars -> latest 500 closed, leaving indices 502 & 503 as missed outage bars!)
    warmup_k = klines[:502]
    warmup_m = marks[:502]
    t_warmup = int(warmup_k[-1][6]) + 1000

    rest_w = _make_real_rest_client(tmp_config, warmup_k, warmup_m, t_warmup)
    await perform_warmup(tmp_config, rest_w, tmp_store)
    await rest_w.close()

    # Now advance clock by 2 closed 15m candles (502 and 503 closed; 504 still open)
    t_after_outage = int(klines[503][6]) + 5_000
    rest_rec = _make_real_rest_client(tmp_config, klines, marks, t_after_outage)
    market_state = MemoryMarketState(
        market_connected=True,
        public_connected=True,
        last_mark_rx_ms=t_warmup,
        last_book_rx_ms=t_warmup,
    )
    clock = {"now": t_warmup}
    signal_hooks: list[int] = []
    health = HealthCoordinator(
        tmp_config,
        tmp_store,
        rest_rec,
        market_state,
        on_process_candle=lambda c, _m: signal_hooks.append(c.open_time),
        now_fn=lambda: clock["now"],
    )

    assert health.state == SystemState.ISINIYOR
    assert health.new_positions_forbidden is True

    health.enter_live_after_warmup(t_warmup)
    assert health.state == SystemState.CANLI
    assert health.new_positions_forbidden is False

    # Simulate 15 seconds of silence -> must flip to KOPUK and forbid new positions
    clock["now"] = t_warmup + 15_000
    snap_down = await health.evaluate_once()
    assert snap_down.state == SystemState.KOPUK
    assert snap_down.new_positions_forbidden is True
    assert tmp_store.get_open_outage() is not None

    # Streams come back alive -> evaluate_once triggers DOĞRULANIYOR -> backfill -> CANLI
    clock["now"] = t_after_outage
    market_state.last_mark_rx_ms = t_after_outage - 200
    market_state.last_book_rx_ms = t_after_outage - 150
    snap_up = await health.evaluate_once()
    await rest_rec.close()

    assert snap_up.state == SystemState.CANLI
    assert snap_up.new_positions_forbidden is False
    assert snap_up.missing_count == 0
    assert tmp_store.get_open_outage() is None

    # Missed candles 502 and 503 must be backfill and NEVER fire retroactive signals
    for idx in (502, 503):
        ot = int(klines[idx][0])
        c_row = tmp_store.get_candle("candles", "BTCUSDT", "15m", ot)
        assert c_row is not None
        assert c_row.source == CandleSource.BACKFILL
    assert signal_hooks == []

    proc_rows = tmp_store.conn.execute(
        "SELECT signal_allowed FROM processed WHERE open_time IN (?, ?)",
        (int(klines[502][0]), int(klines[503][0])),
    ).fetchall()
    assert [int(r["signal_allowed"]) for r in proc_rows] == [0, 0]


@pytest.mark.asyncio
async def test_cannot_return_to_canli_if_gap_remains(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    klines = binance_real["klines_505"]
    marks = binance_real["mark_klines_505"]
    warmup_k = klines[:502]
    warmup_m = marks[:502]
    t_warmup = int(warmup_k[-1][6]) + 1000

    rest_w = _make_real_rest_client(tmp_config, warmup_k, warmup_m, t_warmup)
    await perform_warmup(tmp_config, rest_w, tmp_store)
    await rest_w.close()

    # Create a dataset with an unfillable hole (missing bar 502, only returning 503)
    gapped_klines = warmup_k + [klines[503]]
    gapped_marks = warmup_m + [marks[503]]
    t_now = int(klines[503][6]) + 5_000
    rest_gapped = _make_real_rest_client(tmp_config, gapped_klines, gapped_marks, t_now)
    market_state = MemoryMarketState(
        market_connected=True,
        public_connected=True,
        last_mark_rx_ms=t_now - 100,
        last_book_rx_ms=t_now - 100,
    )
    health = HealthCoordinator(tmp_config, tmp_store, rest_gapped, market_state)
    health.mark_disconnected("test_gap", t_warmup + 15_000)

    ok = await health.run_verification_and_recovery(t_now)
    await rest_gapped.close()

    assert ok is False
    assert health.state == SystemState.KOPUK
    assert health.new_positions_forbidden is True


def test_audit_conflict_does_not_overwrite_silently(
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    row = binance_real["klines_505"][-2]
    original = CandleRecord.from_rest_row("BTCUSDT", "15m", row, CandleSource.WARMUP)
    tampered_row = list(row)
    tampered_row[4] = "99999.99"  # altered close price
    incoming = CandleRecord.from_rest_row("BTCUSDT", "15m", tampered_row, CandleSource.BACKFILL)

    tmp_store.store_warmup_batch([original], [original])
    tmp_store.store_backfill_batch([incoming], [incoming])

    stored = tmp_store.get_candle("candles", "BTCUSDT", "15m", original.open_time)
    assert stored is not None
    assert stored.close == original.close  # NOT overwritten!
    audits = tmp_store.get_audit_entries()
    assert len(audits) == 2  # candles + mark_candles


@pytest.mark.asyncio
async def test_book_ticker_in_memory_only_and_rate_limit_429(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    market_state = MemoryMarketState()

    async def noop(_c: CandleRecord) -> None:
        return None

    mgr = BinanceStreamManager(tmp_config, market_state, on_closed_kline=noop)
    await mgr.handle_raw_message("public", json.dumps(binance_real["ws_book_ticker"]), rx_ms=1000)
    await mgr.handle_raw_message("market", json.dumps(binance_real["ws_mark_price"]), rx_ms=1000)

    assert market_state.latest_book_ticker is not None
    assert isinstance(market_state.latest_book_ticker.best_bid, Decimal)
    assert market_state.latest_mark_price is not None
    assert isinstance(market_state.latest_mark_price.mark_price, Decimal)
    # bookTicker never writes to SQLite
    assert tmp_store.count_candles("candles", "BTCUSDT", "15m") == 0

    # Verify REST client survives HTTP 429 and retries cleanly
    klines = binance_real["klines_505"][:5]
    marks = binance_real["mark_klines_505"][:5]
    rest = _make_real_rest_client(
        tmp_config,
        klines,
        marks,
        int(binance_real["server_time"]["serverTime"]),
        rate_limit_once=True,
    )
    fetched = await rest.fetch_klines("BTCUSDT", "15m", limit=5, source=CandleSource.BACKFILL)
    await rest.close()
    assert len(fetched) == 5


@pytest.mark.asyncio
async def test_status_cli_mobile_log_and_backup(
    tmp_config: Config,
    tmp_store: CandleStore,
    binance_real: dict[str, Any],
) -> None:
    klines = binance_real["klines_505"]
    marks = binance_real["mark_klines_505"]
    t_now = int(klines[-2][6]) + 1000

    rest = _make_real_rest_client(tmp_config, klines, marks, t_now)
    await perform_warmup(tmp_config, rest, tmp_store)
    await rest.close()

    market_state = MemoryMarketState(
        market_connected=True,
        public_connected=True,
        last_mark_rx_ms=t_now - 200,
        last_book_rx_ms=t_now - 100,
    )
    health = HealthCoordinator(tmp_config, tmp_store, rest, market_state)
    health.enter_live_after_warmup(t_now)
    snap = await health.evaluate_once(now_ms=t_now)

    line = format_mobile_status_line(snap)
    assert "CANLI" in line
    assert "YASAK:HAYIR" in line
    assert "eksik:0" in line

    gz_backup = run_backup(tmp_config)
    assert Path(gz_backup).exists()

    code, status_txt = read_status(tmp_config)
    assert "son_mum:" in status_txt
    assert "eksik_mum: 0" in status_txt
    assert code in (0, 1)  # code=1 only if runtime_state timestamp differs from wall utc_now_ms
