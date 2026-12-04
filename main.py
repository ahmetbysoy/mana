from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import json
import logging
import os
import shutil
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from config import Config, latest_closed_open_ms, ms_to_iso_short, utc_now_ms
from health import HealthCoordinator, format_mobile_status_line
from models import SystemState
from recovery import perform_warmup, recover_gaps
from rest import BinanceRestClient
from store import CandleStore
from streams import BinanceStreamManager, MemoryMarketState


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)sZ | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stdout,
    )
    logging.Formatter.converter = time.gmtime
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)


logger = logging.getLogger("faiz_reis.main")


async def run_service(config: Config) -> None:
    store = CandleStore(config.db_path)
    rest = BinanceRestClient(config)
    market_state = MemoryMarketState()
    health = HealthCoordinator(config=config, store=store, rest=rest, market_state=market_state)

    async def on_closed_kline(candle) -> None:  # type: ignore[no-untyped-def]
        await health.handle_closed_kline(candle)

    async def on_disconnect(stream_name: str, reason: str) -> None:
        health.mark_disconnected(f"{stream_name}:{reason}")

    async def on_connect(stream_name: str, _detail: str) -> None:
        logger.info("Hat aktif=%s", stream_name)

    streams = BinanceStreamManager(
        config=config,
        market_state=market_state,
        on_closed_kline=on_closed_kline,
        on_disconnect=on_disconnect,
        on_connect=on_connect,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    try:
        health.enter_warmup()
        logger.info("Faz 1 basliyor sembol=%s aralik=%s", config.symbol, config.interval)

        while not stop_event.is_set():
            try:
                await perform_warmup(config, rest, store)
                break
            except Exception as exc:
                logger.warning("Isinma hatasi=%s, 5sn sonra tekrar", exc)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass

        if stop_event.is_set():
            return

        streams.start()

        # Wait until both streams connect and emit initial heartbeats before going CANLI
        while not stop_event.is_set():
            now_ms = utc_now_ms()
            if (
                market_state.market_connected
                and market_state.public_connected
                and market_state.last_mark_rx_ms is not None
                and market_state.last_book_rx_ms is not None
            ):
                ok = await health.run_verification_and_recovery(now_ms)
                if ok:
                    break
            await health.evaluate_once(now_ms)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=config.health_tick_s)
            except asyncio.TimeoutError:
                pass

        while not stop_event.is_set():
            await health.evaluate_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=config.health_tick_s)
            except asyncio.TimeoutError:
                pass
    finally:
        await streams.stop()
        await rest.close()
        store.close()
        logger.info("Servis temiz kapandi")


def read_status(config: Config) -> tuple[int, str]:
    now_ms = utc_now_ms()
    if not config.db_path.exists():
        return 2, f"HATA | Veritabani bulunamadi: {config.db_path}"

    store = CandleStore(config.db_path)
    try:
        latest = store.get_latest_candle("candles", config.symbol, config.interval)
        expected_open = latest_closed_open_ms(now_ms, config.interval_ms)
        missing = store.count_missing_candles(
            config.symbol,
            config.interval,
            config.interval_ms,
            expected_latest_open_time=expected_open,
        )
        outage = store.get_open_outage()
        live_start = store.get_live_start()
    finally:
        store.close()

    runtime_data: dict[str, object] = {}
    stale_daemon = True
    if config.runtime_state_path.exists():
        try:
            runtime_data = json.loads(config.runtime_state_path.read_text(encoding="utf-8"))
            updated_at = int(runtime_data.get("updated_at_ms", 0))  # type: ignore[arg-type]
            stale_daemon = (now_ms - updated_at) > max(config.silence_threshold_ms, 5000)
        except Exception:
            stale_daemon = True

    state_str = str(runtime_data.get("state", SystemState.KOPUK.value))
    if stale_daemon:
        state_str = SystemState.KOPUK.value

    yasak = "EVET" if state_str != SystemState.CANLI.value else "HAYIR"
    last_mark_rx = runtime_data.get("last_mark_rx_ms")
    last_book_rx = runtime_data.get("last_book_rx_ms")
    mp_age = f"{(now_ms - int(last_mark_rx)) / 1000:.1f}s" if isinstance(last_mark_rx, int) else "-"
    bt_age = f"{(now_ms - int(last_book_rx)) / 1000:.1f}s" if isinstance(last_book_rx, int) else "-"

    son_mum = (
        f"{ms_to_iso_short(latest.open_time)} close={latest.close} src={latest.source.value}"
        if latest
        else "YOK"
    )
    acik_kesinti = (
        f"#{outage.id} {outage.reason} ({ms_to_iso_short(outage.started_at_ms)})"
        if outage
        else "YOK"
    )
    live_start_txt = ms_to_iso_short(live_start) if live_start else "YOK"

    lines = [
        f"durum: {state_str} | yeni_pozisyon_yasak: {yasak}" + (" (DAEMON DURMUS/ESKI)" if stale_daemon else ""),
        f"son_mum: {son_mum}",
        f"son_mesaj_yasi: markPrice={mp_age} | bookTicker={bt_age}",
        f"acik_kesinti: {acik_kesinti}",
        f"eksik_mum: {missing} | live_start: {live_start_txt}",
    ]
    exit_code = 0 if state_str == SystemState.CANLI.value and not stale_daemon and missing == 0 else 1
    return exit_code, "\n".join(lines)


def run_backup(config: Config) -> Path:
    if not config.db_path.exists():
        raise FileNotFoundError(f"DB bulunamadi: {config.db_path}")
    config.backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    raw_dest = config.backup_dir / f"faiz_reis_{stamp}.db"
    gz_dest = config.backup_dir / f"faiz_reis_{stamp}.db.gz"

    store = CandleStore(config.db_path)
    try:
        store.backup_to(raw_dest)
    finally:
        store.close()

    with raw_dest.open("rb") as f_in, gzip.open(gz_dest, "wb") as f_out:
        shutil.copyfileobj(f_in, f_out)
    raw_dest.unlink(missing_ok=True)

    cutoff_s = time.time() - (config.backup_retain_days * 86400)
    for old_file in config.backup_dir.glob("faiz_reis_*.db.gz"):
        if old_file.stat().st_mtime < cutoff_s:
            old_file.unlink(missing_ok=True)

    usage = shutil.disk_usage(config.db_path.parent)
    used_pct = int((usage.used / usage.total) * 100)
    logger.info("Yedek alindi=%s disk_kullanim=%%%s", gz_dest, used_pct)
    if used_pct >= config.disk_warn_percent:
        logger.warning("DISK DOLULUK UYARISI %%%s >= %%%s", used_pct, config.disk_warn_percent)
    return gz_dest


async def run_probe(config: Config, seconds: int) -> int:
    rest = BinanceRestClient(config)
    market_state = MemoryMarketState()
    kline_msgs = 0
    mark_msgs = 0
    book_msgs = 0
    disconnects = 0

    async def on_closed_kline(_candle) -> None:  # type: ignore[no-untyped-def]
        return None

    async def on_disconnect(name: str, reason: str) -> None:
        nonlocal disconnects
        disconnects += 1
        logger.warning("PROBE kopma hat=%s sebep=%s", name, reason)

    try:
        srv_time = await rest.get_server_time_ms()
        kl = await rest.fetch_klines(config.symbol, config.interval, limit=2, source="warmup")  # type: ignore[arg-type]
        mk = await rest.fetch_mark_price_klines(config.symbol, config.interval, limit=2, source="warmup")  # type: ignore[arg-type]
        logger.info(
            "PROBE REST OK srv_time=%s klines=%s mark=%s",
            srv_time,
            len(kl),
            len(mk),
        )
    finally:
        await rest.close()

    streams = BinanceStreamManager(
        config=config,
        market_state=market_state,
        on_closed_kline=on_closed_kline,
        on_disconnect=on_disconnect,
    )
    # Count raw messages by wrapping handle_raw_message
    orig_handler = streams.handle_raw_message

    async def counting_handler(stream_name: str, raw: str, rx_ms: int | None = None) -> None:
        nonlocal kline_msgs, mark_msgs, book_msgs
        await orig_handler(stream_name, raw, rx_ms)
        if '"kline"' in raw:
            kline_msgs += 1
        elif '"markPriceUpdate"' in raw:
            mark_msgs += 1
        elif '"bookTicker"' in raw:
            book_msgs += 1

    streams.handle_raw_message = counting_handler  # type: ignore[method-assign]
    streams.start()
    start_t = time.monotonic()
    try:
        while time.monotonic() - start_t < seconds:
            await asyncio.sleep(min(10.0, max(0.5, seconds - (time.monotonic() - start_t))))
            logger.info(
                "PROBE t=%.0fs/%ss kline=%s mark=%s book=%s kopma=%s",
                time.monotonic() - start_t,
                seconds,
                kline_msgs,
                mark_msgs,
                book_msgs,
                disconnects,
            )
    finally:
        await streams.stop()

    ok = kline_msgs > 0 and mark_msgs > 0 and book_msgs > 0 and disconnects == 0
    logger.info("PROBE BITTI sonuc=%s", "GECTI" if ok else "SORUNLU")
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="FAİZ REİS - Faz 1 Canlı Veri Omurgası")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("run", help="7/24 canlı veri toplayıcıyı başlat")
    sub.add_parser("status", help="Anlık sistem ve veri sağlığı durumunu göster")
    sub.add_parser("backup", help="Online SQLite WAL yedeği al ve eski yedekleri temizle")
    probe_p = sub.add_parser("probe", help="Görev 0 VPS Binance erişim ve akış testi")
    probe_p.add_argument("--seconds", type=int, default=15, help="Test süresi (saniye, 1 saat için 3600)")
    parser.add_argument("--log-level", default=os.getenv("FAIZ_LOG_LEVEL", "INFO"))

    args = parser.parse_args()
    cmd = args.command or "run"
    config = Config.from_env()

    if cmd == "status":
        code, output = read_status(config)
        print(output)
        return code

    setup_logging(args.log_level)

    if cmd == "backup":
        run_backup(config)
        return 0

    if cmd == "probe":
        return asyncio.run(run_probe(config, args.seconds))

    asyncio.run(run_service(config))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
