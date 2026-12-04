from __future__ import annotations

import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


INTERVAL_TO_MS: dict[str, int] = {
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
}


def utc_now_ms() -> int:
    return time.time_ns() // 1_000_000


def ms_to_iso_short(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def ms_to_hm_short(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%m-%d %H:%MZ")


def align_candle_open_ms(ts_ms: int, interval_ms: int) -> int:
    return (ts_ms // interval_ms) * interval_ms


def latest_closed_open_ms(server_now_ms: int, interval_ms: int) -> int:
    current_open = align_candle_open_ms(server_now_ms, interval_ms)
    return current_open - interval_ms


@dataclass(frozen=True, slots=True)
class Config:
    symbol: str = "BTCUSDT"
    interval: str = "15m"
    interval_ms: int = 900_000
    rest_base_url: str = "https://fapi.binance.com"
    ws_market_url: str = (
        "wss://fstream.binance.com/market/stream"
        "?streams=btcusdt@kline_15m/btcusdt@markPrice@1s"
    )
    ws_public_url: str = "wss://fstream.binance.com/public/ws/btcusdt@bookTicker"
    db_path: Path = Path("data/faiz_reis.db")
    runtime_state_path: Path = Path("data/runtime_state.json")
    backup_dir: Path = Path("data/backups")
    warmup_candles: int = 500
    rest_max_limit: int = 1500
    rest_timeout_s: float = 10.0
    rest_max_retries: int = 5
    silence_threshold_ms: int = 10_000
    kline_close_grace_ms: int = 30_000
    ws_refresh_interval_s: float = 23 * 3600.0
    ws_ping_interval_s: float = 20.0
    ws_ping_timeout_s: float = 10.0
    backoff_initial_s: float = 1.0
    backoff_max_s: float = 60.0
    health_tick_s: float = 1.0
    log_heartbeat_s: float = 60.0
    disk_warn_percent: int = 85
    backup_retain_days: int = 14

    @classmethod
    def from_env(cls) -> "Config":
        symbol = os.getenv("FAIZ_SYMBOL", "BTCUSDT").upper()
        interval = os.getenv("FAIZ_INTERVAL", "15m")
        if interval not in INTERVAL_TO_MS:
            raise ValueError(f"Desteklenmeyen interval: {interval}")
        interval_ms = INTERVAL_TO_MS[interval]
        sym_l = symbol.lower()

        data_dir = Path(os.getenv("FAIZ_DATA_DIR", "data"))
        db_path = Path(os.getenv("FAIZ_DB_PATH", str(data_dir / "faiz_reis.db")))
        runtime_state_path = Path(
            os.getenv("FAIZ_RUNTIME_STATE_PATH", str(data_dir / "runtime_state.json"))
        )
        backup_dir = Path(os.getenv("FAIZ_BACKUP_DIR", str(data_dir / "backups")))

        warmup_candles = int(os.getenv("FAIZ_WARMUP_CANDLES", "500"))
        if warmup_candles < 500:
            raise ValueError("Isınma en az 500 mum olmalı")

        return cls(
            symbol=symbol,
            interval=interval,
            interval_ms=interval_ms,
            rest_base_url=os.getenv("FAIZ_REST_URL", "https://fapi.binance.com").rstrip("/"),
            ws_market_url=os.getenv(
                "FAIZ_WS_MARKET_URL",
                f"wss://fstream.binance.com/market/stream?streams={sym_l}@kline_{interval}/{sym_l}@markPrice@1s",
            ),
            ws_public_url=os.getenv(
                "FAIZ_WS_PUBLIC_URL",
                f"wss://fstream.binance.com/public/ws/{sym_l}@bookTicker",
            ),
            db_path=db_path,
            runtime_state_path=runtime_state_path,
            backup_dir=backup_dir,
            warmup_candles=warmup_candles,
            silence_threshold_ms=int(os.getenv("FAIZ_SILENCE_MS", "10000")),
            kline_close_grace_ms=int(os.getenv("FAIZ_KLINE_GRACE_MS", "30000")),
            ws_refresh_interval_s=float(os.getenv("FAIZ_WS_REFRESH_S", str(23 * 3600))),
            disk_warn_percent=int(os.getenv("FAIZ_DISK_WARN_PERCENT", "85")),
            backup_retain_days=int(os.getenv("FAIZ_BACKUP_RETAIN_DAYS", "14")),
        )
