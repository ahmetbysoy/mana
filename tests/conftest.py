from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from config import Config
from store import CandleStore

FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "binance_real.json"


@pytest.fixture(scope="session")
def binance_real() -> dict[str, Any]:
    with FIXTURE_PATH.open("r", encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture
def tmp_config(tmp_path: Path) -> Config:
    return Config(
        symbol="BTCUSDT",
        interval="15m",
        interval_ms=900_000,
        db_path=tmp_path / "test_faiz_reis.db",
        runtime_state_path=tmp_path / "runtime_state.json",
        backup_dir=tmp_path / "backups",
        warmup_candles=500,
        silence_threshold_ms=10_000,
        kline_close_grace_ms=30_000,
        backoff_initial_s=0.01,
        backoff_max_s=0.05,
        log_heartbeat_s=60.0,
    )


@pytest.fixture
def tmp_store(tmp_config: Config) -> CandleStore:
    store = CandleStore(tmp_config.db_path)
    try:
        yield store
    finally:
        store.close()
