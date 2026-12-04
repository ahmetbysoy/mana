from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Callable, Literal

from config import utc_now_ms
from models import (
    CandleRecord,
    CandleSource,
    OutageRecord,
    decimal_to_text,
    parse_decimal,
)

TableName = Literal["candles", "mark_candles"]

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS candles (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time INTEGER NOT NULL,
    open TEXT NOT NULL,
    high TEXT NOT NULL,
    low TEXT NOT NULL,
    close TEXT NOT NULL,
    volume TEXT NOT NULL,
    quote_volume TEXT NOT NULL,
    trade_count INTEGER NOT NULL,
    close_time INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('warmup', 'live', 'backfill')),
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, interval, open_time)
);

CREATE TABLE IF NOT EXISTS mark_candles (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time INTEGER NOT NULL,
    open TEXT NOT NULL,
    high TEXT NOT NULL,
    low TEXT NOT NULL,
    close TEXT NOT NULL,
    volume TEXT NOT NULL,
    quote_volume TEXT NOT NULL,
    trade_count INTEGER NOT NULL,
    close_time INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('warmup', 'live', 'backfill')),
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, interval, open_time)
);

CREATE TABLE IF NOT EXISTS processed (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time INTEGER NOT NULL,
    candle_source TEXT NOT NULL,
    mark_source TEXT NOT NULL,
    signal_allowed INTEGER NOT NULL CHECK (signal_allowed IN (0, 1)),
    processed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, interval, open_time)
);

CREATE TABLE IF NOT EXISTS outages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at_ms INTEGER NOT NULL,
    ended_at_ms INTEGER NULL,
    reason TEXT NOT NULL,
    recovery_result TEXT NULL
);

CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time INTEGER NOT NULL,
    existing_payload TEXT NOT NULL,
    incoming_payload TEXT NOT NULL,
    incoming_source TEXT NOT NULL,
    detected_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outages_open ON outages (ended_at_ms) WHERE ended_at_ms IS NULL;
CREATE INDEX IF NOT EXISTS idx_audit_lookup ON audit (table_name, symbol, interval, open_time);
"""


class CandleStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(
            str(self.db_path),
            isolation_level=None,
            check_same_thread=False,
        )
        self.conn.row_factory = sqlite3.Row
        self._init_pragmas_and_schema()

    def _init_pragmas_and_schema(self) -> None:
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=FULL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self.conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        self.conn.close()

    def _row_to_candle(self, row: sqlite3.Row) -> CandleRecord:
        return CandleRecord(
            symbol=row["symbol"],
            interval=row["interval"],
            open_time=int(row["open_time"]),
            close_time=int(row["close_time"]),
            open=parse_decimal(row["open"], "open"),
            high=parse_decimal(row["high"], "high"),
            low=parse_decimal(row["low"], "low"),
            close=parse_decimal(row["close"], "close"),
            volume=parse_decimal(row["volume"], "volume"),
            quote_volume=parse_decimal(row["quote_volume"], "quote_volume"),
            trade_count=int(row["trade_count"]),
            source=CandleSource(row["source"]),
        )

    def _upsert_candle_in_tx(
        self,
        table: TableName,
        candle: CandleRecord,
        now_ms: int,
    ) -> Literal["inserted", "duplicate_identical", "audit_conflict"]:
        if table not in ("candles", "mark_candles"):
            raise ValueError(f"Geçersiz tablo: {table}")

        existing_row = self.conn.execute(
            f"""
            SELECT symbol, interval, open_time, open, high, low, close,
                   volume, quote_volume, trade_count, close_time, source
            FROM {table}
            WHERE symbol = ? AND interval = ? AND open_time = ?
            """,
            (candle.symbol, candle.interval, candle.open_time),
        ).fetchone()

        if existing_row is None:
            self.conn.execute(
                f"""
                INSERT INTO {table} (
                    symbol, interval, open_time, open, high, low, close,
                    volume, quote_volume, trade_count, close_time, source, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    candle.symbol,
                    candle.interval,
                    candle.open_time,
                    decimal_to_text(candle.open),
                    decimal_to_text(candle.high),
                    decimal_to_text(candle.low),
                    decimal_to_text(candle.close),
                    decimal_to_text(candle.volume),
                    decimal_to_text(candle.quote_volume),
                    candle.trade_count,
                    candle.close_time,
                    candle.source.value,
                    now_ms,
                ),
            )
            return "inserted"

        existing = self._row_to_candle(existing_row)
        if existing.content_equals(candle):
            return "duplicate_identical"

        self.conn.execute(
            """
            INSERT INTO audit (
                table_name, symbol, interval, open_time,
                existing_payload, incoming_payload, incoming_source, detected_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                table,
                candle.symbol,
                candle.interval,
                candle.open_time,
                existing.to_payload_json(),
                candle.to_payload_json(),
                candle.source.value,
                now_ms,
            ),
        )
        return "audit_conflict"

    def store_warmup_batch(
        self,
        candles: list[CandleRecord],
        mark_candles: list[CandleRecord],
        now_ms: int | None = None,
    ) -> tuple[int, int]:
        ts = now_ms if now_ms is not None else utc_now_ms()
        for c in candles:
            if c.source != CandleSource.WARMUP:
                raise ValueError("Isınma mumları sadece source=warmup olabilir")
        for m in mark_candles:
            if m.source != CandleSource.WARMUP:
                raise ValueError("Isınma mark mumları sadece source=warmup olabilir")

        inserted_c = 0
        inserted_m = 0
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            for c in candles:
                if self._upsert_candle_in_tx("candles", c, ts) == "inserted":
                    inserted_c += 1
            for m in mark_candles:
                if self._upsert_candle_in_tx("mark_candles", m, ts) == "inserted":
                    inserted_m += 1
            self.conn.execute("COMMIT;")
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise
        return inserted_c, inserted_m

    def store_backfill_batch(
        self,
        candles: list[CandleRecord],
        mark_candles: list[CandleRecord],
        now_ms: int | None = None,
    ) -> tuple[int, int]:
        ts = now_ms if now_ms is not None else utc_now_ms()
        for c in candles:
            if c.source != CandleSource.BACKFILL:
                raise ValueError("Kurtarma mumları sadece source=backfill olabilir")
        for m in mark_candles:
            if m.source != CandleSource.BACKFILL:
                raise ValueError("Kurtarma mark mumları sadece source=backfill olabilir")

        inserted_c = 0
        inserted_m = 0
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            for c in candles:
                if self._upsert_candle_in_tx("candles", c, ts) == "inserted":
                    inserted_c += 1
            for m in mark_candles:
                if self._upsert_candle_in_tx("mark_candles", m, ts) == "inserted":
                    inserted_m += 1

            # Mark complete backfill pairs in processed with signal_allowed=0
            # so they are never processed retroactively or duplicated later.
            keys = {(c.symbol, c.interval, c.open_time) for c in candles} | {
                (m.symbol, m.interval, m.open_time) for m in mark_candles
            }
            for symbol, interval, open_time in sorted(keys):
                c_row = self._get_candle_in_tx("candles", symbol, interval, open_time)
                m_row = self._get_candle_in_tx("mark_candles", symbol, interval, open_time)
                if c_row is not None and m_row is not None:
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO processed (
                            symbol, interval, open_time, candle_source, mark_source,
                            signal_allowed, processed_at_ms
                        ) VALUES (?, ?, ?, ?, ?, 0, ?)
                        """,
                        (
                            symbol,
                            interval,
                            open_time,
                            c_row.source.value,
                            m_row.source.value,
                            ts,
                        ),
                    )
            self.conn.execute("COMMIT;")
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise
        return inserted_c, inserted_m

    def _get_candle_in_tx(
        self,
        table: TableName,
        symbol: str,
        interval: str,
        open_time: int,
    ) -> CandleRecord | None:
        row = self.conn.execute(
            f"""
            SELECT symbol, interval, open_time, open, high, low, close,
                   volume, quote_volume, trade_count, close_time, source
            FROM {table}
            WHERE symbol = ? AND interval = ? AND open_time = ?
            """,
            (symbol, interval, open_time),
        ).fetchone()
        return self._row_to_candle(row) if row is not None else None

    def commit_candle_and_process(
        self,
        candle: CandleRecord | None = None,
        mark_candle: CandleRecord | None = None,
        on_process: Callable[[CandleRecord, CandleRecord], None] | None = None,
        now_ms: int | None = None,
    ) -> Literal["processed", "skipped_warmup", "already_processed", "waiting_pair"]:
        if candle is None and mark_candle is None:
            raise ValueError("En az bir mum veya mark_mum verilmeli")

        ref = candle or mark_candle
        assert ref is not None
        ts = now_ms if now_ms is not None else utc_now_ms()

        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            if candle is not None:
                self._upsert_candle_in_tx("candles", candle, ts)
            if mark_candle is not None:
                self._upsert_candle_in_tx("mark_candles", mark_candle, ts)

            stored_c = self._get_candle_in_tx("candles", ref.symbol, ref.interval, ref.open_time)
            stored_m = self._get_candle_in_tx("mark_candles", ref.symbol, ref.interval, ref.open_time)
            if stored_c is None or stored_m is None:
                self.conn.execute("COMMIT;")
                return "waiting_pair"

            if stored_c.source == CandleSource.WARMUP or stored_m.source == CandleSource.WARMUP:
                self.conn.execute("COMMIT;")
                return "skipped_warmup"

            already = self.conn.execute(
                """
                SELECT 1 FROM processed
                WHERE symbol = ? AND interval = ? AND open_time = ?
                """,
                (ref.symbol, ref.interval, ref.open_time),
            ).fetchone()
            if already is not None:
                self.conn.execute("COMMIT;")
                return "already_processed"

            signal_allowed = (
                1
                if (
                    stored_c.source == CandleSource.LIVE
                    and stored_m.source == CandleSource.LIVE
                )
                else 0
            )

            if signal_allowed == 1 and on_process is not None:
                on_process(stored_c, stored_m)

            self.conn.execute(
                """
                INSERT INTO processed (
                    symbol, interval, open_time, candle_source, mark_source,
                    signal_allowed, processed_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ref.symbol,
                    ref.interval,
                    ref.open_time,
                    stored_c.source.value,
                    stored_m.source.value,
                    signal_allowed,
                    ts,
                ),
            )
            self.conn.execute("COMMIT;")
            return "processed"
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def set_live_start_once(self, ts_ms: int) -> int:
        now = utc_now_ms()
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            self.conn.execute(
                """
                INSERT OR IGNORE INTO meta (key, value, updated_at_ms)
                VALUES ('live_start', ?, ?)
                """,
                (str(ts_ms), now),
            )
            row = self.conn.execute(
                "SELECT value FROM meta WHERE key = 'live_start'"
            ).fetchone()
            self.conn.execute("COMMIT;")
            assert row is not None
            return int(row["value"])
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def get_live_start(self) -> int | None:
        row = self.conn.execute(
            "SELECT value FROM meta WHERE key = 'live_start'"
        ).fetchone()
        return int(row["value"]) if row is not None else None

    def get_latest_candle(
        self,
        table: TableName,
        symbol: str,
        interval: str,
    ) -> CandleRecord | None:
        if table not in ("candles", "mark_candles"):
            raise ValueError(f"Geçersiz tablo: {table}")
        row = self.conn.execute(
            f"""
            SELECT symbol, interval, open_time, open, high, low, close,
                   volume, quote_volume, trade_count, close_time, source
            FROM {table}
            WHERE symbol = ? AND interval = ?
            ORDER BY open_time DESC
            LIMIT 1
            """,
            (symbol, interval),
        ).fetchone()
        return self._row_to_candle(row) if row is not None else None

    def get_candle(
        self,
        table: TableName,
        symbol: str,
        interval: str,
        open_time: int,
    ) -> CandleRecord | None:
        if table not in ("candles", "mark_candles"):
            raise ValueError(f"Geçersiz tablo: {table}")
        return self._get_candle_in_tx(table, symbol, interval, open_time)

    def count_candles(self, table: TableName, symbol: str, interval: str) -> int:
        if table not in ("candles", "mark_candles"):
            raise ValueError(f"Geçersiz tablo: {table}")
        row = self.conn.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE symbol = ? AND interval = ?",
            (symbol, interval),
        ).fetchone()
        return int(row["cnt"]) if row is not None else 0

    def count_processed(self, symbol: str, interval: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS cnt FROM processed WHERE symbol = ? AND interval = ?",
            (symbol, interval),
        ).fetchone()
        return int(row["cnt"]) if row is not None else 0

    def find_gaps(
        self,
        table: TableName,
        symbol: str,
        interval: str,
        interval_ms: int,
        min_open_time: int | None = None,
    ) -> list[tuple[int, int]]:
        if table not in ("candles", "mark_candles"):
            raise ValueError(f"Geçersiz tablo: {table}")
        if min_open_time is not None:
            rows = self.conn.execute(
                f"""
                SELECT open_time FROM {table}
                WHERE symbol = ? AND interval = ? AND open_time >= ?
                ORDER BY open_time ASC
                """,
                (symbol, interval, min_open_time),
            ).fetchall()
        else:
            rows = self.conn.execute(
                f"""
                SELECT open_time FROM {table}
                WHERE symbol = ? AND interval = ?
                ORDER BY open_time ASC
                """,
                (symbol, interval),
            ).fetchall()

        gaps: list[tuple[int, int]] = []
        if len(rows) < 2:
            return gaps
        prev = int(rows[0]["open_time"])
        for row in rows[1:]:
            curr = int(row["open_time"])
            if curr - prev != interval_ms:
                gaps.append((prev + interval_ms, curr))
            prev = curr
        return gaps

    def count_missing_candles(
        self,
        symbol: str,
        interval: str,
        interval_ms: int,
        expected_latest_open_time: int | None = None,
    ) -> int:
        missing = 0
        for table in ("candles", "mark_candles"):
            t_name: TableName = table  # type: ignore[assignment]
            for gap_start, gap_next in self.find_gaps(t_name, symbol, interval, interval_ms):
                missing += max(0, (gap_next - gap_start) // interval_ms)
            if expected_latest_open_time is not None:
                latest = self.get_latest_candle(t_name, symbol, interval)
                if latest is not None and expected_latest_open_time > latest.open_time:
                    missing += (expected_latest_open_time - latest.open_time) // interval_ms
        return missing

    def open_outage(self, started_at_ms: int, reason: str) -> int:
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            existing = self.conn.execute(
                "SELECT id FROM outages WHERE ended_at_ms IS NULL ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if existing is not None:
                self.conn.execute("COMMIT;")
                return int(existing["id"])
            cur = self.conn.execute(
                """
                INSERT INTO outages (started_at_ms, ended_at_ms, reason, recovery_result)
                VALUES (?, NULL, ?, 'OPEN')
                """,
                (started_at_ms, reason),
            )
            self.conn.execute("COMMIT;")
            assert cur.lastrowid is not None
            return int(cur.lastrowid)
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def close_open_outages(self, ended_at_ms: int, recovery_result: str = "RECOVERED") -> int:
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = self.conn.execute(
                """
                UPDATE outages
                SET ended_at_ms = ?, recovery_result = ?
                WHERE ended_at_ms IS NULL
                """,
                (ended_at_ms, recovery_result),
            )
            self.conn.execute("COMMIT;")
            return cur.rowcount
        except Exception:
            self.conn.execute("ROLLBACK;")
            raise

    def get_open_outage(self) -> OutageRecord | None:
        row = self.conn.execute(
            """
            SELECT id, started_at_ms, ended_at_ms, reason, recovery_result
            FROM outages
            WHERE ended_at_ms IS NULL
            ORDER BY id DESC
            LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        return OutageRecord(
            id=int(row["id"]),
            started_at_ms=int(row["started_at_ms"]),
            ended_at_ms=int(row["ended_at_ms"]) if row["ended_at_ms"] is not None else None,
            reason=str(row["reason"]),
            recovery_result=row["recovery_result"],
        )

    def get_audit_entries(self, limit: int = 100) -> list[dict[str, object]]:
        rows = self.conn.execute(
            """
            SELECT id, table_name, symbol, interval, open_time,
                   existing_payload, incoming_payload, incoming_source, detected_at_ms
            FROM audit
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [
            {
                "id": int(r["id"]),
                "table_name": r["table_name"],
                "symbol": r["symbol"],
                "interval": r["interval"],
                "open_time": int(r["open_time"]),
                "existing_payload": json.loads(r["existing_payload"]),
                "incoming_payload": json.loads(r["incoming_payload"]),
                "incoming_source": r["incoming_source"],
                "detected_at_ms": int(r["detected_at_ms"]),
            }
            for r in rows
        ]

    def backup_to(self, dest_path: Path) -> Path:
        dest = Path(dest_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dst_conn = sqlite3.connect(str(dest))
        try:
            self.conn.backup(dst_conn)
        finally:
            dst_conn.close()
        return dest
