from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any


class SystemState(StrEnum):
    ISINIYOR = "ISINIYOR"
    CANLI = "CANLI"
    KOPUK = "KOPUK"
    DOGRULANIYOR = "DOĞRULANIYOR"


class CandleSource(StrEnum):
    WARMUP = "warmup"
    LIVE = "live"
    BACKFILL = "backfill"


def parse_decimal(value: Any, field_name: str = "value") -> Decimal:
    if isinstance(value, bool):
        raise TypeError(f"{field_name}: bool yerine metin veya Decimal bekleniyor")
    if isinstance(value, float):
        raise TypeError(f"{field_name}: float yasak, Decimal veya metin kullan")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        try:
            d = Decimal(str(value).strip())
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(f"{field_name}: geçersiz ondalık değer: {value!r}") from exc
        if not d.is_finite():
            raise ValueError(f"{field_name}: sonlu olmayan Decimal yasak: {value!r}")
        return d
    raise TypeError(f"{field_name}: desteklenmeyen tip {type(value).__name__}")


def decimal_to_text(value: Decimal) -> str:
    return format(value, "f")


@dataclass(frozen=True, slots=True)
class CandleRecord:
    symbol: str
    interval: str
    open_time: int
    close_time: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    quote_volume: Decimal
    trade_count: int
    source: CandleSource

    @classmethod
    def from_rest_row(
        cls,
        symbol: str,
        interval: str,
        row: list[Any],
        source: CandleSource,
    ) -> "CandleRecord":
        if len(row) < 9:
            raise ValueError(f"Eksik Binance kline satırı: {row!r}")
        return cls(
            symbol=symbol.upper(),
            interval=interval,
            open_time=int(row[0]),
            open=parse_decimal(row[1], "open"),
            high=parse_decimal(row[2], "high"),
            low=parse_decimal(row[3], "low"),
            close=parse_decimal(row[4], "close"),
            volume=parse_decimal(row[5], "volume"),
            close_time=int(row[6]),
            quote_volume=parse_decimal(row[7], "quote_volume"),
            trade_count=int(row[8]),
            source=source,
        )

    @classmethod
    def from_ws_kline_event(
        cls,
        payload: dict[str, Any],
        source: CandleSource = CandleSource.LIVE,
    ) -> "CandleRecord":
        data = payload.get("data", payload)
        if data.get("e") != "kline":
            raise ValueError(f"Beklenmeyen event tipi: {data.get('e')!r}")
        k = data["k"]
        if k.get("x") is not True:
            raise ValueError(f"Kapanmamış mum reddedildi: open_time={k.get('t')}, x={k.get('x')!r}")
        return cls(
            symbol=str(k["s"]).upper(),
            interval=str(k["i"]),
            open_time=int(k["t"]),
            close_time=int(k["T"]),
            open=parse_decimal(k["o"], "open"),
            high=parse_decimal(k["h"], "high"),
            low=parse_decimal(k["l"], "low"),
            close=parse_decimal(k["c"], "close"),
            volume=parse_decimal(k["v"], "volume"),
            quote_volume=parse_decimal(k["q"], "quote_volume"),
            trade_count=int(k["n"]),
            source=source,
        )

    def content_equals(self, other: "CandleRecord") -> bool:
        return (
            self.symbol == other.symbol
            and self.interval == other.interval
            and self.open_time == other.open_time
            and self.close_time == other.close_time
            and self.open == other.open
            and self.high == other.high
            and self.low == other.low
            and self.close == other.close
            and self.volume == other.volume
            and self.quote_volume == other.quote_volume
            and self.trade_count == other.trade_count
        )

    def to_payload_json(self) -> str:
        return json.dumps(
            {
                "symbol": self.symbol,
                "interval": self.interval,
                "open_time": self.open_time,
                "close_time": self.close_time,
                "open": decimal_to_text(self.open),
                "high": decimal_to_text(self.high),
                "low": decimal_to_text(self.low),
                "close": decimal_to_text(self.close),
                "volume": decimal_to_text(self.volume),
                "quote_volume": decimal_to_text(self.quote_volume),
                "trade_count": self.trade_count,
                "source": self.source.value,
            },
            sort_keys=True,
        )


@dataclass(frozen=True, slots=True)
class BookTickerSnapshot:
    symbol: str
    best_bid: Decimal
    best_bid_qty: Decimal
    best_ask: Decimal
    best_ask_qty: Decimal
    event_time_ms: int
    transaction_time_ms: int
    received_at_ms: int

    @classmethod
    def from_ws_event(cls, payload: dict[str, Any], received_at_ms: int) -> "BookTickerSnapshot":
        data = payload.get("data", payload)
        if data.get("e") != "bookTicker":
            raise ValueError(f"Beklenmeyen bookTicker eventi: {data.get('e')!r}")
        return cls(
            symbol=str(data["s"]).upper(),
            best_bid=parse_decimal(data["b"], "best_bid"),
            best_bid_qty=parse_decimal(data["B"], "best_bid_qty"),
            best_ask=parse_decimal(data["a"], "best_ask"),
            best_ask_qty=parse_decimal(data["A"], "best_ask_qty"),
            event_time_ms=int(data["E"]),
            transaction_time_ms=int(data["T"]),
            received_at_ms=received_at_ms,
        )


@dataclass(frozen=True, slots=True)
class MarkPriceSnapshot:
    symbol: str
    mark_price: Decimal
    index_price: Decimal
    funding_rate: Decimal
    next_funding_time_ms: int
    event_time_ms: int
    received_at_ms: int

    @classmethod
    def from_ws_event(cls, payload: dict[str, Any], received_at_ms: int) -> "MarkPriceSnapshot":
        data = payload.get("data", payload)
        if data.get("e") != "markPriceUpdate":
            raise ValueError(f"Beklenmeyen markPrice eventi: {data.get('e')!r}")
        return cls(
            symbol=str(data["s"]).upper(),
            mark_price=parse_decimal(data["p"], "mark_price"),
            index_price=parse_decimal(data["i"], "index_price"),
            funding_rate=parse_decimal(data["r"], "funding_rate"),
            next_funding_time_ms=int(data["T"]),
            event_time_ms=int(data["E"]),
            received_at_ms=received_at_ms,
        )


@dataclass(frozen=True, slots=True)
class OutageRecord:
    id: int
    started_at_ms: int
    ended_at_ms: int | None
    reason: str
    recovery_result: str | None
