from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from domain.entities.trade_event import TradeEvent


class FinnhubMessageParser:
    """Parses Finnhub WebSocket payloads into normalized trade events."""

    @staticmethod
    def _parse_volume(raw_volume: Any) -> int | float:
        parsed = float(raw_volume)
        if parsed.is_integer():
            return int(parsed)
        return parsed

    @classmethod
    def parse_with_errors(
        cls, message: dict[str, Any]
    ) -> tuple[list[TradeEvent], list[tuple[str, str]]]:
        if message.get("type") != "trade":
            return [], []

        raw_data = message.get("data")
        if not isinstance(raw_data, list):
            return [], [(json.dumps(message, default=str), "MALFORMED_TRADE_SCHEMA: data is not a list")]

        events: list[TradeEvent] = []
        errors: list[tuple[str, str]] = []
        for item in raw_data:
            if not isinstance(item, dict):
                errors.append((json.dumps(item, default=str), "MALFORMED_TRADE_ITEM: item is not an object"))
                continue

            symbol = item.get("s")
            price = item.get("p")
            volume = item.get("v")
            timestamp = item.get("t")

            if symbol is None or price is None or volume is None or timestamp is None:
                errors.append((json.dumps(item, default=str), "MISSING_REQUIRED_FIELDS"))
                continue

            try:
                parsed_price = Decimal(str(price))
                if not parsed_price.is_finite():
                    raise ValueError("Non-finite price")
                parsed_volume = cls._parse_volume(volume)
                trade_timestamp = datetime.fromtimestamp(float(timestamp) / 1000, tz=timezone.utc)
            except (ValueError, TypeError, InvalidOperation, OverflowError) as exc:
                errors.append((json.dumps(item, default=str), f"PARSE_ERROR: {exc}"))
                continue

            events.append(
                TradeEvent(
                    symbol=str(symbol),
                    price=parsed_price,
                    volume=parsed_volume,
                    trade_timestamp=trade_timestamp,
                    ingestion_timestamp=datetime.now(tz=timezone.utc),
                    source="finnhub",
                )
            )
        return events, errors

    @classmethod
    def parse(cls, message: dict[str, Any]) -> list[TradeEvent]:
        events, _ = cls.parse_with_errors(message)
        return events
