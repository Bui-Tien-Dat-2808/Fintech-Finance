from infrastructure.finnhub.message_parser import FinnhubMessageParser


def test_finnhub_message_parser_parses_trade_events() -> None:
    payload = {
        "type": "trade",
        "data": [{"s": "AAPL", "p": 189.42, "v": 10, "t": 1715000000000}],
    }

    events = FinnhubMessageParser.parse(payload)

    assert len(events) == 1
    assert events[0].symbol == "AAPL"
    assert str(events[0].price) == "189.42"
    assert events[0].volume == 10


def test_finnhub_parser_preserves_fractional_crypto_volume() -> None:
    payload = {
        "type": "trade",
        "data": [{"s": "BINANCE:BTCUSDT", "p": 84250.5, "v": 0.0045, "t": 1715000000000}],
    }

    events, errors = FinnhubMessageParser.parse_with_errors(payload)

    assert len(errors) == 0
    assert len(events) == 1
    assert events[0].symbol == "BINANCE:BTCUSDT"
    assert events[0].volume == 0.0045


def test_finnhub_parser_routes_malformed_items_in_mixed_batch() -> None:
    payload = {
        "type": "trade",
        "data": [
            {"s": "AAPL", "p": 189.42, "v": 10, "t": 1715000000000},
            {"s": "MSFT", "p": "not-a-number", "v": 5, "t": 1715000000000},
            {"s": "GOOGL", "p": 175.0},
        ],
    }

    events, errors = FinnhubMessageParser.parse_with_errors(payload)

    assert len(events) == 1
    assert events[0].symbol == "AAPL"
    assert len(errors) == 2
    assert "PARSE_ERROR" in errors[0][1]
    assert errors[1][1] == "MISSING_REQUIRED_FIELDS"
