#!/usr/bin/env python3
"""Unit tests for scripts/download_deribit_trades.py using synthetic HTTP fixtures."""

import datetime
from pathlib import Path
import sys
import tempfile
import unittest

import httpx
import pyarrow.parquet as pq

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import download_deribit_trades as downloader  # noqa: E402


class DownloadDeribitTradesTest(unittest.TestCase):
    def test_symbol_normalization(self) -> None:
        self.assertEqual(downloader.normalize_deribit_instrument("BTC"), "BTC-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("btcusd"), "BTC-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("BTC-PERPETUAL"), "BTC-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("ETH"), "ETH-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("SOL"), "SOL_USDC-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("SOLUSDC"), "SOL_USDC-PERPETUAL")
        self.assertEqual(downloader.normalize_deribit_instrument("btc-27dec24"), "BTC-27DEC24")
        self.assertEqual(downloader.normalize_symbol_folder("BTC-PERPETUAL"), "BTCPERPETUAL")
        self.assertEqual(downloader.normalize_symbol_folder("SOL_USDC-PERPETUAL"), "SOLUSDCPERPETUAL")

    def test_paginates_by_time_then_seq_handles_429_and_writes_sorted_parquet(self) -> None:
        day1_start_ms = int(
            datetime.datetime(2026, 12, 1, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000
        )
        day2_start_ms = int(
            datetime.datetime(2026, 12, 2, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000
        )
        day3_start_ms = int(
            datetime.datetime(2026, 12, 3, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000
        )

        # Same-millisecond burst on day 1, cross-day trade on day 2, out-of-window trade on day 3
        page1_trades = [
            {
                "trade_seq": 100,
                "trade_id": "BTC-100",
                "timestamp": day1_start_ms + 50,
                "direction": "buy",
                "price": 95000.5,
                "amount": 100.0,
                "contracts": 10.0,
                "mark_price": 95001.0,
                "index_price": 94999.0,
                "tick_direction": 1,
            },
            {
                "trade_seq": 101,
                "trade_id": "BTC-101",
                "timestamp": day1_start_ms + 50,
                "direction": "sell",
                "price": 95000.0,
                "amount": 200.0,
                "contracts": 20.0,
                "mark_price": 95001.0,
                "index_price": 94999.0,
                "tick_direction": 2,
                "liquidation": "T",
            },
        ]
        # Include a duplicate seq 101 on page 2 to verify deduplication and sorting
        page2_trades = [
            {
                "trade_seq": 101,
                "trade_id": "BTC-101",
                "timestamp": day1_start_ms + 50,
                "direction": "sell",
                "price": 95000.0,
                "amount": 200.0,
                "contracts": 20.0,
            },
            {
                "trade_seq": 102,
                "trade_id": "BTC-102",
                "timestamp": day2_start_ms + 10000,
                "direction": "buy",
                "price": 95250.0,
                "amount": 50.0,
                "contracts": 5.0,
                "mark_price": 95248.0,
                "index_price": 95245.0,
                "tick_direction": 0,
            },
        ]
        page3_trades = [
            {
                "trade_seq": 103,
                "trade_id": "BTC-103",
                "timestamp": day3_start_ms + 1000,
                "direction": "sell",
                "price": 96000.0,
                "amount": 10.0,
                "contracts": 1.0,
            }
        ]

        requests_seen: list[tuple[str, dict[str, str]]] = []
        attempt_counter = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            attempt_counter[0] += 1
            if attempt_counter[0] == 1:
                return httpx.Response(429, headers={"Retry-After": "0"}, text="rate limited")

            params = dict(request.url.params)
            requests_seen.append((request.url.path, params))

            if request.url.path.endswith("get_last_trades_by_instrument_and_time"):
                return httpx.Response(200, json={"jsonrpc": "2.0", "result": {"trades": page1_trades, "has_more": True}})

            start_seq = int(params["start_seq"])
            if start_seq == 102:
                return httpx.Response(200, json={"jsonrpc": "2.0", "result": {"trades": page2_trades, "has_more": True}})
            if start_seq == 103:
                return httpx.Response(200, json={"jsonrpc": "2.0", "result": {"trades": page3_trades, "has_more": False}})

            return httpx.Response(200, json={"jsonrpc": "2.0", "result": {"trades": [], "has_more": False}})

        transport = httpx.MockTransport(handler)
        with tempfile.TemporaryDirectory() as tmp:
            written = downloader.download_deribit_futures_trades(
                symbol="BTC",
                from_date="2026-12-01",
                to_date="2026-12-02",
                root_dir=tmp,
                page_size=2,
                base_delay=0.0,
                transport=transport,
            )

            self.assertEqual(len(written), 2)
            self.assertEqual(
                written[0],
                Path(tmp) / "BTCPERPETUAL" / "trades" / "BTCPERPETUAL-trades-2026-12-01.parquet",
            )
            self.assertEqual(
                written[1],
                Path(tmp) / "BTCPERPETUAL" / "trades" / "BTCPERPETUAL-trades-2026-12-02.parquet",
            )

            # First successful call uses time-window lookup; subsequent calls use start_seq
            self.assertTrue(requests_seen[0][0].endswith("get_last_trades_by_instrument_and_time"))
            self.assertTrue(requests_seen[1][0].endswith("get_last_trades_by_instrument"))
            self.assertEqual(requests_seen[1][1]["start_seq"], "102")
            self.assertEqual(requests_seen[2][1]["start_seq"], "103")

            t1 = pq.read_table(written[0])
            self.assertEqual(t1.schema, downloader.DERIBIT_TRADES_PARQUET_SCHEMA)
            self.assertEqual(t1.num_rows, 2)
            self.assertEqual(t1.column("trade_seq").to_pylist(), [100, 101])
            self.assertEqual(t1.column("symbol").to_pylist(), ["BTC-PERPETUAL", "BTC-PERPETUAL"])
            self.assertEqual(t1.column("liquidation").to_pylist(), [None, "T"])
            self.assertEqual(t1.column("timestamp").to_pylist()[0], "2026-12-01T00:00:00.050Z")

            t2 = pq.read_table(written[1])
            self.assertEqual(t2.schema, downloader.DERIBIT_TRADES_PARQUET_SCHEMA)
            self.assertEqual(t2.num_rows, 1)
            self.assertEqual(t2.column("trade_seq").to_pylist(), [102])
            self.assertEqual(t2.column("price").to_pylist(), [95250.0])

    def test_retries_on_deribit_rate_limit_error_code(self) -> None:
        day_start_ms = int(
            datetime.datetime(2026, 12, 1, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000
        )
        attempts = [0]

        def handler(_request: httpx.Request) -> httpx.Response:
            attempts[0] += 1
            if attempts[0] == 1:
                return httpx.Response(
                    200,
                    json={"jsonrpc": "2.0", "error": {"code": 10028, "message": "too_many_requests"}},
                )
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "result": {
                        "trades": [
                            {
                                "trade_seq": 1,
                                "trade_id": "ETH-1",
                                "timestamp": day_start_ms + 100,
                                "direction": "buy",
                                "price": 3200.0,
                                "amount": 10.0,
                            }
                        ],
                        "has_more": False,
                    },
                },
            )

        transport = httpx.MockTransport(handler)
        with tempfile.TemporaryDirectory() as tmp:
            written = downloader.download_deribit_futures_trades(
                symbol="ETH",
                from_date="2026-12-01",
                to_date="2026-12-01",
                root_dir=tmp,
                base_delay=0.0,
                transport=transport,
            )
            self.assertEqual(attempts[0], 2)
            self.assertEqual(len(written), 1)
            table = pq.read_table(written[0])
            self.assertEqual(table.num_rows, 1)
            self.assertEqual(table.column("contracts").to_pylist(), [None])

    def test_rejects_invalid_date_range(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                downloader.download_deribit_futures_trades(
                    symbol="BTC-PERPETUAL",
                    from_date="2026-12-05",
                    to_date="2026-12-01",
                    root_dir=tmp,
                )


if __name__ == "__main__":
    unittest.main()
