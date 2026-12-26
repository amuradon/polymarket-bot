#!/usr/bin/env python3
"""Unit tests for scripts/download_coinbase_trades.py using deterministic synthetic fixtures."""

from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import httpx
import pyarrow.parquet as pq

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import download_coinbase_trades as downloader  # noqa: E402


class _FakeClock:
    """Deterministic monotonic clock and sleep recorder for pacing tests."""

    def __init__(self, start: float = 100.0) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def advance(self, seconds: float) -> None:
        self.now += seconds


class DownloadCoinbaseTradesTest(unittest.TestCase):
    def test_symbol_normalization(self) -> None:
        self.assertEqual(downloader.normalize_symbol_folder("BTC-USD"), "BTCUSD")
        self.assertEqual(downloader.normalize_symbol_folder("btc_usd"), "BTCUSD")
        self.assertEqual(downloader.normalize_coinbase_product_id("BTCUSD"), "BTC-USD")
        self.assertEqual(downloader.normalize_coinbase_product_id("XBT-USD"), "BTC-USD")
        self.assertEqual(downloader.normalize_coinbase_product_id("ethusdc"), "ETH-USDC")

    def test_compute_rate_limit_delay_headers(self) -> None:
        self.assertEqual(downloader.compute_rate_limit_delay({}), 0.0)
        self.assertEqual(downloader.compute_rate_limit_delay({"Retry-After": "4.5"}), 4.5)
        self.assertEqual(downloader.compute_rate_limit_delay({"Retry-After": "inf"}), 0.0)
        self.assertEqual(downloader.compute_rate_limit_delay({"Retry-After": "0"}), 0.0)
        self.assertEqual(downloader.compute_rate_limit_delay({"CB-RateLimit-Remaining": "1"}), 2.0)

        with patch.object(downloader.time, "time", return_value=1_700_000_000.0):
            self.assertAlmostEqual(
                downloader.compute_rate_limit_delay(
                    {"CB-RateLimit-Reset": "1700000010", "CB-RateLimit-Remaining": "5"}
                ),
                2.0,
            )
            self.assertAlmostEqual(
                downloader.compute_rate_limit_delay(
                    {"X-RateLimit-Reset": "1700000006", "X-RateLimit-Remaining": "1"}
                ),
                6.0,
            )

    def test_adaptive_rate_limiter_pacing_and_aimd(self) -> None:
        clock = _FakeClock()
        limiter = downloader.AdaptiveRateLimiter(
            base_interval=0.60,
            max_interval=2.00,
            min_gap=0.20,
            jitter_ratio=0.10,
            slowdown_factor=1.5,
            recovery_factor=0.90,
            recovery_streak=3,
        )

        with (
            patch.object(downloader.time, "monotonic", side_effect=clock.monotonic),
            patch.object(downloader.time, "sleep", side_effect=clock.sleep),
            patch.object(downloader.random, "uniform", return_value=0.0),
        ):
            # First request runs immediately
            limiter.wait_before_request()
            self.assertEqual(clock.sleeps, [])

            # Fast 50ms response -> next request waits 550ms to honor 0.60s start-to-start interval
            clock.advance(0.05)
            limiter.record_success()
            limiter.wait_before_request()
            self.assertAlmostEqual(clock.sleeps[-1], 0.55)

            # Slow 550ms response -> next request still waits 200ms min_gap (no back-to-back burst)
            clock.advance(0.55)
            limiter.record_success()
            limiter.wait_before_request()
            self.assertAlmostEqual(clock.sleeps[-1], 0.20)

            # HTTP 429 slows interval multiplicatively and enforces cooldown
            prev, curr = limiter.record_rate_limit(5.0)
            self.assertAlmostEqual(prev, 0.60)
            self.assertAlmostEqual(curr, 0.90)
            limiter.wait_before_request()
            self.assertAlmostEqual(clock.sleeps[-1], 5.0)

            # 3 consecutive successes gently recover interval (0.90 -> 0.81)
            self.assertIsNone(limiter.record_success())
            self.assertIsNone(limiter.record_success())
            self.assertAlmostEqual(limiter.record_success(), 0.81)

            # Cap at max_interval
            limiter.record_rate_limit(1.0)
            limiter.record_rate_limit(1.0)
            limiter.record_rate_limit(1.0)
            self.assertAlmostEqual(limiter.current_interval, 2.00)

    def test_adaptive_rate_limiter_caps_min_gap_to_base_interval(self) -> None:
        limiter = downloader.AdaptiveRateLimiter(base_interval=0.10, max_interval=1.0, min_gap=0.20)
        self.assertAlmostEqual(limiter.min_gap, 0.10)

    def test_adaptive_rate_limiter_validation(self) -> None:
        with self.assertRaises(ValueError):
            downloader.AdaptiveRateLimiter(base_interval=0.0)
        with self.assertRaises(ValueError):
            downloader.AdaptiveRateLimiter(base_interval=1.0, max_interval=0.5)
        with self.assertRaises(ValueError):
            downloader.AdaptiveRateLimiter(recovery_streak=0)

    def test_fetch_retries_429_with_escalating_backoff_and_throttles_interval(self) -> None:
        clock = _FakeClock()
        limiter = downloader.AdaptiveRateLimiter(base_interval=0.60, max_interval=10.0)
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            if calls[0] == 1:
                return httpx.Response(429, headers={"Retry-After": "8"}, text="slow down")
            if calls[0] == 2:
                return httpx.Response(429, text="still limited")
            return httpx.Response(200, json=[{"trade_id": 42, "time": "2026-12-25T10:00:00.000000Z"}])

        transport = httpx.MockTransport(handler)
        with (
            httpx.Client(transport=transport) as client,
            patch.object(downloader.time, "monotonic", side_effect=clock.monotonic),
            patch.object(downloader.time, "sleep", side_effect=clock.sleep),
            patch.object(downloader.random, "uniform", return_value=1.0),
        ):
            data, _headers = downloader.fetch_coinbase_trades_page(
                client=client,
                product_id="BTC-USD",
                limiter=limiter,
                limit=1,
            )

        self.assertEqual(len(data), 1)
        self.assertEqual(limiter.total_requests, 3)
        self.assertEqual(limiter.total_rate_limits, 2)
        # First retry respects Retry-After (8s > 5s initial backoff); second retry uses 10s (5s * 2)
        self.assertAlmostEqual(clock.sleeps[0], 8.0)
        self.assertAlmostEqual(clock.sleeps[1], 10.0)
        # Interval stepped up twice: 0.60 -> 0.90 -> 1.35
        self.assertAlmostEqual(limiter.current_interval, 1.35)

    def test_fetch_500_does_not_penalize_steady_state_interval(self) -> None:
        clock = _FakeClock()
        limiter = downloader.AdaptiveRateLimiter(base_interval=0.60, max_interval=10.0)
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            if calls[0] == 1:
                return httpx.Response(500, text="server error")
            return httpx.Response(200, json=[{"trade_id": 7, "time": "2026-12-25T10:00:00.000000Z"}])

        transport = httpx.MockTransport(handler)
        with (
            httpx.Client(transport=transport) as client,
            patch.object(downloader.time, "monotonic", side_effect=clock.monotonic),
            patch.object(downloader.time, "sleep", side_effect=clock.sleep),
            patch.object(downloader.random, "uniform", return_value=1.0),
        ):
            data, _headers = downloader.fetch_coinbase_trades_page(
                client=client,
                product_id="BTC-USD",
                limiter=limiter,
                limit=1,
            )

        self.assertEqual(len(data), 1)
        self.assertEqual(limiter.total_rate_limits, 0)
        self.assertAlmostEqual(limiter.current_interval, 0.60)
        self.assertAlmostEqual(clock.sleeps[0], 2.0)

    def test_fetch_403_fails_fast_without_retrying(self) -> None:
        limiter = downloader.AdaptiveRateLimiter(base_interval=0.60, max_interval=10.0)
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            return httpx.Response(403, text="Forbidden")

        transport = httpx.MockTransport(handler)
        with httpx.Client(transport=transport) as client:
            with self.assertRaises(RuntimeError) as ctx:
                downloader.fetch_coinbase_trades_page(
                    client=client,
                    product_id="BTC-USD",
                    limiter=limiter,
                    limit=1,
                )

        self.assertIn("403", str(ctx.exception))
        self.assertEqual(calls[0], 1)

    def test_download_end_to_end_uses_shared_limiter_and_writes_sorted_parquet(self) -> None:
        clock = _FakeClock()
        trades_by_id = {
            1: {"trade_id": 1, "time": "2026-12-24T23:59:55.000000Z", "side": "buy", "price": "94990.0", "size": "0.1"},
            2: {"trade_id": 2, "time": "2026-12-25T00:00:01.000000Z", "side": "buy", "price": "95000.0", "size": "0.2"},
            3: {"trade_id": 3, "time": "2026-12-25T12:00:00.000000Z", "side": "sell", "price": "95100.5", "size": "0.5"},
            4: {"trade_id": 4, "time": "2026-12-25T23:59:59.500000Z", "side": "buy", "price": "95200.0", "size": "0.3"},
            5: {"trade_id": 5, "time": "2026-12-26T00:05:00.000000Z", "side": "sell", "price": "95300.0", "size": "0.4"},
        }
        request_count = [0]
        injected_429 = [False]

        def handler(request: httpx.Request) -> httpx.Response:
            request_count[0] += 1
            if not injected_429[0] and request_count[0] == 3:
                injected_429[0] = True
                return httpx.Response(429, text="rate limited")

            params = request.url.params
            limit = int(params.get("limit", "1000"))
            after = params.get("after")
            if after is None:
                rows = [trades_by_id[5]]
            else:
                after_id = int(after)
                matching_ids = sorted((tid for tid in trades_by_id if tid < after_id), reverse=True)
                rows = [trades_by_id[tid] for tid in matching_ids[:limit]]

            headers = {"cb-after": str(rows[-1]["trade_id"])} if rows else {}
            return httpx.Response(200, json=rows, headers=headers)

        orig_client = httpx.Client

        def fake_client(*args, **kwargs) -> httpx.Client:
            kwargs["transport"] = httpx.MockTransport(handler)
            return orig_client(*args, **kwargs)

        with tempfile.TemporaryDirectory() as tmp_dir:
            with (
                patch.object(downloader.httpx, "Client", side_effect=fake_client),
                patch.object(downloader.time, "monotonic", side_effect=clock.monotonic),
                patch.object(downloader.time, "sleep", side_effect=clock.sleep),
                patch.object(downloader.random, "uniform", side_effect=lambda a, b: a),
            ):
                written = downloader.download_coinbase_spot_trades(
                    symbol="BTCUSD",
                    from_date="2026-12-25",
                    to_date="2026-12-25",
                    root_dir=tmp_dir,
                    base_delay=0.60,
                    max_delay=5.0,
                )

            self.assertEqual(len(written), 1)
            table = pq.read_table(written[0])
            self.assertEqual(table.schema, downloader.COINBASE_TRADES_PARQUET_SCHEMA)
            self.assertEqual(table.column("trade_id").to_pylist(), [2, 3, 4])
            self.assertEqual(table.column("symbol").to_pylist(), ["BTC-USD", "BTC-USD", "BTC-USD"])
            self.assertEqual(table.column("side").to_pylist(), ["buy", "sell", "buy"])
            # Every request after the first was paced; binary search never bypassed the limiter (no 0.04/0.05 sleeps)
            self.assertTrue(injected_429[0])
            self.assertEqual(len(clock.sleeps), 4)
            self.assertAlmostEqual(clock.sleeps[0], 0.60)
            self.assertAlmostEqual(clock.sleeps[1], 0.60)
            self.assertAlmostEqual(clock.sleeps[2], 5.00)
            self.assertAlmostEqual(clock.sleeps[3], 0.90)

    def test_parse_args_defaults_and_validation(self) -> None:
        parsed = downloader.parse_args(["--symbol", "BTCUSD", "--from", "2026-12-25", "--to", "2026-12-25"])
        self.assertAlmostEqual(parsed.delay, downloader.DEFAULT_REQUEST_DELAY)
        self.assertAlmostEqual(parsed.max_delay, downloader.DEFAULT_MAX_DELAY)
        self.assertEqual(parsed.max_retries, downloader.DEFAULT_MAX_RETRIES)

        custom = downloader.parse_args(
            [
                "--symbol",
                "ETHUSD",
                "--from",
                "2026-12-25",
                "--to",
                "2026-12-25",
                "--delay",
                "1.2",
                "--max-delay",
                "15.0",
                "--max-retries",
                "6",
            ]
        )
        self.assertAlmostEqual(custom.delay, 1.2)
        self.assertAlmostEqual(custom.max_delay, 15.0)
        self.assertEqual(custom.max_retries, 6)

        with self.assertRaises(SystemExit):
            downloader.parse_args(["--symbol", "BTCUSD", "--from", "2026-12-25", "--to", "2026-12-25", "--delay", "0"])
        with self.assertRaises(SystemExit):
            downloader.parse_args(
                ["--symbol", "BTCUSD", "--from", "2026-12-25", "--to", "2026-12-25", "--delay", "2", "--max-delay", "1"]
            )
        with self.assertRaises(SystemExit):
            downloader.parse_args(
                ["--symbol", "BTCUSD", "--from", "2026-12-25", "--to", "2026-12-25", "--max-retries", "0"]
            )


if __name__ == "__main__":
    unittest.main()
