#!/usr/bin/env python3
"""Unit tests for scripts/download_polymarket_metadata.py using synthetic HTTP fixtures."""

import datetime
import json
from pathlib import Path
import sys
import tempfile
import unittest
from urllib.parse import parse_qs

import httpx
import pyarrow.parquet as pq

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import download_polymarket_metadata as downloader  # noqa: E402


class DownloadPolymarketMetadataTest(unittest.TestCase):
    def test_batches_48_slugs_handles_429_and_writes_sorted_zstd_parquet(self) -> None:
        calls: list[dict[str, list[str]]] = []
        attempt_counter = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(request.url.query.decode("utf-8"))
            calls.append(qs)
            attempt_counter[0] += 1
            if attempt_counter[0] == 1:
                return httpx.Response(429, headers={"Retry-After": "0"}, text="rate limited")

            slugs = qs.get("slug", [])
            items = []
            # Return in reverse order to verify output sorting by t_start ASC
            for slug in reversed(slugs):
                t_start = int(slug.rsplit("-", 1)[-1])
                price_open = 42000.0 + (t_start % 1000) * 0.01
                price_close = price_open + (5.0 if (t_start // 900) % 2 == 0 else -5.0)
                items.append(
                    {
                        "slug": slug,
                        "conditionId": f"0xcond-{t_start}",
                        "clobTokenIds": json.dumps([f"up-{t_start}", f"down-{t_start}"]),
                        "closed": True,
                        "events": [
                            {
                                "slug": slug,
                                "eventMetadata": {
                                    "priceToBeat": price_open,
                                    "finalPrice": price_close,
                                },
                            }
                        ],
                    }
                )
            return httpx.Response(200, json=items)

        transport = httpx.MockTransport(handler)
        with tempfile.TemporaryDirectory() as tmp:
            written = downloader.download_polymarket_metadata(
                asset="BTC",
                timeframe="15m",
                from_date="2026-12-01",
                to_date="2026-12-01",
                root_dir=tmp,
                overwrite=True,
                transport=transport,
                min_interval_sec=0.0,
            )

            self.assertEqual(len(written), 1)
            out_path = written[0]
            self.assertEqual(
                out_path,
                Path(tmp) / "btc-updown-15m_metadata" / "btc-updown-15m-metadata-2026-12-01.parquet",
            )
            self.assertTrue(out_path.is_file())

            # 96 15m candles/day -> 2 batches of 48 slugs (+1 retry on first batch = 3 HTTP calls)
            self.assertEqual(len(calls), 3)
            for qs in calls:
                self.assertEqual(qs["closed"], ["true"])
                self.assertEqual(len(qs["slug"]), 48)

            table = pq.read_table(out_path)
            self.assertEqual(table.num_rows, 96)
            self.assertEqual(table.schema, downloader.GAMMA_METADATA_PARQUET_SCHEMA)

            t_starts = table.column("t_start").to_pylist()
            self.assertEqual(t_starts, sorted(t_starts))
            day_start = int(datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc).timestamp())
            self.assertEqual(t_starts[0], day_start)
            self.assertEqual(t_starts[-1], day_start + 95 * 900)

            outcomes = table.column("outcome").to_pylist()
            opens = table.column("price_to_beat").to_pylist()
            closes = table.column("final_price").to_pylist()
            for o, p_open, p_close in zip(outcomes, opens, closes):
                expected = "UP" if p_close >= p_open else "DOWN"
                self.assertEqual(o, expected)

    def test_5m_skips_already_complete_day_unless_overwrite(self) -> None:
        call_count = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            call_count[0] += 1
            qs = parse_qs(request.url.query.decode("utf-8"))
            items = []
            for slug in qs.get("slug", []):
                t_start = int(slug.rsplit("-", 1)[-1])
                items.append(
                    {
                        "slug": slug,
                        "conditionId": f"0x{t_start}",
                        "clobTokenIds": [f"u-{t_start}", f"d-{t_start}"],
                        "closed": True,
                        "events": [{"eventMetadata": {"priceToBeat": 42070.656, "finalPrice": 42237.812}}],
                    }
                )
            return httpx.Response(200, json=items)

        transport = httpx.MockTransport(handler)
        with tempfile.TemporaryDirectory() as tmp:
            downloader.download_polymarket_metadata(
                asset="BTC",
                timeframe="5m",
                from_date="2026-12-01",
                to_date="2026-12-01",
                root_dir=tmp,
                overwrite=False,
                transport=transport,
                min_interval_sec=0.0,
            )
            # 288 5m candles/day / 48 per batch = 6 calls
            self.assertEqual(call_count[0], 6)

            # Second run without overwrite skips the complete file (0 HTTP calls)
            downloader.download_polymarket_metadata(
                asset="BTC",
                timeframe="5m",
                from_date="2026-12-01",
                to_date="2026-12-01",
                root_dir=tmp,
                overwrite=False,
                transport=transport,
                min_interval_sec=0.0,
            )
            self.assertEqual(call_count[0], 6)

    def test_filters_mismatched_slugs_incomplete_prices_and_validates_dates(self) -> None:
        day_start = 1796083200
        valid_slug = f"btc-updown-15m-{day_start}"
        wrong_series_slug = f"eth-updown-15m-{day_start}"
        incomplete_slug = f"btc-updown-15m-{day_start + 900}"

        payload = [
            {
                "slug": wrong_series_slug,
                "conditionId": "0xwrong",
                "clobTokenIds": ["1", "2"],
                "closed": True,
                "events": [{"eventMetadata": {"priceToBeat": 3000.0, "finalPrice": 3010.0}}],
            },
            {
                "slug": incomplete_slug,
                "conditionId": "0xincomplete",
                "clobTokenIds": ["3", "4"],
                "closed": False,
                "events": [{"eventMetadata": {"priceToBeat": 90000.0}}],
            },
            {
                "slug": valid_slug,
                "conditionId": "0xvalid",
                "clobTokenIds": ["5", "6"],
                "closed": True,
                "events": [{"eventMetadata": {"priceToBeat": 90000.0, "finalPrice": 90100.0}}],
            },
        ]
        rows, incomplete = downloader.build_daily_metadata_rows(
            payload, 900, {valid_slug, incomplete_slug}
        )
        self.assertEqual(incomplete, 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["slug"], valid_slug)

        with self.assertRaises(ValueError):
            downloader.download_polymarket_metadata(
                asset="BTC",
                timeframe="15m",
                from_date="2026-12-05",
                to_date="2026-12-01",
            )


if __name__ == "__main__":
    unittest.main()
