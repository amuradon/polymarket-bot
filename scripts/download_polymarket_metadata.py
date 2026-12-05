#!/usr/bin/env python3
"""
Downloads authoritative Polymarket market metadata (opening `priceToBeat` and closing
`finalPrice` 60-second Chainlink TWAP prices) directly from the Polymarket Gamma API
(`GET https://gamma-api.polymarket.com/markets`) and writes daily ZSTD-compressed
Apache Parquet files matching the Polymarket Bot collector conventions.

Target path layout:
  <dir>/<asset>-updown-<timeframe>_metadata/<asset>-updown-<timeframe>-metadata-<YYYY-MM-DD>.parquet
Default dir:
  /data/polymarket/collector/polymarket

Parquet schema:
  - t_start: uint64       (candle start timestamp in epoch seconds UTC)
  - t_end: uint64         (candle end timestamp in epoch seconds UTC)
  - slug: string          (Polymarket market slug, e.g. "btc-updown-15m-1796473800")
  - condition_id: string  (Polymarket CTF condition ID)
  - up_token_id: string   (Up / YES conditional token ID)
  - down_token_id: string (Down / NO conditional token ID)
  - price_to_beat: double (authoritative opening 60s Chainlink TWAP from eventMetadata.priceToBeat)
  - final_price: double   (authoritative closing 60s Chainlink TWAP from eventMetadata.finalPrice)
  - outcome: string       ("UP" if final_price >= price_to_beat else "DOWN")
  - closed: bool          (whether the market is marked closed on Gamma API)
"""

from __future__ import annotations

import argparse
import datetime
from email.utils import parsedate_to_datetime
import json
import math
import os
from pathlib import Path
import sys
import time
from typing import Any, Mapping, Sequence

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

import dns_patch  # noqa: E402

dns_patch.setup_dns_patch()

DEFAULT_ROOT_DIR = "/data/polymarket/collector/polymarket"
GAMMA_API_BASE_URL = "https://gamma-api.polymarket.com"
BATCH_SIZE = 48
MIN_REQUEST_INTERVAL_SEC = 0.25
MAX_RETRIES = 6

TIMEFRAME_DURATION_SECONDS: dict[str, int] = {
    "5m": 300,
    "15m": 900,
}

GAMMA_METADATA_PARQUET_SCHEMA = pa.schema(
    [
        ("t_start", pa.uint64()),
        ("t_end", pa.uint64()),
        ("slug", pa.string()),
        ("condition_id", pa.string()),
        ("up_token_id", pa.string()),
        ("down_token_id", pa.string()),
        ("price_to_beat", pa.float64()),
        ("final_price", pa.float64()),
        ("outcome", pa.string()),
        ("closed", pa.bool_()),
    ]
)


def normalize_asset_slug_prefix(asset: str) -> str:
    """Normalizes an asset/pair argument (e.g. 'BTC', 'BTCUSDT', 'btc-usd') to lowercase slug prefix."""
    clean = (asset or "").strip().lower()
    for suffix in ("/usd", "-usd", "_usd"):
        if clean.endswith(suffix):
            clean = clean[: -len(suffix)]
            break
    for suffix in ("usdt", "usdc", "usd"):
        if clean.endswith(suffix) and len(clean) > len(suffix):
            clean = clean[: -len(suffix)]
            break
    if not clean:
        raise ValueError(f"Invalid asset: {asset!r}")
    return clean


def normalize_timeframe(timeframe: str) -> str:
    """Validates and normalizes timeframe code ('5m' or '15m')."""
    clean = (timeframe or "").strip().lower()
    if clean not in TIMEFRAME_DURATION_SECONDS:
        raise ValueError(f"Unsupported timeframe {timeframe!r}; expected one of: 5m, 15m")
    return clean


def parse_utc_date(value: str) -> datetime.date:
    """Parses an ISO-8601 YYYY-MM-DD UTC date string."""
    try:
        return datetime.date.fromisoformat(value.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid UTC date {value!r}; expected YYYY-MM-DD") from exc


def parse_positive_float(raw: Any) -> float:
    """Parses a numeric or string value into a positive finite float, or NaN if absent/invalid."""
    if raw is None or isinstance(raw, bool):
        return float("nan")
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return float("nan")
    return val if math.isfinite(val) and val > 0.0 else float("nan")


def parse_string_list(raw: Any) -> list[str]:
    """Parses a JSON-encoded or native list of non-empty strings."""
    if raw is None:
        return []
    parsed = raw
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            return []
    if not isinstance(parsed, list):
        return []
    return [str(item) for item in parsed if item is not None and str(item).strip()]


def extract_event_metadata_prices(market: Mapping[str, Any]) -> tuple[float, float]:
    """Extracts (price_to_beat, final_price) from Gamma market JSON."""
    events = market.get("events")
    if isinstance(events, list) and events:
        first_event = events[0]
        if isinstance(first_event, Mapping):
            meta = first_event.get("eventMetadata")
            if isinstance(meta, Mapping):
                p_open = parse_positive_float(meta.get("priceToBeat"))
                p_close = parse_positive_float(meta.get("finalPrice"))
                if not math.isnan(p_open) or not math.isnan(p_close):
                    return p_open, p_close

    meta = market.get("eventMetadata")
    if isinstance(meta, Mapping):
        return (
            parse_positive_float(meta.get("priceToBeat")),
            parse_positive_float(meta.get("finalPrice")),
        )
    return float("nan"), float("nan")


def extract_t_start_from_slug(slug: str) -> int:
    """Extracts trailing epoch-second candle start timestamp from a market slug."""
    if not slug or "-" not in slug:
        return 0
    tail = slug.rsplit("-", 1)[-1]
    return int(tail) if tail.isdigit() else 0


def parse_retry_after_seconds(headers: httpx.Headers) -> float | None:
    """Parses Retry-After header as seconds if numeric or HTTP-date."""
    raw = headers.get("retry-after")
    if not raw:
        return None
    raw = raw.strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return max(0.0, (dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds())
    except Exception:
        return None


def fetch_markets_batch(
    client: httpx.Client,
    base_url: str,
    slugs: Sequence[str],
    last_request_ts: list[float],
    min_interval_sec: float = MIN_REQUEST_INTERVAL_SEC,
) -> list[dict[str, Any]]:
    """Queries GET /markets?slug=...&closed=true&limit=100 with rate-limit pacing and retry/backoff."""
    if not slugs:
        return []

    params: list[tuple[str, str]] = [("slug", s) for s in slugs]
    params.append(("closed", "true"))
    params.append(("limit", str(max(100, len(slugs)))))
    url = f"{base_url.rstrip('/')}/markets"

    for attempt in range(1, MAX_RETRIES + 1):
        elapsed = time.monotonic() - last_request_ts[0]
        if last_request_ts[0] > 0.0 and elapsed < min_interval_sec:
            time.sleep(min_interval_sec - elapsed)

        last_request_ts[0] = time.monotonic()
        try:
            resp = client.get(url, params=params)
        except httpx.RequestError as exc:
            if attempt >= MAX_RETRIES:
                raise RuntimeError(f"Gamma API request error after {attempt} attempts: {exc}") from exc
            wait_sec = min(30.0, (2 ** (attempt - 1)) * 0.5)
            print(f"  [Retry {attempt}/{MAX_RETRIES}] Network error: {exc}; sleeping {wait_sec:.1f}s", flush=True)
            time.sleep(wait_sec)
            continue

        if resp.status_code == 200:
            payload = resp.json()
            if isinstance(payload, list):
                return [item for item in payload if isinstance(item, dict)]
            if isinstance(payload, dict) and isinstance(payload.get("markets"), list):
                return [item for item in payload["markets"] if isinstance(item, dict)]
            return []

        if resp.status_code == 429 or resp.status_code >= 500:
            if attempt >= MAX_RETRIES:
                raise RuntimeError(
                    f"Gamma API HTTP {resp.status_code} after {attempt} attempts: {resp.text[:300]}"
                )
            retry_after = parse_retry_after_seconds(resp.headers)
            backoff = min(60.0, (2 ** (attempt - 1)) * 1.0)
            wait_sec = max(backoff, retry_after) if retry_after is not None else backoff
            print(
                f"  [Retry {attempt}/{MAX_RETRIES}] Gamma HTTP {resp.status_code}; sleeping {wait_sec:.1f}s",
                flush=True,
            )
            time.sleep(wait_sec)
            continue

        raise RuntimeError(f"Gamma API HTTP {resp.status_code}: {resp.text[:300]}")

    return []


def build_daily_metadata_rows(
    markets: Sequence[Mapping[str, Any]],
    duration_sec: int,
    expected_slugs: set[str],
) -> tuple[list[dict[str, Any]], int]:
    """Converts Gamma market JSON payloads into deduplicated, sorted metadata rows."""
    by_start: dict[int, dict[str, Any]] = {}
    incomplete_count = 0

    for m in markets:
        slug = str(m.get("slug") or "")
        if slug not in expected_slugs:
            continue
        t_start = extract_t_start_from_slug(slug)
        if t_start is None:
            continue

        price_to_beat, final_price = extract_event_metadata_prices(m)
        if math.isnan(price_to_beat) or math.isnan(final_price):
            incomplete_count += 1
            continue

        tokens = parse_string_list(m.get("clobTokenIds"))
        if not tokens:
            tokens = parse_string_list(m.get("positionIds"))
        up_token_id = tokens[0] if len(tokens) > 0 else ""
        down_token_id = tokens[1] if len(tokens) > 1 else ""

        by_start[t_start] = {
            "t_start": t_start,
            "t_end": t_start + duration_sec,
            "slug": slug,
            "condition_id": str(m.get("conditionId") or ""),
            "up_token_id": up_token_id,
            "down_token_id": down_token_id,
            "price_to_beat": price_to_beat,
            "final_price": final_price,
            "outcome": "UP" if final_price >= price_to_beat else "DOWN",
            "closed": bool(m.get("closed", False)),
        }

    rows = [by_start[k] for k in sorted(by_start.keys())]
    return rows, incomplete_count


def write_daily_metadata_parquet(output_path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    """Writes sorted daily Gamma metadata rows to a ZSTD-compressed Parquet file atomically."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(".parquet.tmp")

    table = pa.Table.from_arrays(
        [
            pa.array([r["t_start"] for r in rows], type=pa.uint64()),
            pa.array([r["t_end"] for r in rows], type=pa.uint64()),
            pa.array([r["slug"] for r in rows], type=pa.string()),
            pa.array([r["condition_id"] for r in rows], type=pa.string()),
            pa.array([r["up_token_id"] for r in rows], type=pa.string()),
            pa.array([r["down_token_id"] for r in rows], type=pa.string()),
            pa.array([r["price_to_beat"] for r in rows], type=pa.float64()),
            pa.array([r["final_price"] for r in rows], type=pa.float64()),
            pa.array([r["outcome"] for r in rows], type=pa.string()),
            pa.array([r["closed"] for r in rows], type=pa.bool_()),
        ],
        schema=GAMMA_METADATA_PARQUET_SCHEMA,
    )
    pq.write_table(table, tmp_path, compression="ZSTD")
    os.replace(tmp_path, output_path)


def is_existing_day_complete(output_path: Path, expected_count: int) -> bool:
    """Checks whether an existing daily Parquet file contains at least expected_count rows."""
    if not output_path.is_file() or output_path.stat().st_size == 0:
        return False
    try:
        meta = pq.read_metadata(output_path)
        return meta.num_rows >= expected_count
    except Exception:
        return False


def download_polymarket_metadata(
    asset: str,
    timeframe: str,
    from_date: str,
    to_date: str,
    root_dir: str = DEFAULT_ROOT_DIR,
    overwrite: bool = False,
    gamma_base_url: str = GAMMA_API_BASE_URL,
    transport: httpx.BaseTransport | None = None,
    min_interval_sec: float = MIN_REQUEST_INTERVAL_SEC,
) -> list[Path]:
    """Downloads daily Polymarket Gamma market metadata Parquet files for [from_date, to_date] UTC."""
    asset_prefix = normalize_asset_slug_prefix(asset)
    tf_code = normalize_timeframe(timeframe)
    duration_sec = TIMEFRAME_DURATION_SECONDS[tf_code]

    start_d = parse_utc_date(from_date)
    end_d = parse_utc_date(to_date)
    if start_d > end_d:
        raise ValueError(f"--from ({start_d}) must not be after --to ({end_d})")

    series_slug_prefix = f"{asset_prefix}-updown-{tf_code}"
    target_dir = Path(root_dir) / f"{series_slug_prefix}_metadata"
    today_utc = datetime.datetime.now(datetime.timezone.utc).date()
    expected_per_day = 86_400 // duration_sec

    written_files: list[Path] = []
    last_request_ts = [0.0]

    client_kwargs: dict[str, Any] = {
        "timeout": httpx.Timeout(20.0),
        "headers": {"User-Agent": "polymarket-bot", "Accept": "application/json"},
    }
    if transport is not None:
        client_kwargs["transport"] = transport

    with httpx.Client(**client_kwargs) as client:
        current_d = start_d
        while current_d <= end_d:
            date_str = current_d.isoformat()
            out_path = target_dir / f"{series_slug_prefix}-metadata-{date_str}.parquet"

            if not overwrite and current_d < today_utc and is_existing_day_complete(out_path, expected_per_day):
                print(f"  [Skip] {out_path} (already complete: {expected_per_day} markets)", flush=True)
                written_files.append(out_path)
                current_d += datetime.timedelta(days=1)
                continue

            day_start_sec = int(
                datetime.datetime(
                    current_d.year, current_d.month, current_d.day, tzinfo=datetime.timezone.utc
                ).timestamp()
            )
            t_starts = [day_start_sec + i * duration_sec for i in range(expected_per_day)]
            slugs = [f"{series_slug_prefix}-{ts}" for ts in t_starts]
            expected_slugs = set(slugs)

            day_markets: list[dict[str, Any]] = []
            t0 = time.monotonic()
            for offset in range(0, len(slugs), BATCH_SIZE):
                batch_slugs = slugs[offset : offset + BATCH_SIZE]
                batch_res = fetch_markets_batch(
                    client=client,
                    base_url=gamma_base_url,
                    slugs=batch_slugs,
                    last_request_ts=last_request_ts,
                    min_interval_sec=min_interval_sec,
                )
                day_markets.extend(batch_res)

            rows, incomplete_count = build_daily_metadata_rows(day_markets, duration_sec, expected_slugs)
            if not rows:
                print(
                    f"  [Warn] {date_str}: 0 resolved markets returned by Gamma API (incomplete={incomplete_count}); skipping file write",
                    flush=True,
                )
                current_d += datetime.timedelta(days=1)
                continue

            write_daily_metadata_parquet(out_path, rows)
            written_files.append(out_path)
            elapsed = time.monotonic() - t0
            size_kb = out_path.stat().st_size / 1024.0
            missing = expected_per_day - len(rows)
            status_note = f", missing/unresolved={missing}" if missing > 0 else ""
            print(
                f"  [Saved] {out_path} ({len(rows)}/{expected_per_day} markets, "
                f"{size_kb:.1f} KB, {elapsed:.2f}s{status_note})",
                flush=True,
            )

            current_d += datetime.timedelta(days=1)

    return written_files


def parse_args(args: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download authoritative Polymarket Gamma market metadata (priceToBeat & finalPrice) to daily Parquet."
    )
    parser.add_argument(
        "--asset",
        "-a",
        "--symbol",
        "-s",
        dest="asset",
        type=str,
        default="BTC",
        help="Crypto asset symbol (default: BTC).",
    )
    parser.add_argument(
        "--timeframe",
        "-tf",
        dest="timeframe",
        type=str,
        choices=["5m", "15m"],
        default="15m",
        help="Market candle timeframe: 5m or 15m (default: 15m).",
    )
    parser.add_argument(
        "--from",
        "-f",
        "--start-date",
        dest="from_date",
        type=str,
        required=True,
        help="Start UTC date inclusive in YYYY-MM-DD format (e.g. 2026-12-01). Required.",
    )
    parser.add_argument(
        "--to",
        "-t",
        "--end-date",
        dest="to_date",
        type=str,
        required=True,
        help="End UTC date inclusive in YYYY-MM-DD format (e.g. 2026-12-04). Required.",
    )
    parser.add_argument(
        "--dir",
        "-d",
        "--output-dir",
        dest="root_dir",
        type=str,
        default=DEFAULT_ROOT_DIR,
        help=f"Root Polymarket collector directory (default: {DEFAULT_ROOT_DIR}).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing complete daily Parquet files.",
    )
    return parser.parse_args(args)


def main() -> None:
    args = parse_args()
    asset_prefix = normalize_asset_slug_prefix(args.asset)
    tf_code = normalize_timeframe(args.timeframe)
    target_dir = Path(args.root_dir) / f"{asset_prefix}-updown-{tf_code}_metadata"

    print("=================================================================", flush=True)
    print(" Polymarket Gamma Market Metadata Downloader -> Daily Parquet", flush=True)
    print(f" Asset      : {asset_prefix.upper()} ({asset_prefix}-updown-{tf_code})", flush=True)
    print(f" Timeframe  : {tf_code}", flush=True)
    print(f" From       : {args.from_date} (inclusive, UTC)", flush=True)
    print(f" To         : {args.to_date} (inclusive, UTC)", flush=True)
    print(f" Target Dir : {target_dir}", flush=True)
    print(f" Overwrite  : {args.overwrite}", flush=True)
    print("=================================================================", flush=True)

    try:
        written = download_polymarket_metadata(
            asset=args.asset,
            timeframe=args.timeframe,
            from_date=args.from_date,
            to_date=args.to_date,
            root_dir=args.root_dir,
            overwrite=args.overwrite,
        )
        print("=================================================================", flush=True)
        print(f" Completed! Daily Parquet files: {len(written)}", flush=True)
        for p in written:
            print(f"   -> {p}", flush=True)
        print("=================================================================", flush=True)
    except Exception as exc:
        print(f"Error downloading Polymarket Gamma metadata: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
