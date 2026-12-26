#!/usr/bin/env python3
"""
Downloads historical futures/perpetual trades from Deribit public History REST API
(https://history.deribit.com/api/v2/public/get_last_trades_by_instrument_and_time and
/get_last_trades_by_instrument) and writes daily ZSTD-compressed Apache Parquet files
matching the Polymarket Bot collector conventions.

Target path layout:
  <dir>/<SYMBOL>/trades/<SYMBOL>-trades-<YYYY-MM-DD>.parquet
Default dir:
  /data/polymarket/collector/deribit/futures

Parquet schema (aligned with Deribit API v2 `trades` objects):
  - trade_timestamp: uint64 (exchange trade time in epoch milliseconds)
  - symbol: string          (Deribit instrument_name, e.g. "BTC-PERPETUAL")
  - trade_id: string        (unique Deribit trade ID, e.g. "ETH-2696055" or "277976")
  - trade_seq: int64        (sequential per-instrument trade index)
  - direction: string       ("buy" or "sell")
  - price: double           (trade execution price)
  - amount: double          (trade volume: USD notional for inverse, base for linear)
  - contracts: double       (nullable; number of contracts traded)
  - mark_price: double      (nullable; mark price at execution)
  - index_price: double     (nullable; index price at execution)
  - tick_direction: int32   (nullable; Deribit tick direction 0-3)
  - liquidation: string     (nullable; "M", "T", "MT", or null)
  - timestamp: string       (RFC3339 UTC timestamp with millisecond precision)
"""

import argparse
from collections import defaultdict
import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
import sys
import time
from typing import Any, Mapping

import httpx
import pyarrow as pa
import pyarrow.parquet as pq


DEFAULT_ROOT_DIR = "/data/polymarket/collector/deribit/futures"
DERIBIT_HISTORY_API_BASE_URL = "https://history.deribit.com/api/v2"
DERIBIT_TRADES_BY_TIME_URL = f"{DERIBIT_HISTORY_API_BASE_URL}/public/get_last_trades_by_instrument_and_time"
DERIBIT_TRADES_BY_SEQ_URL = f"{DERIBIT_HISTORY_API_BASE_URL}/public/get_last_trades_by_instrument"

DEFAULT_PAGE_SIZE = 1000
MAX_PAGE_SIZE = 10000
DEFAULT_BASE_DELAY = 0.05

DERIBIT_TRADES_PARQUET_SCHEMA = pa.schema(
    [
        ("trade_timestamp", pa.uint64()),
        ("symbol", pa.string()),
        ("trade_id", pa.string()),
        ("trade_seq", pa.int64()),
        ("direction", pa.string()),
        ("price", pa.float64()),
        ("amount", pa.float64()),
        ("contracts", pa.float64()),
        ("mark_price", pa.float64()),
        ("index_price", pa.float64()),
        ("tick_direction", pa.int32()),
        ("liquidation", pa.string()),
        ("timestamp", pa.string()),
    ]
)

DIRECTION_MAP = {
    "buy": "buy",
    "sell": "sell",
}

DERIBIT_RATE_LIMIT_CODES = {10028}


class DailyColumnBuffer:
    """
    Columnar in-memory buffer for a single UTC day's Deribit trades.
    Avoids per-row Python dictionary allocations and converts directly into
    typed PyArrow arrays and ZSTD-compressed Parquet.
    """

    __slots__ = (
        "trade_timestamp",
        "trade_id",
        "trade_seq",
        "direction",
        "price",
        "amount",
        "contracts",
        "mark_price",
        "index_price",
        "tick_direction",
        "liquidation",
        "timestamp",
    )

    def __init__(self) -> None:
        self.trade_timestamp: list[int] = []
        self.trade_id: list[str] = []
        self.trade_seq: list[int] = []
        self.direction: list[str] = []
        self.price: list[float] = []
        self.amount: list[float] = []
        self.contracts: list[float | None] = []
        self.mark_price: list[float | None] = []
        self.index_price: list[float | None] = []
        self.tick_direction: list[int | None] = []
        self.liquidation: list[str | None] = []
        self.timestamp: list[str] = []

    def append(
        self,
        trade_timestamp: int,
        trade_id: str,
        trade_seq: int,
        direction: str,
        price: float,
        amount: float,
        contracts: float | None,
        mark_price: float | None,
        index_price: float | None,
        tick_direction: int | None,
        liquidation: str | None,
        timestamp: str,
    ) -> None:
        self.trade_timestamp.append(trade_timestamp)
        self.trade_id.append(trade_id)
        self.trade_seq.append(trade_seq)
        self.direction.append(direction)
        self.price.append(price)
        self.amount.append(amount)
        self.contracts.append(contracts)
        self.mark_price.append(mark_price)
        self.index_price.append(index_price)
        self.tick_direction.append(tick_direction)
        self.liquidation.append(liquidation)
        self.timestamp.append(timestamp)

    def __len__(self) -> int:
        return len(self.trade_timestamp)

    def to_sorted_arrow_table(self, instrument_name: str) -> pa.Table:
        """Constructs a PyArrow Table sorted by (trade_timestamp ASC, trade_seq ASC)."""
        n = len(self.trade_timestamp)
        if n == 0:
            return pa.Table.from_pydict(
                {field.name: [] for field in DERIBIT_TRADES_PARQUET_SCHEMA},
                schema=DERIBIT_TRADES_PARQUET_SCHEMA,
            )

        is_sorted = True
        ts_list = self.trade_timestamp
        seq_list = self.trade_seq
        for i in range(1, n):
            prev_ts = ts_list[i - 1]
            curr_ts = ts_list[i]
            if curr_ts < prev_ts or (curr_ts == prev_ts and seq_list[i] < seq_list[i - 1]):
                is_sorted = False
                break

        if is_sorted:
            ts_col = self.trade_timestamp
            tid_col = self.trade_id
            seq_col = self.trade_seq
            dir_col = self.direction
            price_col = self.price
            amt_col = self.amount
            contracts_col = self.contracts
            mark_col = self.mark_price
            index_col = self.index_price
            tick_col = self.tick_direction
            liq_col = self.liquidation
            iso_col = self.timestamp
        else:
            order = sorted(range(n), key=lambda i: (ts_list[i], seq_list[i]))
            ts_col = [self.trade_timestamp[i] for i in order]
            tid_col = [self.trade_id[i] for i in order]
            seq_col = [self.trade_seq[i] for i in order]
            dir_col = [self.direction[i] for i in order]
            price_col = [self.price[i] for i in order]
            amt_col = [self.amount[i] for i in order]
            contracts_col = [self.contracts[i] for i in order]
            mark_col = [self.mark_price[i] for i in order]
            index_col = [self.index_price[i] for i in order]
            tick_col = [self.tick_direction[i] for i in order]
            liq_col = [self.liquidation[i] for i in order]
            iso_col = [self.timestamp[i] for i in order]

        return pa.Table.from_arrays(
            [
                pa.array(ts_col, type=pa.uint64()),
                pa.repeat(pa.scalar(instrument_name, type=pa.string()), n),
                pa.array(tid_col, type=pa.string()),
                pa.array(seq_col, type=pa.int64()),
                pa.array(dir_col, type=pa.string()),
                pa.array(price_col, type=pa.float64()),
                pa.array(amt_col, type=pa.float64()),
                pa.array(contracts_col, type=pa.float64()),
                pa.array(mark_col, type=pa.float64()),
                pa.array(index_col, type=pa.float64()),
                pa.array(tick_col, type=pa.int32()),
                pa.array(liq_col, type=pa.string()),
                pa.array(iso_col, type=pa.string()),
            ],
            schema=DERIBIT_TRADES_PARQUET_SCHEMA,
        )


def normalize_deribit_instrument(symbol: str) -> str:
    """
    Normalizes a user-supplied symbol into a Deribit futures/perpetual instrument_name.
    Examples:
      'BTC' -> 'BTC-PERPETUAL'
      'BTCUSD' / 'BTC-USD' / 'BTCPERPETUAL' -> 'BTC-PERPETUAL'
      'ETH' / 'ETH-PERPETUAL' -> 'ETH-PERPETUAL'
      'SOL' / 'SOLUSDC' -> 'SOL_USDC-PERPETUAL'
      'BTC-27DEC24' -> 'BTC-27DEC24'
    """
    raw = symbol.strip().upper().replace("/", "-")
    if not raw:
        raise ValueError("Symbol cannot be empty.")

    if raw in ("BTC", "BTCUSD", "BTC-USD", "BTCPERP", "BTCPERPETUAL", "BTC-PERPETUAL"):
        return "BTC-PERPETUAL"
    if raw in ("ETH", "ETHUSD", "ETH-USD", "ETHPERP", "ETHPERPETUAL", "ETH-PERPETUAL"):
        return "ETH-PERPETUAL"

    if "-" in raw:
        return raw

    if raw.endswith("PERPETUAL") and len(raw) > len("PERPETUAL"):
        base = raw[: -len("PERPETUAL")].rstrip("_")
        if base in ("BTC", "ETH"):
            return f"{base}-PERPETUAL"
        if base.endswith("_USDC"):
            return f"{base}-PERPETUAL"
        if base.endswith("USDC") and len(base) > len("USDC"):
            return f"{base[:-4]}_USDC-PERPETUAL"
        return f"{base}-PERPETUAL"

    if raw.endswith("USDC") and len(raw) > len("USDC"):
        base = raw[:-4].rstrip("_")
        return f"{base}_USDC-PERPETUAL"

    return f"{raw}_USDC-PERPETUAL"


def normalize_symbol_folder(instrument_name: str) -> str:
    """Normalizes an instrument name to uppercase alphanumeric folder/file prefix."""
    clean = instrument_name.strip().upper().replace("/", "").replace("-", "").replace("_", "")
    if not clean:
        raise ValueError("Symbol cannot be empty.")
    return clean


def format_rfc3339_millis(epoch_ms: int) -> str:
    """Formats integer Unix epoch milliseconds into RFC3339 UTC string with millisecond precision."""
    dt = datetime.datetime.fromtimestamp(epoch_ms / 1000.0, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{epoch_ms % 1000:03d}Z"


def compute_rate_limit_delay(headers: Mapping[str, str], default_delay: float = DEFAULT_BASE_DELAY) -> float:
    """Computes the delay in seconds before the next request from HTTP rate-limit headers."""
    lower_headers = {k.lower(): v.strip() for k, v in headers.items() if v}
    delay = default_delay

    retry_after = lower_headers.get("retry-after")
    if retry_after:
        try:
            delay = max(delay, float(retry_after))
        except ValueError:
            try:
                retry_dt = parsedate_to_datetime(retry_after)
                if retry_dt.tzinfo is None:
                    retry_dt = retry_dt.replace(tzinfo=datetime.timezone.utc)
                wait_sec = (retry_dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
                if wait_sec > 0:
                    delay = max(delay, wait_sec)
            except Exception:
                pass

    return delay


def fetch_deribit_trades_page(
    client: httpx.Client,
    url: str,
    params: dict[str, Any],
    max_retries: int = 12,
    base_delay: float = DEFAULT_BASE_DELAY,
) -> tuple[list[dict[str, Any]], bool, float]:
    """
    Fetches a single page of trades from a Deribit public REST endpoint with retry and
    rate-limit backoff. Returns (trades, has_more, recommended_sleep_seconds).
    """
    backoff = 1.0
    for attempt in range(1, max_retries + 1):
        try:
            resp = client.get(url, params=params)
            recommended_sleep = compute_rate_limit_delay(resp.headers, default_delay=base_delay)

            if resp.status_code in (429, 500, 502, 503, 504):
                wait_time = max(recommended_sleep, backoff)
                if attempt < max_retries:
                    print(
                        f"  [RateLimit/Server] HTTP {resp.status_code} received, waiting {wait_time:.2f}s "
                        f"(attempt {attempt}/{max_retries})...",
                        flush=True,
                    )
                    time.sleep(wait_time)
                    backoff = min(backoff * 1.8, 30.0)
                    continue
                resp.raise_for_status()

            resp.raise_for_status()
            payload = resp.json()

            if "error" in payload and payload["error"] is not None:
                err = payload["error"]
                err_code = err.get("code") if isinstance(err, dict) else None
                err_msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                err_data = err.get("data", "") if isinstance(err, dict) else ""
                detail = f"{err_msg} ({err_data})" if err_data else err_msg
                if err_code in DERIBIT_RATE_LIMIT_CODES or "too_many_requests" in str(detail).lower():
                    wait_time = max(recommended_sleep, backoff)
                    if attempt < max_retries:
                        print(
                            f"  [RateLimit] Deribit API error {err_code}: {detail}, waiting {wait_time:.2f}s "
                            f"(attempt {attempt}/{max_retries})...",
                            flush=True,
                        )
                        time.sleep(wait_time)
                        backoff = min(backoff * 1.8, 30.0)
                        continue
                raise RuntimeError(f"Deribit API returned error (code={err_code}): {detail}")

            result = payload.get("result")
            if not isinstance(result, dict):
                raise RuntimeError(f"Unexpected Deribit API response format: {payload}")

            trades = result.get("trades")
            if not isinstance(trades, list):
                raise RuntimeError(f"Unexpected Deribit trades field in response: {payload}")

            has_more = bool(result.get("has_more", False))
            return trades, has_more, recommended_sleep

        except (httpx.HTTPError, TimeoutError, ConnectionError) as exc:
            if attempt >= max_retries:
                raise RuntimeError(f"Failed to fetch Deribit trades after {max_retries} attempts: {exc}") from exc
            print(
                f"  [Retry] Network error ({exc}), waiting {backoff:.2f}s "
                f"(attempt {attempt}/{max_retries})...",
                flush=True,
            )
            time.sleep(backoff)
            backoff = min(backoff * 1.8, 30.0)

    raise RuntimeError(f"Exhausted retries fetching Deribit trades from {url}")


def write_daily_parquet_file(
    date_str: str,
    buffer: DailyColumnBuffer,
    trades_dir: Path,
    symbol_folder: str,
    instrument_name: str,
) -> Path:
    """
    Converts a DailyColumnBuffer into a sorted PyArrow Table and atomically writes
    (or overwrites) the daily ZSTD-compressed Parquet file:
      ${Dir}/${SymbolFolder}/trades/${SymbolFolder}-trades-${yyyy-MM-dd}.parquet
    """
    trades_dir.mkdir(parents=True, exist_ok=True)
    dest_path = trades_dir / f"{symbol_folder}-trades-{date_str}.parquet"
    tmp_path = dest_path.with_suffix(".tmp.parquet")

    if tmp_path.exists():
        tmp_path.unlink()

    table = buffer.to_sorted_arrow_table(instrument_name)
    pq.write_table(table, tmp_path, compression="ZSTD", row_group_size=100_000)
    tmp_path.replace(dest_path)
    return dest_path


def _optional_float(val: Any) -> float | None:
    return float(val) if val is not None else None


def _optional_int(val: Any) -> int | None:
    return int(val) if val is not None else None


def _optional_str(val: Any) -> str | None:
    return str(val) if val is not None else None


def download_deribit_futures_trades(
    symbol: str,
    from_date: str,
    to_date: str,
    root_dir: Path | str = DEFAULT_ROOT_DIR,
    page_size: int = DEFAULT_PAGE_SIZE,
    base_delay: float = DEFAULT_BASE_DELAY,
    transport: httpx.BaseTransport | None = None,
) -> list[Path]:
    """
    Downloads Deribit futures/perpetual trades for [from_date, to_date] UTC (inclusive)
    and writes daily Parquet files into:
      <root_dir>/<SYMBOLFOLDER>/trades/<SYMBOLFOLDER>-trades-<YYYY-MM-DD>.parquet

    Strategy:
      1. Locate the first trade in [window_start_ms, window_end_exclusive_ms) via
         `public/get_last_trades_by_instrument_and_time` (sorting=asc).
      2. Switch to gapless sequence-based pagination via `public/get_last_trades_by_instrument`
         (`start_seq = last_trade_seq + 1`, sorting=asc) so bursts of trades within the
         same millisecond can never loop or skip records.
    """
    if page_size < 1 or page_size > MAX_PAGE_SIZE:
        raise ValueError(f"Page size ({page_size}) must be between 1 and {MAX_PAGE_SIZE}.")
    if base_delay < 0:
        raise ValueError(f"Base delay ({base_delay}) cannot be negative.")

    instrument_name = normalize_deribit_instrument(symbol)
    symbol_folder = normalize_symbol_folder(instrument_name)
    trades_dir = Path(root_dir) / symbol_folder / "trades"
    trades_dir.mkdir(parents=True, exist_ok=True)

    start_dt = datetime.date.fromisoformat(from_date.strip())
    end_dt = datetime.date.fromisoformat(to_date.strip())
    if end_dt < start_dt:
        raise ValueError(f"To date ({to_date}) cannot be earlier than From date ({from_date}).")

    window_start_ms = int(
        datetime.datetime.combine(start_dt, datetime.time.min, tzinfo=datetime.timezone.utc).timestamp() * 1000
    )
    window_end_exclusive_ms = int(
        datetime.datetime.combine(
            end_dt + datetime.timedelta(days=1),
            datetime.time.min,
            tzinfo=datetime.timezone.utc,
        ).timestamp()
        * 1000
    )

    seen_trade_seqs: set[int] = set()
    buffers_by_date: dict[str, DailyColumnBuffer] = defaultdict(DailyColumnBuffer)
    written_files: list[Path] = []
    completed_dates: set[str] = set()

    page_count = 0
    total_collected = 0
    t0 = time.time()

    headers = {
        "User-Agent": "PolymarketBot-DeribitFuturesDownloader/1.0",
        "Accept": "application/json",
    }

    next_start_seq: int | None = None

    with httpx.Client(headers=headers, timeout=30.0, http2=False, transport=transport) as client:
        while True:
            t_req_start = time.monotonic()

            if next_start_seq is None:
                url = DERIBIT_TRADES_BY_TIME_URL
                params: dict[str, Any] = {
                    "instrument_name": instrument_name,
                    "start_timestamp": window_start_ms,
                    "end_timestamp": window_end_exclusive_ms - 1,
                    "count": page_size,
                    "sorting": "asc",
                }
            else:
                url = DERIBIT_TRADES_BY_SEQ_URL
                params = {
                    "instrument_name": instrument_name,
                    "start_seq": next_start_seq,
                    "count": page_size,
                    "sorting": "asc",
                }

            raw_trades, has_more, recommended_delay = fetch_deribit_trades_page(
                client=client,
                url=url,
                params=params,
                base_delay=base_delay,
            )
            page_count += 1

            if not raw_trades:
                break

            max_ts_in_page = 0
            max_seq_in_page = -1
            reached_end = False

            for raw_trade in raw_trades:
                seq = int(raw_trade["trade_seq"])
                if seq > max_seq_in_page:
                    max_seq_in_page = seq

                trade_ts_ms = int(raw_trade["timestamp"])
                if trade_ts_ms > max_ts_in_page:
                    max_ts_in_page = trade_ts_ms

                if trade_ts_ms >= window_end_exclusive_ms:
                    reached_end = True
                    continue

                if seq in seen_trade_seqs:
                    continue
                seen_trade_seqs.add(seq)

                if window_start_ms <= trade_ts_ms < window_end_exclusive_ms:
                    direction_raw = str(raw_trade.get("direction", "")).lower()
                    direction = DIRECTION_MAP.get(direction_raw)
                    if direction is None:
                        raise ValueError(f"Unsupported Deribit trade direction: '{direction_raw}'")

                    utc_date_str = datetime.datetime.fromtimestamp(
                        trade_ts_ms / 1000.0, tz=datetime.timezone.utc
                    ).strftime("%Y-%m-%d")

                    buffers_by_date[utc_date_str].append(
                        trade_timestamp=trade_ts_ms,
                        trade_id=str(raw_trade["trade_id"]),
                        trade_seq=seq,
                        direction=direction,
                        price=float(raw_trade["price"]),
                        amount=float(raw_trade["amount"]),
                        contracts=_optional_float(raw_trade.get("contracts")),
                        mark_price=_optional_float(raw_trade.get("mark_price")),
                        index_price=_optional_float(raw_trade.get("index_price")),
                        tick_direction=_optional_int(raw_trade.get("tick_direction")),
                        liquidation=_optional_str(raw_trade.get("liquidation")),
                        timestamp=format_rfc3339_millis(trade_ts_ms),
                    )
                    total_collected += 1

            if page_count % 25 == 0:
                elapsed = time.time() - t0
                current_dt_str = (
                    datetime.datetime.fromtimestamp(max_ts_in_page / 1000.0, tz=datetime.timezone.utc).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    )
                    if max_ts_in_page > 0
                    else "N/A"
                )
                print(
                    f"  [Progress] Page {page_count} | Collected: {total_collected:,} trades | "
                    f"Cursor UTC: {current_dt_str} (seq {max_seq_in_page:,}) | Elapsed: {elapsed:.1f}s",
                    flush=True,
                )

            # Flush any UTC day strictly earlier than (max_ts_in_page - 5s)
            if max_ts_in_page > 0:
                cutoff_date_str = datetime.datetime.fromtimestamp(
                    (max_ts_in_page - 5000) / 1000.0, tz=datetime.timezone.utc
                ).strftime("%Y-%m-%d")
                ready_dates = [
                    d for d in list(buffers_by_date.keys()) if d < cutoff_date_str and d not in completed_dates
                ]
                for d in sorted(ready_dates):
                    day_buf = buffers_by_date.pop(d)
                    if len(day_buf) > 0:
                        pq_path = write_daily_parquet_file(
                            date_str=d,
                            buffer=day_buf,
                            trades_dir=trades_dir,
                            symbol_folder=symbol_folder,
                            instrument_name=instrument_name,
                        )
                        written_files.append(pq_path)
                        completed_dates.add(d)
                        elapsed = time.time() - t0
                        size_kb = pq_path.stat().st_size / 1024.0
                        print(
                            f"  [Saved] {pq_path} ({len(day_buf):,} trades, {size_kb:.1f} KB, "
                            f"page {page_count}, {elapsed:.1f}s)",
                            flush=True,
                        )

            if reached_end or not has_more or max_seq_in_page < 0:
                break

            if next_start_seq is not None and max_seq_in_page < next_start_seq:
                break
            next_start_seq = max_seq_in_page + 1

            elapsed_req = time.monotonic() - t_req_start
            sleep_needed = max(0.0, recommended_delay - elapsed_req)
            if sleep_needed > 0:
                time.sleep(sleep_needed)

    # Flush remaining days in buffer
    for d in sorted(buffers_by_date.keys()):
        if d in completed_dates:
            continue
        day_buf = buffers_by_date[d]
        if len(day_buf) > 0:
            pq_path = write_daily_parquet_file(
                date_str=d,
                buffer=day_buf,
                trades_dir=trades_dir,
                symbol_folder=symbol_folder,
                instrument_name=instrument_name,
            )
            written_files.append(pq_path)
            completed_dates.add(d)
            elapsed = time.time() - t0
            size_kb = pq_path.stat().st_size / 1024.0
            print(
                f"  [Saved] {pq_path} ({len(day_buf):,} trades, {size_kb:.1f} KB, "
                f"total pages {page_count}, {elapsed:.1f}s)",
                flush=True,
            )

    written_files.sort()
    return written_files


def parse_args(args: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download historical Deribit futures/perpetual trades and write daily ZSTD Parquet files."
    )
    parser.add_argument(
        "--symbol",
        "-s",
        "--Symbol",
        "-Symbol",
        dest="symbol",
        type=str,
        default="BTC-PERPETUAL",
        help="Deribit instrument or symbol alias (e.g. BTC-PERPETUAL, BTC, ETH, SOL, BTC-27DEC24). Default: BTC-PERPETUAL.",
    )
    parser.add_argument(
        "--from",
        "-f",
        "--From",
        "-From",
        "--start-date",
        dest="from_date",
        type=str,
        required=True,
        help="Start UTC date inclusive in YYYY-MM-DD format (e.g. 2026-10-12). Required.",
    )
    parser.add_argument(
        "--to",
        "-t",
        "--To",
        "-To",
        "--end-date",
        dest="to_date",
        type=str,
        required=True,
        help="End UTC date inclusive in YYYY-MM-DD format (e.g. 2026-10-12). Required.",
    )
    parser.add_argument(
        "--dir",
        "-d",
        "--Dir",
        "-Dir",
        "--output-dir",
        dest="root_dir",
        type=str,
        default=DEFAULT_ROOT_DIR,
        help=f"Root output directory (default: {DEFAULT_ROOT_DIR}).",
    )
    parser.add_argument(
        "--count",
        "--page-size",
        dest="page_size",
        type=int,
        default=DEFAULT_PAGE_SIZE,
        help=f"Number of trades per API request (1-{MAX_PAGE_SIZE}, default: {DEFAULT_PAGE_SIZE}).",
    )
    parser.add_argument(
        "--delay",
        dest="base_delay",
        type=float,
        default=DEFAULT_BASE_DELAY,
        help=f"Minimum delay between API requests in seconds (default: {DEFAULT_BASE_DELAY}).",
    )
    return parser.parse_args(args)


def main() -> None:
    args = parse_args()
    instrument_name = normalize_deribit_instrument(args.symbol)
    symbol_folder = normalize_symbol_folder(instrument_name)
    target_trades_dir = Path(args.root_dir) / symbol_folder / "trades"

    print("=================================================================", flush=True)
    print(" Deribit Futures Historical Trades Downloader -> Daily Parquet", flush=True)
    print(f" Symbol     : {symbol_folder} (Instrument: {instrument_name})", flush=True)
    print(f" From       : {args.from_date} (inclusive, UTC)", flush=True)
    print(f" To         : {args.to_date} (inclusive, UTC)", flush=True)
    print(f" Page Size  : {args.page_size}", flush=True)
    print(f" Root Dir   : {args.root_dir}", flush=True)
    print(f" Target Dir : {target_trades_dir}", flush=True)
    print("=================================================================", flush=True)

    try:
        written = download_deribit_futures_trades(
            symbol=args.symbol,
            from_date=args.from_date,
            to_date=args.to_date,
            root_dir=args.root_dir,
            page_size=args.page_size,
            base_delay=args.base_delay,
        )
        print("=================================================================", flush=True)
        print(f" Completed! Daily Parquet files written: {len(written)}", flush=True)
        for p in written:
            print(f"   -> {p}", flush=True)
        print("=================================================================", flush=True)
    except Exception as exc:
        print(f"Error downloading Deribit futures trades: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
