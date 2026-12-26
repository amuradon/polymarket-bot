# Polymarket Bot Scripts

Adresář obsahuje skripty pro stahování dat z AWS EC2 Data Collectoru, jejich transformaci a měření síťové latence vůči kryptoměnovým burzám. Skripty jsou dostupné jak pro Windows (PowerShell), tak pro Linux (Bash).

---

## 1. Stahování dat z Data Collectoru (`download-collector-data`)

Stahuje denní Zstandard (`.jsonl.zst`) archivy z EC2 instance na lokální disk se zachováním adresářové struktury, verifikuje integritu a maže stažené soubory z EC2.

### Linux (Bash)
```bash
# Stáhnout data pro konkrétní den
./scripts/download-collector-data.sh -d 2026-10-30 -r /mnt/ebs/polymarket-data/collector/polymarket -o /data/polymarket/collector/polymarket

# Náhled (dry-run) bez stahování a mazání
./scripts/download-collector-data.sh -d 2026-10-30 -n

# Ponechat data na EC2 po stažení
./scripts/download-collector-data.sh -d 2026-10-30 -k

# Rekonciliace a promazání již dříve stažených souborů na EC2
./scripts/download-collector-data.sh -c -o /data/polymarket/collector
```

### Windows (PowerShell)
```powershell
# Stáhnout pouze Polymarket data
.\scripts\download-collector-data.ps1 -Date 2026-10-30 -RemoteBaseDir /mnt/ebs/polymarket-data/collector/polymarket -DestinationDir D:\Crypto\data\Polymarket\collector\polymarket

# Náhled (dry-run)
.\scripts\download-collector-data.ps1 -Date 2026-10-30 -DryRun

# Rekonciliace a promazání již dříve stažených souborů na EC2
.\scripts\download-collector-data.ps1 -CleanAlreadyDownloaded -DestinationDir D:\Crypto\data\Polymarket\collector
```

---

## 2. Konverze JSONL.ZST na Apache Parquet (`convert-to-parquet`)

Konvertuje `.jsonl.zst` archivy do typovaných Apache Parquet (`.parquet`) souborů pomocí DuckDB, řadí záznamy podle `ts ASC` a po ověření smaže původní archivy.

- **Binance Spot `bookTicker`** (`binance/spot/<SYMBOL>/bookTicker/<SYMBOL>-bookTicker-<YYYY-MM-DD>.parquet`): Převede do 7 primitivních sloupců (`ts`, `update_id`, `symbol`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`) seřazených podle `ts ASC, update_id ASC` (`ROW_GROUP_SIZE = 100000`).
- **Binance Futures `bookTicker`** (`binance/futures/<SYMBOL>/bookTicker/<SYMBOL>-bookTicker-<YYYY-MM-DD>.parquet`): Převede do 9 primitivních sloupců (`ts`, `event_time`, `transaction_time`, `update_id`, `symbol`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`) seřazených podle `ts ASC, update_id ASC` (`ROW_GROUP_SIZE = 100000`).
- **Kraken Spot Trades** (`kraken/spot/<SYMBOL>/trades/<SYMBOL>-trades-<YYYY-MM-DD>.parquet`): Rozbalí pole `payload.data[]` z `channel="trade", type="update"` do 9 sloupců (`ts`, `trade_timestamp`, `symbol`, `trade_id`, `side`, `ord_type`, `price`, `qty`, `timestamp`) seřazených podle `ts ASC, trade_id ASC` (`ROW_GROUP_SIZE = 100000`).
- **Coinbase Spot Trades** (`coinbase/spot/<SYMBOL>/trades/<SYMBOL>-trades-<YYYY-MM-DD>.parquet`): Převede události `type="match"` do 8 sloupců (`ts`, `trade_timestamp`, `symbol`, `trade_id`, `side`, `price`, `qty`, `timestamp`) seřazených podle `ts ASC, trade_id ASC` (`ROW_GROUP_SIZE = 100000`).
- **Polymarket CLOB** (`*-updown-*.parquet`): Vytváří kompaktní **10sloupcové primitivní schéma** (`ts`, `server_ts`, `frame_id`, `event_code`, `is_up`, `is_bid`, `tick`, `size`, `up_token_id`, `down_token_id`) seřazené podle `ts ASC, frame_id ASC` (`ROW_GROUP_SIZE = 100000`) bez surového JSON sloupce `payload` a bez událostí `market_lifecycle` / `market_resolved`.

### Linux (Bash)
```bash
# Konverze všech archivů v cílovém adresáři
./scripts/convert-to-parquet.sh -t /data/polymarket/collector

# Náhled bez úprav
./scripts/convert-to-parquet.sh -t /data/polymarket/collector -n

# Filtrování podle data a zachování původních archivů
./scripts/convert-to-parquet.sh -d 2026-10-30 -k

# Filtrování podle typu streamu
./scripts/convert-to-parquet.sh -s aggTrades
```

### Windows (PowerShell)
```powershell
# Konverze všech archivů
.\scripts\convert-to-parquet.ps1 -TargetDir D:\Crypto\data\Polymarket\collector

# Náhled bez úprav
.\scripts\convert-to-parquet.ps1 -DryRun

# Filtrování podle data se zachováním originálů
.\scripts\convert-to-parquet.ps1 -Date 2026-10-30 -KeepOriginal
```

---

## 3. Měření WebSocket latence burz (`measure-exchange-ws-latency`)

Měří jednosměrnou WebSocket síťovou latenci (`t_recv - t_exchange_event`) ze 7 kryptoměnových burz (Binance, Coinbase, Kraken, Bitstamp, Gemini, LMAX Digital, Crypto.com) na instanci AWS EC2 v regionu `eu-west-1` (Dublin). Skript před spuštěním ověří synchronizaci systémových hodin přes `chrony` (AWS Time Sync Service).

### Linux (Bash)
```bash
# Měření všech 7 burz pro BTC (výchozí 100 vzorků)
./scripts/measure-exchange-ws-latency.sh

# Měření pro ETH pouze na vybraných burzách
./scripts/measure-exchange-ws-latency.sh -s ETH -e cryptocom,lmax

# Větší počet vzorků s delším časovým limitem
./scripts/measure-exchange-ws-latency.sh -s BTC -c 200 -d 90
```

### Windows (PowerShell)
```powershell
# Měření všech 7 burz pro BTC
.\scripts\measure-exchange-ws-latency.ps1

# Měření vybraných burz pro ETH
.\scripts\measure-exchange-ws-latency.ps1 -Symbol ETH -Exchanges cryptocom,lmax
```

---

## 4. Stažení historických obchodů z burz

### Příprava prostředí
```powershell
cd .\scripts

# 0. Vytvoření virtuálního prostředí
python -m venv .venv

# 1. Aktivace virtuálního prostředí
.\.venv\Scripts\activate

# 2. Instalace závislostí (včetně pyarrow a httpx)
pip install -r requirements.txt
```

```bash
cd ./scripts

# 0. Vytvoření virtuálního prostředí
python3 -m venv .venv

# 1. Aktivace virtuálního prostředí
source .venv/bin/activate

# 2. Instalace závislostí (včetně pyarrow a httpx)
pip install -r requirements.txt
...
```

### Stažení historických obchodů z Kraken Spot (`download_kraken_trades.py`)

Stahuje historické obchody z Kraken public REST API (`/0/public/Trades`) s respektováním HTTP rate limit hlaviček, sbírá data do sloupcových bufferů a ukládá je jako denní ZSTD-komprimované Parquet soubory ve formátu `${Dir}/${Symbol}/trades/${Symbol}-trades-${yyyy-MM-dd}.parquet`.

```bash
# 3. Stažení obchodů pro USDTUSD (výchozí výstupní adresář D:\Crypto\data\Polymarket\collector\kraken\spot)
python download_kraken_trades.py --symbol USDTUSD --from 2026-11-04 --to 2026-11-09

# Stažení obchodů pro BTCUSD
python download_kraken_trades.py --symbol BTCUSD --from 2026-11-10 --to 2026-11-10

# Stažení obchodů s vlastním kořenovým adresářem
python download_kraken_trades.py --symbol USDTUSD --from 2026-11-04 --to 2026-11-09 --dir D:\Crypto\data\Polymarket\collector\kraken\spot
```

---

### Stažení historických obchodů z Coinbase Spot (`download_coinbase_trades.py`)

Stahuje historické obchody z Coinbase Exchange public REST API (`https://api.exchange.coinbase.com/products/<product-id>/trades`) s využitím binárního vyhledávání počátečního `trade_id`, respektováním HTTP rate limit hlaviček, sběrem dat do sloupcových bufferů a ukládáním do denních ZSTD-komprimovaných Parquet souborů ve formátu `${Dir}/${Symbol}/trades/${Symbol}-trades-${yyyy-MM-dd}.parquet`.

```bash
# Stažení obchodů pro BTCUSD
python download_coinbase_trades.py --symbol BTCUSD --from 2026-11-10 --to 2026-11-10

# Stažení obchodů s vlastním kořenovým adresářem
python download_coinbase_trades.py --symbol USDTUSD --from 2026-11-04 --to 2026-11-09 --dir D:\Crypto\data\Polymarket\collector\kraken\spot
```

## 6. Stažení z Binance spot/futures
```
python download_binance_spot_aggtrades.py -Symbol BTCUSDT -From 2026-11-15 -To 2026-11-16
python download_binance_futures_aggtrades.py -Symbol BTCUSDT -From 2026-11-15 -To 2026-11-16

python download_deribit_trades.py --symbol BTC-PERPETUAL --from 2026-12-01 --to 2026-12-02
```

## 7. Stažení metadat Polymarket trhů
```
python download_polymarket_metadata.py -tf 15m -f 2026-12-04 -t 2026-12-05
```

## 8. Spuštění backtest aplikace

```
./mvnw package -pl backtest -am -DskipTests
java -Xms2g -Xmx4g -XX:+UseZGC -jar backtest/target/quarkus-app/quarkus-run.jar
```
