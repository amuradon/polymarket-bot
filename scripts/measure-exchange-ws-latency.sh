#!/usr/bin/env bash
#
# measure-exchange-ws-latency.sh
#
# Measures one-way WebSocket network latency from Binance Spot, Binance Futures (bookTicker),
# Coinbase Spot, Kraken Spot, Bitstamp Spot, Gemini Spot, LMAX Digital, Crypto.com, Deribit,
# OKX Spot, and Bybit EU Spot to the active Blue/Green Polymarket Bot AWS EC2 instance
# (default eu-west-2 London) via AWS Systems Manager (SSM) without SSH.
#

set -euo pipefail

# ANSI color codes
COLOR_RESET="\033[0m"
COLOR_CYAN="\033[1;36m"
COLOR_GREEN="\033[1;32m"
COLOR_YELLOW="\033[1;33m"
COLOR_RED="\033[1;31m"
COLOR_WHITE="\033[1;37m"

log_info() {
    echo -e "${COLOR_CYAN}$*${COLOR_RESET}"
}
log_success() {
    echo -e "${COLOR_GREEN}$*${COLOR_RESET}"
}
log_warn() {
    echo -e "${COLOR_YELLOW}$*${COLOR_RESET}"
}
log_error() {
    echo -e "${COLOR_RED}$*${COLOR_RESET}" >&2
}

usage() {
    cat <<EOF
Usage:
  $(basename "$0") [options]

Options:
  -i, --instance-id <id>        Target EC2 Instance ID override (default: active Blue/Green instance via EIP on --base-stack)
      --base-stack <name>       Base infrastructure stack name (default: polymarket-bot-base)
      --ec2-stack <name>        Optional explicit Blue/Green EC2 stack name (e.g. polymarket-bot-ec2-green)
      --aws-region <region>     AWS Region (default: eu-west-2)
  -s, --symbol <sym>            Cryptocurrency symbol to benchmark (e.g. BTC, ETH, SOL, BTCUSDT).
                                (Default: BTC)
  -c, --sample-count <num>      Target trade event samples per exchange (5-5000, Default: 100).
  -d, --duration <sec>          Maximum duration timeout in seconds (5-600, Default: 60).
  -e, --exchanges <list>        Comma-separated list of exchanges to benchmark.
                                Options: binance, binancefutures, coinbase, kraken, bitstamp, gemini, lmax, cryptocom, deribit, okx, bybiteu.
                                (Default: all eleven)
  -l, --log-dir <path>          Output directory for benchmark logs.
                                (Default: ./logs/latency)
      --clean-remote-env        Removes /var/tmp/ws_bench_env on EC2 after benchmark execution.
      --help                    Display this help message.

Examples:
  $(basename "$0")
  $(basename "$0") -c 200 -d 30
  $(basename "$0") -s ETH -e cryptocom,lmax
  $(basename "$0") -s SOL -c 50 -e binance,coinbase,kraken
  $(basename "$0") -s BTC -e deribit,okx,bybiteu
EOF
    exit "${1:-0}"
}

# Defaults
INSTANCE_ID=""
BASE_STACK_NAME="polymarket-bot-base"
EC2_STACK_NAME=""
AWS_REGION="eu-west-2"
SYMBOL="BTC"
SAMPLE_COUNT=100
DURATION_SECONDS=60
EXCHANGES_ARG="binance,binancefutures,coinbase,kraken,bitstamp,gemini,lmax,cryptocom,deribit,okx,bybiteu"
LOG_DIR="./logs/latency"
CLEAN_REMOTE_ENV=false

require_arg() {
    if [[ $# -lt 2 || -z "$2" ]]; then
        log_error "Missing value for option '$1'."
        exit 1
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -i|--instance-id)
            require_arg "$1" "${2:-}"
            INSTANCE_ID="$2"
            shift 2
            ;;
        --base-stack)
            require_arg "$1" "${2:-}"
            BASE_STACK_NAME="$2"
            shift 2
            ;;
        --ec2-stack)
            require_arg "$1" "${2:-}"
            EC2_STACK_NAME="$2"
            shift 2
            ;;
        --aws-region)
            require_arg "$1" "${2:-}"
            AWS_REGION="$2"
            shift 2
            ;;
        -s|--symbol)
            require_arg "$1" "${2:-}"
            SYMBOL="$2"
            shift 2
            ;;
        -c|--sample-count)
            require_arg "$1" "${2:-}"
            SAMPLE_COUNT="$2"
            shift 2
            ;;
        -d|--duration)
            require_arg "$1" "${2:-}"
            DURATION_SECONDS="$2"
            shift 2
            ;;
        -e|--exchanges)
            require_arg "$1" "${2:-}"
            EXCHANGES_ARG="$2"
            shift 2
            ;;
        -l|--log-dir)
            require_arg "$1" "${2:-}"
            LOG_DIR="$2"
            shift 2
            ;;
        --clean-remote-env)
            CLEAN_REMOTE_ENV=true
            shift
            ;;
        --help)
            usage
            ;;
        *)
            log_error "Unknown option: $1"
            usage 1
            ;;
    esac
done

for bin in aws jq python3 base64; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        log_error "Required command '$bin' is not installed or not in PATH."
        exit 1
    fi
done

if [[ ! "$AWS_REGION" =~ ^[a-z0-9-]+$ ]]; then
    log_error "Invalid AWS region '$AWS_REGION'."
    exit 1
fi

if ! [[ "$SAMPLE_COUNT" =~ ^[0-9]+$ ]] || [ "$SAMPLE_COUNT" -lt 5 ] || [ "$SAMPLE_COUNT" -gt 5000 ]; then
    log_error "Sample count '$SAMPLE_COUNT' must be an integer between 5 and 5000."
    exit 1
fi

if ! [[ "$DURATION_SECONDS" =~ ^[0-9]+$ ]] || [ "$DURATION_SECONDS" -lt 5 ] || [ "$DURATION_SECONDS" -gt 600 ]; then
    log_error "Duration '$DURATION_SECONDS' must be an integer between 5 and 600."
    exit 1
fi

if [ -z "$INSTANCE_ID" ] && [ -n "$EC2_STACK_NAME" ]; then
    INSTANCE_ID=$(aws cloudformation describe-stacks \
        --stack-name "${EC2_STACK_NAME}" \
        --region "${AWS_REGION}" \
        --query "Stacks[0].Outputs[?OutputKey=='InstanceId'].OutputValue" \
        --output text 2>/dev/null || true)
    if [ "$INSTANCE_ID" = "None" ]; then
        INSTANCE_ID=""
    fi
fi

if [ -z "$INSTANCE_ID" ] && [ -z "$EC2_STACK_NAME" ]; then
    EIP_ALLOC_ID=$(aws cloudformation describe-stacks \
        --stack-name "${BASE_STACK_NAME}" \
        --region "${AWS_REGION}" \
        --query "Stacks[0].Outputs[?OutputKey=='EipAllocationId'].OutputValue" \
        --output text 2>/dev/null || true)
    if [ -n "$EIP_ALLOC_ID" ] && [ "$EIP_ALLOC_ID" != "None" ]; then
        INSTANCE_ID=$(aws ec2 describe-addresses \
            --region "${AWS_REGION}" \
            --allocation-ids "${EIP_ALLOC_ID}" \
            --query "Addresses[0].InstanceId" \
            --output text 2>/dev/null || true)
        if [ "$INSTANCE_ID" = "None" ]; then
            INSTANCE_ID=""
        fi
    fi
    if [ -z "$INSTANCE_ID" ]; then
        for candidate in "polymarket-bot-ec2-green" "polymarket-bot-ec2-blue"; do
            CAND_ID=$(aws cloudformation describe-stacks \
                --stack-name "${candidate}" \
                --region "${AWS_REGION}" \
                --query "Stacks[0].Outputs[?OutputKey=='InstanceId'].OutputValue" \
                --output text 2>/dev/null || true)
            if [ -n "$CAND_ID" ] && [ "$CAND_ID" != "None" ]; then
                INSTANCE_ID="$CAND_ID"
                break
            fi
        done
    fi
fi

if [ -z "$INSTANCE_ID" ] || ! [[ "$INSTANCE_ID" =~ ^(i|mi)-[0-9a-f]+$ ]]; then
    log_error "Could not resolve an active EC2 Instance ID in ${AWS_REGION}. Specify -i|--instance-id or --ec2-stack explicitly."
    exit 1
fi

# Normalize symbol
CLEAN_SYMBOL=$(echo "$SYMBOL" | tr '[:lower:]' '[:upper:]' | tr -d -- '-/')
if [[ "$CLEAN_SYMBOL" == *USDT ]]; then
    BASE_SYMBOL="${CLEAN_SYMBOL%USDT}"
elif [[ "$CLEAN_SYMBOL" == *USD ]]; then
    BASE_SYMBOL="${CLEAN_SYMBOL%USD}"
else
    BASE_SYMBOL="$CLEAN_SYMBOL"
fi

BASE_LOWER=$(echo "$BASE_SYMBOL" | tr '[:upper:]' '[:lower:]')

SYM_BINANCE="${BASE_LOWER}usdt"
SYM_BINANCE_FUTURES="${BASE_LOWER}usdt"
SYM_COINBASE="${BASE_SYMBOL}-USD"
SYM_KRAKEN="${BASE_SYMBOL}/USD"
SYM_BITSTAMP="${BASE_LOWER}usd"
SYM_GEMINI="${BASE_LOWER}usd"
SYM_LMAX="${BASE_LOWER}-usd"
SYM_CRYPTOCOM="${BASE_SYMBOL}_USDT"
case "$BASE_SYMBOL" in
    BTC|ETH) SYM_DERIBIT="${BASE_SYMBOL}-PERPETUAL" ;;
    *)       SYM_DERIBIT="${BASE_SYMBOL}_USDC-PERPETUAL" ;;
esac
SYM_OKX="${BASE_SYMBOL}-USDT"
SYM_BYBITEU="${BASE_SYMBOL}USDC"

# Normalize exchanges
declare -a NORMALIZED_EXCHANGES=()
IFS=',' read -ra ADDR <<< "$EXCHANGES_ARG"
for i in "${ADDR[@]}"; do
    cleaned=$(echo "$i" | tr '[:upper:]' '[:lower:]' | tr -d ' ')
    if [ "$cleaned" = "crypto.com" ] || [ "$cleaned" = "cdc" ]; then
        cleaned="cryptocom"
    elif [ "$cleaned" = "bybit" ] || [ "$cleaned" = "bybit-eu" ] || [ "$cleaned" = "bybit_eu" ] || [ "$cleaned" = "bybitue" ]; then
        cleaned="bybiteu"
    elif [ "$cleaned" = "binance-futures" ] || [ "$cleaned" = "binance_futures" ] || [ "$cleaned" = "binancefut" ] || [ "$cleaned" = "bfutures" ]; then
        cleaned="binancefutures"
    fi
    case "$cleaned" in
        binance|binancefutures|coinbase|kraken|bitstamp|gemini|lmax|cryptocom|deribit|okx|bybiteu)
            NORMALIZED_EXCHANGES+=("$cleaned")
            ;;
        "")
            ;;
        *)
            log_error "Invalid exchange '$cleaned'. Supported: binance, binancefutures, coinbase, kraken, bitstamp, gemini, lmax, cryptocom, deribit, okx, bybiteu"
            exit 1
            ;;
    esac
done

if [ ${#NORMALIZED_EXCHANGES[@]} -eq 0 ]; then
    log_error "At least one valid exchange must be specified."
    exit 1
fi

EXCHANGE_PYTHON_LIST=$(printf "'%s', " "${NORMALIZED_EXCHANGES[@]}")
EXCHANGE_PYTHON_LIST="[${EXCHANGE_PYTHON_LIST%, }]"

mkdir -p "$LOG_DIR"
RESOLVED_LOG_DIR=$(cd "$LOG_DIR" && pwd)
TIMESTAMP_STR=$(date +"%Y%m%d-%H%M%S")

run_ssm_shell() {
    local script="$1" timeout="${2:-300}"
    local cmd_id status
    cmd_id=$(aws ssm send-command \
        --region "$AWS_REGION" \
        --instance-ids "$INSTANCE_ID" \
        --document-name "AWS-RunShellScript" \
        --timeout-seconds "$timeout" \
        --parameters "$(jq -nc --arg s "$script" '{commands: [$s]}')" \
        --query "Command.CommandId" --output text)
    for _ in $(seq 1 $(( timeout / 2 + 20 ))); do
        sleep 2
        status=$(aws ssm get-command-invocation \
            --region "$AWS_REGION" \
            --command-id "$cmd_id" \
            --instance-id "$INSTANCE_ID" \
            --query "Status" --output text 2>/dev/null || echo "Pending")
        if [[ "$status" = "Success" || "$status" = "Failed" || "$status" = "Cancelled" || "$status" = "TimedOut" || "$status" = "Undeliverable" || "$status" = "Terminated" ]]; then
            aws ssm get-command-invocation --region "$AWS_REGION" --command-id "$cmd_id" --instance-id "$INSTANCE_ID" \
                --query "StandardOutputContent" --output text
            if [ "$status" != "Success" ]; then
                aws ssm get-command-invocation --region "$AWS_REGION" --command-id "$cmd_id" --instance-id "$INSTANCE_ID" \
                    --query "StandardErrorContent" --output text >&2
                return 1
            fi
            return 0
        fi
    done
    log_error "SSM command ${cmd_id} timed out on ${INSTANCE_ID}."
    return 1
}

log_info "================================================================="
log_info " Polymarket Bot - WebSocket One-Way Latency Benchmark (SSM)"
echo -e "${COLOR_WHITE} EC2 Instance ID   : ${INSTANCE_ID} (AWS ${AWS_REGION})${COLOR_RESET}"
echo -e "${COLOR_WHITE} Base Symbol       : ${BASE_SYMBOL}${COLOR_RESET}"
echo -e "${COLOR_WHITE} Target Samples    : ${SAMPLE_COUNT} per exchange${COLOR_RESET}"
echo -e "${COLOR_WHITE} Max Timeout       : ${DURATION_SECONDS}s${COLOR_RESET}"
echo -e "${COLOR_WHITE} Target Exchanges  : ${EXCHANGES_ARG}${COLOR_RESET}"
echo -e "${COLOR_WHITE} Output Directory  : ${RESOLVED_LOG_DIR}${COLOR_RESET}"
log_info "================================================================="

TEMP_LOCAL_SCRIPT=$(mktemp /tmp/ws_bench_local_XXXXXX.py)
cleanup() {
    rm -f "$TEMP_LOCAL_SCRIPT"
}
trap cleanup EXIT

cat << EOF > "$TEMP_LOCAL_SCRIPT"
import asyncio
import json
import time
import datetime
import math
import websockets

def parse_iso(ts_str):
    if ts_str.endswith('Z'): ts_str = ts_str[:-1] + '+00:00'
    return datetime.datetime.fromisoformat(ts_str).timestamp() * 1000.0

def calc_stats(samples):
    if not samples:
        return None
    s = sorted(samples)
    n = len(s)
    mean_val = sum(s) / n
    variance = sum((x - mean_val) ** 2 for x in s) / (n - 1) if n > 1 else 0.0
    def pct(p):
        idx = int(math.ceil(p / 100.0 * n)) - 1
        return s[max(0, min(idx, n - 1))]
    return {
        'count': n,
        'min_ms': round(s[0], 2),
        'max_ms': round(s[-1], 2),
        'mean_ms': round(mean_val, 2),
        'median_ms': round(pct(50), 2),
        'p90_ms': round(pct(90), 2),
        'p95_ms': round(pct(95), 2),
        'p99_ms': round(pct(99), 2),
        'std_dev_ms': round(math.sqrt(variance), 2),
        'samples': [round(x, 2) for x in samples]
    }

async def bench_binance(symbol, target, timeout):
    samples = []
    uri = f'wss://stream.binance.com:9443/ws/{symbol}@trade'
    try:
        async with websockets.connect(uri) as ws:
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if 'E' in data:
                    samples.append(t_recv - float(data['E']))
    except Exception:
        pass
    return {'exchange': 'Binance Spot', 'symbol': symbol.upper(), 'stats': calc_stats(samples)}

async def bench_binance_futures(symbol, target, timeout):
    samples = []
    uri = f'wss://fstream.binance.com/ws/{symbol}@bookTicker'
    try:
        async with websockets.connect(uri) as ws:
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if 'E' in data:
                    samples.append(t_recv - float(data['E']))
    except Exception:
        pass
    return {'exchange': 'Binance Futures', 'symbol': symbol.upper(), 'stats': calc_stats(samples)}

async def bench_coinbase(symbol, target, timeout):
    samples = []
    uri = 'wss://ws-feed.exchange.coinbase.com'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'type': 'subscribe', 'product_ids': [symbol], 'channels': ['matches']}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('type') == 'match' and 'time' in data:
                    t_exch = parse_iso(data['time'])
                    samples.append(t_recv - t_exch)
    except Exception:
        pass
    return {'exchange': 'Coinbase Spot', 'symbol': symbol, 'stats': calc_stats(samples)}

async def bench_kraken(symbol, target, timeout):
    samples = []
    uri = 'wss://ws.kraken.com/v2'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'method': 'subscribe', 'params': {'channel': 'trade', 'symbol': [symbol]}}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('channel') == 'trade' and data.get('type') == 'update':
                    for t in data.get('data', []):
                        if 'timestamp' in t:
                            t_exch = parse_iso(t['timestamp'])
                            samples.append(t_recv - t_exch)
    except Exception:
        pass
    return {'exchange': 'Kraken Spot', 'symbol': symbol, 'stats': calc_stats(samples)}

async def bench_bitstamp(symbol, target, timeout):
    samples = []
    uri = 'wss://ws.bitstamp.net'
    channel = f'live_trades_{symbol.lower()}'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'event': 'bts:subscribe', 'data': {'channel': channel}}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('event') == 'trade' and 'data' in data:
                    t_data = data['data']
                    micro_ts = t_data.get('microtimestamp')
                    if micro_ts is not None:
                        t_exch = float(micro_ts) / 1000.0
                        samples.append(t_recv - t_exch)
                    elif 'timestamp' in t_data:
                        t_exch = float(t_data['timestamp']) * 1000.0
                        samples.append(t_recv - t_exch)
    except Exception:
        pass
    return {'exchange': 'Bitstamp Spot', 'symbol': symbol.upper(), 'stats': calc_stats(samples)}

async def bench_gemini(symbol, target, timeout):
    samples = []
    uri = 'wss://ws.gemini.com'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'id': '1', 'method': 'SUBSCRIBE', 'params': [f'{symbol.lower()}@trade', f'{symbol.lower()}@bookTicker']}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if 'E' in data:
                    e_val = float(data['E'])
                    t_exch = e_val / 1000000.0 if e_val > 1e16 else (e_val if e_val > 1e11 else e_val * 1000.0)
                    samples.append(t_recv - t_exch)
    except Exception:
        pass
    return {'exchange': 'Gemini Spot', 'symbol': symbol.upper(), 'stats': calc_stats(samples)}

async def bench_lmax(symbol, target, timeout):
    samples = []
    uri = 'wss://public-data-api.london-digital.lmax.com/v1/web-socket'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'type': 'SUBSCRIBE', 'channels': [{'name': 'TICKER', 'instruments': [symbol.lower()]}]}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('type') == 'TICKER' and 'timestamp' in data:
                    t_exch = parse_iso(data['timestamp'])
                    samples.append(t_recv - t_exch)
    except Exception:
        pass
    return {'exchange': 'LMAX Digital', 'symbol': symbol.lower(), 'stats': calc_stats(samples)}

async def bench_cryptocom(symbol, target, timeout):
    samples = []
    uri = 'wss://stream.crypto.com/exchange/v1/market'
    channel = f'trade.{symbol.upper()}'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'id': 1, 'method': 'subscribe', 'params': {'channels': [channel]}}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('method') == 'public/heartbeat':
                    await ws.send(json.dumps({'id': data.get('id'), 'method': 'public/respond-heartbeat'}))
                    continue
                if data.get('id') == 1:
                    continue
                res = data.get('result', {})
                if res.get('channel') == 'trade':
                    for item in res.get('data', []):
                        if 'd' in item:
                            e_val = float(item['d'])
                            t_exch = e_val / 1000000.0 if e_val > 1e16 else (e_val if e_val > 1e11 else e_val * 1000.0)
                            samples.append(t_recv - t_exch)
                        elif 't' in item:
                            samples.append(t_recv - float(item['t']))
    except Exception:
        pass
    return {'exchange': 'Crypto.com', 'symbol': symbol.upper(), 'stats': calc_stats(samples)}

async def bench_deribit(symbol, target, timeout):
    samples = []
    uri = 'wss://www.deribit.com/ws/api/v2'
    channel = f'quote.{symbol}'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'jsonrpc': '2.0', 'id': 1, 'method': 'public/subscribe', 'params': {'channels': [channel]}}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('method') == 'heartbeat':
                    if data.get('params', {}).get('type') == 'test_request':
                        await ws.send(json.dumps({'jsonrpc': '2.0', 'id': 2, 'method': 'public/test', 'params': {}}))
                    continue
                if data.get('method') == 'subscription':
                    params = data.get('params', {})
                    if params.get('channel') == channel:
                        q_data = params.get('data', {})
                        if isinstance(q_data, dict) and 'timestamp' in q_data:
                            samples.append(t_recv - float(q_data['timestamp']))
    except Exception:
        pass
    return {'exchange': 'Deribit', 'symbol': symbol, 'stats': calc_stats(samples)}

async def bench_okx(symbol, target, timeout):
    samples = []
    uri = 'wss://ws.okx.com/ws/v5/public'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'op': 'subscribe', 'args': [{'channel': 'trades', 'instId': symbol}]}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                if msg == 'pong':
                    continue
                data = json.loads(msg)
                if data.get('arg', {}).get('channel') == 'trades' and 'data' in data:
                    for item in data['data']:
                        if 'ts' in item:
                            samples.append(t_recv - float(item['ts']))
    except Exception:
        pass
    return {'exchange': 'OKX Spot', 'symbol': symbol, 'stats': calc_stats(samples)}

async def bench_bybiteu(symbol, target, timeout):
    samples = []
    uri = 'wss://stream.bybit.eu/v5/public/spot'
    topic = f'publicTrade.{symbol}'
    try:
        async with websockets.connect(uri) as ws:
            sub = {'op': 'subscribe', 'args': [topic]}
            await ws.send(json.dumps(sub))
            deadline = time.time() + timeout
            while len(samples) < target and time.time() < deadline:
                rem = max(0.1, deadline - time.time())
                msg = await asyncio.wait_for(ws.recv(), timeout=rem)
                t_recv = time.time() * 1000.0
                data = json.loads(msg)
                if data.get('topic') == topic and 'data' in data:
                    for item in data['data']:
                        if 'T' in item:
                            samples.append(t_recv - float(item['T']))
    except Exception:
        pass
    return {'exchange': 'Bybit EU Spot', 'symbol': symbol, 'stats': calc_stats(samples)}

async def main():
    tasks = []
    active_exchanges = $EXCHANGE_PYTHON_LIST
    if 'binance' in active_exchanges:
        tasks.append(bench_binance('$SYM_BINANCE', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'binancefutures' in active_exchanges:
        tasks.append(bench_binance_futures('$SYM_BINANCE_FUTURES', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'coinbase' in active_exchanges:
        tasks.append(bench_coinbase('$SYM_COINBASE', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'kraken' in active_exchanges:
        tasks.append(bench_kraken('$SYM_KRAKEN', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'bitstamp' in active_exchanges:
        tasks.append(bench_bitstamp('$SYM_BITSTAMP', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'gemini' in active_exchanges:
        tasks.append(bench_gemini('$SYM_GEMINI', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'lmax' in active_exchanges:
        tasks.append(bench_lmax('$SYM_LMAX', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'cryptocom' in active_exchanges:
        tasks.append(bench_cryptocom('$SYM_CRYPTOCOM', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'deribit' in active_exchanges:
        tasks.append(bench_deribit('$SYM_DERIBIT', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'okx' in active_exchanges:
        tasks.append(bench_okx('$SYM_OKX', $SAMPLE_COUNT, $DURATION_SECONDS))
    if 'bybiteu' in active_exchanges:
        tasks.append(bench_bybiteu('$SYM_BYBITEU', $SAMPLE_COUNT, $DURATION_SECONDS))

    results = await asyncio.gather(*tasks)
    print("---BENCHMARK_RESULT_START---")
    print(json.dumps(results))
    print("---BENCHMARK_RESULT_END---")

asyncio.run(main())
EOF

SCRIPT_B64=$(base64 -w0 "$TEMP_LOCAL_SCRIPT")

# Step 1: Chrony clock verification via SSM
log_info "[1/3] Connecting to EC2 via SSM and verifying chrony time synchronization..."
CHRONY_RAW=$(run_ssm_shell "chronyc tracking 2>&1" 60)
REF_ID=$(echo "$CHRONY_RAW" | grep -E "Reference ID" | awk -F': ' '{print $2}' || echo "Unknown")
LAST_OFFSET=$(echo "$CHRONY_RAW" | grep -E "Last offset" | awk -F': ' '{print $2}' || echo "Unknown")
RMS_OFFSET=$(echo "$CHRONY_RAW" | grep -E "RMS offset" | awk -F': ' '{print $2}' || echo "Unknown")

log_success "      Chrony Reference   : $REF_ID (AWS Time Sync Service)"
log_success "      Chrony Last Offset : $LAST_OFFSET"
log_success "      Chrony RMS Offset  : $RMS_OFFSET"

# Step 2 & 3: Prepare isolated venv on CPU 0 (low priority) and execute benchmark via SSM
log_info "[2/3] Preparing /var/tmp/ws_bench_env and running WebSocket latency benchmark on CPU #0..."
REMOTE_CLEAN_FLAG="false"
if [ "$CLEAN_REMOTE_ENV" = true ]; then
    REMOTE_CLEAN_FLAG="true"
fi

REMOTE_RUNNER=$(cat <<EOF
set -euo pipefail
VENV_DIR="/var/tmp/ws_bench_env"
TMP_PY=\$(mktemp /tmp/ws_bench_XXXXXX.py)
cleanup() {
    rm -f "\$TMP_PY"
    if [ "${REMOTE_CLEAN_FLAG}" = "true" ]; then
        rm -rf "\$VENV_DIR"
    fi
}
trap cleanup EXIT
if [ ! -x "\$VENV_DIR/bin/python" ] || [ ! -x "\$VENV_DIR/bin/pip" ]; then
    taskset -c 0 nice -n 19 python3 -m venv "\$VENV_DIR" >/dev/null
fi
if ! "\$VENV_DIR/bin/python" -c "import websockets" 2>/dev/null; then
    taskset -c 0 nice -n 19 "\$VENV_DIR/bin/pip" install -q --disable-pip-version-check websockets >/dev/null
fi
printf '%s' '${SCRIPT_B64}' | base64 -d > "\$TMP_PY"
taskset -c 0 nice -n 10 "\$VENV_DIR/bin/python" "\$TMP_PY"
EOF
)

START_BENCH=$(date +%s)
BENCH_OUTPUT=$(run_ssm_shell "$REMOTE_RUNNER" $(( DURATION_SECONDS + 180 )))
END_BENCH=$(date +%s)
BENCH_DURATION=$(( END_BENCH - START_BENCH ))

JSON_PAYLOAD=$(echo "$BENCH_OUTPUT" | sed -n '/---BENCHMARK_RESULT_START---/,/---BENCHMARK_RESULT_END---/{//!p}')

if [ -z "$JSON_PAYLOAD" ]; then
    log_error "Failed to retrieve JSON payload from EC2 benchmark output:\n$BENCH_OUTPUT"
    exit 1
fi

log_info "[3/3] Formatting results and persisting logs..."
LOG_FILE_TXT="${RESOLVED_LOG_DIR}/ws-latency-${BASE_SYMBOL}-${TIMESTAMP_STR}.log"
LOG_FILE_JSON="${RESOLVED_LOG_DIR}/ws-latency-${BASE_SYMBOL}-${TIMESTAMP_STR}.json"

python3 - "$JSON_PAYLOAD" "$INSTANCE_ID" "$AWS_REGION" "$BASE_SYMBOL" "$SAMPLE_COUNT" "$BENCH_DURATION" "$REF_ID" "$RMS_OFFSET" "$LOG_FILE_TXT" "$LOG_FILE_JSON" << 'EOF'
import datetime, json, sys

json_raw, instance_id, aws_region, base_symbol, sample_count, bench_duration, ref_id, rms_offset, log_txt, log_json = sys.argv[1:11]
data = json.loads(json_raw)

header = "+-----------------+---------------+---------+---------+---------+---------+---------+---------+---------+---------+---------+"
title  = "| Exchange        | Symbol        | Samples | Min(ms) | Med(ms) | Avg(ms) | P90(ms) | P95(ms) | P99(ms) | Max(ms) |  StdDev |"
lines = [header, title, header]

def fmt(val):
    if val is None:
        return "    N/A"
    return f"{float(val):7.2f}"

for item in data:
    exch = item['exchange']
    sym = item['symbol']
    st = item['stats']
    if st and st.get('count', 0) > 0:
        line = f"| {exch:<15} | {sym:<13} | {st['count']:7d} | {fmt(st['min_ms'])} | {fmt(st['median_ms'])} | {fmt(st['mean_ms'])} | {fmt(st['p90_ms'])} | {fmt(st['p95_ms'])} | {fmt(st['p99_ms'])} | {fmt(st['max_ms'])} | {fmt(st['std_dev_ms'])} |"
    else:
        line = f"| {exch:<15} | {sym:<13} |       0 |     N/A |     N/A |     N/A |     N/A |     N/A |     N/A |     N/A |     N/A |"
    lines.append(line)

lines.append(header)
table_str = "\n".join(lines)
ts_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

log_content = f"""===========================================================================================================
 Polymarket Bot - WebSocket One-Way Latency Benchmark (SSM)
 Timestamp          : {ts_utc}
 EC2 Instance ID    : {instance_id} (AWS {aws_region})
 Base Symbol        : {base_symbol}
 Target Samples     : {sample_count} per exchange
 Execution Duration : {bench_duration}s
 Chrony Reference   : {ref_id}
 Chrony RMS Offset  : {rms_offset}
===========================================================================================================

{table_str}
"""

print("\n===========================================================================================================")
print(" Benchmark Results: One-Way WebSocket Latency (t_recv - t_event)")
print(f" EC2 Region: AWS {aws_region} | Execution Time: {bench_duration}s")
print("===========================================================================================================")
print(table_str)

with open(log_txt, "w", encoding="utf-8") as f:
    f.write(log_content)

with open(log_json, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)
EOF

log_info " Persistent Text Log : $LOG_FILE_TXT"
log_info " Raw JSON Metrics    : $LOG_FILE_JSON"
log_info "==========================================================================================================="
