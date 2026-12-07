package cz.polymarket.bot.engine;

/**
 * Zero-allocation causal replay implementation of {@link ClobLatencyModel} backed by primitive arrays
 * loaded from daily {@code order_latency_YYYY-MM-DD.parquet} archives, seamlessly falling back to a
 * {@link HeuristicClobLatencyModel} whenever no fresh recorded sample covers {@code nowMs}.
 * <p>
 * Strictly causal: only samples with {@code sampleTsMs <= nowMs} are visible at {@code nowMs}, eliminating
 * any lookahead bias. For maker operations, prefers recorded {@code LIVE_ORDER} samples within the last
 * {@code 5_000 ms} (capturing endogenous volatility bursts) and falls back to {@code PROBE} samples within
 * {@code 20_000 ms} before delegating to the heuristic model.
 */
public final class ReplayClobLatencyModel implements ClobLatencyModel {

    /** Category code for {@code MAKER_PLACE}. */
    public static final byte CAT_MAKER_PLACE = 1;
    /** Category code for {@code MAKER_CANCEL}. */
    public static final byte CAT_MAKER_CANCEL = 2;
    /** Category code for {@code TAKER_ORDER}. */
    public static final byte CAT_TAKER_ORDER = 3;

    /** Source code for periodic 10s canary {@code PROBE}. */
    public static final byte SRC_PROBE = 1;
    /** Source code for real {@code LIVE_ORDER}. */
    public static final byte SRC_LIVE_ORDER = 2;

    /** Causal freshness horizon for recorded {@code LIVE_ORDER} samples in ms. */
    public static final long LIVE_ORDER_MAX_AGE_MS = 5_000L;
    /** Causal freshness horizon for recorded 10s {@code PROBE} samples in ms. */
    public static final long PROBE_MAX_AGE_MS = 20_000L;

    private static final long[] EMPTY_LONGS = new long[0];
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final int[] EMPTY_INTS = new int[0];

    private final HeuristicClobLatencyModel fallbackModel;
    private final long symmetricNetworkLatencyMs;

    private long[] tsMs = EMPTY_LONGS;
    private byte[] catCodes = EMPTY_BYTES;
    private byte[] srcCodes = EMPTY_BYTES;
    private int[] totalRttMs = EMPTY_INTS;
    private int[] wsExtraLagMs = EMPTY_INTS;
    private int length = 0;
    private int cursor = 0;

    // Latest causal observations per (category, source)
    private long lastLivePlaceTs = Long.MIN_VALUE;
    private int lastLivePlaceRtt = -1;
    private long lastProbePlaceTs = Long.MIN_VALUE;
    private int lastProbePlaceRtt = -1;

    private long lastLiveCancelTs = Long.MIN_VALUE;
    private int lastLiveCancelRtt = -1;
    private long lastProbeCancelTs = Long.MIN_VALUE;
    private int lastProbeCancelRtt = -1;

    private long lastTakerTs = Long.MIN_VALUE;
    private int lastTakerRtt = -1;

    private long lastWsExtraTs = Long.MIN_VALUE;
    private int lastWsExtraLag = -1;

    /**
     * Constructs a causal replay latency model with heuristic fallback.
     *
     * @param fallbackModel             heuristic fallback model used on dates/windows lacking recorded data
     * @param symmetricNetworkLatencyMs symmetric one-way network latency in ms subtracted twice from recorded RTT
     */
    public ReplayClobLatencyModel(HeuristicClobLatencyModel fallbackModel, long symmetricNetworkLatencyMs) {
        if (fallbackModel == null) {
            throw new IllegalArgumentException("fallbackModel cannot be null");
        }
        if (symmetricNetworkLatencyMs < 0L) {
            throw new IllegalArgumentException("symmetricNetworkLatencyMs must be non-negative");
        }
        this.fallbackModel = fallbackModel;
        this.symmetricNetworkLatencyMs = symmetricNetworkLatencyMs;
    }

    /**
     * Replaces the loaded daily replay dataset with chronologically sorted primitive arrays.
     * Passing empty arrays clears replay state and activates pure heuristic fallback.
     *
     * @param tsMs         submission timestamps in epoch ms UTC (monotonically non-decreasing)
     * @param catCodes     category codes ({@link #CAT_MAKER_PLACE}, {@link #CAT_MAKER_CANCEL}, {@link #CAT_TAKER_ORDER})
     * @param srcCodes     source codes ({@link #SRC_PROBE}, {@link #SRC_LIVE_ORDER})
     * @param totalRttMs   recorded total HTTP RTT in ms
     * @param wsExtraLagMs recorded {@code max(0, wsAckMs - totalRttMs)} in ms, or {@code -1} when unavailable
     */
    public void loadDaySamples(
            long[] tsMs,
            byte[] catCodes,
            byte[] srcCodes,
            int[] totalRttMs,
            int[] wsExtraLagMs) {
        if (tsMs == null || tsMs.length == 0) {
            clearDaySamples();
            return;
        }
        int n = tsMs.length;
        if (catCodes == null || catCodes.length != n
                || srcCodes == null || srcCodes.length != n
                || totalRttMs == null || totalRttMs.length != n
                || wsExtraLagMs == null || wsExtraLagMs.length != n) {
            throw new IllegalArgumentException("All replay latency arrays must have identical length");
        }
        this.tsMs = tsMs;
        this.catCodes = catCodes;
        this.srcCodes = srcCodes;
        this.totalRttMs = totalRttMs;
        this.wsExtraLagMs = wsExtraLagMs;
        this.length = n;
        this.cursor = 0;
        resetLatestState();
    }

    /**
     * Clears any loaded replay arrays so all queries fall back to the heuristic model.
     */
    public void clearDaySamples() {
        this.tsMs = EMPTY_LONGS;
        this.catCodes = EMPTY_BYTES;
        this.srcCodes = EMPTY_BYTES;
        this.totalRttMs = EMPTY_INTS;
        this.wsExtraLagMs = EMPTY_INTS;
        this.length = 0;
        this.cursor = 0;
        resetLatestState();
    }

    private void resetLatestState() {
        lastLivePlaceTs = Long.MIN_VALUE;
        lastLivePlaceRtt = -1;
        lastProbePlaceTs = Long.MIN_VALUE;
        lastProbePlaceRtt = -1;
        lastLiveCancelTs = Long.MIN_VALUE;
        lastLiveCancelRtt = -1;
        lastProbeCancelTs = Long.MIN_VALUE;
        lastProbeCancelRtt = -1;
        lastTakerTs = Long.MIN_VALUE;
        lastTakerRtt = -1;
        lastWsExtraTs = Long.MIN_VALUE;
        lastWsExtraLag = -1;
    }

    @Override
    public void onClobMarketFrame(long nowMs) {
        fallbackModel.onClobMarketFrame(nowMs);
    }

    @Override
    public boolean hasLiveReplayAt(long nowMs) {
        if (length == 0) {
            return false;
        }
        advanceTo(nowMs);
        return isFresh(lastProbePlaceTs, nowMs, PROBE_MAX_AGE_MS)
                || isFresh(lastProbeCancelTs, nowMs, PROBE_MAX_AGE_MS)
                || isFresh(lastLivePlaceTs, nowMs, LIVE_ORDER_MAX_AGE_MS)
                || isFresh(lastLiveCancelTs, nowMs, LIVE_ORDER_MAX_AGE_MS);
    }

    @Override
    public long sampleMakerPlaceClobMs(long nowMs, long tauMs) {
        advanceTo(nowMs);
        if (isFresh(lastLivePlaceTs, nowMs, LIVE_ORDER_MAX_AGE_MS) && lastLivePlaceRtt >= 0) {
            return toServerProcessingMs(lastLivePlaceRtt);
        }
        if (isFresh(lastProbePlaceTs, nowMs, PROBE_MAX_AGE_MS) && lastProbePlaceRtt >= 0) {
            return toServerProcessingMs(lastProbePlaceRtt);
        }
        return fallbackModel.sampleMakerPlaceClobMs(nowMs, tauMs);
    }

    @Override
    public long sampleMakerCancelClobMs(long nowMs, long tauMs) {
        advanceTo(nowMs);
        if (isFresh(lastLiveCancelTs, nowMs, LIVE_ORDER_MAX_AGE_MS) && lastLiveCancelRtt >= 0) {
            return toServerProcessingMs(lastLiveCancelRtt);
        }
        if (isFresh(lastProbeCancelTs, nowMs, PROBE_MAX_AGE_MS) && lastProbeCancelRtt >= 0) {
            return toServerProcessingMs(lastProbeCancelRtt);
        }
        return fallbackModel.sampleMakerCancelClobMs(nowMs, tauMs);
    }

    @Override
    public long sampleTakerClobMs(long nowMs, long tauMs, long baseTakerClobMs) {
        advanceTo(nowMs);
        if (isFresh(lastTakerTs, nowMs, PROBE_MAX_AGE_MS) && lastTakerRtt >= 0) {
            return toServerProcessingMs(lastTakerRtt);
        }
        return fallbackModel.sampleTakerClobMs(nowMs, tauMs, baseTakerClobMs);
    }

    @Override
    public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
        advanceTo(nowMs);
        if (isFresh(lastWsExtraTs, nowMs, PROBE_MAX_AGE_MS) && lastWsExtraLag >= 0) {
            return lastWsExtraLag;
        }
        return fallbackModel.sampleUserWsExtraLagMs(nowMs, tauMs, baseUserWsMs);
    }

    private long toServerProcessingMs(int recordedTotalRttMs) {
        long netRoundTrip = symmetricNetworkLatencyMs * 2L;
        return Math.max(0L, recordedTotalRttMs - netRoundTrip);
    }

    private void advanceTo(long nowMs) {
        while (cursor < length && tsMs[cursor] <= nowMs) {
            long ts = tsMs[cursor];
            byte cat = catCodes[cursor];
            byte src = srcCodes[cursor];
            int rtt = totalRttMs[cursor];
            int wsLag = wsExtraLagMs[cursor];
            cursor++;

            if (rtt >= 0) {
                if (cat == CAT_MAKER_PLACE) {
                    if (src == SRC_LIVE_ORDER) {
                        lastLivePlaceTs = ts;
                        lastLivePlaceRtt = rtt;
                    } else if (src == SRC_PROBE) {
                        lastProbePlaceTs = ts;
                        lastProbePlaceRtt = rtt;
                    }
                } else if (cat == CAT_MAKER_CANCEL) {
                    if (src == SRC_LIVE_ORDER) {
                        lastLiveCancelTs = ts;
                        lastLiveCancelRtt = rtt;
                    } else if (src == SRC_PROBE) {
                        lastProbeCancelTs = ts;
                        lastProbeCancelRtt = rtt;
                    }
                } else if (cat == CAT_TAKER_ORDER) {
                    lastTakerTs = ts;
                    lastTakerRtt = rtt;
                }
            }
            if (wsLag >= 0 && (cat == CAT_MAKER_PLACE || cat == CAT_MAKER_CANCEL)) {
                lastWsExtraTs = ts;
                lastWsExtraLag = wsLag;
            }
        }
    }

    private static boolean isFresh(long sampleTs, long nowMs, long maxAgeMs) {
        return sampleTs != Long.MIN_VALUE && nowMs >= sampleTs && (nowMs - sampleTs) <= maxAgeMs;
    }
}
