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
    /** Category code for {@code BASELINE_TIME} ({@code GET /time}) edge RTT probes. */
    public static final byte CAT_BASELINE_TIME = 4;

    /** Source code for periodic 10s canary {@code PROBE}. */
    public static final byte SRC_PROBE = 1;
    /** Source code for real {@code LIVE_ORDER}. */
    public static final byte SRC_LIVE_ORDER = 2;

    /** Outcome flag for normal non-timeout CLOB responses ({@code OK}, {@code FOK_MISS}, {@code POST_ONLY_REJECT}, etc.). */
    public static final byte OUTCOME_NORMAL = 0;
    /** Outcome flag for Polymarket CLOB HTTP 500 {@code {"error":"order timed out"}} rejections. */
    public static final byte OUTCOME_TIMEOUT_500 = 1;

    /** Causal freshness horizon for recorded {@code LIVE_ORDER} samples in ms. */
    public static final long LIVE_ORDER_MAX_AGE_MS = 5_000L;
    /** Causal freshness horizon for recorded 10s {@code PROBE} samples in ms. */
    public static final long PROBE_MAX_AGE_MS = 20_000L;
    /** Rolling ring capacity of recent {@code BASELINE_TIME} probes (~5.3 minutes at 10s cadence). */
    public static final int BASELINE_WINDOW_SIZE = 32;
    /** Causal freshness horizon for {@code BASELINE_TIME} one-way network estimation in ms. */
    public static final long BASELINE_MAX_AGE_MS = 300_000L;
    /** Sanity ceiling on {@code BASELINE_TIME} RTT in ms excluding transient Cloudflare/TCP hiccups. */
    public static final int MAX_BASELINE_RTT_MS = 200;

    private static final double LIVE_AFTER_TIMEOUT_PROB = 0.43;
    private static final double LIVE_AFTER_SLOW_PROB = 0.38;
    private static final double PROBE_AFTER_TIMEOUT_PROB = 0.15;
    private static final double PROBE_AFTER_SLOW_PROB = 0.10;
    private static final double TAKER_AFTER_TIMEOUT_PROB = 0.40;
    private static final double TAKER_AFTER_SLOW_PROB = 0.38;
    private static final long MAX_REPLAY_TIMEOUT_OVERHEAD_MS = 100L;

    private static final long[] EMPTY_LONGS = new long[0];
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final int[] EMPTY_INTS = new int[0];

    private final HeuristicClobLatencyModel fallbackModel;
    private final int[] baselineRttRing = new int[BASELINE_WINDOW_SIZE];
    private final int[] baselineSortScratch = new int[BASELINE_WINDOW_SIZE];
    private int baselineRingCursor = 0;
    private int baselineRingCount = 0;
    private long lastBaselineTs = Long.MIN_VALUE;
    private long cachedBaselineOneWayMs = SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;

    private long[] tsMs = EMPTY_LONGS;
    private byte[] catCodes = EMPTY_BYTES;
    private byte[] srcCodes = EMPTY_BYTES;
    private int[] totalRttMs = EMPTY_INTS;
    private int[] wsExtraLagMs = EMPTY_INTS;
    private byte[] outcomeFlags = EMPTY_BYTES;
    private int length = 0;
    private int cursor = 0;
    private long replayTimeoutSequence = 0L;

    // Latest causal observations per (category, source)
    private long lastLivePlaceTs = Long.MIN_VALUE;
    private int lastLivePlaceRtt = -1;
    private boolean lastLivePlaceTimedOut = false;
    private long lastProbePlaceTs = Long.MIN_VALUE;
    private int lastProbePlaceRtt = -1;
    private boolean lastProbePlaceTimedOut = false;

    private long lastLiveCancelTs = Long.MIN_VALUE;
    private int lastLiveCancelRtt = -1;
    private long lastProbeCancelTs = Long.MIN_VALUE;
    private int lastProbeCancelRtt = -1;

    private long lastTakerTs = Long.MIN_VALUE;
    private int lastTakerRtt = -1;
    private boolean lastTakerTimedOut = false;

    private long lastWsExtraTs = Long.MIN_VALUE;
    private int lastWsExtraLag = -1;

    /**
     * Constructs a causal replay latency model with heuristic fallback. One-way network transit is
     * derived automatically and causally from recorded {@code BASELINE_TIME} probes (rolling 32-sample
     * {@code p20 / 2}, falling back to {@link SimulatedClobExecutionEngine#DEFAULT_NETWORK_LATENCY_MS}).
     *
     * @param fallbackModel heuristic fallback model used on dates/windows lacking recorded data
     */
    public ReplayClobLatencyModel(HeuristicClobLatencyModel fallbackModel) {
        if (fallbackModel == null) {
            throw new IllegalArgumentException("fallbackModel cannot be null");
        }
        this.fallbackModel = fallbackModel;
    }

    /**
     * Replaces the loaded daily replay dataset with chronologically sorted primitive arrays.
     * Passing empty arrays clears replay state and activates pure heuristic fallback.
     *
     * @param tsMs         submission timestamps in epoch ms UTC (monotonically non-decreasing)
     * @param catCodes     category codes ({@link #CAT_MAKER_PLACE}, {@link #CAT_MAKER_CANCEL}, {@link #CAT_TAKER_ORDER}, {@link #CAT_BASELINE_TIME})
     * @param srcCodes     source codes ({@link #SRC_PROBE}, {@link #SRC_LIVE_ORDER})
     * @param totalRttMs   recorded total HTTP RTT in ms
     * @param wsExtraLagMs recorded {@code max(0, wsAckMs - totalRttMs)} in ms, or {@code -1} when unavailable
     * @param outcomeFlags outcome flags ({@link #OUTCOME_NORMAL}, {@link #OUTCOME_TIMEOUT_500})
     */
    public void loadDaySamples(
            long[] tsMs,
            byte[] catCodes,
            byte[] srcCodes,
            int[] totalRttMs,
            int[] wsExtraLagMs,
            byte[] outcomeFlags) {
        if (tsMs == null || tsMs.length == 0) {
            clearDaySamples();
            return;
        }
        int n = tsMs.length;
        if (catCodes == null || catCodes.length != n
                || srcCodes == null || srcCodes.length != n
                || totalRttMs == null || totalRttMs.length != n
                || wsExtraLagMs == null || wsExtraLagMs.length != n
                || outcomeFlags == null || outcomeFlags.length != n) {
            throw new IllegalArgumentException("All replay latency arrays must have identical length");
        }
        this.tsMs = tsMs;
        this.catCodes = catCodes;
        this.srcCodes = srcCodes;
        this.totalRttMs = totalRttMs;
        this.wsExtraLagMs = wsExtraLagMs;
        this.outcomeFlags = outcomeFlags;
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
        this.outcomeFlags = EMPTY_BYTES;
        this.length = 0;
        this.cursor = 0;
        resetLatestState();
    }

    private void resetLatestState() {
        lastLivePlaceTs = Long.MIN_VALUE;
        lastLivePlaceRtt = -1;
        lastLivePlaceTimedOut = false;
        lastProbePlaceTs = Long.MIN_VALUE;
        lastProbePlaceRtt = -1;
        lastProbePlaceTimedOut = false;
        lastLiveCancelTs = Long.MIN_VALUE;
        lastLiveCancelRtt = -1;
        lastProbeCancelTs = Long.MIN_VALUE;
        lastProbeCancelRtt = -1;
        lastTakerTs = Long.MIN_VALUE;
        lastTakerRtt = -1;
        lastTakerTimedOut = false;
        lastWsExtraTs = Long.MIN_VALUE;
        lastWsExtraLag = -1;
        baselineRingCursor = 0;
        baselineRingCount = 0;
        lastBaselineTs = Long.MIN_VALUE;
        cachedBaselineOneWayMs = SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
    }

    /**
     * Records a single real-time observed CLOB latency sample (from live canary probes or live orders)
     * without heap allocation, updating the same causal state slots used during offline Parquet replay.
     *
     * @param tsMs         observation timestamp in epoch ms UTC
     * @param catCode      category code ({@link #CAT_MAKER_PLACE}, {@link #CAT_MAKER_CANCEL}, {@link #CAT_TAKER_ORDER}, {@link #CAT_BASELINE_TIME})
     * @param srcCode      source code ({@link #SRC_PROBE}, {@link #SRC_LIVE_ORDER})
     * @param totalRttMs   recorded total HTTP RTT in ms, or {@code < 0} for WS-only updates
     * @param wsExtraLagMs recorded {@code max(0, wsAckMs - totalRttMs)} in ms, or {@code < 0} when unavailable
     * @param outcomeFlag  outcome flag ({@link #OUTCOME_NORMAL}, {@link #OUTCOME_TIMEOUT_500})
     */
    public void recordObservedSample(
            long tsMs,
            byte catCode,
            byte srcCode,
            int totalRttMs,
            int wsExtraLagMs,
            byte outcomeFlag) {
        if (tsMs <= 0L) {
            return;
        }
        applySample(tsMs, catCode, srcCode, totalRttMs, wsExtraLagMs, outcomeFlag == OUTCOME_TIMEOUT_500);
    }

    @Override
    public void onClobMarketFrame(long nowMs) {
        fallbackModel.onClobMarketFrame(nowMs);
    }

    @Override
    public boolean hasLiveReplayAt(long nowMs) {
        if (cursor < length) {
            advanceTo(nowMs);
        }
        return isFresh(lastProbePlaceTs, nowMs, PROBE_MAX_AGE_MS)
                || isFresh(lastProbeCancelTs, nowMs, PROBE_MAX_AGE_MS)
                || isFresh(lastLivePlaceTs, nowMs, LIVE_ORDER_MAX_AGE_MS)
                || isFresh(lastLiveCancelTs, nowMs, LIVE_ORDER_MAX_AGE_MS);
    }

    @Override
    public long sampleNetworkOneWayMs(long nowMs) {
        advanceTo(nowMs);
        return isFresh(lastBaselineTs, nowMs, BASELINE_MAX_AGE_MS)
                ? cachedBaselineOneWayMs
                : SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
    }

    @Override
    public long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs) {
        advanceTo(nowMs);
        if (isFresh(lastLivePlaceTs, nowMs, LIVE_ORDER_MAX_AGE_MS) && lastLivePlaceRtt >= 0) {
            return lastLivePlaceRtt;
        }
        if (isFresh(lastProbePlaceTs, nowMs, PROBE_MAX_AGE_MS) && lastProbePlaceRtt >= 0) {
            return lastProbePlaceRtt;
        }
        return fallbackModel.sampleMakerPlaceTotalRttMs(nowMs, tauMs);
    }

    @Override
    public long sampleMakerCancelTotalRttMs(long nowMs, long tauMs) {
        advanceTo(nowMs);
        if (isFresh(lastLiveCancelTs, nowMs, LIVE_ORDER_MAX_AGE_MS) && lastLiveCancelRtt >= 0) {
            return lastLiveCancelRtt;
        }
        if (isFresh(lastProbeCancelTs, nowMs, PROBE_MAX_AGE_MS) && lastProbeCancelRtt >= 0) {
            return lastProbeCancelRtt;
        }
        return fallbackModel.sampleMakerCancelTotalRttMs(nowMs, tauMs);
    }

    @Override
    public long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs) {
        advanceTo(nowMs);
        if (isFresh(lastTakerTs, nowMs, PROBE_MAX_AGE_MS) && lastTakerRtt >= 0) {
            return lastTakerRtt;
        }
        return fallbackModel.sampleTakerTotalRttMs(nowMs, tauMs, baseTakerClobMs);
    }

    @Override
    public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
        advanceTo(nowMs);
        if (isFresh(lastWsExtraTs, nowMs, PROBE_MAX_AGE_MS) && lastWsExtraLag >= 0) {
            return lastWsExtraLag;
        }
        return fallbackModel.sampleUserWsExtraLagMs(nowMs, tauMs, baseUserWsMs);
    }

    @Override
    public long evaluateOrderTimeoutServerMs(long nowMs, long sampledServerMs, boolean isTaker) {
        advanceTo(nowMs);
        double timeoutProb;
        int recordedTimeoutRtt = -1;

        if (!isTaker) {
            if (isFresh(lastLivePlaceTs, nowMs, LIVE_ORDER_MAX_AGE_MS) && lastLivePlaceRtt >= 0) {
                if (lastLivePlaceTimedOut) {
                    timeoutProb = LIVE_AFTER_TIMEOUT_PROB;
                    recordedTimeoutRtt = lastLivePlaceRtt;
                } else if (sampledServerMs >= SERVER_ORDER_TIMEOUT_MS) {
                    timeoutProb = LIVE_AFTER_SLOW_PROB;
                } else {
                    return -1L;
                }
            } else if (isFresh(lastProbePlaceTs, nowMs, PROBE_MAX_AGE_MS) && lastProbePlaceRtt >= 0) {
                if (lastProbePlaceTimedOut) {
                    timeoutProb = PROBE_AFTER_TIMEOUT_PROB;
                    recordedTimeoutRtt = lastProbePlaceRtt;
                } else if (sampledServerMs >= SERVER_ORDER_TIMEOUT_MS) {
                    timeoutProb = PROBE_AFTER_SLOW_PROB;
                } else {
                    return -1L;
                }
            } else {
                return fallbackModel.evaluateOrderTimeoutServerMs(nowMs, sampledServerMs, false);
            }
        } else {
            if (isFresh(lastTakerTs, nowMs, PROBE_MAX_AGE_MS) && lastTakerRtt >= 0) {
                if (lastTakerTimedOut) {
                    timeoutProb = TAKER_AFTER_TIMEOUT_PROB;
                    recordedTimeoutRtt = lastTakerRtt;
                } else if (sampledServerMs >= SERVER_ORDER_TIMEOUT_MS) {
                    timeoutProb = TAKER_AFTER_SLOW_PROB;
                } else {
                    return -1L;
                }
            } else {
                return fallbackModel.evaluateOrderTimeoutServerMs(nowMs, sampledServerMs, true);
            }
        }

        long salt = isTaker ? 0x3C4D_5E6F_7081_92A3L : 0x1A2B_3C4D_5E6F_7081L;
        long rngState = fallbackModel.getConfig().seed()
                ^ (nowMs * 0x9E3779B97F4A7C15L)
                ^ salt
                ^ (++replayTimeoutSequence * 0xBF58476D1CE4E5B9L);
        double u = HeuristicClobLatencyModel.toUnitOpen(HeuristicClobLatencyModel.splitMix64(rngState));
        if (u >= timeoutProb) {
            return -1L;
        }
        if (recordedTimeoutRtt >= 0) {
            long netOneWay = sampleNetworkOneWayMs(nowMs);
            long recordedServerMs = Math.max(0L, recordedTimeoutRtt - 2L * netOneWay);
            return Math.clamp(
                    recordedServerMs,
                    SERVER_ORDER_TIMEOUT_MS,
                    SERVER_ORDER_TIMEOUT_MS + MAX_REPLAY_TIMEOUT_OVERHEAD_MS);
        }
        return SERVER_ORDER_TIMEOUT_MS + HeuristicClobLatencyModel.sampleTimeoutOverheadMs(rngState);
    }

    private void recomputeBaselineOneWayMs() {
        int n = baselineRingCount;
        System.arraycopy(baselineRttRing, 0, baselineSortScratch, 0, n);
        for (int i = 1; i < n; i++) {
            int key = baselineSortScratch[i];
            int j = i - 1;
            while (j >= 0 && baselineSortScratch[j] > key) {
                baselineSortScratch[j + 1] = baselineSortScratch[j];
                j--;
            }
            baselineSortScratch[j + 1] = key;
        }
        int p20Idx = (int) ((n - 1) * 0.20);
        int p20Rtt = baselineSortScratch[p20Idx];
        cachedBaselineOneWayMs = Math.max(1L, (p20Rtt + 1L) / 2L);
    }

    private void advanceTo(long nowMs) {
        while (cursor < length && tsMs[cursor] <= nowMs) {
            long ts = tsMs[cursor];
            byte cat = catCodes[cursor];
            byte src = srcCodes[cursor];
            int rtt = totalRttMs[cursor];
            int wsLag = wsExtraLagMs[cursor];
            boolean timedOut = outcomeFlags[cursor] == OUTCOME_TIMEOUT_500;
            cursor++;
            applySample(ts, cat, src, rtt, wsLag, timedOut);
        }
    }

    private void applySample(long ts, byte cat, byte src, int rtt, int wsLag, boolean timedOut) {
        if (cat == CAT_BASELINE_TIME) {
            if (rtt > 0 && rtt <= MAX_BASELINE_RTT_MS && ts >= lastBaselineTs) {
                lastBaselineTs = ts;
                baselineRttRing[baselineRingCursor] = rtt;
                baselineRingCursor = (baselineRingCursor + 1) % BASELINE_WINDOW_SIZE;
                if (baselineRingCount < BASELINE_WINDOW_SIZE) {
                    baselineRingCount++;
                }
                recomputeBaselineOneWayMs();
            }
            return;
        }
        if (rtt >= 0) {
            if (cat == CAT_MAKER_PLACE) {
                if (src == SRC_LIVE_ORDER) {
                    if (ts >= lastLivePlaceTs) {
                        lastLivePlaceTs = ts;
                        lastLivePlaceRtt = rtt;
                        lastLivePlaceTimedOut = timedOut;
                    }
                } else if (src == SRC_PROBE) {
                    if (ts >= lastProbePlaceTs) {
                        lastProbePlaceTs = ts;
                        lastProbePlaceRtt = rtt;
                        lastProbePlaceTimedOut = timedOut;
                    }
                }
            } else if (cat == CAT_MAKER_CANCEL) {
                if (src == SRC_LIVE_ORDER) {
                    if (ts >= lastLiveCancelTs) {
                        lastLiveCancelTs = ts;
                        lastLiveCancelRtt = rtt;
                    }
                } else if (src == SRC_PROBE) {
                    if (ts >= lastProbeCancelTs) {
                        lastProbeCancelTs = ts;
                        lastProbeCancelRtt = rtt;
                    }
                }
            } else if (cat == CAT_TAKER_ORDER) {
                if (ts >= lastTakerTs) {
                    lastTakerTs = ts;
                    lastTakerRtt = rtt;
                    lastTakerTimedOut = timedOut;
                }
            }
        }
        if (wsLag >= 0 && (cat == CAT_MAKER_PLACE || cat == CAT_MAKER_CANCEL) && ts >= lastWsExtraTs) {
            lastWsExtraTs = ts;
            lastWsExtraLag = wsLag;
        }
    }

    private static boolean isFresh(long sampleTs, long nowMs, long maxAgeMs) {
        return sampleTs != Long.MIN_VALUE && nowMs >= sampleTs && (nowMs - sampleTs) <= maxAgeMs;
    }
}
