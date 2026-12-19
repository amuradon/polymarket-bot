package cz.polymarket.bot.monitoring;

import cz.polymarket.bot.collector.storage.DailyOrderLatencyStorageManager;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse;
import cz.polymarket.bot.engine.ClobLatencyModel;
import cz.polymarket.bot.web.OrderLatencyQueryDto;
import cz.polymarket.bot.web.OrderLatencyQueryDto.CategoryStatsDto;
import cz.polymarket.bot.web.OrderLatencyQueryDto.LatencyPointDto;
import io.quarkus.scheduler.Scheduled;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Central off-hot-path coordinator correlating Polymarket CLOB order signing, external HTTP/2 transit,
 * and {@code /ws/user} confirmation latencies across both 10-second canary probes and real {@code LIVE} orders.
 * <p>
 * Retains the current UTC day's samples in memory (reloaded from {@link DailyOrderLatencyStorageManager} on startup)
 * and serves CloudWatch-style windowed queries and percentile aggregations for the live dashboard.
 */
@ApplicationScoped
public class OrderLatencyTracker {

    /** Maximum number of samples retained in memory for the current UTC day. */
    public static final int MAX_IN_MEMORY_SAMPLES = 200_000;

    /** Maximum number of raw points returned before automatic downsampling engages. */
    private static final int MAX_RAW_RETURN_POINTS = 2_500;

    /** Grace period in ms after HTTP completion waiting for {@code /ws/user} confirmation. */
    private static final long WS_ACK_GRACE_MS = 2_000L;

    /** Retention window in ms for probe order IDs so trailing WS events are never routed to strategies. */
    private static final long PROBE_ORDER_ID_TTL_MS = 120_000L;

    /**
     * Zero-delay callback notified immediately upon HTTP completion or {@code /ws/user} confirmation
     * so live {@link cz.polymarket.bot.engine.ClobCongestionTracker} instances trip without waiting
     * for the 2-second WS grace sweep.
     */
    @FunctionalInterface
    public interface FastLatencyListener {
        /**
         * Invoked when an order or probe latency observation is available.
         *
         * @param category     CLOB operation category ({@code MAKER_PLACE}, {@code MAKER_CANCEL}, {@code TAKER_ORDER}, or {@code BASELINE_TIME})
         * @param source       observation source ({@code PROBE} or {@code LIVE_ORDER})
         * @param timeframe    active timeframe code (e.g. {@code "5m"}, {@code "15m"})
         * @param timestampMs  observation timestamp in epoch ms UTC
         * @param rttMs        HTTP round-trip latency in ms ({@code < 0} when WS-only update)
         * @param wsExtraLagMs {@code /ws/user} extra lag beyond HTTP RTT in ms ({@code < 0} if unavailable)
         * @param timedOut     {@code true} when HTTP response was a CLOB server timeout ({@code >= 4000 ms} rejection/timeout)
         */
        void onFastLatency(
                OrderLatencyCategory category,
                OrderLatencySource source,
                String timeframe,
                long timestampMs,
                long rttMs,
                long wsExtraLagMs,
                boolean timedOut);
    }

    /**
     * Zero-delay callback notified immediately if {@code /ws/user} delivers a {@code TRADE} or {@code MATCHED}
     * event for any synthetic canary probe order ID so {@link ClobLatencyProbeService} can trip its circuit breaker.
     */
    @FunctionalInterface
    public interface ProbeFillListener {
        /**
         * Invoked when an unexpected {@code /ws/user} trade/match event arrives for a probe order ID.
         *
         * @param clobOrderId normalized CLOB order ID
         * @param reason      diagnostic event label (e.g. {@code "WS_USER_TRADE"})
         */
        void onUnexpectedProbeFill(String clobOrderId, String reason);
    }

    private static final class PendingTiming {
        final String mapKey;
        final OrderLatencyCategory category;
        final OrderLatencySource source;
        final String instanceId;
        final String timeframe;
        final long tauMs;
        final long wsMarketLagMs;
        final long timestampMs;
        final long t0Ns;
        final long t1Ns;
        final boolean expectWsAck;

        boolean httpDone;
        long t2Ns;
        long httpCompletedAtMs;
        boolean success;
        String outcome;
        long wsAckNs = -1L;
        boolean finalized;

        PendingTiming(
                String mapKey,
                OrderLatencyCategory category,
                OrderLatencySource source,
                String instanceId,
                String timeframe,
                long tauMs,
                long wsMarketLagMs,
                long timestampMs,
                long t0Ns,
                long t1Ns,
                boolean expectWsAck) {
            this.mapKey = mapKey;
            this.category = category;
            this.source = source;
            this.instanceId = instanceId != null ? instanceId : "";
            this.timeframe = timeframe != null ? timeframe : "";
            this.tauMs = tauMs;
            this.wsMarketLagMs = wsMarketLagMs;
            this.timestampMs = timestampMs;
            this.t0Ns = t0Ns;
            this.t1Ns = t1Ns;
            this.expectWsAck = expectWsAck;
        }
    }

    private final DailyOrderLatencyStorageManager storageManager;
    private final Clock clock;
    private final ConcurrentHashMap<String, PendingTiming> inFlight = new ConcurrentHashMap<>(64);
    private final ConcurrentHashMap<String, Long> probeOrderIds = new ConcurrentHashMap<>(64);
    private final Object samplesLock = new Object();
    private final Deque<OrderLatencySample> todaySamples = new ArrayDeque<>(4_096);
    private LocalDate currentUtcDate;
    private volatile FastLatencyListener fastLatencyListener;
    private volatile ProbeFillListener probeFillListener;

    /**
     * Constructs the tracker with daily Zstd persistence.
     *
     * @param storageManager daily Zstd storage manager
     */
    @Inject
    public OrderLatencyTracker(DailyOrderLatencyStorageManager storageManager) {
        this(storageManager, Clock.systemUTC());
    }

    OrderLatencyTracker(DailyOrderLatencyStorageManager storageManager, Clock clock) {
        if (storageManager == null || clock == null) {
            throw new IllegalArgumentException("storageManager and clock cannot be null");
        }
        this.storageManager = storageManager;
        this.clock = clock;
        this.currentUtcDate = LocalDate.now(clock.withZone(ZoneOffset.UTC));
    }

    /**
     * Reloads today's UTC latency samples from the compressed daily archive on startup.
     */
    @PostConstruct
    public void initFromStorage() {
        LocalDate todayUtc = LocalDate.now(clock.withZone(ZoneOffset.UTC));
        List<OrderLatencySample> loaded = storageManager.loadDaySamples(todayUtc);
        synchronized (samplesLock) {
            currentUtcDate = todayUtc;
            todaySamples.clear();
            int startIdx = Math.max(0, loaded.size() - MAX_IN_MEMORY_SAMPLES);
            for (int i = startIdx; i < loaded.size(); i++) {
                OrderLatencySample s = loaded.get(i);
                if (s != null && s.category() != null && s.source() != null) {
                    todaySamples.addLast(s);
                }
            }
        }
    }

    /**
     * Registers a zero-delay listener receiving CLOB latency observations immediately on HTTP completion
     * or {@code /ws/user} confirmation (before the 2-second persistence grace window).
     *
     * @param listener fast latency listener, or {@code null} to clear
     */
    public void setFastLatencyListener(FastLatencyListener listener) {
        this.fastLatencyListener = listener;
    }

    /**
     * Registers a callback notified immediately when {@code /ws/user} reports an unexpected {@code TRADE}
     * or {@code MATCHED} event for any registered synthetic probe order ID.
     *
     * @param listener unexpected probe fill listener, or {@code null} to clear
     */
    public void setProbeFillListener(ProbeFillListener listener) {
        this.probeFillListener = listener;
    }

    /**
     * Registers an in-flight CLOB order or cancel request right before HTTP dispatch.
     * Must be invoked before the request leaves the JVM so fast {@code /ws/user} frames can be correlated.
     *
     * @param clobOrderId   precomputed or assigned CLOB order ID
     * @param category      operation category
     * @param source        {@link OrderLatencySource#PROBE} or {@link OrderLatencySource#LIVE_ORDER}
     * @param instanceId    owning strategy instance ID (empty for probes)
     * @param timeframe     active timeframe code (e.g. {@code "5m"}, {@code "15m"})
     * @param tauMs         remaining candle time in ms ({@code -1} if N/A)
     * @param wsMarketLagMs observed CLOB market WS one-way lag in ms ({@code -1} if unknown)
     * @param t0Ns          {@link System#nanoTime()} captured before app preparation/signing
     * @param t1Ns          {@link System#nanoTime()} captured right before HTTP dispatch
     * @param expectWsAck   whether to wait up to 2s for a matching {@code /ws/user} confirmation
     */
    public void registerInFlight(
            String clobOrderId,
            OrderLatencyCategory category,
            OrderLatencySource source,
            String instanceId,
            String timeframe,
            long tauMs,
            long wsMarketLagMs,
            long t0Ns,
            long t1Ns,
            boolean expectWsAck) {
        if (category == null || source == null) {
            return;
        }
        String normId = normalizeClobId(clobOrderId);
        if (normId.isEmpty()) {
            return;
        }
        long nowMs = clock.millis();
        if (source == OrderLatencySource.PROBE) {
            probeOrderIds.put(normId, nowMs + PROBE_ORDER_ID_TTL_MS);
        }
        String key = inFlightKey(category, normId);
        PendingTiming pending = new PendingTiming(
                key,
                category,
                source,
                instanceId,
                timeframe,
                tauMs,
                wsMarketLagMs,
                nowMs,
                t0Ns,
                Math.max(t0Ns, t1Ns),
                expectWsAck
        );
        inFlight.put(key, pending);
    }

    /**
     * Checks whether a normalized or raw CLOB order ID belongs to a synthetic canary probe.
     *
     * @param clobOrderId CLOB order ID from {@code /ws/user}
     * @return {@code true} if the order ID originated from {@link ClobLatencyProbeService}
     */
    public boolean isProbeOrderId(String clobOrderId) {
        String normId = normalizeClobId(clobOrderId);
        if (normId.isEmpty()) {
            return false;
        }
        Long expiresAt = probeOrderIds.get(normId);
        return expiresAt != null && expiresAt >= clock.millis();
    }

    /**
     * Completes the HTTP leg of an in-flight CLOB request.
     *
     * @param clobOrderId CLOB order ID used at registration
     * @param category    operation category used at registration
     * @param t2Ns        {@link System#nanoTime()} captured on HTTP response/error callback
     * @param success     {@code true} if the request succeeded or reached its expected terminal state
     * @param outcome     concise outcome tag (e.g. {@code "OK"}, {@code "FOK_MISS"}, {@code "ERROR"})
     */
    public void onHttpCompleted(
            String clobOrderId,
            OrderLatencyCategory category,
            long t2Ns,
            boolean success,
            String outcome) {
        String normId = normalizeClobId(clobOrderId);
        if (normId.isEmpty() || category == null) {
            return;
        }
        String key = inFlightKey(category, normId);
        PendingTiming pending = inFlight.get(key);
        if (pending == null) {
            return;
        }
        OrderLatencySample finalized = null;
        boolean emitFast = false;
        OrderLatencyCategory fastCategory = null;
        OrderLatencySource fastSource = null;
        String fastTimeframe = "";
        long fastTsMs = 0L;
        long fastRttMs = -1L;
        long fastWsExtraMs = -1L;
        boolean fastTimedOut = false;
        synchronized (pending) {
            if (pending.finalized) {
                return;
            }
            pending.httpDone = true;
            pending.t2Ns = Math.max(pending.t1Ns, t2Ns);
            pending.httpCompletedAtMs = clock.millis();
            pending.success = success;
            pending.outcome = outcome != null ? outcome : "";
            if (shouldNotifyFastListener(pending.category, pending.outcome)) {
                emitFast = true;
                fastCategory = pending.category;
                fastSource = pending.source;
                fastTimeframe = pending.timeframe;
                fastTsMs = pending.httpCompletedAtMs;
                fastRttMs = Math.max(0L, Math.round((pending.t2Ns - pending.t0Ns) * 1e-6));
                fastWsExtraMs = pending.wsAckNs >= 0L
                        ? Math.max(0L, Math.round((pending.wsAckNs - pending.t2Ns) * 1e-6))
                        : -1L;
                fastTimedOut = isServerOrderTimeout(pending.outcome, fastRttMs);
            }
            if (!pending.expectWsAck || !success || pending.wsAckNs >= 0L) {
                finalized = finalizeLocked(pending);
            }
        }
        if (emitFast) {
            notifyFastListener(fastCategory, fastSource, fastTimeframe, fastTsMs, fastRttMs, fastWsExtraMs, fastTimedOut);
        }
        if (finalized != null) {
            inFlight.remove(key, pending);
            appendAndPersist(finalized);
        }
    }

    /**
     * Correlates an incoming {@code /ws/user} event with an in-flight CLOB order or cancel request.
     *
     * @param clobOrderId  CLOB order ID
     * @param eventSubType canonical event subtype ({@code "PLACEMENT"}, {@code "CANCELLATION"}, {@code "UPDATE"}, {@code "TRADE"})
     * @param recvNs       {@link System#nanoTime()} captured at WebSocket frame receipt
     */
    public void onUserWsEvent(String clobOrderId, String eventSubType, long recvNs) {
        String normId = normalizeClobId(clobOrderId);
        if (normId.isEmpty()) {
            return;
        }
        String typeUpper = eventSubType != null ? eventSubType.trim().toUpperCase(Locale.ROOT) : "";
        if (("TRADE".equals(typeUpper) || "MATCHED".equals(typeUpper)) && isProbeOrderId(normId)) {
            ProbeFillListener fillListener = this.probeFillListener;
            if (fillListener != null) {
                fillListener.onUnexpectedProbeFill(normId, "WS_USER_" + typeUpper);
            }
        }
        PendingTiming pending = resolvePendingForWs(normId, typeUpper);
        if (pending == null) {
            return;
        }
        OrderLatencySample finalized = null;
        boolean emitFastWs = false;
        OrderLatencyCategory fastCategory = null;
        OrderLatencySource fastSource = null;
        String fastTimeframe = "";
        long fastTsMs = 0L;
        long fastWsExtraMs = -1L;
        synchronized (pending) {
            if (pending.finalized) {
                return;
            }
            if (pending.wsAckNs < 0L) {
                pending.wsAckNs = Math.max(pending.t1Ns, recvNs);
            }
            if (pending.httpDone) {
                if (shouldNotifyFastListener(pending.category, pending.outcome)) {
                    emitFastWs = true;
                    fastCategory = pending.category;
                    fastSource = pending.source;
                    fastTimeframe = pending.timeframe;
                    fastTsMs = clock.millis();
                    fastWsExtraMs = Math.max(0L, Math.round((pending.wsAckNs - pending.t2Ns) * 1e-6));
                }
                finalized = finalizeLocked(pending);
            }
        }
        if (emitFastWs) {
            notifyFastListener(fastCategory, fastSource, fastTimeframe, fastTsMs, -1L, fastWsExtraMs, false);
        }
        if (finalized != null) {
            inFlight.remove(pending.mapKey, pending);
            appendAndPersist(finalized);
        }
    }

    /**
     * Records a completed latency sample that does not wait on {@code /ws/user} correlation
     * (such as {@link OrderLatencyCategory#BASELINE_TIME} or {@link OrderLatencyCategory#BASELINE_HEARTBEAT}).
     * Successful {@link OrderLatencyCategory#BASELINE_TIME} observations also notify the registered
     * {@link FastLatencyListener} immediately so live {@code PAPER} replay models update their causal
     * one-way network latency estimate.
     *
     * @param sample finalized latency sample
     */
    public void recordImmediate(OrderLatencySample sample) {
        if (sample != null) {
            appendAndPersist(sample);
            if (sample.category() == OrderLatencyCategory.BASELINE_TIME
                    && sample.success()
                    && Double.isFinite(sample.totalRttMs())
                    && sample.totalRttMs() > 0.0) {
                long rttMs = Math.max(1L, Math.round(sample.totalRttMs()));
                notifyFastListener(
                        sample.category(),
                        sample.source(),
                        sample.timeframe(),
                        sample.timestampMs(),
                        rttMs,
                        -1L,
                        false);
            }
        }
    }

    /**
     * Returns up to {@code maxCount} most recent successful {@link OrderLatencyCategory#BASELINE_TIME}
     * samples from today's in-memory buffer in chronological order (oldest first) for seeding newly
     * created {@code PAPER} {@link cz.polymarket.bot.engine.ReplayClobLatencyModel} instances.
     *
     * @param maxCount maximum number of samples to return ({@code <= 0} returns empty list)
     * @return chronological list of recent successful {@code BASELINE_TIME} samples
     */
    public List<OrderLatencySample> getRecentBaselineTimeSamples(int maxCount) {
        if (maxCount <= 0) {
            return List.of();
        }
        List<OrderLatencySample> recent = new ArrayList<>(Math.min(maxCount, 64));
        synchronized (samplesLock) {
            Iterator<OrderLatencySample> it = todaySamples.descendingIterator();
            while (it.hasNext() && recent.size() < maxCount) {
                OrderLatencySample s = it.next();
                if (s.category() == OrderLatencyCategory.BASELINE_TIME
                        && s.success()
                        && Double.isFinite(s.totalRttMs())
                        && s.totalRttMs() > 0.0) {
                    recent.add(s);
                }
            }
        }
        Collections.reverse(recent);
        recent.sort(Comparator.comparingLong(OrderLatencySample::timestampMs));
        return recent;
    }

    private static boolean shouldNotifyFastListener(OrderLatencyCategory category, String outcome) {
        if ("EARLY_MISS".equalsIgnoreCase(outcome)) {
            return false;
        }
        return category == OrderLatencyCategory.MAKER_PLACE
                || category == OrderLatencyCategory.MAKER_CANCEL
                || category == OrderLatencyCategory.TAKER_ORDER;
    }

    private static boolean isServerOrderTimeout(String outcome, long rttMs) {
        return rttMs >= ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS
                && ("REJECTED".equalsIgnoreCase(outcome) || "TIMEOUT".equalsIgnoreCase(outcome));
    }

    private void notifyFastListener(
            OrderLatencyCategory category,
            OrderLatencySource source,
            String timeframe,
            long timestampMs,
            long rttMs,
            long wsExtraLagMs,
            boolean timedOut) {
        FastLatencyListener listener = this.fastLatencyListener;
        if (listener != null) {
            listener.onFastLatency(category, source, timeframe, timestampMs, rttMs, wsExtraLagMs, timedOut);
        }
    }

    /**
     * Periodically finalizes pending requests whose 2-second {@code /ws/user} grace window has expired
     * and evicts expired probe order ID markers.
     */
    @Scheduled(every = "1s", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void sweepExpiredInFlight() {
        long nowMs = clock.millis();
        long nowNs = System.nanoTime();
        for (Map.Entry<String, Long> entry : probeOrderIds.entrySet()) {
            if (entry.getValue() < nowMs) {
                probeOrderIds.remove(entry.getKey(), entry.getValue());
            }
        }
        for (Map.Entry<String, PendingTiming> entry : inFlight.entrySet()) {
            PendingTiming pending = entry.getValue();
            OrderLatencySample finalized = null;
            boolean emitTimeoutFast = false;
            OrderLatencyCategory fastCategory = null;
            OrderLatencySource fastSource = null;
            String fastTimeframe = "";
            long fastRttMs = -1L;
            synchronized (pending) {
                if (pending.finalized) {
                    inFlight.remove(entry.getKey(), pending);
                    continue;
                }
                if (pending.httpDone && (nowMs - pending.httpCompletedAtMs) >= WS_ACK_GRACE_MS) {
                    finalized = finalizeLocked(pending);
                } else if (!pending.httpDone && (nowMs - pending.timestampMs) >= 15_000L) {
                    pending.t2Ns = Math.max(pending.t1Ns, nowNs);
                    pending.success = false;
                    pending.outcome = "TIMEOUT";
                    if (shouldNotifyFastListener(pending.category, pending.outcome)) {
                        emitTimeoutFast = true;
                        fastCategory = pending.category;
                        fastSource = pending.source;
                        fastTimeframe = pending.timeframe;
                        fastRttMs = Math.max(15_000L, Math.round((pending.t2Ns - pending.t0Ns) * 1e-6));
                    }
                    finalized = finalizeLocked(pending);
                }
            }
            if (emitTimeoutFast) {
                notifyFastListener(fastCategory, fastSource, fastTimeframe, nowMs, fastRttMs, -1L, true);
            }
            if (finalized != null) {
                inFlight.remove(entry.getKey(), pending);
                appendAndPersist(finalized);
            }
        }
    }

    /**
     * Queries current-day latency samples with CloudWatch-style time-window filtering,
     * statistical aggregation, and per-category summary KPIs.
     *
     * @param requestedFromMs  optional inclusive window start in UTC epoch ms (defaults to UTC midnight today)
     * @param requestedToMs    optional inclusive window end in UTC epoch ms (defaults to current time)
     * @param sourceFilter     source filter ({@code "ALL"}, {@code "PROBE"}, or {@code "LIVE_ORDER"})
     * @param timeframeFilter  timeframe filter ({@code "ALL"}, {@code "5m"}, or {@code "15m"}); global network baselines are retained
     * @param statParam        aggregation statistic ({@code "RAW"}, {@code "AVG"}, {@code "P50"}, {@code "P95"}, {@code "P99"}, or {@code "MAX"})
     * @param requestedBucketS bucket interval in seconds ({@code 0} for raw points or {@code > 0} for time buckets)
     * @param probeEnabled      current runtime state of the canary probe toggle
     * @param probeIntervalSec  configured probe interval in seconds
     * @param probeOrderTripped whether order-submitting probes are currently halted by the fill circuit breaker
     * @param probeTripReason   diagnostic reason for the active circuit-breaker trip (nullable/empty when healthy)
     * @return populated {@link OrderLatencyQueryDto}
     */
    public OrderLatencyQueryDto query(
            Long requestedFromMs,
            Long requestedToMs,
            String sourceFilter,
            String timeframeFilter,
            String statParam,
            int requestedBucketS,
            boolean probeEnabled,
            int probeIntervalSec,
            boolean probeOrderTripped,
            String probeTripReason) {
        long nowMs = clock.millis();
        LocalDate todayUtc = Instant.ofEpochMilli(nowMs).atZone(ZoneOffset.UTC).toLocalDate();
        long todayStartMs = todayUtc.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();

        long fromMs = requestedFromMs != null ? Math.max(todayStartMs, requestedFromMs) : todayStartMs;
        long toMs = requestedToMs != null ? Math.min(nowMs, requestedToMs) : nowMs;
        if (toMs < fromMs) {
            toMs = fromMs;
        }

        OrderLatencySource filterSource = parseSourceFilter(sourceFilter);
        String filterTimeframe = normalizeTimeframeFilter(timeframeFilter);
        String stat = normalizeStat(statParam);

        List<OrderLatencySample> windowSourceSamples = new ArrayList<>();
        int totalToday;
        synchronized (samplesLock) {
            prunePreviousDaysLocked(todayUtc);
            totalToday = todaySamples.size();
            for (OrderLatencySample s : todaySamples) {
                if (s.timestampMs() < fromMs || s.timestampMs() > toMs) {
                    continue;
                }
                if (filterSource != null && s.source() != filterSource) {
                    continue;
                }
                windowSourceSamples.add(s);
            }
        }
        windowSourceSamples.sort(Comparator.comparingLong(OrderLatencySample::timestampMs));

        Map<String, Map<String, CategoryStatsDto>> timeframeSummary = buildTimeframeSummary(windowSourceSamples);
        List<OrderLatencySample> filtered = filterSamplesByTimeframe(windowSourceSamples, filterTimeframe);
        Map<String, CategoryStatsDto> summary = buildSummary(filtered);

        int effectiveBucketSec = Math.max(0, requestedBucketS);
        String effectiveStat = stat;
        if ("RAW".equals(stat) && effectiveBucketSec == 0 && filtered.size() > MAX_RAW_RETURN_POINTS) {
            long spanSec = Math.max(60L, (toMs - fromMs) / 1_000L);
            effectiveBucketSec = (int) Math.max(10L, ((spanSec / 300L + 9L) / 10L) * 10L);
            effectiveStat = "P95";
        } else if (!"RAW".equals(stat) && effectiveBucketSec <= 0) {
            effectiveBucketSec = defaultBucketForRange(toMs - fromMs);
        }

        List<LatencyPointDto> points = (effectiveBucketSec > 0 && !"RAW".equals(effectiveStat))
                ? aggregateIntoBuckets(filtered, effectiveBucketSec, effectiveStat)
                : toRawPoints(filtered);

        return new OrderLatencyQueryDto(
                fromMs,
                toMs,
                nowMs,
                probeEnabled,
                probeIntervalSec,
                probeOrderTripped,
                probeTripReason != null ? probeTripReason : "",
                totalToday,
                effectiveBucketSec,
                effectiveStat,
                summary,
                timeframeSummary,
                points
        );
    }

    /**
     * Determines whether a CLOB {@code POST /order} response indicates an unexpected fill on a synthetic probe
     * (either non-zero filled shares/USDC, non-empty settlement transaction hashes, or {@code status == "matched"}).
     *
     * @param resp response from {@code POST /order} (nullable)
     * @return {@code true} if the response indicates a fill occurred
     */
    public static boolean isUnexpectedProbeFill(ClobOrderResponse resp) {
        if (resp == null) {
            return false;
        }
        if (resp.filledMicroShares("BUY") > 0L || resp.filledMicroUsdc("BUY") > 0L) {
            return true;
        }
        if (resp.transactionsHashes() != null && !resp.transactionsHashes().isEmpty()) {
            return true;
        }
        String status = resp.status() != null ? resp.status().trim() : "";
        return "matched".equalsIgnoreCase(status);
    }

    /**
     * Classifies whether a CLOB {@code FOK} probe response represents an expected zero-fill miss.
     *
     * @param resp response from {@code POST /order}
     * @param ex   optional transport exception
     * @return {@code true} when the FOK order missed without filling or failing transport
     */
    public static boolean isExpectedFokMiss(ClobOrderResponse resp, Throwable ex) {
        if (ex != null || resp == null || isUnexpectedProbeFill(resp)) {
            return false;
        }
        if (resp.success()) {
            return true;
        }
        String err = resp.errorMsg() != null ? resp.errorMsg().toLowerCase(Locale.ROOT) : "";
        return err.contains("no orders found")
                || err.contains("fok")
                || err.contains("fully filled")
                || err.contains("unmatched")
                || err.contains("killed");
    }

    /**
     * Normalizes a CLOB order response or exception into a concise outcome tag shared across live orders and probes.
     *
     * @param resp        CLOB order response (nullable)
     * @param ex          optional transport exception (nullable)
     * @param isTaker     {@code true} for taker orders ({@code FAK} / {@code FOK})
     * @param probeFokTag {@code true} for canary {@code FOK} probes where zero-fill miss is expected
     * @return normalized outcome label
     */
    public static String classifyOrderOutcome(
            ClobOrderResponse resp,
            Throwable ex,
            boolean isTaker,
            boolean probeFokTag) {
        if (ex != null) {
            return "ERROR";
        }
        if (resp == null) {
            return "NULL";
        }
        if (probeFokTag && isUnexpectedProbeFill(resp)) {
            return "UNEXPECTED_FILL";
        }
        String err = resp.errorMsg() != null ? resp.errorMsg().toLowerCase(Locale.ROOT) : "";
        if (!resp.success()) {
            if (err.contains("http 425")
                    || err.contains("status 425")
                    || err.contains("too early")
                    || err.contains("engine restarting")
                    || err.contains("matching engine restarting")) {
                return "ENGINE_RESTARTING";
            }
            if (err.contains("post-only mode") || err.contains("post only mode")) {
                return "MARKET_POST_ONLY";
            }
        }
        if (probeFokTag && isExpectedFokMiss(resp, null)) {
            return "FOK_MISS";
        }
        if (resp.success()) {
            return "OK";
        }
        if (resp.isAlreadyCanceledRejection()) {
            return "ALREADY_CANCELED";
        }
        if (err.contains("post-only") || err.contains("post only")) {
            return "POST_ONLY_REJECT";
        }
        if (err.contains("no orders found") || err.contains("fok") || err.contains("fak")) {
            return "NO_LIQUIDITY";
        }
        if (err.contains("429") || err.contains("rate")) {
            return "HTTP_429";
        }
        if (err.contains("http 400")) {
            return "HTTP_400";
        }
        return "REJECTED";
    }

    private PendingTiming resolvePendingForWs(String normId, String typeUpper) {
        if ("PLACEMENT".equals(typeUpper)) {
            return inFlight.get(inFlightKey(OrderLatencyCategory.MAKER_PLACE, normId));
        }
        if ("CANCELLATION".equals(typeUpper)) {
            return inFlight.get(inFlightKey(OrderLatencyCategory.MAKER_CANCEL, normId));
        }
        if ("TRADE".equals(typeUpper) || "MATCHED".equals(typeUpper)) {
            PendingTiming taker = inFlight.get(inFlightKey(OrderLatencyCategory.TAKER_ORDER, normId));
            if (taker != null) {
                return taker;
            }
            return inFlight.get(inFlightKey(OrderLatencyCategory.MAKER_PLACE, normId));
        }
        PendingTiming maker = inFlight.get(inFlightKey(OrderLatencyCategory.MAKER_PLACE, normId));
        if (maker != null) {
            return maker;
        }
        return inFlight.get(inFlightKey(OrderLatencyCategory.MAKER_CANCEL, normId));
    }

    private OrderLatencySample finalizeLocked(PendingTiming p) {
        p.finalized = true;
        double appMs = round2(Math.max(0.0, (p.t1Ns - p.t0Ns) * 1e-6));
        double httpMs = round2(Math.max(0.0, (p.t2Ns - p.t1Ns) * 1e-6));
        double totalMs = round2(appMs + httpMs);
        Double wsMs = p.wsAckNs >= 0L ? round2(Math.max(0.0, (p.wsAckNs - p.t1Ns) * 1e-6)) : null;
        return new OrderLatencySample(
                p.timestampMs,
                p.category,
                p.source,
                p.instanceId,
                p.timeframe,
                p.tauMs,
                appMs,
                httpMs,
                totalMs,
                wsMs,
                p.wsMarketLagMs,
                p.success,
                p.outcome
        );
    }

    private void appendAndPersist(OrderLatencySample sample) {
        LocalDate sampleDate = Instant.ofEpochMilli(sample.timestampMs()).atZone(ZoneOffset.UTC).toLocalDate();
        synchronized (samplesLock) {
            LocalDate todayUtc = LocalDate.now(clock.withZone(ZoneOffset.UTC));
            prunePreviousDaysLocked(todayUtc);
            if (!sampleDate.isBefore(currentUtcDate)) {
                if (todaySamples.size() >= MAX_IN_MEMORY_SAMPLES) {
                    todaySamples.pollFirst();
                }
                todaySamples.addLast(sample);
            }
        }
        storageManager.recordSample(sample);
    }

    private void prunePreviousDaysLocked(LocalDate todayUtc) {
        if (!todayUtc.equals(currentUtcDate)) {
            long todayStartMs = todayUtc.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            todaySamples.removeIf(s -> s.timestampMs() < todayStartMs);
            currentUtcDate = todayUtc;
        }
    }

    private static Map<String, CategoryStatsDto> buildSummary(List<OrderLatencySample> samples) {
        Map<OrderLatencyCategory, List<OrderLatencySample>> byCategory = new EnumMap<>(OrderLatencyCategory.class);
        for (OrderLatencyCategory cat : OrderLatencyCategory.values()) {
            byCategory.put(cat, new ArrayList<>());
        }
        for (OrderLatencySample s : samples) {
            byCategory.get(s.category()).add(s);
        }
        Map<String, CategoryStatsDto> result = new LinkedHashMap<>();
        for (OrderLatencyCategory cat : OrderLatencyCategory.values()) {
            result.put(cat.name(), computeCategoryStats(byCategory.get(cat)));
        }
        return result;
    }

    private static CategoryStatsDto computeCategoryStats(List<OrderLatencySample> list) {
        int n = list.size();
        if (n == 0) {
            return new CategoryStatsDto(0, 0, 0, null, null, null, null, null, null, null, null, null, null);
        }
        double[] totals = new double[n];
        double[] apps = new double[n];
        double[] wsBuf = new double[n];
        int wsCount = 0;
        int probeCount = 0;
        int liveCount = 0;
        double sumTotal = 0.0;
        double sumApp = 0.0;
        double sumWs = 0.0;
        double maxTotal = 0.0;
        long latestTs = Long.MIN_VALUE;
        double lastTotal = 0.0;

        for (int i = 0; i < n; i++) {
            OrderLatencySample s = list.get(i);
            double tot = s.totalRttMs();
            double app = s.appSignMs();
            totals[i] = tot;
            apps[i] = app;
            sumTotal += tot;
            sumApp += app;
            if (tot > maxTotal) {
                maxTotal = tot;
            }
            if (s.timestampMs() >= latestTs) {
                latestTs = s.timestampMs();
                lastTotal = tot;
            }
            if (s.source() == OrderLatencySource.PROBE) {
                probeCount++;
            } else {
                liveCount++;
            }
            if (s.wsAckMs() != null) {
                double ws = s.wsAckMs();
                wsBuf[wsCount++] = ws;
                sumWs += ws;
            }
        }
        Arrays.sort(totals);
        Arrays.sort(apps);
        Double avgWs = null;
        Double p95Ws = null;
        if (wsCount > 0) {
            Arrays.sort(wsBuf, 0, wsCount);
            avgWs = round2(sumWs / wsCount);
            p95Ws = round2(percentileSorted(wsBuf, wsCount, 0.95));
        }
        return new CategoryStatsDto(
                n,
                probeCount,
                liveCount,
                round2(lastTotal),
                round2(sumTotal / n),
                round2(percentileSorted(totals, n, 0.50)),
                round2(percentileSorted(totals, n, 0.95)),
                round2(percentileSorted(totals, n, 0.99)),
                round2(maxTotal),
                round2(sumApp / n),
                round2(percentileSorted(apps, n, 0.95)),
                avgWs,
                p95Ws
        );
    }

    private static List<LatencyPointDto> toRawPoints(List<OrderLatencySample> samples) {
        List<LatencyPointDto> out = new ArrayList<>(samples.size());
        for (OrderLatencySample s : samples) {
            out.add(new LatencyPointDto(
                    s.timestampMs(),
                    s.category().name(),
                    s.source().name(),
                    s.appSignMs(),
                    s.httpTransitMs(),
                    s.totalRttMs(),
                    s.wsAckMs(),
                    s.success(),
                    s.tauMs(),
                    s.instanceId(),
                    s.timeframe(),
                    s.outcome(),
                    1
            ));
        }
        return out;
    }

    private static List<LatencyPointDto> aggregateIntoBuckets(
            List<OrderLatencySample> samples,
            int bucketSec,
            String stat) {
        long bucketMs = bucketSec * 1_000L;
        Map<String, List<OrderLatencySample>> grouped = new LinkedHashMap<>();
        for (OrderLatencySample s : samples) {
            long bucketTs = (s.timestampMs() / bucketMs) * bucketMs;
            String tf = s.timeframe() != null ? s.timeframe() : "";
            String key = bucketTs + "|" + s.category().name() + "|" + tf;
            grouped.computeIfAbsent(key, ignored -> new ArrayList<>()).add(s);
        }
        List<LatencyPointDto> out = new ArrayList<>(grouped.size());
        for (List<OrderLatencySample> group : grouped.values()) {
            int n = group.size();
            long bucketTs = (group.getFirst().timestampMs() / bucketMs) * bucketMs;
            String catName = group.getFirst().category().name();
            String tf = group.getFirst().timeframe() != null ? group.getFirst().timeframe() : "";
            boolean hasProbe = false;
            boolean hasLive = false;
            boolean allOk = true;
            double[] apps = new double[n];
            double[] https = new double[n];
            double[] tots = new double[n];
            double[] wsVals = new double[n];
            int wsCount = 0;
            for (int i = 0; i < n; i++) {
                OrderLatencySample s = group.get(i);
                apps[i] = s.appSignMs();
                https[i] = s.httpTransitMs();
                tots[i] = s.totalRttMs();
                if (s.wsAckMs() != null) {
                    wsVals[wsCount++] = s.wsAckMs();
                }
                if (s.source() == OrderLatencySource.PROBE) {
                    hasProbe = true;
                } else {
                    hasLive = true;
                }
                if (!s.success()) {
                    allOk = false;
                }
            }
            String src = (hasProbe && hasLive) ? "COMBINED" : (hasLive ? OrderLatencySource.LIVE_ORDER.name() : OrderLatencySource.PROBE.name());
            double appVal = round2(aggregateArray(apps, n, stat));
            double httpVal = round2(aggregateArray(https, n, stat));
            double totVal = round2(aggregateArray(tots, n, stat));
            Double wsVal = wsCount > 0 ? round2(aggregateArray(wsVals, wsCount, stat)) : null;
            out.add(new LatencyPointDto(
                    bucketTs,
                    catName,
                    src,
                    appVal,
                    httpVal,
                    totVal,
                    wsVal,
                    allOk,
                    -1L,
                    "",
                    tf,
                    stat,
                    n
            ));
        }
        return out;
    }

    private static double aggregateArray(double[] values, int len, String stat) {
        if (len <= 0) {
            return 0.0;
        }
        if ("AVG".equals(stat)) {
            double sum = 0.0;
            for (int i = 0; i < len; i++) {
                sum += values[i];
            }
            return sum / len;
        }
        Arrays.sort(values, 0, len);
        return switch (stat) {
            case "P50" -> percentileSorted(values, len, 0.50);
            case "P95" -> percentileSorted(values, len, 0.95);
            case "P99" -> percentileSorted(values, len, 0.99);
            case "MAX" -> values[len - 1];
            default -> percentileSorted(values, len, 0.50);
        };
    }

    private static double percentileSorted(double[] sorted, int len, double quantile) {
        if (len <= 0) {
            return 0.0;
        }
        if (len == 1) {
            return sorted[0];
        }
        double idx = quantile * (len - 1);
        int lo = (int) Math.floor(idx);
        int hi = Math.min(len - 1, (int) Math.ceil(idx));
        double frac = idx - lo;
        return sorted[lo] + frac * (sorted[hi] - sorted[lo]);
    }

    private static int defaultBucketForRange(long rangeMs) {
        if (rangeMs <= 15 * 60_000L) {
            return 10;
        }
        if (rangeMs <= 3 * 3_600_000L) {
            return 60;
        }
        return 300;
    }

    private static Map<String, Map<String, CategoryStatsDto>> buildTimeframeSummary(List<OrderLatencySample> samples) {
        List<OrderLatencySample> samples5m = new ArrayList<>();
        List<OrderLatencySample> samples15m = new ArrayList<>();
        for (OrderLatencySample s : samples) {
            if ("5m".equalsIgnoreCase(s.timeframe())) {
                samples5m.add(s);
            } else if ("15m".equalsIgnoreCase(s.timeframe())) {
                samples15m.add(s);
            }
        }
        Map<String, Map<String, CategoryStatsDto>> result = new LinkedHashMap<>();
        result.put("5m", buildSummary(samples5m));
        result.put("15m", buildSummary(samples15m));
        return result;
    }

    private static List<OrderLatencySample> filterSamplesByTimeframe(
            List<OrderLatencySample> samples,
            String filterTimeframe) {
        if (filterTimeframe == null) {
            return samples;
        }
        List<OrderLatencySample> out = new ArrayList<>(samples.size());
        for (OrderLatencySample s : samples) {
            if (filterTimeframe.equalsIgnoreCase(s.timeframe()) || isGlobalBaseline(s.category())) {
                out.add(s);
            }
        }
        return out;
    }

    private static boolean isGlobalBaseline(OrderLatencyCategory category) {
        return category == OrderLatencyCategory.BASELINE_TIME
                || category == OrderLatencyCategory.BASELINE_HEARTBEAT;
    }

    private static String normalizeTimeframeFilter(String timeframeFilter) {
        if (timeframeFilter == null || timeframeFilter.isBlank() || "ALL".equalsIgnoreCase(timeframeFilter.trim())) {
            return null;
        }
        String norm = timeframeFilter.trim().toLowerCase(Locale.ROOT);
        if ("5m".equals(norm) || "15m".equals(norm)) {
            return norm;
        }
        return null;
    }

    private static OrderLatencySource parseSourceFilter(String sourceFilter) {
        if (sourceFilter == null || sourceFilter.isBlank() || "ALL".equalsIgnoreCase(sourceFilter.trim())) {
            return null;
        }
        if ("PROBE".equalsIgnoreCase(sourceFilter.trim())) {
            return OrderLatencySource.PROBE;
        }
        if ("LIVE_ORDER".equalsIgnoreCase(sourceFilter.trim()) || "LIVE".equalsIgnoreCase(sourceFilter.trim())) {
            return OrderLatencySource.LIVE_ORDER;
        }
        return null;
    }

    private static String normalizeStat(String statParam) {
        if (statParam == null || statParam.isBlank()) {
            return "RAW";
        }
        String up = statParam.trim().toUpperCase(Locale.ROOT);
        return switch (up) {
            case "AVG", "P50", "P95", "P99", "MAX" -> up;
            default -> "RAW";
        };
    }

    private static String inFlightKey(OrderLatencyCategory category, String normClobOrderId) {
        return category.name() + ":" + normClobOrderId;
    }

    private static String normalizeClobId(String id) {
        return id == null ? "" : id.trim().toLowerCase(Locale.ROOT);
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
