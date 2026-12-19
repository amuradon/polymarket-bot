package cz.polymarket.bot.monitoring;

import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderEnvelope;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.engine.StrategyTradingEngine;
import cz.polymarket.bot.engine.StrategyTradingEngine.ProbeTargetSnapshot;
import io.quarkus.logging.Log;
import io.quarkus.scheduler.Scheduled;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Automated 10-second staggered Polymarket CLOB latency probe service running strictly off both
 * the trading hot path and the Vert.x event loop on a dedicated daemon worker thread.
 * <p>
 * Measures baseline edge endpoints and per-market order latency legs for all active timeframes
 * ({@code 5m} and {@code 15m}) in parallel within each 10-second cycle using staggered 2.5s slots:
 * <ol>
 *   <li>{@code t + 0 ms}: {@code GET /time} ({@link OrderLatencyCategory#BASELINE_TIME})</li>
 *   <li>{@code t + 150 ms}: {@code POST /v1/heartbeats} ({@link OrderLatencyCategory#BASELINE_HEARTBEAT})</li>
 *   <li>{@code t + 300 ms + slot * 2500 ms}: {@code GTC_POST_ONLY} BUY {@code 5 shares @ $0.01}
 *       ({@link OrderLatencyCategory#MAKER_PLACE}) immediately followed by {@code DELETE /order}
 *       ({@link OrderLatencyCategory#MAKER_CANCEL}), guarded by {@code bestBid >= minSafeBbo}</li>
 *   <li>{@code t + 1500 ms + slot * 2500 ms}: {@code FOK} BUY {@code 100 shares @ $0.01}
 *       ({@link OrderLatencyCategory#TAKER_ORDER}), guarded by {@code bestAsk >= minSafeBbo}</li>
 * </ol>
 */
@ApplicationScoped
public class ClobLatencyProbeService {

    private static final int PROBE_LIMIT_PRICE_MC = 10; // $0.010
    private static final long PROBE_MAKER_SHARES = 5L;    // $0.05 notional (post-only min 5 shares)
    private static final long PROBE_TAKER_SHARES = 100L;  // $1.00 notional (FOK min $1.00)
    private static final long HEARTBEAT_DELAY_MS = 150L;
    private static final long MAKER_DELAY_MS = 300L;
    private static final long TAKER_DELAY_MS = 1_500L;
    private static final long TARGET_SLOT_STAGGER_MS = 2_500L;
    private static final long MIN_TAKER_FOK_PROBE_TAU_MS = 45_000L;
    private static final long MIN_MAKER_CANARY_PROBE_TAU_MS = 15_000L;
    private static final long MAX_PROBE_DEPTH_AGE_MS = 5_000L;
    private static final long MAX_PROBE_WS_LAG_MS = 500L;
    private static final double MAX_PROBE_BOOK_HINT_DIVERGENCE = 0.05;
    private static final double MIN_COMPLEMENT_ASK_SUM = 0.95;
    private static final double MAX_COMPLEMENT_ASK_SUM = 1.15;
    private static final double MIN_SAFE_FAVORITE_ASK = 0.50;
    private static final double MIN_CONFIGURED_SAFE_BBO = 0.40;

    private final PolymarketClobRestClient clobRestClient;
    private final StrategyTradingEngine tradingEngine;
    private final OrderLatencyTracker latencyTracker;
    private final double minSafeBbo;
    private final int probeIntervalSec;
    private final boolean takerFokEnabled;
    private final AtomicBoolean enabled;
    private final AtomicBoolean orderProbesTripped = new AtomicBoolean(false);
    private volatile String orderProbesTripReason = "";
    private final ConcurrentHashMap<String, Boolean> activeProbeOrderIds = new ConcurrentHashMap<>(16);
    private final ScheduledExecutorService probeExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread t = Thread.ofPlatform().daemon(true).name("clob-latency-probe-worker").unstarted(runnable);
        return t;
    });

    /**
     * Constructs the CLOB latency probe service.
     *
     * @param clobRestClient async Polymarket CLOB REST client
     * @param tradingEngine  strategy trading engine supplying credentials, coordinated heartbeats, and active market BBOs
     * @param latencyTracker central latency correlation and persistence tracker
     * @param enabled         whether periodic probing starts enabled
     * @param takerFokEnabled whether periodic {@code FOK} taker canary probes are enabled (default {@code true})
     * @param intervalStr     configured probe interval duration (e.g. {@code "10s"})
     * @param minSafeBbo      minimum safe bid price required on the chosen favorite token before submitting {@code $0.01} canary orders (default {@code 0.45}, floor {@code 0.40})
     */
    @Inject
    public ClobLatencyProbeService(
            PolymarketClobRestClient clobRestClient,
            StrategyTradingEngine tradingEngine,
            OrderLatencyTracker latencyTracker,
            @ConfigProperty(name = "polymarket.latency-probe.enabled", defaultValue = "true") boolean enabled,
            @ConfigProperty(name = "polymarket.latency-probe.taker-fok-enabled", defaultValue = "true") boolean takerFokEnabled,
            @ConfigProperty(name = "polymarket.latency-probe.interval", defaultValue = "10s") String intervalStr,
            @ConfigProperty(name = "polymarket.latency-probe.min-safe-bbo", defaultValue = "0.45") double minSafeBbo) {
        if (clobRestClient == null || tradingEngine == null || latencyTracker == null) {
            throw new IllegalArgumentException("ClobLatencyProbeService dependencies cannot be null");
        }
        this.clobRestClient = clobRestClient;
        this.tradingEngine = tradingEngine;
        this.latencyTracker = latencyTracker;
        this.enabled = new AtomicBoolean(enabled);
        this.takerFokEnabled = takerFokEnabled;
        this.minSafeBbo = Math.max(MIN_CONFIGURED_SAFE_BBO, Math.min(0.95, minSafeBbo));
        this.probeIntervalSec = parseIntervalSeconds(intervalStr);
        this.latencyTracker.setProbeFillListener((orderId, reason) ->
                tripOrderProbes(reason + " orderId=" + orderId));
    }

    /**
     * Returns whether periodic latency probing is currently enabled.
     *
     * @return {@code true} if active
     */
    public boolean isEnabled() {
        return enabled.get();
    }

    /**
     * Returns whether order-submitting canary probes ({@code MAKER_PLACE} and {@code TAKER_ORDER})
     * are currently halted by the latched unexpected-fill circuit breaker.
     *
     * @return {@code true} if tripped and awaiting explicit operator reset
     */
    public boolean isOrderProbesTripped() {
        return orderProbesTripped.get();
    }

    /**
     * Returns the diagnostic reason recorded when the unexpected-fill circuit breaker tripped, or {@code ""} if healthy.
     *
     * @return trip reason string
     */
    public String getOrderProbesTripReason() {
        return orderProbesTripReason;
    }

    /**
     * Enables or disables periodic latency probing at runtime, synchronizing {@code /ws/user} stream readiness.
     * Explicitly enabling ({@code newState == true}) also clears any latched unexpected-fill circuit breaker.
     *
     * @param newState desired probe state
     */
    public void setEnabled(boolean newState) {
        boolean prev = enabled.getAndSet(newState);
        if (newState && orderProbesTripped.getAndSet(false)) {
            String priorReason = orderProbesTripReason;
            orderProbesTripReason = "";
            Log.warnf("CLOB latency order probe circuit breaker manually reset by operator (priorReason=%s)", priorReason);
        }
        tradingEngine.setLatencyProbeEnabled(newState);
        if (prev != newState) {
            Log.infof("CLOB latency probe toggled: %s -> %s", prev, newState);
            if (!newState) {
                cancelAnyLingeringProbeOrders(false);
            }
        }
    }

    /**
     * Returns the configured probe cadence in seconds.
     *
     * @return probe interval in seconds
     */
    public int getProbeIntervalSec() {
        return probeIntervalSec;
    }

    /**
     * Scheduled 10-second entry point dispatching staggered baseline, maker, and taker probes
     * onto the dedicated {@code clob-latency-probe-worker} thread.
     */
    @Scheduled(every = "${polymarket.latency-probe.interval:10s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void runProbeCycle() {
        if (!enabled.get() || !tradingEngine.isLatencyProbeReady()) {
            return;
        }
        if (!activeProbeOrderIds.isEmpty()) {
            probeExecutor.execute(() -> cancelAnyLingeringProbeOrders(false));
        }
        probeExecutor.execute(this::runTimeBaselineProbe);
        probeExecutor.schedule(this::runHeartbeatBaselineProbe, HEARTBEAT_DELAY_MS, TimeUnit.MILLISECONDS);
        if (orderProbesTripped.get()) {
            return;
        }
        List<ProbeTargetSnapshot> targets = tradingEngine.getActiveProbeTargets();
        for (int i = 0; i < targets.size(); i++) {
            String timeframe = targets.get(i).timeframe();
            long slotOffsetMs = i * TARGET_SLOT_STAGGER_MS;
            probeExecutor.schedule(
                    () -> runMakerCanaryProbe(timeframe),
                    MAKER_DELAY_MS + slotOffsetMs,
                    TimeUnit.MILLISECONDS
            );
            if (takerFokEnabled) {
                probeExecutor.schedule(
                        () -> runTakerFokProbe(timeframe),
                        TAKER_DELAY_MS + slotOffsetMs,
                        TimeUnit.MILLISECONDS
                );
            }
        }
    }

    /**
     * Disables probing, shuts down the probe worker, and cancels any lingering synthetic probe orders on shutdown.
     */
    @PreDestroy
    public void shutdownCleanup() {
        enabled.set(false);
        probeExecutor.shutdownNow();
        cancelAnyLingeringProbeOrders(true);
    }

    void runTimeBaselineProbe() {
        if (!enabled.get()) {
            return;
        }
        long tsMs = System.currentTimeMillis();
        long t1Ns = System.nanoTime();
        clobRestClient.pingKeepaliveAsync().whenComplete((status, ex) -> {
            long t2Ns = System.nanoTime();
            double httpMs = round2(Math.max(0.0, (t2Ns - t1Ns) * 1e-6));
            int code = status != null ? status : -1;
            boolean ok = ex == null && code == 200;
            String outcome = ok ? "OK" : (ex != null ? "ERROR" : "HTTP_" + code);
            latencyTracker.recordImmediate(new OrderLatencySample(
                    tsMs,
                    OrderLatencyCategory.BASELINE_TIME,
                    OrderLatencySource.PROBE,
                    "",
                    "",
                    -1L,
                    0.0,
                    httpMs,
                    httpMs,
                    null,
                    -1L,
                    ok,
                    outcome
            ));
        });
    }

    void runHeartbeatBaselineProbe() {
        if (!enabled.get() || !tradingEngine.hasProbeCredentials()) {
            return;
        }
        long tsMs = System.currentTimeMillis();
        tradingEngine.sendCoordinatedHeartbeatAsync().whenComplete((res, ex) -> {
            if (ex != null || res == null) {
                latencyTracker.recordImmediate(new OrderLatencySample(
                        tsMs,
                        OrderLatencyCategory.BASELINE_HEARTBEAT,
                        OrderLatencySource.PROBE,
                        "",
                        "",
                        -1L,
                        0.0,
                        0.0,
                        0.0,
                        null,
                        -1L,
                        false,
                        ex != null ? "ERROR" : "NULL"
                ));
                return;
            }
            double appMs = round2(Math.max(0.0, res.appSignMs()));
            double httpMs = round2(Math.max(0.0, res.httpTransitMs()));
            double totMs = round2(appMs + httpMs);
            boolean ok = res.isSuccess();
            String outcome = ok ? "OK" : ("HTTP_" + res.httpStatus());
            latencyTracker.recordImmediate(new OrderLatencySample(
                    tsMs,
                    OrderLatencyCategory.BASELINE_HEARTBEAT,
                    OrderLatencySource.PROBE,
                    "",
                    "",
                    -1L,
                    appMs,
                    httpMs,
                    totMs,
                    null,
                    -1L,
                    ok,
                    outcome
            ));
        });
    }

    void runMakerCanaryProbe(String timeframe) {
        if (!enabled.get() || orderProbesTripped.get()) {
            return;
        }
        ProbeTargetSnapshot target = findActiveTarget(timeframe);
        if (target == null) {
            return;
        }
        if (target.tauMs() >= 0L && target.tauMs() < MIN_MAKER_CANARY_PROBE_TAU_MS) {
            return;
        }
        String tokenId = selectSafestFavoriteToken(target);
        if (tokenId == null) {
            return;
        }
        PolymarketCredentials creds = tradingEngine.getCredentials();
        PolymarketEip712Signer signer = tradingEngine.getEip712Signer();
        if (creds == null || !creds.isCompleteForTrading() || signer == null) {
            return;
        }

        long t0Ns = System.nanoTime();
        ClobOrderEnvelope envelope;
        String preId;
        try {
            envelope = signer.buildSignedBuyOrder(
                    creds.makerAddress(),
                    creds.apiKey(),
                    tokenId,
                    PROBE_LIMIT_PRICE_MC,
                    PROBE_MAKER_SHARES,
                    "GTC",
                    true
            );
            preId = signer.computeOrderId(envelope.order());
        } catch (Exception e) {
            long t1Ns = System.nanoTime();
            Log.warnf("Maker canary probe signing failed: %s", e.getMessage());
            latencyTracker.recordImmediate(new OrderLatencySample(
                    System.currentTimeMillis(),
                    OrderLatencyCategory.MAKER_PLACE,
                    OrderLatencySource.PROBE,
                    "",
                    target.timeframe(),
                    target.tauMs(),
                    round2(Math.max(0.0, (t1Ns - t0Ns) * 1e-6)),
                    0.0,
                    round2(Math.max(0.0, (t1Ns - t0Ns) * 1e-6)),
                    null,
                    target.wsMarketLagMs(),
                    false,
                    "SIGN_ERROR"
            ));
            return;
        }
        long t1Ns = System.nanoTime();

        activeProbeOrderIds.put(preId, Boolean.TRUE);
        latencyTracker.registerInFlight(
                preId,
                OrderLatencyCategory.MAKER_PLACE,
                OrderLatencySource.PROBE,
                "",
                target.timeframe(),
                target.tauMs(),
                target.wsMarketLagMs(),
                t0Ns,
                t1Ns,
                true
        );

        clobRestClient.submitProbeOrderAsync(envelope).whenComplete((resp, ex) -> {
            long t2Ns = System.nanoTime();
            boolean accepted = ex == null && resp != null && resp.success();
            String outcome = OrderLatencyTracker.classifyOrderOutcome(resp, ex, false, false);
            latencyTracker.onHttpCompleted(preId, OrderLatencyCategory.MAKER_PLACE, t2Ns, accepted, outcome);

            String respId = (resp != null && resp.orderID() != null && !resp.orderID().isBlank())
                    ? resp.orderID().trim()
                    : preId;
            boolean shouldCancel = accepted || ex != null;
            if (shouldCancel && !respId.equals(preId)) {
                activeProbeOrderIds.remove(preId);
                activeProbeOrderIds.put(respId, Boolean.TRUE);
            }
            if (OrderLatencyTracker.isUnexpectedProbeFill(resp)) {
                tripOrderProbes("MAKER_HTTP_UNEXPECTED_FILL tf=" + target.timeframe() + " orderId=" + respId);
            }
            if (!shouldCancel) {
                activeProbeOrderIds.remove(preId);
                return;
            }

            long ct0Ns = System.nanoTime();
            latencyTracker.registerInFlight(
                    respId,
                    OrderLatencyCategory.MAKER_CANCEL,
                    OrderLatencySource.PROBE,
                    "",
                    target.timeframe(),
                    target.tauMs(),
                    target.wsMarketLagMs(),
                    ct0Ns,
                    ct0Ns,
                    true
            );
            clobRestClient.cancelOrderAsync(respId).whenComplete((cancelResp, cancelEx) -> {
                long ct2Ns = System.nanoTime();
                boolean cancelExplicit = cancelEx == null
                        && cancelResp != null
                        && cancelResp.isExplicitlyCanceled(respId);
                boolean cancelAmbiguous = cancelEx == null
                        && cancelResp != null
                        && !cancelExplicit
                        && (cancelResp.isAlreadyGoneFromBook(respId) || cancelResp.notCanceledReason(respId) == null);
                boolean cancelOk = cancelExplicit || cancelAmbiguous;
                if (cancelOk) {
                    activeProbeOrderIds.remove(preId);
                    activeProbeOrderIds.remove(respId);
                } else {
                    Log.warnf("Canary probe cancel did not confirm orderId=%s (error=%s); retaining for lingering cleanup",
                            respId, cancelEx != null ? cancelEx.getMessage() : "CANCEL_REJECTED");
                }
                String cancelOutcome = cancelExplicit
                        ? "OK"
                        : (cancelAmbiguous ? "AMBIGUOUS_GONE" : (cancelEx != null ? "ERROR" : "CANCEL_REJECTED"));
                latencyTracker.onHttpCompleted(respId, OrderLatencyCategory.MAKER_CANCEL, ct2Ns, cancelOk, cancelOutcome);
            });
        });
    }

    void runTakerFokProbe(String timeframe) {
        if (!enabled.get() || !takerFokEnabled || orderProbesTripped.get()) {
            return;
        }
        ProbeTargetSnapshot target = findActiveTarget(timeframe);
        if (target == null) {
            return;
        }
        if (target.tauMs() >= 0L && target.tauMs() < MIN_TAKER_FOK_PROBE_TAU_MS) {
            return;
        }
        String tokenId = selectSafestFavoriteToken(target);
        if (tokenId == null) {
            return;
        }
        PolymarketCredentials creds = tradingEngine.getCredentials();
        PolymarketEip712Signer signer = tradingEngine.getEip712Signer();
        if (creds == null || !creds.isCompleteForTrading() || signer == null) {
            return;
        }

        long t0Ns = System.nanoTime();
        ClobOrderEnvelope envelope;
        String preId;
        try {
            envelope = signer.buildSignedBuyOrder(
                    creds.makerAddress(),
                    creds.apiKey(),
                    tokenId,
                    PROBE_LIMIT_PRICE_MC,
                    PROBE_TAKER_SHARES,
                    "FOK",
                    false
            );
            preId = signer.computeOrderId(envelope.order());
        } catch (Exception e) {
            long t1Ns = System.nanoTime();
            Log.warnf("Taker FOK probe signing failed: %s", e.getMessage());
            latencyTracker.recordImmediate(new OrderLatencySample(
                    System.currentTimeMillis(),
                    OrderLatencyCategory.TAKER_ORDER,
                    OrderLatencySource.PROBE,
                    "",
                    target.timeframe(),
                    target.tauMs(),
                    round2(Math.max(0.0, (t1Ns - t0Ns) * 1e-6)),
                    0.0,
                    round2(Math.max(0.0, (t1Ns - t0Ns) * 1e-6)),
                    null,
                    target.wsMarketLagMs(),
                    false,
                    "SIGN_ERROR"
            ));
            return;
        }
        long t1Ns = System.nanoTime();

        latencyTracker.registerInFlight(
                preId,
                OrderLatencyCategory.TAKER_ORDER,
                OrderLatencySource.PROBE,
                "",
                target.timeframe(),
                target.tauMs(),
                target.wsMarketLagMs(),
                t0Ns,
                t1Ns,
                false
        );

        clobRestClient.submitProbeOrderAsync(envelope).whenComplete((resp, ex) -> {
            long t2Ns = System.nanoTime();
            boolean unexpectedFill = OrderLatencyTracker.isUnexpectedProbeFill(resp);
            boolean expectedMiss = !unexpectedFill && OrderLatencyTracker.isExpectedFokMiss(resp, ex);
            String outcome = unexpectedFill
                    ? "UNEXPECTED_FILL"
                    : OrderLatencyTracker.classifyOrderOutcome(resp, ex, true, true);
            latencyTracker.onHttpCompleted(preId, OrderLatencyCategory.TAKER_ORDER, t2Ns, expectedMiss, outcome);
            if (unexpectedFill || "UNEXPECTED_FILL".equals(outcome)) {
                String respId = (resp != null && resp.orderID() != null && !resp.orderID().isBlank())
                        ? resp.orderID().trim()
                        : preId;
                tripOrderProbes("TAKER_FOK_UNEXPECTED_FILL tf=" + target.timeframe() + " orderId=" + respId);
            }
        });
    }

    void tripOrderProbes(String reason) {
        String safeReason = (reason != null && !reason.isBlank()) ? reason : "UNEXPECTED_PROBE_FILL";
        if (orderProbesTripped.compareAndSet(false, true)) {
            orderProbesTripReason = safeReason;
            Log.errorf("CIRCUIT BREAKER TRIPPED: CLOB latency order probes HALTED (%s). "
                    + "Read-only baseline probes continue; reset via POST /api/telemetry/order-latency/probe?enabled=true.",
                    safeReason);
            cancelAnyLingeringProbeOrders(false);
        }
    }

    private ProbeTargetSnapshot findActiveTarget(String timeframe) {
        if (timeframe == null || timeframe.isBlank()) {
            return null;
        }
        List<ProbeTargetSnapshot> targets = tradingEngine.getActiveProbeTargets();
        for (ProbeTargetSnapshot target : targets) {
            if (timeframe.equalsIgnoreCase(target.timeframe())) {
                return target;
            }
        }
        return null;
    }

    private String selectSafestFavoriteToken(ProbeTargetSnapshot target) {
        if (!target.hasDirectDepthBothSides() || target.hasEmptyBookAnomaly()) {
            return null;
        }
        if (target.depthAgeMs() < 0L || target.depthAgeMs() > MAX_PROBE_DEPTH_AGE_MS) {
            return null;
        }
        if (target.depthServerLagMs() < 0L || target.depthServerLagMs() > MAX_PROBE_WS_LAG_MS) {
            return null;
        }
        if (target.wsMarketLagMs() < 0L || target.wsMarketLagMs() > MAX_PROBE_WS_LAG_MS) {
            return null;
        }
        double bookBidUp = target.bestBidUp();
        double bookAskUp = target.bestAskUp();
        double bookBidDown = target.bestBidDown();
        double bookAskDown = target.bestAskDown();
        if (!Double.isFinite(bookBidUp) || !Double.isFinite(bookAskUp)
                || !Double.isFinite(bookBidDown) || !Double.isFinite(bookAskDown)) {
            return null;
        }
        double askSum = bookAskUp + bookAskDown;
        if (askSum < MIN_COMPLEMENT_ASK_SUM || askSum > MAX_COMPLEMENT_ASK_SUM) {
            return null;
        }

        double minAskThreshold = Math.max(MIN_SAFE_FAVORITE_ASK, minSafeBbo);
        double safeBidUp = resolveConsistentSafePrice(bookBidUp, target.hintBestBidUp());
        double safeAskUp = resolveConsistentSafePrice(bookAskUp, target.hintBestAskUp());
        boolean upEligible = !target.upTokenId().isBlank()
                && Double.isFinite(safeBidUp) && Double.isFinite(safeAskUp)
                && safeBidUp >= minSafeBbo && safeAskUp >= minAskThreshold;

        double safeBidDown = resolveConsistentSafePrice(bookBidDown, target.hintBestBidDown());
        double safeAskDown = resolveConsistentSafePrice(bookAskDown, target.hintBestAskDown());
        boolean downEligible = !target.downTokenId().isBlank()
                && Double.isFinite(safeBidDown) && Double.isFinite(safeAskDown)
                && safeBidDown >= minSafeBbo && safeAskDown >= minAskThreshold;

        if (upEligible && downEligible) {
            if (safeAskUp > safeAskDown) {
                return target.upTokenId();
            }
            if (safeAskDown > safeAskUp) {
                return target.downTokenId();
            }
            return safeBidUp >= safeBidDown ? target.upTokenId() : target.downTokenId();
        }
        if (upEligible) {
            return target.upTokenId();
        }
        if (downEligible) {
            return target.downTokenId();
        }
        return null;
    }

    private static double resolveConsistentSafePrice(double bookPrice, double hintPrice) {
        if (!Double.isFinite(bookPrice) || bookPrice <= 0.0) {
            return Double.NaN;
        }
        if (Double.isFinite(hintPrice) && hintPrice > 0.0) {
            if (Math.abs(bookPrice - hintPrice) > MAX_PROBE_BOOK_HINT_DIVERGENCE) {
                return Double.NaN;
            }
            return Math.min(bookPrice, hintPrice);
        }
        return bookPrice;
    }

    private void cancelAnyLingeringProbeOrders(boolean awaitCompletion) {
        if (activeProbeOrderIds.isEmpty()) {
            return;
        }
        List<String> ids = List.copyOf(activeProbeOrderIds.keySet());
        try {
            var future = clobRestClient.cancelOrdersAsync(ids);
            if (future != null) {
                var trackedFuture = future.whenComplete((cancelResp, cancelEx) -> {
                    if (cancelEx == null && cancelResp != null) {
                        for (String id : ids) {
                            boolean confirmedGone = cancelResp.isExplicitlyCanceled(id)
                                    || cancelResp.isAlreadyGoneFromBook(id)
                                    || cancelResp.notCanceledReason(id) == null;
                            if (confirmedGone) {
                                activeProbeOrderIds.remove(id);
                            }
                        }
                    }
                });
                if (awaitCompletion) {
                    trackedFuture.get(2L, TimeUnit.SECONDS);
                }
            }
        } catch (Exception e) {
            Log.debugf("Cleanup cancel of probe orders completed with note: %s", e.getMessage());
        }
    }

    private static int parseIntervalSeconds(String intervalStr) {
        if (intervalStr == null || intervalStr.isBlank()) {
            return 10;
        }
        String trimmed = intervalStr.trim().toLowerCase(Locale.ROOT);
        try {
            if (trimmed.startsWith("pt")) {
                return (int) Math.max(1L, Duration.parse(trimmed).toSeconds());
            }
            if (trimmed.endsWith("ms")) {
                return (int) Math.max(1L, Long.parseLong(trimmed.substring(0, trimmed.length() - 2)) / 1_000L);
            }
            if (trimmed.endsWith("s")) {
                return (int) Math.max(1L, Long.parseLong(trimmed.substring(0, trimmed.length() - 1)));
            }
            return (int) Math.max(1L, Long.parseLong(trimmed));
        } catch (Exception ignored) {
            return 10;
        }
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
