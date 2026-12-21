package cz.polymarket.bot.service;

import cz.polymarket.bot.collector.DataCollectorService;
import cz.polymarket.bot.engine.SharedLiveWalletGuard;
import cz.polymarket.bot.engine.StrategyTradingEngine;
import cz.polymarket.bot.state.RuntimeStateSnapshot;
import cz.polymarket.bot.state.RuntimeStateStore;
import cz.polymarket.bot.web.CollectorStatusDto;
import cz.polymarket.bot.web.HealthDto;
import cz.polymarket.bot.web.RestartStatusDto;
import cz.polymarket.bot.web.StatusDto;
import io.quarkus.logging.Log;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Coordinates startup state restoration, continuous {@link DataCollectorService} streams,
 * multi-strategy/multi-timeframe {@link StrategyTradingEngine} lifecycle, cooperative restart
 * handshakes, and unified status/health reporting.
 */
@ApplicationScoped
public class RuntimeCoordinator {

    private final DataCollectorService collectorService;
    private final StrategyTradingEngine tradingEngine;
    private final RuntimeStateStore stateStore;
    private final boolean standbyCollectorOnly;

    /**
     * Constructs the runtime coordinator.
     *
     * @param collectorService     Data Collector orchestrator service
     * @param tradingEngine        multi-strategy trading engine
     * @param stateStore           atomic runtime state store
     * @param standbyCollectorOnly when {@code true}, starts only Data Collector streams and suppresses
     *                             strategy restoration/execution (used on Blue/Green standby hosts)
     */
    @Inject
    public RuntimeCoordinator(
            DataCollectorService collectorService,
            StrategyTradingEngine tradingEngine,
            RuntimeStateStore stateStore,
            @ConfigProperty(name = "polymarket.runtime.standby-collector-only", defaultValue = "false")
            boolean standbyCollectorOnly) {
        if (collectorService == null) {
            throw new IllegalArgumentException("collectorService cannot be null");
        }
        if (tradingEngine == null) {
            throw new IllegalArgumentException("tradingEngine cannot be null");
        }
        if (stateStore == null) {
            throw new IllegalArgumentException("stateStore cannot be null");
        }
        this.collectorService = collectorService;
        this.tradingEngine = tradingEngine;
        this.stateStore = stateStore;
        this.standbyCollectorOnly = standbyCollectorOnly;
    }

    /**
     * Restores persisted {@link RuntimeStateSnapshot} (or starts in Collector-Only mode with zero strategies),
     * starts continuous Data Collector streams, and launches active strategy pipelines.
     *
     * @param event Quarkus startup event
     */
    public void onStart(@Observes StartupEvent event) {
        startRuntime(Instant.now().getEpochSecond());
    }

    /**
     * Deterministically initializes runtime state, Data Collector streams, and Strategy Engine for {@code nowEpochSec}.
     *
     * @param nowEpochSec current epoch timestamp in seconds UTC
     */
    public synchronized void startRuntime(long nowEpochSec) {
        if (standbyCollectorOnly) {
            Log.info("Starting Polymarket Bot in STANDBY Collector-Only mode (strategy execution suppressed; Data Collector active)");
            collectorService.startStreams(nowEpochSec);
            return;
        }
        Optional<RuntimeStateSnapshot> saved = stateStore.load();
        saved.ifPresent(snapshot -> tradingEngine.restoreStateSnapshot(snapshot, nowEpochSec));

        collectorService.startStreams(nowEpochSec);
        tradingEngine.startConfiguredInstances(nowEpochSec);
        stateStore.save(tradingEngine.captureStateSnapshot());
    }

    /**
     * Persists final state, stops strategy pipelines cleanly, and flushes Data Collector Zstd archives on shutdown.
     *
     * @param event Quarkus shutdown event
     */
    public void onStop(@Observes ShutdownEvent event) {
        stopRuntime();
    }

    /**
     * Synchronously saves {@link RuntimeStateSnapshot}, stops strategy workers/streams, and flushes Data Collector.
     * In standby Collector-Only mode, skips touching {@code runtime-state.json} so staged handover state is preserved.
     */
    public synchronized void stopRuntime() {
        if (standbyCollectorOnly) {
            Log.info("Shutting down Polymarket Bot (STANDBY Collector-Only): flushing Data Collector without overwriting runtime-state.json...");
            collectorService.stopAndCloseAll();
            Log.info("Polymarket Bot standby shutdown complete");
            return;
        }
        Log.info("Shutting down Polymarket Bot: saving RuntimeStateSnapshot, stopping Strategy pipeline, and flushing Data Collector...");
        stateStore.save(tradingEngine.captureStateSnapshot());
        tradingEngine.stopStrategyStreams();
        RuntimeStateSnapshot finalSnapshot = tradingEngine.captureStateSnapshot();
        stateStore.save(finalSnapshot);
        collectorService.stopAndCloseAll();
        Log.infof("Polymarket Bot shutdown complete (persisted %d instance(s))", finalSnapshot.instances().size());
    }

    /**
     * Evaluates composite operational health across Data Collector and all configured strategy instances.
     *
     * @return current {@link HealthDto}
     */
    public HealthDto evaluateHealth() {
        CollectorStatusDto collector = collectorService.getStatus();
        List<String> issues = new ArrayList<>();
        boolean collectorHealthy = collector.healthy();
        if (!collectorHealthy) {
            issues.add("Data Collector is unhealthy (streams disconnected or zero records written)");
        }
        boolean strategyHealthy = tradingEngine.evaluateStrategyHealth(issues);
        boolean overallHealthy = collectorHealthy && strategyHealthy;
        RestartStatusDto restartStatus = tradingEngine.getRestartStatus();
        return new HealthDto(
                overallHealthy,
                tradingEngine.countActiveInstances(),
                tradingEngine.countLiveInstances(),
                tradingEngine.countPaperInstances(),
                restartStatus.restartRequested(),
                restartStatus.readyForRestart(),
                collectorHealthy,
                strategyHealthy,
                tradingEngine.getTwapOpenPrices(),
                List.copyOf(issues)
        );
    }

    /**
     * Builds the unified {@link StatusDto} combining shared {@code LIVE} wallet status, {@code 5m}/{@code 15m} market
     * views, managed strategy instances, cooperative restart status, Data Collector status, and 4-core telemetry.
     *
     * @return current {@link StatusDto}
     */
    public StatusDto getStatus() {
        CollectorStatusDto collector = collectorService.getStatus();
        List<String> issues = new ArrayList<>();
        boolean strategyHealthy = tradingEngine.evaluateStrategyHealth(issues);
        boolean overallHealthy = collector.healthy() && strategyHealthy;
        SharedLiveWalletGuard walletGuard = tradingEngine.getSharedLiveWalletGuard();

        return new StatusDto(
                overallHealthy,
                tradingEngine.getSymbol(),
                walletGuard.getWalletBalanceUsd(),
                walletGuard.getGlobalReservedBuyUsd(),
                walletGuard.getAvailableGlobalUsd(),
                tradingEngine.getMarketStatuses(),
                tradingEngine.getInstanceStatuses(),
                tradingEngine.getRestartStatus(),
                collector,
                tradingEngine.getTelemetry()
        );
    }
}
