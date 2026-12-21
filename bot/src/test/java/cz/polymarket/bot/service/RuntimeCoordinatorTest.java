package cz.polymarket.bot.service;

import cz.polymarket.bot.collector.DataCollectorService;
import cz.polymarket.bot.engine.StrategyTradingEngine;
import cz.polymarket.bot.state.RuntimeStateSnapshot;
import cz.polymarket.bot.state.RuntimeStateStore;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link RuntimeCoordinator} verifying active startup/shutdown lifecycle
 * and Blue/Green standby Collector-Only mode (strictly suppressing strategy execution and
 * preserving staged {@code runtime-state.json} files).
 */
class RuntimeCoordinatorTest {

    @Test
    void shouldStartOnlyDataCollectorAndNeverTouchStateOrStrategiesInStandbyMode() {
        DataCollectorService collector = mock(DataCollectorService.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        RuntimeStateStore stateStore = mock(RuntimeStateStore.class);

        RuntimeCoordinator coordinator = new RuntimeCoordinator(collector, engine, stateStore, true);

        coordinator.startRuntime(1_797_850_000L);

        verify(collector, times(1)).startStreams(1_797_850_000L);
        verify(stateStore, never()).load();
        verify(stateStore, never()).save(org.mockito.ArgumentMatchers.any());
        verify(engine, never()).restoreStateSnapshot(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong());
        verify(engine, never()).startConfiguredInstances(org.mockito.ArgumentMatchers.anyLong());

        coordinator.stopRuntime();

        verify(collector, times(1)).stopAndCloseAll();
        verify(engine, never()).stopStrategyStreams();
        verify(stateStore, never()).save(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void shouldRestoreStateStartStrategiesAndPersistOnShutdownInActiveMode() {
        DataCollectorService collector = mock(DataCollectorService.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        RuntimeStateStore stateStore = mock(RuntimeStateStore.class);

        RuntimeStateSnapshot snapshot = new RuntimeStateSnapshot(2, "BTCUSDT", 1_797_850_000_000L, Map.of(), List.of());
        when(stateStore.load()).thenReturn(Optional.of(snapshot));
        when(engine.captureStateSnapshot()).thenReturn(snapshot);

        RuntimeCoordinator coordinator = new RuntimeCoordinator(collector, engine, stateStore, false);

        coordinator.startRuntime(1_797_850_000L);

        verify(stateStore, times(1)).load();
        verify(engine, times(1)).restoreStateSnapshot(snapshot, 1_797_850_000L);
        verify(collector, times(1)).startStreams(1_797_850_000L);
        verify(engine, times(1)).startConfiguredInstances(1_797_850_000L);
        verify(stateStore, times(1)).save(snapshot);

        coordinator.stopRuntime();

        verify(engine, times(1)).stopStrategyStreams();
        verify(collector, times(1)).stopAndCloseAll();
        verify(stateStore, times(3)).save(snapshot);
    }
}
