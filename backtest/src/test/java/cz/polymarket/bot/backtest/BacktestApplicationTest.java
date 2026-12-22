package cz.polymarket.bot.backtest;

import cz.polymarket.bot.backtest.data.BacktestRunConfig;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.engine.BacktestEngine;
import cz.polymarket.bot.backtest.engine.BacktestResult;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@QuarkusTest
class BacktestApplicationTest {

    @Inject
    BacktestApplication application;

    @ConfigProperty(name = "backtest.binance.delay-ms")
    long configuredBinanceDelayMs;

    @ConfigProperty(name = "backtest.kraken.delay-ms")
    long configuredKrakenDelayMs;

    @ConfigProperty(name = "backtest.coinbase.delay-ms")
    long configuredCoinbaseDelayMs;

    @Test
    @DisplayName("BacktestApplication CDI bean should be injected successfully and implement QuarkusApplication")
    void shouldInjectBacktestApplication() {
        assertThat(application).isNotNull();
        assertThat(application).isInstanceOf(QuarkusApplication.class);
    }

    @Test
    @DisplayName("onStart method should handle StartupEvent without throwing exceptions")
    void shouldHandleStartupEvent() {
        assertThatCode(() -> application.onStart(new StartupEvent()))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("BacktestApplication should have a public static main method")
    void shouldHaveMainMethod() throws NoSuchMethodException {
        Method mainMethod = BacktestApplication.class.getMethod("main", String[].class);
        assertThat(mainMethod).isNotNull();
        assertThat(java.lang.reflect.Modifier.isStatic(mainMethod.getModifiers())).isTrue();
        assertThat(java.lang.reflect.Modifier.isPublic(mainMethod.getModifiers())).isTrue();
    }

    @Test
    @DisplayName("Batch mode should execute backtest on startup with configured defaults and exit with code 0")
    void shouldRunBacktestAndExitZeroInBatchModeWithDefaults() {
        BacktestEngine mockEngine = Mockito.mock(BacktestEngine.class);
        String todayUtc = LocalDate.now(ZoneOffset.UTC).toString();
        BacktestResult expectedResult = new BacktestResult(
                "run-default",
                "LatencyDataCollectingNoopStrategy (2026-10-12 .. " + todayUtc + ")",
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Instant.now(),
                100L,
                42,
                new BacktestRunConfig("LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", "2026-10-12", todayUtc,
                        10000.0, 100L, 0L, 25L, 0L, "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                        "TRADE_CORRELATED_FIFO", 25L, Map.of(), Map.of(), Map.of()),
                PerformanceMetrics.empty(10000.0),
                ExecutionMetrics.EMPTY,
                List.of(),
                List.of(),
                false,
                0
        );

        when(mockEngine.runBacktest(isNull(), any(BacktestRunRequest.class), any())).thenReturn(expectedResult);

        BacktestApplication batchApp = new BacktestApplication(
                mockEngine,
                true,
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Optional.empty(),
                "2026-10-12",
                Optional.empty(),
                10000.0,
                100L,
                0L,
                25L,
                0L,
                Optional.empty(),
                Optional.empty(),
                0.0,
                true,
                Optional.empty()
        );

        int exitCode = batchApp.run();

        assertThat(exitCode).isZero();
        ArgumentCaptor<BacktestRunRequest> captor = ArgumentCaptor.forClass(BacktestRunRequest.class);
        verify(mockEngine).runBacktest(isNull(), captor.capture(), any());
        BacktestRunRequest req = captor.getValue();
        assertThat(req.label()).isNull();
        assertThat(req.strategyName()).isEqualTo("LatencyDataCollectingNoopStrategy");
        assertThat(req.symbol()).isEqualTo("BTCUSDT");
        assertThat(req.startDate()).isEqualTo("2026-10-12");
        assertThat(req.endDate()).isEqualTo(todayUtc);
        assertThat(req.initialCapital()).isEqualTo(10000.0);
        assertThat(req.takerClobLatencyMs()).isEqualTo(100L);
        assertThat(req.maxTakerClobLatencyMs()).isEqualTo(0L);
        assertThat(req.makerClobLatencyMs()).isEqualTo(25L);
        assertThat(req.userWsLatencyMs()).isEqualTo(0L);
        assertThat(req.makerFeeRate()).isEqualTo(0.0);
        assertThat(req.forceNewRun()).isTrue();
    }

    @Test
    @DisplayName("Batch mode should pass custom strategy, capital, from, to, label, forceNewRun, and gateway delay overrides to BacktestEngine")
    void shouldRunBacktestWithCustomParametersInBatchMode() {
        BacktestEngine mockEngine = Mockito.mock(BacktestEngine.class);
        BacktestResult expectedResult = new BacktestResult(
                "run-custom",
                "Iter 1 Test",
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Instant.now(),
                80L,
                10,
                new BacktestRunConfig("LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", "2026-10-15", "2026-10-20",
                        25000.0, 226L, 0L, 25L, 120L, "HEURISTIC_ONLY", "PESSIMISTIC", Map.of(), -0.01, 106L, 14L, 53L,
                        "TRADE_CORRELATED_FIFO", 25L, Map.of(), Map.of(), Map.of()),
                PerformanceMetrics.empty(25000.0),
                ExecutionMetrics.EMPTY,
                List.of(),
                List.of(),
                false,
                0
        );

        when(mockEngine.runBacktest(isNull(), any(BacktestRunRequest.class), any())).thenReturn(expectedResult);

        BacktestApplication batchApp = new BacktestApplication(
                mockEngine,
                true,
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Optional.of("5m"),
                "2026-10-15",
                Optional.of("2026-10-20"),
                25000.0,
                226L,
                3000L,
                25L,
                120L,
                Optional.of("HEURISTIC_ONLY"),
                Optional.of("PESSIMISTIC"),
                -0.01,
                false,
                Optional.of("  Iter 1 Test  ")
        );

        int exitCode = batchApp.run();

        assertThat(exitCode).isZero();
        ArgumentCaptor<BacktestRunRequest> captor = ArgumentCaptor.forClass(BacktestRunRequest.class);
        verify(mockEngine).runBacktest(isNull(), captor.capture(), any());
        BacktestRunRequest req = captor.getValue();
        assertThat(req.label()).isEqualTo("Iter 1 Test");
        assertThat(req.timeframe()).isEqualTo("5m");
        assertThat(req.startDate()).isEqualTo("2026-10-15");
        assertThat(req.endDate()).isEqualTo("2026-10-20");
        assertThat(req.initialCapital()).isEqualTo(25000.0);
        assertThat(req.takerClobLatencyMs()).isEqualTo(226L);
        assertThat(req.maxTakerClobLatencyMs()).isEqualTo(3000L);
        assertThat(req.makerClobLatencyMs()).isEqualTo(25L);
        assertThat(req.userWsLatencyMs()).isEqualTo(120L);
        assertThat(req.clobLatencyMode()).isEqualTo("HEURISTIC_ONLY");
        assertThat(req.clobLatencyPreset()).isEqualTo("PESSIMISTIC");
        assertThat(req.makerFeeRate()).isEqualTo(-0.01);
        assertThat(req.forceNewRun()).isFalse();
    }

    @Test
    @DisplayName("Batch mode should return exit code 1 when BacktestEngine fails")
    void shouldReturnExitCodeOneWhenBacktestEngineFailsInBatchMode() {
        BacktestEngine mockEngine = Mockito.mock(BacktestEngine.class);
        when(mockEngine.runBacktest(any(), any(), any()))
                .thenThrow(new IllegalArgumentException("Unknown strategy: InvalidStrategy"));

        BacktestApplication batchApp = new BacktestApplication(
                mockEngine,
                true,
                "InvalidStrategy",
                "BTCUSDT",
                Optional.empty(),
                "2026-10-12",
                Optional.of("2026-10-15"),
                10000.0,
                100L,
                0L,
                25L,
                0L,
                Optional.empty(),
                Optional.empty(),
                0.0,
                true,
                Optional.empty()
        );

        int exitCode = batchApp.run();

        assertThat(exitCode).isEqualTo(1);
    }

    @Test
    @DisplayName("Backtest application.properties should configure Enable-Native-Access manifest attribute and exchange feed delays")
    void shouldConfigureNativeAccessManifestAttributeForBacktestJar() throws Exception {
        List<String> lines = Files.readAllLines(Path.of("src/main/resources/application.properties"), StandardCharsets.UTF_8);

        assertThat(lines)
                .contains("quarkus.package.jar.manifest.attributes.\"Enable-Native-Access\"=ALL-UNNAMED")
                .contains("polymarket.backtest.history-db-path=/data/polymarket/duckdb/backtest-history.duckdb");
        assertThat(configuredBinanceDelayMs).isEqualTo(106L);
        assertThat(configuredKrakenDelayMs).isEqualTo(14L);
        assertThat(configuredCoinbaseDelayMs).isEqualTo(53L);
    }
}
