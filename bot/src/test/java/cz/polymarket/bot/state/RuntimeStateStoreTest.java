package cz.polymarket.bot.state;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.Position;
import cz.polymarket.bot.engine.StrategyInstanceConfig;
import cz.polymarket.bot.engine.StrategyMode;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link RuntimeStateStore} verifying schema v2 multi-strategy/multi-timeframe atomic
 * persistence and safe ignoring of legacy schema v1 snapshots.
 */
class RuntimeStateStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldAtomicallySaveAndLoadSchemaV2MultiStrategySnapshot() {
        Path stateFile = tempDir.resolve("nested/runtime-state.json");
        RuntimeStateStore store = new RuntimeStateStore(stateFile.toString(), new ObjectMapper());
        assertThat(store.load()).isEmpty();

        Position openPos = new Position(
                "client-1",
                "0xclob-1",
                TradeDirection.UP,
                0.56,
                100.0,
                56.0,
                1.72,
                1_795_000_005_000L,
                1_795_000_000L,
                "BTC-UP",
                "50942702967128588059751532145364262040082665861951814492817689719364041142318",
                0.70,
                0.56,
                0.14
        );

        StrategyInstanceConfig cfg5m = new StrategyInstanceConfig(
                "inst-5m", "MM-5m-Paper", "LatencyDataCollectingNoopStrategy", Timeframe.FIVE_MINUTES,
                StrategyMode.PAPER, StrategyMode.PAPER, 1000.0, 0.0, 250L, 100L, 25L, 0L, Map.of("baseClipShares", 25)
        );
        StrategyInstanceStateSnapshot instState = new StrategyInstanceStateSnapshot(
                cfg5m, 944.0, 944.0, 1_795_000_000L, List.of(openPos), "",
                12.0, Map.of(1_794_999_700L, 35.5), 4.0, 2.5
        );

        TimeframeStateSnapshot tf15m = new TimeframeStateSnapshot(
                "15m", 1_795_000_000L, 1_795_000_900L, 91_234.56, 91_240.0,
                "tok-up-15m", "tok-down-15m", "0xcond-15m"
        );

        RuntimeStateSnapshot snapshot = new RuntimeStateSnapshot(
                RuntimeStateSnapshot.CURRENT_SCHEMA_VERSION,
                "BTCUSDT",
                1_795_000_010_000L,
                Map.of("15m", tf15m),
                List.of(instState)
        );

        store.save(snapshot);

        assertThat(Files.exists(stateFile)).isTrue();
        assertThat(Files.exists(stateFile.resolveSibling("runtime-state.json.tmp"))).isFalse();

        Optional<RuntimeStateSnapshot> loadedOpt = store.load();
        assertThat(loadedOpt).isPresent();
        RuntimeStateSnapshot loaded = loadedOpt.get();
        assertThat(loaded.schemaVersion()).isEqualTo(2);
        assertThat(loaded.timeframes()).containsKey("15m");
        assertThat(loaded.timeframes().get("15m").twapOpenPrice()).isEqualTo(91_234.56);
        assertThat(loaded.timeframes().get("15m").conditionId()).isEqualTo("0xcond-15m");
        assertThat(loaded.instances()).hasSize(1);
        assertThat(loaded.instances().getFirst().config().instanceId()).isEqualTo("inst-5m");
        assertThat(loaded.instances().getFirst().config().timeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(loaded.instances().getFirst().config().executionMode()).isEqualTo(StrategyMode.PAPER);
        assertThat(loaded.instances().getFirst().config().mode()).isEqualTo(StrategyMode.PAPER);
        assertThat(loaded.instances().getFirst().livePendingMergeUsd()).isEqualTo(12.0);
        assertThat(loaded.instances().getFirst().livePendingRedeemByCandle()).containsEntry(1_794_999_700L, 35.5);
        assertThat(loaded.instances().getFirst().unmergedPairedPayoutUsd()).isEqualTo(4.0);
        assertThat(loaded.instances().getFirst().queuedSettlementUsd()).isEqualTo(2.5);
        assertThat(loaded.instances().getFirst().openPositions()).hasSize(1);
        assertThat(loaded.instances().getFirst().openPositions().getFirst().edge()).isEqualTo(0.14);
    }

    @Test
    void shouldIgnoreLegacySchemaV1SnapshotCleanly() throws Exception {
        Path stateFile = tempDir.resolve("runtime-state.json");
        Files.writeString(stateFile, """
                {
                  "savedAtEpochMs": 1795000000000,
                  "symbol": "BTCUSDT",
                  "timeframe": "15m",
                  "strategyMode": "PAPER",
                  "twapOpenPrice": 90000.0
                }
                """);
        RuntimeStateStore store = new RuntimeStateStore(stateFile.toString(), new ObjectMapper());
        assertThat(store.load()).isEmpty();
    }

    @Test
    void shouldIgnoreUnrecognizedExtraFieldsInsideSchemaV2Snapshot() throws Exception {
        Path stateFile = tempDir.resolve("runtime-state.json");
        Files.writeString(stateFile, """
                {
                  "schemaVersion": 2,
                  "symbol": "BTCUSDT",
                  "savedAtTimestampMs": 1795000000000,
                  "savedAtEpochMs": 1795000000000,
                  "timeframes": {
                    "15m": {
                      "timeframe": "15m",
                      "candleStartSec": 1795000000,
                      "candleEndSec": 1795000900,
                      "twapOpenPrice": 91000.0,
                      "spotPrice": 91010.0,
                      "upTokenId": "101",
                      "downTokenId": "102",
                      "legacyField": "ignored"
                    }
                  },
                  "instances": [
                    {
                      "config": {
                        "instanceId": "inst-5m",
                        "label": "inst-5m",
                        "strategyName": "LatencyDataCollectingNoopStrategy",
                        "timeframe": "5m",
                        "mode": "OFF",
                        "allocatedCapitalUsd": 500.0,
                        "makerFeeRate": 0.0,
                        "maxQuoteAgeMs": 5000,
                        "paperNetworkLatencyMs": 15,
                        "paperTakerClobLatencyMs": 0,
                        "paperMakerClobLatencyMs": 0,
                        "paperUserWsLatencyMs": 0,
                        "strategyParams": {},
                        "legacyConfigExtra": true
                      },
                      "cashBalanceUsd": 500.0,
                      "openPositions": [
                        {
                          "clientOrderId": "ord-1",
                          "clobOrderId": "0x123",
                          "side": "UP",
                          "entryPrice": 0.5,
                          "shares": 10.0,
                          "sizeUsd": 5.0,
                          "entryFee": 0.0,
                          "entryTimestampMs": 1795000001000,
                          "intervalStartSec": 1795000000,
                          "token": "BTC-UP",
                          "clobTokenId": "101",
                          "modelProbability": 0.55,
                          "marketPrice": 0.5,
                          "edge": 0.05,
                          "maxObservedPrice": 0.5,
                          "trailingStopArmed": false,
                          "legacyPositionExtra": "ignored"
                        }
                      ],
                      "closedTrades": [],
                      "totalRealizedPnlUsd": 0.0,
                      "reconciliationWarning": false,
                      "legacyInstanceExtra": 42
                    }
                  ]
                }
                """);
        RuntimeStateStore store = new RuntimeStateStore(stateFile.toString(), new ObjectMapper());
        Optional<RuntimeStateSnapshot> loaded = store.load();
        assertThat(loaded).isPresent();
        assertThat(loaded.get().schemaVersion()).isEqualTo(2);
        assertThat(loaded.get().timeframes().get("15m").twapOpenPrice()).isEqualTo(91_000.0);
        assertThat(loaded.get().instances().getFirst().openPositions()).hasSize(1);
        assertThat(loaded.get().instances().getFirst().openPositions().getFirst().clientOrderId()).isEqualTo("ord-1");
        assertThat(loaded.get().instances()).hasSize(1);
        assertThat(loaded.get().instances().getFirst().config().instanceId()).isEqualTo("inst-5m");
        assertThat(loaded.get().instances().getFirst().openPositions()).hasSize(1);
    }
}
