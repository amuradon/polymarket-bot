package cz.polymarket.bot.web;

import java.util.List;
import java.util.Map;

/**
 * Unified multi-strategy, multi-timeframe dashboard status DTO combining shared {@code LIVE} wallet
 * guard balances, {@code 5m}/{@code 15m} market snapshots, managed strategy instances, cooperative
 * restart status, Data Collector status, and 4-core / OS / WebSocket telemetry.
 *
 * @param healthy                   overall application health flag
 * @param symbol                    traded underlying asset symbol (e.g. {@code "BTCUSDT"})
 * @param liveWalletBalanceUsd      shared live wallet free USDC synced from Polymarket CLOB
 * @param liveGlobalReservedBuyUsd  aggregate live BUY collateral reserved across concurrent {@code LIVE} instances
 * @param liveWalletAvailableUsd    remaining unreserved live wallet USDC
 * @param markets                   active market &amp; book snapshots keyed by timeframe ({@code "5m"}, {@code "15m"})
 * @param instances                 ordered list of managed strategy instances and their state
 * @param restartStatus             cooperative restart handshake readiness state
 * @param collector                 Data Collector status snapshot
 * @param telemetry                 4-core, ZGC, OS TCP, and WebSocket stream telemetry
 */
public record StatusDto(
        boolean healthy,
        String symbol,
        double liveWalletBalanceUsd,
        double liveGlobalReservedBuyUsd,
        double liveWalletAvailableUsd,
        Map<String, TimeframeMarketStatusDto> markets,
        List<StrategyInstanceStatusDto> instances,
        RestartStatusDto restartStatus,
        CollectorStatusDto collector,
        TelemetryDto telemetry
) {
}
