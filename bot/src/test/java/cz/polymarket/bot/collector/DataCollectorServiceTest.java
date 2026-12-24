package cz.polymarket.bot.collector;

import cz.polymarket.bot.collector.storage.DailyBinanceStorageManager;
import cz.polymarket.bot.collector.storage.DailyPolyBoltStorageManager;
import cz.polymarket.bot.collector.storage.PolymarketMarketStorageManager;
import cz.polymarket.bot.connector.binance.BinanceStreamConnector;
import cz.polymarket.bot.connector.polymarket.PolymarketClobClient;
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import cz.polymarket.bot.connector.polymarket.PolymarketPolyBoltClient;
import cz.polymarket.bot.connector.ws.ConnectionState;
import cz.polymarket.bot.web.CollectorStatusDto;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link DataCollectorService} verifying Polymarket-only recording when Binance USD-M
 * Futures {@code bookTicker} is disabled, Futures {@code bookTicker} lifecycle, and health evaluation.
 */
class DataCollectorServiceTest {

    @Test
    void shouldStartOnlyPolymarketCollectorStreamsWhenFuturesBookTickerDisabled() {
        BinanceStreamConnector binanceConnector = mock(BinanceStreamConnector.class);
        DailyBinanceStorageManager binanceStorage = mock(DailyBinanceStorageManager.class);
        DailyPolyBoltStorageManager polyBoltDailyStorage = mock(DailyPolyBoltStorageManager.class);
        PolymarketLifecycleCoordinator polymarketCoordinator = mock(PolymarketLifecycleCoordinator.class);
        PolymarketMarketStorageManager polymarketStorage = mock(PolymarketMarketStorageManager.class);
        PolymarketPolyBoltClient polyBoltClient = mock(PolymarketPolyBoltClient.class);
        PolymarketClobClient clobClient = mock(PolymarketClobClient.class);

        long nowSec = Instant.now().getEpochSecond();
        String active15mSlug = PolymarketMarketInfo.buildMarketSlug(
                "BTCUSDT", "15m", PolymarketMarketInfo.alignCycleStart(nowSec, 900L));
        String active5mSlug = PolymarketMarketInfo.buildMarketSlug(
                "BTCUSDT", "5m", PolymarketMarketInfo.alignCycleStart(nowSec, 300L));

        when(polymarketCoordinator.getLookaheadCount()).thenReturn(1);
        when(polyBoltClient.isEnabled()).thenReturn(true);
        when(polyBoltClient.getTwapState()).thenReturn(ConnectionState.CONNECTED);
        when(polyBoltClient.getCryptoPriceState()).thenReturn(ConnectionState.CONNECTED);
        when(polymarketCoordinator.getTrackedMarketSlugs()).thenReturn(List.of(active15mSlug, active5mSlug));
        when(clobClient.getCollectorConnectionStates()).thenReturn(Map.of(
                active15mSlug, ConnectionState.CONNECTED,
                active5mSlug, ConnectionState.CONNECTED
        ));
        when(polyBoltDailyStorage.getTotalRecordsWritten()).thenReturn(0L);

        DataCollectorService service = new DataCollectorService(
                binanceConnector,
                binanceStorage,
                polyBoltDailyStorage,
                polymarketCoordinator,
                polymarketStorage,
                polyBoltClient,
                clobClient,
                "BTCUSDT",
                List.of("15m", "5m"),
                true,
                false,
                15L
        );

        service.startStreams(nowSec);

        verify(binanceConnector, never()).startFuturesBookTickerStream(any(), any());
        verify(polyBoltClient).startCollectorStreams(eq("BTCUSDT"), any(), any());
        verify(polymarketCoordinator).start(eq(nowSec));

        // 0 records written -> unhealthy initially
        assertThat(service.getStatus().healthy()).isFalse();

        // Once Polymarket records are written -> healthy
        when(polyBoltDailyStorage.getTotalRecordsWritten()).thenReturn(5L);
        CollectorStatusDto status = service.getStatus();
        assertThat(status.healthy()).isTrue();
        assertThat(status.timeframes()).containsExactly("15m", "5m");
        assertThat(status.lookaheadCount()).isEqualTo(1);
        assertThat(status.binanceFuturesBookTickerEnabled()).isFalse();
        assertThat(status.binanceFuturesBookTickerState()).isEqualTo("DISABLED");

        service.stopAndCloseAll();
        verify(binanceConnector).stopFuturesBookTickerStream();
        verify(polymarketCoordinator).stop();
        verify(polyBoltClient).stopCollectorStreams();
        verify(binanceStorage).closeAll();
        verify(polyBoltDailyStorage).closeAll();
        verify(polymarketStorage).closeAll();
    }

    @Test
    void shouldStartEnabledBinanceFuturesBookTickerStreamAndCheckItsHealth() {
        BinanceStreamConnector binanceConnector = mock(BinanceStreamConnector.class);
        DailyBinanceStorageManager binanceStorage = mock(DailyBinanceStorageManager.class);
        DailyPolyBoltStorageManager polyBoltDailyStorage = mock(DailyPolyBoltStorageManager.class);
        PolymarketLifecycleCoordinator polymarketCoordinator = mock(PolymarketLifecycleCoordinator.class);
        PolymarketMarketStorageManager polymarketStorage = mock(PolymarketMarketStorageManager.class);
        PolymarketPolyBoltClient polyBoltClient = mock(PolymarketPolyBoltClient.class);
        PolymarketClobClient clobClient = mock(PolymarketClobClient.class);

        long nowSec = Instant.now().getEpochSecond();
        String activeSlug = PolymarketMarketInfo.buildMarketSlug(
                "ETHUSDT", "15m", PolymarketMarketInfo.alignCycleStart(nowSec, 900L));

        when(binanceConnector.getFuturesBookTickerState()).thenReturn(ConnectionState.CONNECTED);
        when(polyBoltClient.isEnabled()).thenReturn(true);
        when(polyBoltClient.getTwapState()).thenReturn(ConnectionState.CONNECTED);
        when(polyBoltClient.getCryptoPriceState()).thenReturn(ConnectionState.CONNECTED);
        when(polymarketCoordinator.getTrackedMarketSlugs()).thenReturn(List.of(activeSlug));
        when(clobClient.getCollectorConnectionStates()).thenReturn(Map.of(activeSlug, ConnectionState.CONNECTED));
        when(binanceStorage.getTotalRecordsWritten()).thenReturn(4L);

        DataCollectorService service = new DataCollectorService(
                binanceConnector,
                binanceStorage,
                polyBoltDailyStorage,
                polymarketCoordinator,
                polymarketStorage,
                polyBoltClient,
                clobClient,
                "ETHUSDT",
                List.of("15m"),
                true,
                true,
                15L
        );

        service.startStreams(nowSec);
        verify(binanceConnector).startFuturesBookTickerStream(eq("ETHUSDT"), any());

        CollectorStatusDto status = service.getStatus();
        assertThat(status.healthy()).isTrue();
        assertThat(status.binanceFuturesBookTickerEnabled()).isTrue();
        assertThat(status.binanceFuturesBookTickerState()).isEqualTo("CONNECTED");

        when(binanceConnector.getFuturesBookTickerState()).thenReturn(ConnectionState.RECONNECTING);
        assertThat(service.getStatus().healthy()).isFalse();
    }

    @Test
    void shouldReportHealthyWithBothPolyBoltStreamsDisabledByDefault() {
        BinanceStreamConnector binanceConnector = mock(BinanceStreamConnector.class);
        DailyBinanceStorageManager binanceStorage = mock(DailyBinanceStorageManager.class);
        DailyPolyBoltStorageManager polyBoltDailyStorage = mock(DailyPolyBoltStorageManager.class);
        PolymarketLifecycleCoordinator polymarketCoordinator = mock(PolymarketLifecycleCoordinator.class);
        PolymarketMarketStorageManager polymarketStorage = mock(PolymarketMarketStorageManager.class);
        PolymarketPolyBoltClient polyBoltClient = mock(PolymarketPolyBoltClient.class);
        PolymarketClobClient clobClient = mock(PolymarketClobClient.class);

        long nowSec = Instant.now().getEpochSecond();
        String activeSlug = PolymarketMarketInfo.buildMarketSlug(
                "BTCUSDT", "5m", PolymarketMarketInfo.alignCycleStart(nowSec, 300L));

        when(polyBoltClient.isEnabled()).thenReturn(false);
        when(polymarketCoordinator.getTrackedMarketSlugs()).thenReturn(List.of(activeSlug));
        when(clobClient.getCollectorConnectionStates()).thenReturn(Map.of(activeSlug, ConnectionState.CONNECTED));
        when(polymarketStorage.getTotalRecordsWritten()).thenReturn(3L);

        DataCollectorService service = new DataCollectorService(
                binanceConnector, binanceStorage, polyBoltDailyStorage, polymarketCoordinator, polymarketStorage,
                polyBoltClient, clobClient, "BTCUSDT", List.of("5m"), true, false, 15L
        );

        CollectorStatusDto status = service.getStatus();
        assertThat(status.healthy()).isTrue();
        assertThat(status.polymarketPolyBoltTwapState()).isEqualTo("DISABLED");
        assertThat(status.polymarketPolyBoltCryptoPriceState()).isEqualTo("DISABLED");

        // When PolyBolt is enabled, either disconnected stream must fail health
        when(polyBoltClient.isEnabled()).thenReturn(true);
        when(polyBoltClient.getTwapState()).thenReturn(ConnectionState.CONNECTED);
        when(polyBoltClient.getCryptoPriceState()).thenReturn(ConnectionState.RECONNECTING);
        assertThat(service.getStatus().healthy()).isFalse();
    }
}
