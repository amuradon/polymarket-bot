package cz.polymarket.bot.orderbook;

import cz.polymarket.bot.domain.OrderBookQuote;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic unit tests for {@link PolymarketOrderBook} and {@link OrderBookQuote}.
 */
class PolymarketOrderBookTest {

    @Test
    @DisplayName("Should derive symmetric complementary quotes when only UP or only DOWN book is populated")
    void shouldDeriveSymmetricComplementarityForBothSides() {
        PolymarketOrderBook upOnly = new PolymarketOrderBook();
        upOnly.clearSideForSnapshot(true);
        upOnly.setSnapshotLevel(true, true, 5100, 200.0);
        upOnly.setSnapshotLevel(true, true, 5000, 100.0);
        upOnly.setSnapshotLevel(true, false, 5300, 150.0);
        upOnly.setSnapshotLevel(true, false, 5400, 250.0);
        upOnly.finishBookSnapshot(true, 1_000L);

        OrderBookQuote qFromUp = upOnly.toOrderBookQuoteOrNull(1_000L);
        assertThat(qFromUp).isNotNull();
        assertThat(qFromUp.bestBidUp()).isCloseTo(0.51, within(1e-6));
        assertThat(qFromUp.bestAskUp()).isCloseTo(0.53, within(1e-6));
        assertThat(qFromUp.bestBidDown()).isCloseTo(0.47, within(1e-6));
        assertThat(qFromUp.bestAskDown()).isCloseTo(0.49, within(1e-6));
        assertThat(upOnly.getDepth1cUp()).isCloseTo(400.0, within(1e-6));
        assertThat(upOnly.getDepth1cDown()).isCloseTo(300.0, within(1e-6));

        // Symmetric test: ONLY DOWN side populated -> UP must derive cleanly without Double.NaN
        PolymarketOrderBook downOnly = new PolymarketOrderBook();
        downOnly.clearSideForSnapshot(false);
        downOnly.setSnapshotLevel(false, true, 4700, 150.0);
        downOnly.setSnapshotLevel(false, true, 4600, 250.0);
        downOnly.setSnapshotLevel(false, false, 4900, 200.0);
        downOnly.setSnapshotLevel(false, false, 5000, 100.0);
        downOnly.finishBookSnapshot(false, 1_000L);

        OrderBookQuote qFromDown = downOnly.toOrderBookQuoteOrNull(1_000L);
        assertThat(qFromDown).isNotNull();
        assertThat(qFromDown.bestAskUp()).isCloseTo(0.53, within(1e-6));
        assertThat(qFromDown.bestBidUp()).isCloseTo(0.51, within(1e-6));
        assertThat(qFromDown.bestAskDown()).isCloseTo(0.49, within(1e-6));
        assertThat(qFromDown.bestBidDown()).isCloseTo(0.47, within(1e-6));
        assertThat(downOnly.getDepth1cUp()).isCloseTo(400.0, within(1e-6));
        assertThat(downOnly.getDepth1cDown()).isCloseTo(300.0, within(1e-6));
    }

    @Test
    @DisplayName("Should reject Double.NaN, Infinity, and non-positive BBO prices in OrderBookQuote validation")
    void shouldRejectNaNAndInfinityInOrderBookQuote() {
        assertThatThrownBy(() -> new OrderBookQuote(Double.NaN, 0.49, 0.51, 0.49, 1_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrderBookQuote(0.51, 0.49, Double.POSITIVE_INFINITY, 0.49, 1_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrderBookQuote(0.51, 0.0, 0.51, 0.49, 1_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrderBookQuote(0.51, 0.49, 0.51, -0.01, 1_000L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Should increment nearBboBandVersion in O(1) only on effective 1-cent band or BBO changes")
    void shouldIncrementNearBboBandVersionOnlyOnEffectiveDepthChangesWithinOneCent() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        assertThat(book.getUpTokenId()).isEqualTo("UP");
        assertThat(book.getDownTokenId()).isEqualTo("DOWN");
        book.applyTickDelta(true, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(true, false, 5100, 100.0, 1_000L);
        book.applyTickDelta(false, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5100, 100.0, 1_000L);
        long v0 = book.getNearBboBandVersion();
        long m0 = book.getMutationVersion();

        // Deep level outside 1c (0.80 vs bestAsk 0.51) must NOT bump nearBboBandVersion
        book.applyTickDelta(true, false, 8000, 250.0, 1_010L);
        assertThat(book.getMutationVersion()).isGreaterThan(m0);
        assertThat(book.getNearBboBandVersion()).isEqualTo(v0);

        // Identical-size re-touch at BBO must NOT bump nearBboBandVersion
        book.applyTickDelta(true, true, 4900, 100.0, 1_020L);
        assertThat(book.getNearBboBandVersion()).isEqualTo(v0);

        // Effective 1c depth change at 0.515 MUST bump nearBboBandVersion
        book.applyTickDelta(true, false, 5150, 75.0, 1_030L);
        long v1 = book.getNearBboBandVersion();
        assertThat(v1).isGreaterThan(v0);
        assertThat(book.getDepth1cUp()).isCloseTo(175.0, within(1e-6));

        // Redundant complementary mirror delta (DOWN bid @ 0.485 = 75.0) leaves effective depth unchanged -> no bump
        book.applyTickDelta(false, true, 4850, 75.0, 1_035L);
        assertThat(book.getNearBboBandVersion()).isEqualTo(v1);

        // BBO improvement MUST bump nearBboBandVersion
        book.applyTickDelta(true, false, 5050, 20.0, 1_040L);
        assertThat(book.getNearBboBandVersion()).isGreaterThan(v1);
    }

    @Test
    @DisplayName("Should prune crossed stale levels on applyBboHint without fabricating synthetic 100-share liquidity")
    void shouldPruneCrossedLevelsOnBboHintWithoutFabricatingLiquidity() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.applyTickDelta(true, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(true, false, 5000, 40.0, 1_000L);
        book.applyTickDelta(true, false, 5300, 80.0, 1_000L);

        // Exchange BBO hint reports bestAsk jumped to 0.54 while 0.54 delta hasn't arrived yet:
        // stale asks at 0.50 and 0.53 must be pruned, and 0.54 must NOT be fabricated with 100 shares!
        book.applyBboHint(true, 4900, 5400, 1_010L);

        assertThat(book.getBestAskUp()).isNaN();
        assertThat(book.estimateBuyFillableShares(true, 0.60, null)).isEqualTo(0.0);
        assertThat(book.estimateBuyFillVwap(true, 20.0, 0.60, null)).isNaN();

        // Once real delta arrives at 0.54 with 25 shares, exact 25 shares become available
        book.applyTickDelta(true, false, 5400, 25.0, 1_015L);
        assertThat(book.getBestAskUp()).isCloseTo(0.54, within(1e-6));
        assertThat(book.getDepth1cUp()).isCloseTo(25.0, within(1e-6));
    }

    @Test
    @DisplayName("Should track server timestamps independently per UP and DOWN token side")
    void shouldEnforceMonotonicServerTimestampsPerTokenSide() {
        PolymarketOrderBook book = new PolymarketOrderBook();

        assertThat(book.tryAcceptServerTimestamp(true, 1_005L)).isTrue();
        // DOWN frame arriving with server_ts = 1_002L (< UP's 1_005L) MUST be accepted!
        assertThat(book.tryAcceptServerTimestamp(false, 1_002L)).isTrue();
        // Stale UP frame with 1_004L (< 1_005L) MUST be rejected
        assertThat(book.tryAcceptServerTimestamp(true, 1_004L)).isFalse();
        // Stale DOWN frame with 1_001L (< 1_002L) MUST be rejected
        assertThat(book.tryAcceptServerTimestamp(false, 1_001L)).isFalse();
        // Equal or newer timestamps on each side MUST be accepted
        assertThat(book.tryAcceptServerTimestamp(true, 1_005L)).isTrue();
        assertThat(book.tryAcceptServerTimestamp(false, 1_006L)).isTrue();
    }

    @Test
    @DisplayName("Should compute exact order-size and limit-price bounded VWAP without 100-share distortion")
    void shouldComputeExactOrderSizeAndLimitBoundedVwap() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5400, 100.0);
        book.setSnapshotLevel(true, false, 5500, 30.0);
        book.setSnapshotLevel(true, false, 5600, 20.0);
        book.setSnapshotLevel(true, false, 6400, 70.0);
        book.finishBookSnapshot(true, 1_000L);

        // 1. Small 20-share order with limit 0.56 fills 100% at 0.55 (NOT distorted by 0.64 level!)
        assertThat(book.estimateBuyFillableShares(true, 0.56, null)).isCloseTo(50.0, within(1e-6));
        assertThat(book.estimateBuyFillVwap(true, 20.0, 0.56, null)).isCloseTo(0.55, within(1e-6));

        // 2. 50-share order with limit 0.56 sweeps 30 @ 0.55 + 20 @ 0.56 = 0.554 (ignores 0.64 > limitPrice)
        assertThat(book.estimateBuyFillVwap(true, 50.0, 0.56, null)).isCloseTo(0.554, within(1e-6));
        assertThat(book.estimateBuyFillVwap(true, 100.0, 0.56, null)).isCloseTo(0.554, within(1e-6));

        // 3. Wide limit 0.65 for 100 shares sweeps 30 @ 0.55 + 20 @ 0.56 + 50 @ 0.64 = 0.597
        assertThat(book.estimateBuyFillVwap(true, 100.0, 0.65, null)).isCloseTo(0.597, within(1e-6));
    }

    @Test
    @DisplayName("Should deplete liquidity across consecutive fills and reconcile snapshots cleanly")
    void shouldDepleteLiquidityAndReconcileSnapshots() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 4800, 100.0);
        book.setSnapshotLevel(true, false, 5000, 100.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, 1_000L);

        PolymarketOrderBook.FillResult f1 = book.executeFill(true, true, 60.0, 0.55, null);
        assertThat(f1.executedShares()).isEqualTo(60.0);
        assertThat(f1.avgPrice()).isCloseTo(0.50, within(1e-6));
        assertThat(book.getDepth1cUp()).isCloseTo(40.0, within(1e-6));

        PolymarketOrderBook.FillResult f2 = book.executeFill(true, true, 60.0, 0.55, null);
        assertThat(f2.executedShares()).isEqualTo(60.0);
        assertThat(f2.avgPrice()).isCloseTo((40.0 * 0.50 + 20.0 * 0.52) / 60.0, within(1e-6));
        assertThat(book.getBestAskUp()).isCloseTo(0.52, within(1e-6));
        assertThat(book.getDepth1cUp()).isCloseTo(80.0, within(1e-6));
    }

    @Test
    @DisplayName("Should increment monotonic mutationVersion on non-BBO queue depth updates and resets")
    void shouldTrackMonotonicMutationVersionOnOffBboDepthChanges() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long v0 = book.getMutationVersion();
        book.applyTickDelta(true, true, 4900, 200.0, 1_000L);
        long v1 = book.getMutationVersion();
        assertThat(v1).isGreaterThan(v0);

        // Changing queue depth at bestBid - 1c (0.48) leaves top-of-book BBO unchanged yet increments mutationVersion
        book.applyTickDelta(true, true, 4800, 150.0, 1_005L);
        long v2 = book.getMutationVersion();
        assertThat(v2).isGreaterThan(v1);
        assertThat(book.getRestingDepthAtTick(true, true, 4800)).isCloseTo(150.0, within(1e-9));

        book.clear();
        assertThat(book.getMutationVersion()).isGreaterThan(v2);
    }

    @Test
    @DisplayName("Should compute distance-decayed L2 imbalance across sub-cent ticks, mirrored legs, and prior regularization")
    void shouldComputeDecayedBookImbalanceAcrossSubCentAndMirroredLevels() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        assertThat(book.computeDecayedBookImbalance(true, 300, 100.0, 25.0, null)).isEqualTo(0.0);

        // Thin 5-share UP bid vs 0 asks is regularized by priorShares=25 -> 5 / (5 + 0 + 25) = +1/6
        book.applyTickDelta(true, true, 8200, 5.0, 1_000L);
        assertThat(book.computeDecayedBookImbalance(true, 300, 100.0, 25.0, null))
                .isCloseTo(5.0 / 30.0, within(1e-9));

        // Add sub-cent UP bids at $0.817 (tick 8170, d=30 -> w=1/1.3) and $0.808 (tick 8080, d=120 -> w=1/2.2),
        // plus mirrored DOWN asks at 1800 ($0.180, same 5 sh -> must NOT double-count!) and UP ask wall at $0.83..$0.85:
        book.applyTickDelta(false, false, 1800, 5.0, 1_001L);
        book.applyTickDelta(true, true, 8170, 130.0, 1_002L);
        book.applyTickDelta(false, false, 1920, 220.0, 1_003L); // complementary DOWN ask @ $0.192 == UP bid @ $0.808!
        book.applyTickDelta(true, false, 8300, 200.0, 1_004L);  // d=0 -> w=1.0 -> 200
        book.applyTickDelta(false, true, 1600, 300.0, 1_005L);  // complementary DOWN bid @ $0.160 == UP ask @ $0.840 (d=100 -> w=0.5 -> 150)
        book.applyTickDelta(true, false, 8500, 300.0, 1_006L);  // d=200 -> w=1/3 -> 100

        double expectedBid = 5.0 + (130.0 / 1.3) + (220.0 / 2.2); // 5 + 100 + 100 = 205.0
        double expectedAsk = 200.0 + 150.0 + 100.0;               // 450.0
        double expectedObiUp = (expectedBid - expectedAsk) / (expectedBid + expectedAsk + 25.0);

        double obiUp = book.computeDecayedBookImbalance(true, 300, 100.0, 25.0, null);
        double obiDown = book.computeDecayedBookImbalance(false, 300, 100.0, 25.0, null);
        assertThat(obiUp).isCloseTo(expectedObiUp, within(1e-9));
        assertThat(obiDown).isCloseTo(-obiUp, within(1e-12));
    }

    @Test
    @DisplayName("Should track monotonic CLOB trade watermarks across recordTradeTimestamp, copyRawExchangeBookFrom, and clear")
    void shouldTrackMonotonicTradeWatermarksAcrossCopyAndClear() {
        PolymarketOrderBook source = new PolymarketOrderBook();
        assertThat(source.getLastTradeServerTimestampMs()).isEqualTo(Long.MIN_VALUE);
        assertThat(source.getLastTradeReceiptTimestampMs()).isEqualTo(Long.MIN_VALUE);

        source.recordTradeTimestamp(1_700_000_000_100L, 1_700_000_000_115L);
        source.recordTradeTimestamp(1_700_000_000_050L, 1_700_000_000_090L); // older watermarks ignored
        source.recordTradeTimestamp(0L, 1_700_000_000_130L);                 // live receipt-only update advances receipt watermark

        assertThat(source.getLastTradeServerTimestampMs()).isEqualTo(1_700_000_000_100L);
        assertThat(source.getLastTradeReceiptTimestampMs()).isEqualTo(1_700_000_000_130L);

        PolymarketOrderBook copy = new PolymarketOrderBook();
        copy.copyRawExchangeBookFrom(source);
        assertThat(copy.getLastTradeServerTimestampMs()).isEqualTo(1_700_000_000_100L);
        assertThat(copy.getLastTradeReceiptTimestampMs()).isEqualTo(1_700_000_000_130L);

        source.clear();
        assertThat(source.getLastTradeServerTimestampMs()).isEqualTo(Long.MIN_VALUE);
        assertThat(source.getLastTradeReceiptTimestampMs()).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    @DisplayName("Should unify explicit and complementary legs in sweeps, VWAP, and strict cross-through depletion across snapshots")
    void shouldUnifyComplementarySweepAndMakerCrossDepletionAcrossSnapshots() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        // Distant explicit UP ask @ 0.58 (100 sh), plus better complementary DOWN bid @ 0.49 (= UP ask @ 0.51, 30 sh)
        book.applyTickDelta(true, false, 5800, 100.0, 1_000L);
        book.applyTickDelta(false, true, 4900, 30.0, 1_000L);

        assertThat(book.getBestAskUp()).isCloseTo(0.51, within(1e-6));
        assertThat(book.getRestingDepthAtTick(true, false, book.getEffectiveBestAskTick(true))).isCloseTo(30.0, within(1e-6));
        assertThat(book.estimateBuyFillableShares(true, 0.52, null)).isCloseTo(30.0, within(1e-6));
        assertThat(book.estimateBuyFillVwap(true, 50.0, 0.60, null))
                .isCloseTo((30.0 * 0.51 + 20.0 * 0.58) / 50.0, within(1e-6));

        // Large taker sweep of 50 shares consumes 30 from complementary DOWN bid @ 0.49 + 20 from UP ask @ 0.58
        PolymarketOrderBook.FillResult fill = book.executeFill(true, true, 50.0, 0.60, null);
        assertThat(fill.executedShares()).isCloseTo(50.0, within(1e-9));
        assertThat(book.getRestingDepthAtTick(false, true, 4900)).isCloseTo(0.0, within(1e-9));
        assertThat(book.getBestAskUp()).isCloseTo(0.58, within(1e-6));
        assertThat(book.getRestingDepthAtTick(true, false, 5800)).isCloseTo(80.0, within(1e-9));

        // Periodic full snapshot repeating raw 100 @ 0.58 must keep the 20 consumed shares dead!
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, false, 5800, 100.0);
        book.finishBookSnapshot(true, 1_500L);
        assertThat(book.getRestingDepthAtTick(true, false, 5800)).isCloseTo(80.0, within(1e-9));

        // Fresh maker adds +25 shares (raw 100 -> 125) -> unlocks strictly +25 shares (80 -> 105)
        book.applyTickDelta(true, false, 5800, 125.0, 1_600L);
        assertThat(book.getRestingDepthAtTick(true, false, 5800)).isCloseTo(105.0, within(1e-9));

        // Strict maker cross-through on UP_BID @ 0.59 consumes only up to available asks strictly below 0.59 (105 sh)
        double crossed = book.consumeMakerCrossedLiquidity(true, 5900, 250.0, null);
        assertThat(crossed).isCloseTo(105.0, within(1e-9));
        assertThat(book.getRestingDepthAtTick(true, false, 5800)).isCloseTo(0.0, within(1e-9));
        assertThat(book.consumeMakerCrossedLiquidity(true, 5900, 100.0, null)).isCloseTo(0.0, within(1e-9));

        // Boundary tick 10_000 on DOWN bid maps cleanly to tick 0 on UP ask without skipping depth
        PolymarketOrderBook edgeBook = new PolymarketOrderBook();
        edgeBook.applyTickDelta(false, true, PolymarketOrderBook.MAX_TICK, 42.0, 2_000L);
        assertThat(edgeBook.getEffectiveBestAskTick(true)).isEqualTo(0);
        assertThat(edgeBook.getRestingDepthAtTick(true, false, 0)).isCloseTo(42.0, within(1e-9));
        assertThat(edgeBook.getBestAskUp()).isCloseTo(0.0001, within(1e-9));
        assertThat(edgeBook.consumeMakerCrossedLiquidity(true, 100, 100.0, null)).isCloseTo(42.0, within(1e-9));
    }

    @Test
    void shouldResolvePeerBestBidExcludingOwnLiveOrdersAcrossExplicitAndComplementLevels() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        // Peer UP bids at 0.48 (50 sh) and 0.475 sub-cent (30 sh); our own LIVE UP bid alone at 0.49 (10 sh)
        book.applyTickDelta(true, true, 4750, 30.0, 1_000L);
        book.applyTickDelta(true, true, 4800, 50.0, 1_000L);
        book.applyTickDelta(true, true, 4900, 10.0, 1_005L);

        // Peer DOWN bid at 0.46 (80 sh -> mirrored UP ask 0.54); our own LIVE DOWN bid alone at 0.48 (10 sh -> mirrored UP ask 0.52)
        book.applyTickDelta(false, true, 4600, 80.0, 1_000L);
        book.applyTickDelta(false, true, 4800, 10.0, 1_005L);

        PolymarketOrderBook.OwnDepthLookup ownLookup = (isUpBid, upTick) -> {
            if (isUpBid && upTick == 4900) {
                return 10.0;
            }
            if (!isUpBid && upTick == 5200) { // DOWN bid @ 0.48 maps to UP ask @ 0.52 (10_000 - 4800)
                return 10.0;
            }
            return 0.0;
        };

        // Without lookup (PAPER / BACKTEST), raw BBO is returned
        assertThat(book.getPeerBestBid(true, null)).isCloseTo(0.49, within(1e-9));
        assertThat(book.getPeerBestBid(false, null)).isCloseTo(0.48, within(1e-9));

        // With LIVE lookup, own solitary top bids are excluded -> resolves peer 0.48 on UP and peer 0.46 on DOWN
        assertThat(book.getPeerBestBid(true, ownLookup)).isCloseTo(0.48, within(1e-9));
        assertThat(book.getPeerBestBid(false, ownLookup)).isCloseTo(0.46, within(1e-9));

        // If peer removes 0.48 on UP, bitmask scan resolves sub-cent peer 0.475 accurately
        book.applyTickDelta(true, true, 4800, 0.0, 1_010L);
        assertThat(book.getPeerBestBid(true, ownLookup)).isCloseTo(0.475, within(1e-9));

        // If peer ALSO joins 0.49 alongside our 10 sh (total 15 sh -> 5 peer sh), 0.49 IS a valid peer best bid
        book.applyTickDelta(true, true, 4900, 15.0, 1_015L);
        assertThat(book.getPeerBestBid(true, ownLookup)).isCloseTo(0.49, within(1e-9));

        // If all peer bids vanish leaving only our own 10 sh @ 0.49, getPeerBestBid returns 0.0
        book.applyTickDelta(true, true, 4900, 10.0, 1_020L);
        book.applyTickDelta(true, true, 4750, 0.0, 1_020L);
        assertThat(book.getPeerBestBid(true, ownLookup)).isCloseTo(0.0, within(1e-9));

        // Boundary tick MAX_TICK on complementary ask maps to MIN_COMPLEMENT_PRICE (0.0001), matching getBestBidUp()
        book.applyTickDelta(false, false, PolymarketOrderBook.MAX_TICK, 20.0, 1_025L);
        assertThat(book.getPeerBestBid(true, ownLookup)).isCloseTo(0.0001, within(1e-9));
    }

    @Test
    void shouldAbsorbTransientOneSidedEmptyBookGlitchAndFlagSustainedBrokenShard() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_797_434_705_000L;
        book.applyTickDelta(true, true, 1_200, 100.0, t0);
        book.applyTickDelta(true, false, 1_300, 100.0, t0);
        book.applyTickDelta(false, true, 8_700, 100.0, t0);
        book.applyTickDelta(false, false, 8_800, 100.0, t0);
        long versionBefore = book.getMutationVersion();

        // A1 (5m-1797434700): spurious empty UP book snapshot arrives 5 ms before real snapshot
        book.onEmptyBookSnapshot(true, t0 + 21L);
        assertThat(book.hasDirectDepthOnBothSides()).isTrue();
        assertThat(book.getBestBidUp()).isCloseTo(0.12, within(1e-6));
        assertThat(book.getBestAskUp()).isCloseTo(0.13, within(1e-6));
        assertThat(book.getMutationVersion()).isEqualTo(versionBefore);
        assertThat(book.getLastDepthUpdateTimeMs()).isEqualTo(t0);
        // Transient 5ms glitch does NOT trip 1s sustained anomaly threshold
        assertThat(book.hasSustainedEmptyBookAnomaly(t0 + 25L, 1_000L)).isFalse();
        assertThat(book.isHealthyForTrading(t0 + 25L, 10_000L, 5_000L, 500, 1_000L)).isTrue();

        // Real full UP snapshot arrives 5 ms later -> clears anomaly cleanly
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 1_200, 150.0);
        book.setSnapshotLevel(true, false, 1_300, 150.0);
        book.finishBookSnapshot(true, t0 + 26L);
        assertThat(book.hasSustainedEmptyBookAnomaly(t0 + 5_000L, 1_000L)).isFalse();
        assertThat(book.getLastDepthUpdateTimeMs()).isEqualTo(t0 + 26L);

        // Persistent broken shard: empty UP book never recovers -> trips after 1_000 ms
        book.onEmptyBookSnapshot(true, t0 + 100L);
        assertThat(book.hasSustainedEmptyBookAnomaly(t0 + 1_100L, 1_000L)).isTrue();
        assertThat(book.isHealthyForTrading(t0 + 1_100L, 10_000L, 5_000L, 500, 1_000L)).isFalse();
    }

    @Test
    void shouldDetectDec16SplitBrainBookVsHintDivergenceAndStaleDepthMaskedByHints() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t1517 = 1_797_434_221_000L;
        book.applyTickDelta(true, true, 3_300, 100.0, t1517);
        book.applyTickDelta(true, false, 3_400, 100.0, t1517);
        book.applyTickDelta(false, true, 6_600, 100.0, t1517);
        book.applyTickDelta(false, false, 6_700, 100.0, t1517);
        book.applyTickDelta(false, false, 9_930, 100.0, t1517);
        assertThat(book.isHealthyForTrading(t1517 + 100L, 10_000L, 5_000L, 500, 1_000L)).isTrue();

        // Simulate Dec 16 15:25:14: no price_change since 15:17:01, UP book wiped/empty, BBO hints move to $0.008 / $0.992
        long t1525 = t1517 + 493_000L;
        book.clearSideForSnapshot(true);
        book.finishBookSnapshot(true, t1525 - 1_000L); // empty UP snapshot does NOT refresh lastDepthUpdateTimeMs
        book.applyBboHint(true, 70, 80, t1525);
        book.applyBboHint(false, 9_920, 9_930, t1525);

        // Phantom complementary UP ask is $0.34, while live hint UP ask is $0.0080 (divergence = 3320 ticks)
        assertThat(book.getBestAskUp()).isCloseTo(0.34, within(1e-6));
        assertThat(book.getHintBestAskUp(t1525, 10_000L)).isCloseTo(0.0080, within(1e-6));
        assertThat(book.getHintBestBidDown(t1525, 10_000L)).isCloseTo(0.9920, within(1e-6));
        assertThat(book.getLastDepthUpdateTimeMs()).isEqualTo(t1517);
        assertThat(book.hasDirectDepthOnBothSides()).isFalse();
        assertThat(book.getMaxBookHintDivergenceTicks(t1525, 10_000L)).isEqualTo(3_320);
        assertThat(book.isHealthyForTrading(t1525, 10_000L, 5_000L, 500, 1_000L)).isFalse();
        // Even with depth age disabled (0), hint divergence alone flags the book as unhealthy
        assertThat(book.isHealthyForTrading(t1525, 0L, 5_000L, 500, 1_000L)).isFalse();

        // A newer full non-empty book snapshot supersedes older pre-snapshot hints without false positives
        long tRecover = t1525 + 100L;
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5_000, 100.0);
        book.setSnapshotLevel(true, false, 5_100, 100.0);
        book.finishBookSnapshot(true, tRecover);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4_900, 100.0);
        book.setSnapshotLevel(false, false, 5_000, 100.0);
        book.finishBookSnapshot(false, tRecover);
        assertThat(book.getMaxBookHintDivergenceTicks(tRecover, 10_000L)).isZero();
        assertThat(book.isHealthyForTrading(tRecover, 10_000L, 5_000L, 500, 1_000L)).isTrue();
    }

    @Test
    void shouldTrackZombieMultiMinuteServerLagAndCopyIntegrityFields() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long recvTs = 1_797_229_801_034L;
        long zombieServerTs = recvTs - 1_200_027L; // Dec 14 20-minute-old zombie snapshot!
        book.updateObservedLatency(recvTs, zombieServerTs);
        book.applyTickDelta(true, true, 4_900, 100.0, recvTs);
        book.applyTickDelta(true, false, 5_100, 100.0, recvTs);
        book.applyTickDelta(false, true, 4_900, 100.0, recvTs);
        book.applyTickDelta(false, false, 5_100, 100.0, recvTs);

        assertThat(book.getLastFrameServerLagMs()).isEqualTo(1_200_027L);
        assertThat(book.getLastDepthServerLagMs()).isEqualTo(1_200_027L);
        assertThat(book.isHealthyForTrading(recvTs, 10_000L, 5_000L, 500, 1_000L)).isFalse();

        // copyRawExchangeBookFrom preserves all integrity watermarks
        PolymarketOrderBook copy = new PolymarketOrderBook();
        copy.copyRawExchangeBookFrom(book);
        assertThat(copy.getLastDepthUpdateTimeMs()).isEqualTo(recvTs);
        assertThat(copy.getLastDepthServerLagMs()).isEqualTo(1_200_027L);
        assertThat(copy.isHealthyForTrading(recvTs, 10_000L, 5_000L, 500, 1_000L)).isFalse();

        // Fresh frame recovers health
        book.updateObservedLatency(recvTs + 100L, recvTs + 95L);
        book.applyTickDelta(true, true, 4_900, 120.0, recvTs + 100L);
        assertThat(book.getLastDepthServerLagMs()).isEqualTo(5L);
        assertThat(book.isHealthyForTrading(recvTs + 100L, 10_000L, 5_000L, 500, 1_000L)).isTrue();
    }

    @Test
    void shouldNotResurrectStaleOppositeFieldHintOnOneSidedBboHintAfterBookMove() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t1 = 1_797_434_100_000L;
        book.updateObservedLatency(t1, t1 - 5L);
        book.applyTickDelta(true, true, 4_000, 100.0, t1);
        book.applyTickDelta(true, false, 4_100, 100.0, t1);
        book.applyTickDelta(false, true, 5_900, 100.0, t1);
        book.applyTickDelta(false, false, 6_000, 100.0, t1);
        // Initial two-sided hint records UP bid=4000, UP ask=4100 at t1
        book.applyBboHint(true, 4_000, 4_100, t1);

        // Full L2 snapshot moves UP cleanly to 6000 / 6100 (DOWN 3900 / 4000) at t2
        long t2 = t1 + 2_000L;
        book.updateObservedLatency(t2, t2 - 5L);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 6_000, 100.0);
        book.setSnapshotLevel(true, false, 6_100, 100.0);
        book.finishBookSnapshot(true, t2);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 3_900, 100.0);
        book.setSnapshotLevel(false, false, 4_000, 100.0);
        book.finishBookSnapshot(false, t2);

        // One-sided hint with only bestBid=6000 (bestAsk=-1 omitted!) at t3
        long t3 = t2 + 100L;
        book.applyBboHint(true, 6_000, -1, t3);

        // Ancient UP ask hint (4100 from t1 < t2) MUST NOT be resurrected by updating UP bid at t3!
        assertThat(book.getMaxBookHintDivergenceTicks(t3, 10_000L)).isZero();
        assertThat(book.getHintBestBidUp(t3, 10_000L)).isCloseTo(0.60, within(1e-6));
        assertThat(book.getHintBestAskUp(t3, 10_000L)).isNaN();
        assertThat(book.isHealthyForTrading(t3, 10_000L, 5_000L, 500, 1_000L)).isTrue();
    }

    @Test
    void shouldTreatBoundaryEmptySideSentinelsAsHealthyStreamWhilePreservingBrokenShardDetection() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_797_935_656_000L;
        book.updateObservedLatency(t0, t0 - 3L);
        // Near-resolved healthy binary market: UP bids up to 0.99 (no UP asks), DOWN asks down to 0.01 (no DOWN bids)
        book.applyTickDelta(true, true, 9_900, 12_587.87, t0);
        book.applyTickDelta(false, false, 100, 12_587.87, t0);
        // Polymarket wire sentinels: UP bb=0.99, ba=1 (MAX_TICK = empty ask); DOWN bb=0 (empty bid), ba=0.01
        book.applyBboHint(true, 9_900, PolymarketOrderBook.MAX_TICK, t0);
        book.applyBboHint(false, 0, 100, t0);

        assertThat(book.hasValidTwoSidedQuote()).isFalse();
        assertThat(book.hasDirectDepthOnBothSides()).isTrue();
        assertThat(book.getMaxBookHintDivergenceTicks(t0 + 100L, 10_000L)).isZero();
        assertThat(book.isHealthyForTrading(t0 + 100L, 10_000L, 5_000L, 500, 1_000L)).isFalse();
        assertThat(book.isStreamIntegrityHealthy(t0 + 100L, 10_000L, 5_000L, 500, 1_000L)).isTrue();

        // Real interior ask hint (0.52) while local ask side is empty MUST still report MAX_TICK divergence!
        long t1 = t0 + 200L;
        book.applyBboHint(true, 9_900, 5_200, t1);
        assertThat(book.getMaxBookHintDivergenceTicks(t1, 10_000L)).isEqualTo(PolymarketOrderBook.MAX_TICK);
        assertThat(book.isStreamIntegrityHealthy(t1, 10_000L, 5_000L, 500, 1_000L)).isFalse();

        // Dec 16 broken shard: entire UP side emptied while DOWN still has depth -> stream integrity MUST fail!
        PolymarketOrderBook brokenShard = new PolymarketOrderBook();
        brokenShard.updateObservedLatency(t0, t0 - 3L);
        brokenShard.applyTickDelta(false, true, 4_900, 100.0, t0);
        brokenShard.applyTickDelta(false, false, 5_100, 100.0, t0);
        assertThat(brokenShard.hasDirectDepthOnBothSides()).isFalse();
        assertThat(brokenShard.isStreamIntegrityHealthy(t0 + 100L, 10_000L, 5_000L, 500, 1_000L)).isFalse();
    }
}
