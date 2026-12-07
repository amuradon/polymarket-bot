package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Immutable configuration bean for {@link AlmachMakerStrategy} ({@code almach++} Iteration 21).
 * <p>
 * Combines configurable dynamic vs. static volatility ({@code useDynamicVolatility = true}, {@code minSigma1sBps = 0.65}),
 * non-compounding base-equity sizing by default ({@code compoundProfits = false}) for time-uniform risk,
 * calibrated 8-second FIFO queue-priority pre-quoting ({@code preQuoteLeadMs = 8000}, {@code preQuoteMinZ = 1.35},
 * {@code preQuoteClipScale = 1.0}, {@code ladderLevels}, {@code ladderStepCents}), optional speed-bump-resilient
 * {@code OrderType.FAK} taker opposite-leg pairing &amp; rescue ({@code enableTakerPairing}) and structural banked-TWAP
 * taker Lock-In ({@code enableTakerLockIn}), optional cross-venue Binance-vs-DirectUSD lead-lag &amp; 5s institutional OFI
 * ({@code crossVenueLeadBeta}, {@code ofi5sLogitWeight}), adaptive toxic-flow Cancel Shield
 * ({@code toxicSurgeShieldFactor}), causal CLOB own-tick queue-collapse disambiguation
 * ({@code queueCollapseCancelRatio}, {@code queueCollapseMode}), dual-model confirmed Lock-In reversal modes
 * ({@code lockInFlipMode = 2}, {@code lockInFlipMinZ = 0.90}), pure {@code tau <= 60s} default focus
 * ({@code pre60MaxUnpairedShares = 0}), optional CLOB L2 peer orderbook imbalance log-odds skew
 * ({@code clobImbalanceLogitWeight = 0.0} default), and conviction-scaled {@code tau <= 60s} TWAP Lock-In
 * ({@code minLockInZTwap = 0.72}, {@code minLockInEdge = 0.018}, {@code calcTwapWeight = 0.25},
 * {@code requireCalcTwapConfirm = true}, {@code convictionSizingPower = 1.75}, {@code clipEquityFraction = 0.046},
 * {@code maxUnpairedEquityFraction = 0.320}) scaling across {@code [$0.72 .. $0.97]} up to {@code 1800 / 3000} shares.
 */
@ApplicationScoped
public class AlmachMakerStrategyConfig {

    private final Timeframe timeframe;
    private final long minTauMs;
    private final long maxTauMs;
    private final long maxQuoteAgeMs;
    private final long requoteCooldownMs;
    private final int baseClipShares;
    private final int maxClipShares;
    private final int pre60MaxUnpairedShares;
    private final int maxUnpairedSharesPerSide;
    private final int minMergeShares;
    private final double freshClipEquityFraction;
    private final double clipEquityFraction;
    private final double pre60MaxUnpairedEquityFraction;
    private final double maxUnpairedEquityFraction;
    private final double minQuotePrice;
    private final double minFreshUnpairedPrice;
    private final double maxPre60EntryPrice;
    private final double maxFreshEntryPrice;
    private final double entryEdgeMargin;
    private final double keepEdgeMargin;
    private final double inventorySkewGamma;
    private final double maxPairCostSum;
    private final double maxEscapePairCostSum;
    private final double minPairFairEdge;
    private final double escapePairFairEdge;
    private final double minLockInZTwap;
    private final double minLockInEdge;
    private final double maxCalmSyncMoveUsd;
    private final double maxToxicSigma1sBps;
    private final double cancelShieldSpotMoveUsd;
    private final double spotLeadBeta;
    private final double sigmaFloorLockInUsd;
    private final double minSigma1sBps;
    private final double ofiLogitWeight;
    private final double syncLogitWeight;
    private final double calcTwapWeight;
    private final boolean requireCalcTwapConfirm;
    private final double clobImbalanceLogitWeight;
    private final boolean compoundProfits;
    private final boolean useDynamicVolatility;
    private final long preQuoteLeadMs;
    private final double preQuoteMinZ;
    private final int ladderLevels;
    private final int ladderStepCents;
    private final boolean enableTakerPairing;
    private final double maxTakerPairCostSum;
    private final double maxTakerEscapeCostSum;
    private final double takerEscapeMaxZ;
    private final double minTakerEscapeEdge;
    private final boolean enableTakerLockIn;
    private final long maxTakerLockInTauMs;
    private final double minTakerBankedSigma;
    private final double minTakerLockInEdge;
    private final double minTakerLockInZ;
    private final double crossVenueLeadBeta;
    private final double ofi5sLogitWeight;
    private final double toxicSurgeShieldFactor;
    private final double queueCollapseCancelRatio;
    private final int queueCollapseMode;
    private final double convictionSizingPower;
    private final int lockInFlipMode;
    private final double lockInFlipMinZ;
    private final double preQuoteClipScale;
    private final long clobCongestionTripRttMs;
    private final long clobCongestionTripWsLagMs;
    private final long clobCongestionRecoverRttMs;
    private final long clobCongestionCooldownMs;
    private final String defaultMarketId;
    private final String upToken;
    private final String downToken;

    /**
     * Constructs an {@link AlmachMakerStrategyConfig} with MicroProfile properties and fail-fast validation.
     *
     * @param timeframeCode                  candle timeframe code (default {@code "15m"})
     * @param minTauMs                       minimum remaining candle time in ms for high-conviction Lock-In entries (default {@code 3000})
     * @param maxTauMs                       maximum remaining candle time in ms to begin passive quoting (default {@code 865000})
     * @param maxQuoteAgeMs                  maximum allowed orderbook quote age in ms (default {@code 5000})
     * @param requoteCooldownMs              minimum interval between pre-lock upward requotes in ms (default {@code 900})
     * @param baseClipShares                 minimum passive BUY clip floor in whole shares, {@code >= 5} (default {@code 5})
     * @param maxClipShares                  maximum single passive BUY clip ceiling in whole shares (default {@code 1800})
     * @param pre60MaxUnpairedShares         net unpaired share cap per side in Pair-Harvesting mode, or {@code 0} to disable (default {@code 0})
     * @param maxUnpairedSharesPerSide       hard ceiling on net unpaired inventory per side in Lock-In mode (default {@code 3000})
     * @param minMergeShares                 minimum paired {@code min(Q_Up, Q_Down)} shares triggering {@code MERGE} (default {@code 5})
     * @param freshClipEquityFraction        initial passive clip notional as a fraction of equity when flat in pre-lock (default {@code 0.0065})
     * @param clipEquityFraction             base Lock-In and scaling clip notional as a fraction of equity (default {@code 0.046})
     * @param pre60MaxUnpairedEquityFraction max net unpaired directional cost as a fraction of equity in pre-lock (default {@code 0.010})
     * @param maxUnpairedEquityFraction      max net unpaired directional cost as a fraction of equity in Lock-In (default {@code 0.320})
     * @param minQuotePrice                  strict whole-candle lower bound on any passive quote price; {@code > 0.05} (default {@code 0.06})
     * @param minFreshUnpairedPrice          minimum passive price for fresh pre-lock unpaired entries (default {@code 0.38})
     * @param maxPre60EntryPrice             maximum passive price for Pair-Harvesting unpaired entries (default {@code 0.55})
     * @param maxFreshEntryPrice             maximum passive price for deep Lock-In entries (default {@code 0.97})
     * @param entryEdgeMargin                required CEX fair-value margin {@code P*_CEX - bid} for pre-lock entry (default {@code 0.010})
     * @param keepEdgeMargin                 minimum CEX fair-value cushion {@code P*_CEX - restingBid} to retain queue priority (default {@code 0.003})
     * @param inventorySkewGamma             additional CEX edge margin at full unpaired inventory when scaling winners (default {@code 0.022})
     * @param maxPairCostSum                 maximum combined cost {@code VWAP_held + p_opp} for Tier-1 {@code Profit-Merge} (default {@code 0.990})
     * @param maxEscapePairCostSum           maximum combined cost {@code VWAP_held + p_opp} for Tier-2 {@code Escape-Merge} (default {@code 1.030})
     * @param minPairFairEdge                minimum CEX fair-value margin {@code P*_CEX(opp) - p_opp} for Tier-1 pairing (default {@code 0.005})
     * @param escapePairFairEdge             required CEX fair-value margin {@code P*_CEX(opp) - p_opp} for Tier-2 escape pairing (default {@code 0.022})
     * @param minLockInZTwap                 minimum {@code |z_TWAP|} inside final 60s TWAP Lock-In window (default {@code 0.72})
     * @param minLockInEdge                  required fair-value margin inside final 60s TWAP Lock-In window (default {@code 0.018})
     * @param maxCalmSyncMoveUsd             maximum 500ms CEX shock magnitude allowing fresh passive entry in USD (default {@code 15.0})
     * @param maxToxicSigma1sBps             maximum 1-second volatility in bps allowing fresh pre-lock passive entry (default {@code 3.50})
     * @param cancelShieldSpotMoveUsd        50ms adverse CEX spot move triggering immediate cancel on unpaired bids (default {@code 10.0})
     * @param spotLeadBeta                   Chainlink nowcast beta on basis-adjusted 50ms Direct-USD spot lead (default {@code 0.90})
     * @param sigmaFloorLockInUsd            oracle basis/roll-out floor inside 60s TWAP lock-in in USD (default {@code 0.55})
     * @param minSigma1sBps                  calibrated 1-second volatility floor in basis points (default {@code 0.65})
     * @param ofiLogitWeight                 log-odds weight on 1s 3-venue signed OFI (default {@code 0.22})
     * @param syncLogitWeight                log-odds weight on normalized 500ms CEX impulse (default {@code 0.10})
     * @param calcTwapWeight                 blend weight in {@code [0.0, 1.0]} on lead-aligned {@code SpotTwapIndicator} 60s TWAP projection (default {@code 0.25})
     * @param requireCalcTwapConfirm         whether Lock-In entries must also satisfy {@code minLockInZTwap} on the calculated CEX 60s TWAP model (default {@code true})
     * @param clobImbalanceLogitWeight       log-odds weight in {@code [0.0, 5.0]} on distance-decayed Polymarket CLOB L2 peer orderbook imbalance (default {@code 0.0})
     * @param compoundProfits                {@code true} to scale clips with realized profits, {@code false} to cap sizing equity at initial account capital (default {@code false})
     * @param useDynamicVolatility           {@code true} to blend {@code minSigma1sBps} with live {@code SpotVolatilityIndicator}, {@code false} for pure static {@code minSigma1sBps} (default {@code true})
     * @param preQuoteLeadMs                 lead window in ms in {@code [0, 60000]} before {@code tau = 60s} allowing high-conviction Lock-In pre-staging (default {@code 8000})
     * @param preQuoteMinZ                   minimum {@code |z_Pre60|} required for pre-60s Lock-In pre-staging when {@code preQuoteLeadMs > 0} (default {@code 1.35})
     * @param ladderLevels                   number of passive FIFO bid ladder levels per side in {@code [1, 3]} (default {@code 1})
     * @param ladderStepCents                price spacing in cents in {@code [1, 3]} between adjacent passive FIFO bid ladder levels (default {@code 1})
     * @param enableTakerPairing             {@code true} to enable opposite-leg {@code OrderType.FAK} taker {@code Profit-Merge} and optional {@code Escape-Merge} (default {@code false})
     * @param maxTakerPairCostSum            maximum fee-inclusive combined cost {@code VWAP_held + p_opp + fee} for risk-free taker {@code Profit-Merge} in {@code (0.50, 1.00)} (default {@code 0.992})
     * @param maxTakerEscapeCostSum          maximum fee-inclusive combined cost {@code VWAP_held + p_opp + fee} for taker {@code Escape-Merge} in {@code [maxTakerPairCostSum, 1.30]} (default {@code 0.992}, disabling loss-making escape unless raised)
     * @param takerEscapeMaxZ                directional {@code z_held} threshold in {@code [-3.0, 1.0]} at or below which taker {@code Escape-Merge} may trigger (default {@code -0.10})
     * @param minTakerEscapeEdge             minimum fee-adjusted fair edge {@code P*_opp - VWAP_ask - fee} required for taker {@code Escape-Merge} in {@code [0.0, 0.25]} (default {@code 0.025})
     * @param enableTakerLockIn              {@code true} to enable structural banked-TWAP {@code OrderType.FAK} taker Lock-In when passive maker orders remain unfilled (default {@code false})
     * @param maxTakerLockInTauMs            maximum remaining candle time in ms in {@code [7000, 60000]} allowing structural banked-TWAP taker Lock-In (default {@code 38000})
     * @param minTakerBankedSigma            minimum historical banked TWAP cushion {@code |bankedSigma|} in {@code [0.0, 5.0]} required for taker Lock-In (default {@code 1.15})
     * @param minTakerLockInEdge             minimum fee-adjusted L2 sweep edge {@code P*_side - VWAP_ask - fee} in {@code (0.0, 0.25]} required for taker Lock-In (default {@code 0.035})
     * @param minTakerLockInZ                minimum directional {@code |z_TWAP|} (and {@code |z_CalcTWAP|}) in {@code (0.0, 5.0]} required for taker Lock-In (default {@code 1.30})
     * @param crossVenueLeadBeta             beta weight in {@code [0.0, 2.0]} on de-biased Binance-vs-DirectUSD cross-venue lead-lag USD spread (default {@code 0.0})
     * @param ofi5sLogitWeight               log-odds weight in {@code [0.0, 2.0]} on 5-second 3-venue signed institutional OFI (default {@code 0.0})
     * @param toxicSurgeShieldFactor         sensitivity multiplier in {@code [0.0, 5.0]} tightening the {@code 50 ms} Cancel Shield under adverse volume-synchronized VPIN surges (default {@code 0.0})
     * @param queueCollapseCancelRatio       fractional peer-depth drop threshold in {@code [0.0, 0.99]} on the resting quote tick triggering the CLOB Queue-Collapse Shield (default {@code 0.0})
     * @param queueCollapseMode              CLOB own-tick queue-collapse disambiguation mode in {@code [0, 3]} ({@code 0 = OFF}, {@code 1 = ANY}, {@code 2 = MAKER_CANCEL_ONLY}, {@code 3 = TRADE_ONLY}; default {@code 0})
     * @param convictionSizingPower          exponent in {@code [0.25, 3.0]} scaling Lock-In conviction clip multipliers and high-vs-marginal risk ceilings (default {@code 1.75})
     * @param lockInFlipMode                 Lock-In reversal/rescue mode in {@code [0, 2]} ({@code 0 = HOLD_TO_SETTLEMENT}, {@code 1 = RESCUE_CLOSE_ONLY}, {@code 2 = RESCUE_AND_FLIP}; default {@code 2})
     * @param lockInFlipMinZ                 minimum opposite-side {@code |z_TWAP|} in {@code (0.0, 5.0]} required to trigger Lock-In reversal/rescue (default {@code 0.90})
     * @param preQuoteClipScale              clip and risk scale factor in {@code (0.0, 2.0]} applied during the pre-60s FIFO pre-quoting window (default {@code 1.0})
     * @param clobCongestionTripRttMs        single-sample CLOB HTTP RTT threshold in ms ({@code 0} disables, or {@code [100, 30000]}) tripping the congestion circuit breaker (default {@code 650})
     * @param clobCongestionTripWsLagMs      single-sample {@code /ws/user} extra lag threshold in ms ({@code 0} disables, or {@code [100, 30000]}) tripping the congestion circuit breaker (default {@code 600})
     * @param clobCongestionRecoverRttMs     maximum healthy RTT in ms in {@code [50, 10000]} required to clear the congestion breaker after cooldown (default {@code 300})
     * @param clobCongestionCooldownMs       minimum congestion circuit-breaker cooldown duration in ms in {@code [1000, 300000]} (default {@code 15000})
     * @param defaultMarketId                logical market identifier (default {@code "pm-btc-15m"})
     * @param upToken                        logical UP token identifier (default {@code "BTC-UP"})
     * @param downToken                      logical DOWN token identifier (default {@code "BTC-DOWN"})
     */
    @Inject
    public AlmachMakerStrategyConfig(
            @ConfigProperty(name = "polymarket.strategy.almach-maker.timeframe", defaultValue = "15m")
            String timeframeCode,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-tau-ms", defaultValue = "3000")
            long minTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-tau-ms", defaultValue = "865000")
            long maxTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-quote-age-ms", defaultValue = "5000")
            long maxQuoteAgeMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.requote-cooldown-ms", defaultValue = "900")
            long requoteCooldownMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.base-clip-shares", defaultValue = "5")
            int baseClipShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-clip-shares", defaultValue = "1800")
            int maxClipShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.pre60-max-unpaired-shares", defaultValue = "0")
            int pre60MaxUnpairedShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-unpaired-shares-per-side", defaultValue = "3000")
            int maxUnpairedSharesPerSide,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-merge-shares", defaultValue = "5")
            int minMergeShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.fresh-clip-equity-fraction", defaultValue = "0.0065")
            double freshClipEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clip-equity-fraction", defaultValue = "0.046")
            double clipEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.pre60-max-unpaired-equity-fraction", defaultValue = "0.010")
            double pre60MaxUnpairedEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-unpaired-equity-fraction", defaultValue = "0.320")
            double maxUnpairedEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-quote-price", defaultValue = "0.06")
            double minQuotePrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-fresh-unpaired-price", defaultValue = "0.38")
            double minFreshUnpairedPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-pre60-entry-price", defaultValue = "0.55")
            double maxPre60EntryPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-fresh-entry-price", defaultValue = "0.97")
            double maxFreshEntryPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.entry-edge-margin", defaultValue = "0.010")
            double entryEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.keep-edge-margin", defaultValue = "0.003")
            double keepEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.inventory-skew-gamma", defaultValue = "0.022")
            double inventorySkewGamma,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-pair-cost-sum", defaultValue = "0.990")
            double maxPairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-escape-pair-cost-sum", defaultValue = "1.030")
            double maxEscapePairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-pair-fair-edge", defaultValue = "0.005")
            double minPairFairEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.escape-pair-fair-edge", defaultValue = "0.022")
            double escapePairFairEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-z-twap", defaultValue = "0.72")
            double minLockInZTwap,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-edge", defaultValue = "0.018")
            double minLockInEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-calm-sync-move-usd", defaultValue = "15.0")
            double maxCalmSyncMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-toxic-sigma-1s-bps", defaultValue = "3.50")
            double maxToxicSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.cancel-shield-spot-move-usd", defaultValue = "10.0")
            double cancelShieldSpotMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.spot-lead-beta", defaultValue = "0.90")
            double spotLeadBeta,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sigma-floor-lock-in-usd", defaultValue = "0.55")
            double sigmaFloorLockInUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-sigma-1s-bps", defaultValue = "0.65")
            double minSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ofi-logit-weight", defaultValue = "0.22")
            double ofiLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sync-logit-weight", defaultValue = "0.10")
            double syncLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.calc-twap-weight", defaultValue = "0.25")
            double calcTwapWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.require-calc-twap-confirm", defaultValue = "true")
            boolean requireCalcTwapConfirm,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clob-imbalance-logit-weight", defaultValue = "0.0")
            double clobImbalanceLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.compound-profits", defaultValue = "false")
            boolean compoundProfits,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.use-dynamic-volatility", defaultValue = "true")
            boolean useDynamicVolatility,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.pre-quote-lead-ms", defaultValue = "8000")
            long preQuoteLeadMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.pre-quote-min-z", defaultValue = "1.35")
            double preQuoteMinZ,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ladder-levels", defaultValue = "1")
            int ladderLevels,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ladder-step-cents", defaultValue = "1")
            int ladderStepCents,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.enable-taker-pairing", defaultValue = "false")
            boolean enableTakerPairing,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-taker-pair-cost-sum", defaultValue = "0.992")
            double maxTakerPairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-taker-escape-cost-sum", defaultValue = "0.992")
            double maxTakerEscapeCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.taker-escape-max-z", defaultValue = "-0.10")
            double takerEscapeMaxZ,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-taker-escape-edge", defaultValue = "0.025")
            double minTakerEscapeEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.enable-taker-lock-in", defaultValue = "false")
            boolean enableTakerLockIn,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-taker-lock-in-tau-ms", defaultValue = "38000")
            long maxTakerLockInTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-taker-banked-sigma", defaultValue = "1.15")
            double minTakerBankedSigma,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-taker-lock-in-edge", defaultValue = "0.035")
            double minTakerLockInEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-taker-lock-in-z", defaultValue = "1.30")
            double minTakerLockInZ,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.cross-venue-lead-beta", defaultValue = "0.0")
            double crossVenueLeadBeta,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ofi-5s-logit-weight", defaultValue = "0.0")
            double ofi5sLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.toxic-surge-shield-factor", defaultValue = "0.0")
            double toxicSurgeShieldFactor,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.queue-collapse-cancel-ratio", defaultValue = "0.0")
            double queueCollapseCancelRatio,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.queue-collapse-mode", defaultValue = "0")
            int queueCollapseMode,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.conviction-sizing-power", defaultValue = "1.75")
            double convictionSizingPower,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.lock-in-flip-mode", defaultValue = "2")
            int lockInFlipMode,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.lock-in-flip-min-z", defaultValue = "0.90")
            double lockInFlipMinZ,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.pre-quote-clip-scale", defaultValue = "1.0")
            double preQuoteClipScale,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clob-congestion-trip-rtt-ms", defaultValue = "650")
            long clobCongestionTripRttMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clob-congestion-trip-ws-lag-ms", defaultValue = "600")
            long clobCongestionTripWsLagMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clob-congestion-recover-rtt-ms", defaultValue = "300")
            long clobCongestionRecoverRttMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clob-congestion-cooldown-ms", defaultValue = "15000")
            long clobCongestionCooldownMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.default-market-id", defaultValue = "pm-btc-15m")
            String defaultMarketId,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.up-token", defaultValue = "BTC-UP")
            String upToken,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.down-token", defaultValue = "BTC-DOWN")
            String downToken) {
        Timeframe tf = Timeframe.fromCode(timeframeCode);
        long candleMs = tf.getDurationSeconds() * 1_000L;
        if (minTauMs < 1_000L || maxTauMs <= minTauMs || maxTauMs >= candleMs) {
            throw new IllegalArgumentException(
                    "Invalid tau window [" + minTauMs + ", " + maxTauMs + "] for candle duration " + candleMs + " ms");
        }
        if (maxQuoteAgeMs < 200L) {
            throw new IllegalArgumentException("maxQuoteAgeMs must be >= 200, got " + maxQuoteAgeMs);
        }
        if (requoteCooldownMs < 0L) {
            throw new IllegalArgumentException("requoteCooldownMs must be >= 0, got " + requoteCooldownMs);
        }
        if (baseClipShares < 5 || baseClipShares > 1_000) {
            throw new IllegalArgumentException("baseClipShares must be in [5, 1000], got " + baseClipShares);
        }
        if (maxClipShares < baseClipShares || maxClipShares > 3_000) {
            throw new IllegalArgumentException(
                    "maxClipShares must be in [" + baseClipShares + ", 3000], got " + maxClipShares);
        }
        if (maxUnpairedSharesPerSide < baseClipShares || maxUnpairedSharesPerSide > 3_000) {
            throw new IllegalArgumentException(
                    "maxUnpairedSharesPerSide must be in [" + baseClipShares + ", 3000], got " + maxUnpairedSharesPerSide);
        }
        if (pre60MaxUnpairedShares != 0
                && (pre60MaxUnpairedShares < baseClipShares || pre60MaxUnpairedShares > maxUnpairedSharesPerSide)) {
            throw new IllegalArgumentException(
                    "pre60MaxUnpairedShares must be 0 or in [baseClipShares, maxUnpairedSharesPerSide]");
        }
        if (minMergeShares < 1) {
            throw new IllegalArgumentException("minMergeShares must be >= 1");
        }
        if (!Double.isFinite(freshClipEquityFraction) || freshClipEquityFraction < 0.0 || freshClipEquityFraction > 0.50) {
            throw new IllegalArgumentException("freshClipEquityFraction must be in [0.0, 0.50]");
        }
        if (!Double.isFinite(clipEquityFraction) || clipEquityFraction < 0.0 || clipEquityFraction > 0.50) {
            throw new IllegalArgumentException("clipEquityFraction must be in [0.0, 0.50]");
        }
        if (!Double.isFinite(pre60MaxUnpairedEquityFraction)
                || pre60MaxUnpairedEquityFraction < 0.0
                || pre60MaxUnpairedEquityFraction > 1.00) {
            throw new IllegalArgumentException("pre60MaxUnpairedEquityFraction must be in [0.0, 1.00]");
        }
        if (!Double.isFinite(maxUnpairedEquityFraction)
                || maxUnpairedEquityFraction < 0.0
                || maxUnpairedEquityFraction > 1.00) {
            throw new IllegalArgumentException("maxUnpairedEquityFraction must be in [0.0, 1.00]");
        }
        if (!Double.isFinite(minQuotePrice) || minQuotePrice <= 0.05 || minQuotePrice >= maxFreshEntryPrice) {
            throw new IllegalArgumentException("minQuotePrice must be > 0.05 and < maxFreshEntryPrice");
        }
        if (!Double.isFinite(minFreshUnpairedPrice)
                || minFreshUnpairedPrice < minQuotePrice
                || minFreshUnpairedPrice >= maxPre60EntryPrice) {
            throw new IllegalArgumentException(
                    "minFreshUnpairedPrice must be in [minQuotePrice, maxPre60EntryPrice)");
        }
        if (!Double.isFinite(maxPre60EntryPrice) || maxPre60EntryPrice > maxFreshEntryPrice) {
            throw new IllegalArgumentException(
                    "maxPre60EntryPrice must be in (minFreshUnpairedPrice, maxFreshEntryPrice]");
        }
        if (!Double.isFinite(maxFreshEntryPrice) || maxFreshEntryPrice > 0.97) {
            throw new IllegalArgumentException("maxFreshEntryPrice must be <= 0.97");
        }
        if (!Double.isFinite(maxPairCostSum) || maxPairCostSum <= 0.50 || maxPairCostSum >= 1.00) {
            throw new IllegalArgumentException("maxPairCostSum must be in (0.50, 1.00)");
        }
        if (!Double.isFinite(maxEscapePairCostSum)
                || maxEscapePairCostSum < maxPairCostSum
                || maxEscapePairCostSum > 1.15) {
            throw new IllegalArgumentException("maxEscapePairCostSum must be in [maxPairCostSum, 1.15]");
        }
        if (!Double.isFinite(cancelShieldSpotMoveUsd) || cancelShieldSpotMoveUsd <= 0.0) {
            throw new IllegalArgumentException("cancelShieldSpotMoveUsd must be > 0");
        }
        if (!Double.isFinite(entryEdgeMargin)
                || !Double.isFinite(keepEdgeMargin)
                || !Double.isFinite(inventorySkewGamma)
                || !Double.isFinite(minPairFairEdge)
                || !Double.isFinite(escapePairFairEdge)
                || !Double.isFinite(minLockInZTwap)
                || !Double.isFinite(minLockInEdge)
                || !Double.isFinite(maxCalmSyncMoveUsd)
                || !Double.isFinite(maxToxicSigma1sBps)
                || !Double.isFinite(spotLeadBeta)
                || !Double.isFinite(sigmaFloorLockInUsd)
                || !Double.isFinite(minSigma1sBps)
                || !Double.isFinite(ofiLogitWeight)
                || !Double.isFinite(syncLogitWeight)
                || !Double.isFinite(calcTwapWeight)
                || !Double.isFinite(clobImbalanceLogitWeight)) {
            throw new IllegalArgumentException("All numeric AlmachMakerStrategyConfig parameters must be finite");
        }
        if (calcTwapWeight < 0.0 || calcTwapWeight > 1.0) {
            throw new IllegalArgumentException("calcTwapWeight must be in [0.0, 1.0], got " + calcTwapWeight);
        }
        if (clobImbalanceLogitWeight < 0.0 || clobImbalanceLogitWeight > 5.0) {
            throw new IllegalArgumentException(
                    "clobImbalanceLogitWeight must be in [0.0, 5.0], got " + clobImbalanceLogitWeight);
        }
        if (keepEdgeMargin < 0.0 || keepEdgeMargin > entryEdgeMargin) {
            throw new IllegalArgumentException("keepEdgeMargin must be in [0.0, entryEdgeMargin]");
        }
        if (minPairFairEdge < 0.0
                || escapePairFairEdge < minPairFairEdge
                || inventorySkewGamma < 0.0
                || minLockInZTwap < 0.0
                || minLockInEdge < 0.0) {
            throw new IllegalArgumentException(
                    "minPairFairEdge, escapePairFairEdge (>= minPairFairEdge), inventorySkewGamma, minLockInZTwap, and minLockInEdge must be >= 0");
        }
        if (maxCalmSyncMoveUsd <= 0.0
                || maxToxicSigma1sBps <= 0.0
                || sigmaFloorLockInUsd <= 0.0
                || minSigma1sBps <= 0.0) {
            throw new IllegalArgumentException(
                    "maxCalmSyncMoveUsd, maxToxicSigma1sBps, sigmaFloorLockInUsd, and minSigma1sBps must be > 0");
        }
        if (preQuoteLeadMs < 0L || preQuoteLeadMs > 60_000L) {
            throw new IllegalArgumentException(
                    "preQuoteLeadMs must be in [0, 60000], got " + preQuoteLeadMs);
        }
        if (!Double.isFinite(preQuoteMinZ) || preQuoteMinZ <= 0.0) {
            throw new IllegalArgumentException("preQuoteMinZ must be finite and > 0, got " + preQuoteMinZ);
        }
        if (ladderLevels < 1 || ladderLevels > 3) {
            throw new IllegalArgumentException("ladderLevels must be in [1, 3], got " + ladderLevels);
        }
        if (ladderStepCents < 1 || ladderStepCents > 3) {
            throw new IllegalArgumentException("ladderStepCents must be in [1, 3], got " + ladderStepCents);
        }
        if (!Double.isFinite(maxTakerPairCostSum) || maxTakerPairCostSum <= 0.50 || maxTakerPairCostSum >= 1.00) {
            throw new IllegalArgumentException(
                    "maxTakerPairCostSum must be in (0.50, 1.00), got " + maxTakerPairCostSum);
        }
        if (!Double.isFinite(maxTakerEscapeCostSum)
                || maxTakerEscapeCostSum < maxTakerPairCostSum
                || maxTakerEscapeCostSum > 1.30) {
            throw new IllegalArgumentException(
                    "maxTakerEscapeCostSum must be in [maxTakerPairCostSum, 1.30], got " + maxTakerEscapeCostSum);
        }
        if (!Double.isFinite(takerEscapeMaxZ) || takerEscapeMaxZ < -3.0 || takerEscapeMaxZ > 1.0) {
            throw new IllegalArgumentException(
                    "takerEscapeMaxZ must be in [-3.0, 1.0], got " + takerEscapeMaxZ);
        }
        if (!Double.isFinite(minTakerEscapeEdge) || minTakerEscapeEdge < 0.0 || minTakerEscapeEdge > 0.25) {
            throw new IllegalArgumentException(
                    "minTakerEscapeEdge must be in [0.0, 0.25], got " + minTakerEscapeEdge);
        }
        if (maxTakerLockInTauMs < AlmachMakerStrategy.MIN_TAKER_LOCK_IN_TAU_MS || maxTakerLockInTauMs > 60_000L) {
            throw new IllegalArgumentException(
                    "maxTakerLockInTauMs must be in ["
                            + AlmachMakerStrategy.MIN_TAKER_LOCK_IN_TAU_MS
                            + ", 60000], got "
                            + maxTakerLockInTauMs);
        }
        if (!Double.isFinite(minTakerBankedSigma) || minTakerBankedSigma < 0.0 || minTakerBankedSigma > 5.0) {
            throw new IllegalArgumentException(
                    "minTakerBankedSigma must be in [0.0, 5.0], got " + minTakerBankedSigma);
        }
        if (!Double.isFinite(minTakerLockInEdge) || minTakerLockInEdge <= 0.0 || minTakerLockInEdge > 0.25) {
            throw new IllegalArgumentException(
                    "minTakerLockInEdge must be in (0.0, 0.25], got " + minTakerLockInEdge);
        }
        if (!Double.isFinite(minTakerLockInZ) || minTakerLockInZ <= 0.0 || minTakerLockInZ > 5.0) {
            throw new IllegalArgumentException(
                    "minTakerLockInZ must be in (0.0, 5.0], got " + minTakerLockInZ);
        }
        if (!Double.isFinite(crossVenueLeadBeta) || crossVenueLeadBeta < 0.0 || crossVenueLeadBeta > 2.0) {
            throw new IllegalArgumentException(
                    "crossVenueLeadBeta must be in [0.0, 2.0], got " + crossVenueLeadBeta);
        }
        if (!Double.isFinite(ofi5sLogitWeight) || ofi5sLogitWeight < 0.0 || ofi5sLogitWeight > 2.0) {
            throw new IllegalArgumentException(
                    "ofi5sLogitWeight must be in [0.0, 2.0], got " + ofi5sLogitWeight);
        }
        if (!Double.isFinite(toxicSurgeShieldFactor) || toxicSurgeShieldFactor < 0.0 || toxicSurgeShieldFactor > 5.0) {
            throw new IllegalArgumentException(
                    "toxicSurgeShieldFactor must be in [0.0, 5.0], got " + toxicSurgeShieldFactor);
        }
        if (!Double.isFinite(queueCollapseCancelRatio)
                || queueCollapseCancelRatio < 0.0
                || queueCollapseCancelRatio > 0.99) {
            throw new IllegalArgumentException(
                    "queueCollapseCancelRatio must be in [0.0, 0.99], got " + queueCollapseCancelRatio);
        }
        if (queueCollapseMode < 0 || queueCollapseMode > 3) {
            throw new IllegalArgumentException(
                    "queueCollapseMode must be in [0, 3], got " + queueCollapseMode);
        }
        if (!Double.isFinite(convictionSizingPower) || convictionSizingPower < 0.25 || convictionSizingPower > 3.0) {
            throw new IllegalArgumentException(
                    "convictionSizingPower must be in [0.25, 3.0], got " + convictionSizingPower);
        }
        if (lockInFlipMode < 0 || lockInFlipMode > 2) {
            throw new IllegalArgumentException(
                    "lockInFlipMode must be in [0, 2], got " + lockInFlipMode);
        }
        if (!Double.isFinite(lockInFlipMinZ) || lockInFlipMinZ <= 0.0 || lockInFlipMinZ > 5.0) {
            throw new IllegalArgumentException(
                    "lockInFlipMinZ must be in (0.0, 5.0], got " + lockInFlipMinZ);
        }
        if (!Double.isFinite(preQuoteClipScale) || preQuoteClipScale <= 0.0 || preQuoteClipScale > 2.0) {
            throw new IllegalArgumentException(
                    "preQuoteClipScale must be in (0.0, 2.0], got " + preQuoteClipScale);
        }
        if (clobCongestionTripRttMs != 0L && (clobCongestionTripRttMs < 100L || clobCongestionTripRttMs > 30_000L)) {
            throw new IllegalArgumentException(
                    "clobCongestionTripRttMs must be 0 or in [100, 30000], got " + clobCongestionTripRttMs);
        }
        if (clobCongestionTripWsLagMs != 0L && (clobCongestionTripWsLagMs < 100L || clobCongestionTripWsLagMs > 30_000L)) {
            throw new IllegalArgumentException(
                    "clobCongestionTripWsLagMs must be 0 or in [100, 30000], got " + clobCongestionTripWsLagMs);
        }
        if (clobCongestionRecoverRttMs < 50L || clobCongestionRecoverRttMs > 10_000L
                || (clobCongestionTripRttMs > 0L && clobCongestionRecoverRttMs >= clobCongestionTripRttMs)) {
            throw new IllegalArgumentException(
                    "clobCongestionRecoverRttMs must be in [50, 10000] and < clobCongestionTripRttMs when enabled, got "
                            + clobCongestionRecoverRttMs);
        }
        if (clobCongestionCooldownMs < 1_000L || clobCongestionCooldownMs > 300_000L) {
            throw new IllegalArgumentException(
                    "clobCongestionCooldownMs must be in [1000, 300000], got " + clobCongestionCooldownMs);
        }

        this.timeframe = tf;
        this.minTauMs = minTauMs;
        this.maxTauMs = maxTauMs;
        this.maxQuoteAgeMs = maxQuoteAgeMs;
        this.requoteCooldownMs = requoteCooldownMs;
        this.baseClipShares = baseClipShares;
        this.maxClipShares = maxClipShares;
        this.pre60MaxUnpairedShares = pre60MaxUnpairedShares;
        this.maxUnpairedSharesPerSide = maxUnpairedSharesPerSide;
        this.minMergeShares = minMergeShares;
        this.freshClipEquityFraction = freshClipEquityFraction;
        this.clipEquityFraction = clipEquityFraction;
        this.pre60MaxUnpairedEquityFraction = pre60MaxUnpairedEquityFraction;
        this.maxUnpairedEquityFraction = maxUnpairedEquityFraction;
        this.minQuotePrice = minQuotePrice;
        this.minFreshUnpairedPrice = minFreshUnpairedPrice;
        this.maxPre60EntryPrice = maxPre60EntryPrice;
        this.maxFreshEntryPrice = maxFreshEntryPrice;
        this.entryEdgeMargin = entryEdgeMargin;
        this.keepEdgeMargin = keepEdgeMargin;
        this.inventorySkewGamma = inventorySkewGamma;
        this.maxPairCostSum = maxPairCostSum;
        this.maxEscapePairCostSum = maxEscapePairCostSum;
        this.minPairFairEdge = minPairFairEdge;
        this.escapePairFairEdge = escapePairFairEdge;
        this.minLockInZTwap = minLockInZTwap;
        this.minLockInEdge = minLockInEdge;
        this.maxCalmSyncMoveUsd = maxCalmSyncMoveUsd;
        this.maxToxicSigma1sBps = maxToxicSigma1sBps;
        this.cancelShieldSpotMoveUsd = cancelShieldSpotMoveUsd;
        this.spotLeadBeta = spotLeadBeta;
        this.sigmaFloorLockInUsd = sigmaFloorLockInUsd;
        this.minSigma1sBps = minSigma1sBps;
        this.ofiLogitWeight = ofiLogitWeight;
        this.syncLogitWeight = syncLogitWeight;
        this.calcTwapWeight = calcTwapWeight;
        this.requireCalcTwapConfirm = requireCalcTwapConfirm;
        this.clobImbalanceLogitWeight = clobImbalanceLogitWeight;
        this.compoundProfits = compoundProfits;
        this.useDynamicVolatility = useDynamicVolatility;
        this.preQuoteLeadMs = preQuoteLeadMs;
        this.preQuoteMinZ = preQuoteMinZ;
        this.ladderLevels = ladderLevels;
        this.ladderStepCents = ladderStepCents;
        this.enableTakerPairing = enableTakerPairing;
        this.maxTakerPairCostSum = maxTakerPairCostSum;
        this.maxTakerEscapeCostSum = maxTakerEscapeCostSum;
        this.takerEscapeMaxZ = takerEscapeMaxZ;
        this.minTakerEscapeEdge = minTakerEscapeEdge;
        this.enableTakerLockIn = enableTakerLockIn;
        this.maxTakerLockInTauMs = maxTakerLockInTauMs;
        this.minTakerBankedSigma = minTakerBankedSigma;
        this.minTakerLockInEdge = minTakerLockInEdge;
        this.minTakerLockInZ = minTakerLockInZ;
        this.crossVenueLeadBeta = crossVenueLeadBeta;
        this.ofi5sLogitWeight = ofi5sLogitWeight;
        this.toxicSurgeShieldFactor = toxicSurgeShieldFactor;
        this.queueCollapseCancelRatio = queueCollapseCancelRatio;
        this.queueCollapseMode = queueCollapseMode;
        this.convictionSizingPower = convictionSizingPower;
        this.lockInFlipMode = lockInFlipMode;
        this.lockInFlipMinZ = lockInFlipMinZ;
        this.preQuoteClipScale = preQuoteClipScale;
        this.clobCongestionTripRttMs = clobCongestionTripRttMs;
        this.clobCongestionTripWsLagMs = clobCongestionTripWsLagMs;
        this.clobCongestionRecoverRttMs = clobCongestionRecoverRttMs;
        this.clobCongestionCooldownMs = clobCongestionCooldownMs;
        this.defaultMarketId = (defaultMarketId != null && !defaultMarketId.isBlank()) ? defaultMarketId.trim() : "pm-btc-15m";
        this.upToken = (upToken != null && !upToken.isBlank()) ? upToken.trim() : "BTC-UP";
        this.downToken = (downToken != null && !downToken.isBlank()) ? downToken.trim() : "BTC-DOWN";
    }

    /** Returns the default calibrated {@code almach++} Iteration 21 ({@code S14.B2}) configuration. */
    public static AlmachMakerStrategyConfig defaults() {
        return new AlmachMakerStrategyConfig(
                "15m",
                3_000L,
                865_000L,
                5_000L,
                900L,
                5,
                1_800,
                0,
                3_000,
                5,
                0.0065,
                0.046,
                0.010,
                0.320,
                0.06,
                0.38,
                0.55,
                0.97,
                0.010,
                0.003,
                0.022,
                0.990,
                1.030,
                0.005,
                0.022,
                0.72,
                0.018,
                15.0,
                3.50,
                10.0,
                0.90,
                0.55,
                0.65,
                0.22,
                0.10,
                0.25,
                true,
                0.0,
                false,
                true,
                8_000L,
                1.35,
                1,
                1,
                false,
                0.992,
                0.992,
                -0.10,
                0.025,
                false,
                38_000L,
                1.15,
                0.035,
                1.30,
                0.0,
                0.0,
                0.0,
                0.0,
                0,
                1.75,
                2,
                0.90,
                1.0,
                650L,
                600L,
                300L,
                15_000L,
                "pm-btc-15m",
                "BTC-UP",
                "BTC-DOWN"
        );
    }

    /** Unwraps any Quarkus CDI client proxy into a direct primitive-backed instance for zero-overhead hot-path reads. */
    public static AlmachMakerStrategyConfig unwrap(AlmachMakerStrategyConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("AlmachMakerStrategyConfig cannot be null");
        }
        return config.getClass() == AlmachMakerStrategyConfig.class
                ? config
                : new AlmachMakerStrategyConfig(
                        config.timeframeCode(),
                        config.minTauMs(),
                        config.maxTauMs(),
                        config.maxQuoteAgeMs(),
                        config.requoteCooldownMs(),
                        config.baseClipShares(),
                        config.maxClipShares(),
                        config.pre60MaxUnpairedShares(),
                        config.maxUnpairedSharesPerSide(),
                        config.minMergeShares(),
                        config.freshClipEquityFraction(),
                        config.clipEquityFraction(),
                        config.pre60MaxUnpairedEquityFraction(),
                        config.maxUnpairedEquityFraction(),
                        config.minQuotePrice(),
                        config.minFreshUnpairedPrice(),
                        config.maxPre60EntryPrice(),
                        config.maxFreshEntryPrice(),
                        config.entryEdgeMargin(),
                        config.keepEdgeMargin(),
                        config.inventorySkewGamma(),
                        config.maxPairCostSum(),
                        config.maxEscapePairCostSum(),
                        config.minPairFairEdge(),
                        config.escapePairFairEdge(),
                        config.minLockInZTwap(),
                        config.minLockInEdge(),
                        config.maxCalmSyncMoveUsd(),
                        config.maxToxicSigma1sBps(),
                        config.cancelShieldSpotMoveUsd(),
                        config.spotLeadBeta(),
                        config.sigmaFloorLockInUsd(),
                        config.minSigma1sBps(),
                        config.ofiLogitWeight(),
                        config.syncLogitWeight(),
                        config.calcTwapWeight(),
                        config.requireCalcTwapConfirm(),
                        config.clobImbalanceLogitWeight(),
                        config.compoundProfits(),
                        config.useDynamicVolatility(),
                        config.preQuoteLeadMs(),
                        config.preQuoteMinZ(),
                        config.ladderLevels(),
                        config.ladderStepCents(),
                        config.enableTakerPairing(),
                        config.maxTakerPairCostSum(),
                        config.maxTakerEscapeCostSum(),
                        config.takerEscapeMaxZ(),
                        config.minTakerEscapeEdge(),
                        config.enableTakerLockIn(),
                        config.maxTakerLockInTauMs(),
                        config.minTakerBankedSigma(),
                        config.minTakerLockInEdge(),
                        config.minTakerLockInZ(),
                        config.crossVenueLeadBeta(),
                        config.ofi5sLogitWeight(),
                        config.toxicSurgeShieldFactor(),
                        config.queueCollapseCancelRatio(),
                        config.queueCollapseMode(),
                        config.convictionSizingPower(),
                        config.lockInFlipMode(),
                        config.lockInFlipMinZ(),
                        config.preQuoteClipScale(),
                        config.clobCongestionTripRttMs(),
                        config.clobCongestionTripWsLagMs(),
                        config.clobCongestionRecoverRttMs(),
                        config.clobCongestionCooldownMs(),
                        config.defaultMarketId(),
                        config.upToken(),
                        config.downToken()
                );
    }

    /** Returns the target candle timeframe. */
    public Timeframe timeframe() { return timeframe; }
    /** Returns the target candle timeframe code (e.g. {@code "15m"}). */
    public String timeframeCode() { return timeframe.getCode(); }
    /** Returns the minimum remaining candle time in ms allowing high-conviction Lock-In entries. */
    public long minTauMs() { return minTauMs; }
    /** Returns the maximum remaining candle time in ms to begin passive quoting. */
    public long maxTauMs() { return maxTauMs; }
    /** Returns the maximum allowed orderbook quote age in ms. */
    public long maxQuoteAgeMs() { return maxQuoteAgeMs; }
    /** Returns the minimum interval between pre-lock upward requotes in ms. */
    public long requoteCooldownMs() { return requoteCooldownMs; }
    /** Returns the minimum passive BUY clip floor in whole shares ({@code >= 5}). */
    public int baseClipShares() { return baseClipShares; }
    /** Returns the maximum single passive BUY clip ceiling in whole shares. */
    public int maxClipShares() { return maxClipShares; }
    /** Returns the net unpaired share ceiling per side in Pair-Harvesting mode ({@code 0} disables pre-60s unpaired entries). */
    public int pre60MaxUnpairedShares() { return pre60MaxUnpairedShares; }
    /** Returns the hard ceiling on net unpaired inventory per side in Lock-In mode. */
    public int maxUnpairedSharesPerSide() { return maxUnpairedSharesPerSide; }
    /** Returns the minimum paired share count triggering a mid-candle {@code MERGE}. */
    public int minMergeShares() { return minMergeShares; }
    /** Returns the initial passive clip notional as a fraction of total account equity when flat in pre-lock. */
    public double freshClipEquityFraction() { return freshClipEquityFraction; }
    /** Returns the base Lock-In and winner-scaling clip notional as a fraction of total account equity. */
    public double clipEquityFraction() { return clipEquityFraction; }
    /** Returns the maximum net unpaired directional cost as a fraction of account equity in pre-lock. */
    public double pre60MaxUnpairedEquityFraction() { return pre60MaxUnpairedEquityFraction; }
    /** Returns the maximum net unpaired directional cost as a fraction of account equity inside Lock-In. */
    public double maxUnpairedEquityFraction() { return maxUnpairedEquityFraction; }
    /** Returns the absolute lower bound on any passive quote price ({@code > 0.05}). */
    public double minQuotePrice() { return minQuotePrice; }
    /** Returns the minimum passive price for fresh pre-lock unpaired entries. */
    public double minFreshUnpairedPrice() { return minFreshUnpairedPrice; }
    /** Returns the maximum passive price for Pair-Harvesting unpaired entries. */
    public double maxPre60EntryPrice() { return maxPre60EntryPrice; }
    /** Returns the maximum passive price for deep Lock-In entries. */
    public double maxFreshEntryPrice() { return maxFreshEntryPrice; }
    /** Returns the required CEX fair-value margin {@code P*_CEX - bid} for pre-lock entries. */
    public double entryEdgeMargin() { return entryEdgeMargin; }
    /** Returns the minimum CEX fair-value cushion {@code P*_CEX - restingBid} to retain queue priority. */
    public double keepEdgeMargin() { return keepEdgeMargin; }
    /** Returns the linear inventory skew penalty applied when scaling a winning position. */
    public double inventorySkewGamma() { return inventorySkewGamma; }
    /** Returns the maximum combined cost {@code VWAP_held + p_opp} for Tier-1 {@code Profit-Merge}. */
    public double maxPairCostSum() { return maxPairCostSum; }
    /** Returns the maximum combined cost {@code VWAP_held + p_opp} for Tier-2 {@code Escape-Merge}. */
    public double maxEscapePairCostSum() { return maxEscapePairCostSum; }
    /** Returns the minimum CEX fair-value edge required on Tier-1 pairing legs. */
    public double minPairFairEdge() { return minPairFairEdge; }
    /** Returns the required CEX fair-value edge on Tier-2 adverse-breakout escape pairing legs. */
    public double escapePairFairEdge() { return escapePairFairEdge; }
    /** Returns the minimum {@code |z_TWAP|} required inside the final 60s TWAP Lock-In window. */
    public double minLockInZTwap() { return minLockInZTwap; }
    /** Returns the required fair-value margin inside the final 60s TWAP Lock-In window. */
    public double minLockInEdge() { return minLockInEdge; }
    /** Returns the maximum 500ms CEX shock magnitude in USD allowing fresh passive entries. */
    public double maxCalmSyncMoveUsd() { return maxCalmSyncMoveUsd; }
    /** Returns the maximum 1s realized volatility in bps allowing fresh pre-lock passive entries. */
    public double maxToxicSigma1sBps() { return maxToxicSigma1sBps; }
    /** Returns the 50ms adverse CEX spot move in USD triggering immediate cancel on unpaired bids. */
    public double cancelShieldSpotMoveUsd() { return cancelShieldSpotMoveUsd; }
    /** Returns the Chainlink nowcast beta applied to basis-adjusted 50ms Direct-USD spot lead. */
    public double spotLeadBeta() { return spotLeadBeta; }
    /** Returns the oracle basis/roll-out volatility floor in USD inside the 60s TWAP lock-in window. */
    public double sigmaFloorLockInUsd() { return sigmaFloorLockInUsd; }
    /** Returns the calibrated 1-second volatility floor in basis points. */
    public double minSigma1sBps() { return minSigma1sBps; }
    /** Returns the log-odds weight applied to 1s 3-venue signed order-flow imbalance. */
    public double ofiLogitWeight() { return ofiLogitWeight; }
    /** Returns the log-odds weight applied to normalized 500ms CEX impulse. */
    public double syncLogitWeight() { return syncLogitWeight; }
    /** Returns the blend weight in {@code [0.0, 1.0]} applied to the lead-aligned {@code SpotTwapIndicator} 60s TWAP projection. */
    public double calcTwapWeight() { return calcTwapWeight; }
    /** Returns {@code true} when Lock-In entries must also satisfy {@code minLockInZTwap} on the calculated CEX 60s TWAP model. */
    public boolean requireCalcTwapConfirm() { return requireCalcTwapConfirm; }
    /** Returns the log-odds weight in {@code [0.0, 5.0]} applied to distance-decayed Polymarket CLOB L2 peer orderbook imbalance. */
    public double clobImbalanceLogitWeight() { return clobImbalanceLogitWeight; }
    /** Returns {@code true} to compound position sizing with realized profits, or {@code false} to cap sizing equity at initial capital. */
    public boolean compoundProfits() { return compoundProfits; }
    /** Returns {@code true} to combine {@code minSigma1sBps} with live {@code SpotVolatilityIndicator}, or {@code false} for pure static {@code minSigma1sBps}. */
    public boolean useDynamicVolatility() { return useDynamicVolatility; }
    /** Returns the lead window in ms in {@code [0, 60000]} before {@code tau = 60s} allowing high-conviction Lock-In pre-staging. */
    public long preQuoteLeadMs() { return preQuoteLeadMs; }
    /** Returns the minimum {@code |z_Pre60|} required for pre-60s Lock-In pre-staging when {@code preQuoteLeadMs > 0}. */
    public double preQuoteMinZ() { return preQuoteMinZ; }
    /** Returns the number of passive FIFO bid ladder levels per side in {@code [1, 3]}. */
    public int ladderLevels() { return ladderLevels; }
    /** Returns the price spacing in cents in {@code [1, 3]} between adjacent passive FIFO bid ladder levels. */
    public int ladderStepCents() { return ladderStepCents; }
    /** Returns {@code true} when opposite-leg {@code OrderType.FAK} taker pairing and rescue merges are enabled. */
    public boolean enableTakerPairing() { return enableTakerPairing; }
    /** Returns the maximum fee-inclusive combined cost {@code VWAP_held + p_opp + fee} for risk-free taker {@code Profit-Merge}. */
    public double maxTakerPairCostSum() { return maxTakerPairCostSum; }
    /** Returns the maximum fee-inclusive combined cost {@code VWAP_held + p_opp + fee} for taker {@code Escape-Merge}. */
    public double maxTakerEscapeCostSum() { return maxTakerEscapeCostSum; }
    /** Returns the directional {@code z_held} threshold at or below which taker {@code Escape-Merge} may trigger. */
    public double takerEscapeMaxZ() { return takerEscapeMaxZ; }
    /** Returns the minimum fee-adjusted fair edge required on taker {@code Escape-Merge} legs. */
    public double minTakerEscapeEdge() { return minTakerEscapeEdge; }
    /** Returns {@code true} when structural banked-TWAP {@code OrderType.FAK} taker Lock-In entries are enabled. */
    public boolean enableTakerLockIn() { return enableTakerLockIn; }
    /** Returns the maximum remaining candle time in ms allowing structural banked-TWAP taker Lock-In entries. */
    public long maxTakerLockInTauMs() { return maxTakerLockInTauMs; }
    /** Returns the minimum historical banked TWAP cushion {@code |bankedSigma|} required for taker Lock-In entries. */
    public double minTakerBankedSigma() { return minTakerBankedSigma; }
    /** Returns the minimum fee-adjusted L2 sweep edge required for taker Lock-In entries. */
    public double minTakerLockInEdge() { return minTakerLockInEdge; }
    /** Returns the minimum directional {@code |z_TWAP|} required for taker Lock-In entries. */
    public double minTakerLockInZ() { return minTakerLockInZ; }
    /** Returns the beta weight in {@code [0.0, 2.0]} applied to de-biased Binance-vs-DirectUSD cross-venue lead-lag. */
    public double crossVenueLeadBeta() { return crossVenueLeadBeta; }
    /** Returns the log-odds weight in {@code [0.0, 2.0]} applied to 5-second 3-venue signed institutional OFI. */
    public double ofi5sLogitWeight() { return ofi5sLogitWeight; }
    /** Returns the sensitivity multiplier in {@code [0.0, 5.0]} tightening the {@code 50 ms} Cancel Shield under toxic VPIN surges. */
    public double toxicSurgeShieldFactor() { return toxicSurgeShieldFactor; }
    /** Returns the fractional peer-depth drop threshold in {@code [0.0, 0.99]} triggering the CLOB Queue-Collapse Shield. */
    public double queueCollapseCancelRatio() { return queueCollapseCancelRatio; }
    /** Returns the CLOB own-tick queue-collapse mode ({@code 0=OFF, 1=ANY, 2=MAKER_CANCEL_ONLY, 3=TRADE_ONLY}). */
    public int queueCollapseMode() { return queueCollapseMode; }
    /** Returns the exponent in {@code [0.25, 3.0]} scaling Lock-In conviction multipliers and high-vs-marginal risk ceilings. */
    public double convictionSizingPower() { return convictionSizingPower; }
    /** Returns the Lock-In reversal/rescue mode ({@code 0 = HOLD_TO_SETTLEMENT, 1 = RESCUE_CLOSE_ONLY, 2 = RESCUE_AND_FLIP}). */
    public int lockInFlipMode() { return lockInFlipMode; }
    /** Returns the minimum opposite-side {@code |z_TWAP|} in {@code (0.0, 5.0]} required to trigger Lock-In reversal/rescue. */
    public double lockInFlipMinZ() { return lockInFlipMinZ; }
    /** Returns the clip and risk scale factor in {@code (0.0, 2.0]} applied during the pre-60s FIFO pre-quoting window. */
    public double preQuoteClipScale() { return preQuoteClipScale; }
    /** Returns the CLOB HTTP RTT threshold in ms tripping the congestion circuit breaker ({@code 0} disables). */
    public long clobCongestionTripRttMs() { return clobCongestionTripRttMs; }
    /** Returns the {@code /ws/user} extra lag threshold in ms tripping the congestion circuit breaker ({@code 0} disables). */
    public long clobCongestionTripWsLagMs() { return clobCongestionTripWsLagMs; }
    /** Returns the healthy RTT recovery ceiling in ms required to clear the congestion circuit breaker. */
    public long clobCongestionRecoverRttMs() { return clobCongestionRecoverRttMs; }
    /** Returns the minimum cooldown duration in ms for the CLOB congestion circuit breaker. */
    public long clobCongestionCooldownMs() { return clobCongestionCooldownMs; }
    /** Returns the default logical market identifier. */
    public String defaultMarketId() { return defaultMarketId; }
    /** Returns the logical UP outcome token identifier. */
    public String upToken() { return upToken; }
    /** Returns the logical DOWN outcome token identifier. */
    public String downToken() { return downToken; }
}
