package cz.polymarket.bot.engine;

/**
 * Operational lifecycle state of an individual strategy instance within {@link StrategyTradingEngine}.
 */
public enum StrategyRuntimeState {
    /** Strategy instance is configured as {@code OFF} and inactive. */
    STOPPED,
    /** Strategy instance is actively receiving market feeds and permitted to execute according to its mode. */
    RUNNING,
    /** Cooperative restart requested; strategy was notified and is winding down open exposure/orders. */
    STOPPING_FOR_RESTART,
    /** Strategy reported safe-to-restart; resting orders were pulled and trading is frozen until JVM reboot. */
    WAITING_FOR_RESTART
}
