package cz.polymarket.bot.indicators;

/**
 * Common contract implemented by real-time and historical market indicators.
 * <p>
 * Provides a canonical indicator identifier and a typed listener lifecycle for hot-path dispatch
 * and inactive-indicator short-circuiting.
 *
 * @param <L> listener type notified when this indicator emits updates
 */
public interface Indicator<L> {

    /**
     * Returns the canonical name of the indicator (e.g. {@code "SpotTwapIndicator"}).
     *
     * @return non-blank indicator name
     */
    default String getName() {
        return getClass().getSimpleName();
    }

    /**
     * Returns the listener interface type notified by this indicator.
     *
     * @return non-null listener class token
     */
    Class<L> getListenerType();

    /**
     * Registers {@code candidate} as a listener if it implements {@link #getListenerType()}.
     *
     * @param candidate potential listener instance
     * @return {@code true} if {@code candidate} matched {@link #getListenerType()} and was registered
     */
    default boolean tryAddListener(Object candidate) {
        Class<L> type = getListenerType();
        if (candidate != null && type.isInstance(candidate)) {
            addListener(type.cast(candidate));
            return true;
        }
        return false;
    }

    /**
     * Unregisters {@code candidate} if it implements {@link #getListenerType()}.
     *
     * @param candidate potential listener instance
     * @return {@code true} if {@code candidate} matched {@link #getListenerType()}
     */
    default boolean tryRemoveListener(Object candidate) {
        Class<L> type = getListenerType();
        if (candidate != null && type.isInstance(candidate)) {
            removeListener(type.cast(candidate));
            return true;
        }
        return false;
    }

    /**
     * Resets all internal state of the indicator.
     */
    void reset();

    /**
     * Registers a listener to receive indicator updates.
     *
     * @param listener listener to register
     */
    void addListener(L listener);

    /**
     * Unregisters a previously registered listener.
     *
     * @param listener listener to remove
     */
    void removeListener(L listener);

    /**
     * Removes all registered listeners.
     */
    void clearListeners();

    /**
     * Returns {@code true} if at least one listener is currently registered on this indicator.
     *
     * @return {@code true} when at least one listener is registered
     */
    boolean hasListeners();

    /**
     * Dispatches the latest calculated indicator state to all registered listeners without heap allocation.
     *
     * @param timestampMs effective timestamp in milliseconds UTC
     * @param symbol      lowercase USD crypto symbol (e.g. {@code "btcusd"})
     */
    void notifyListeners(long timestampMs, String symbol);
}
