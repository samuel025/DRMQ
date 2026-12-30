package com.drmq.broker;

/**
 * Turns a running total into a per-second rate using the time that really passed between readings, instead of
 * assuming readings are exactly one second apart. A timer that runs late (a GC pause, a busy telemetry thread) then
 * reports the right rate for that longer interval, rather than a spike now and a dip on the catch-up tick.
 */
final class RateTracker {

    /** Readings closer together than this are ignored: dividing by a few milliseconds only amplifies noise. */
    static final long MIN_INTERVAL_NANOS = 250_000_000L;

    private double lastTotal;
    private long lastNanos;
    private boolean started;
    private double rate;

    /** @return the rate per second as of the latest accepted reading (the previous one if this reading came too soon) */
    double update(double total, long nowNanos) {
        if (!started) {
            started = true;
            lastTotal = total;
            lastNanos = nowNanos;
            return 0;
        }
        long elapsed = nowNanos - lastNanos;
        if (elapsed < MIN_INTERVAL_NANOS) return rate;
        rate = Math.max(0, (total - lastTotal) / (elapsed / 1_000_000_000.0)); // a counter that went backwards is a reset, not a negative rate
        lastTotal = total;
        lastNanos = nowNanos;
        return rate;
    }
}
