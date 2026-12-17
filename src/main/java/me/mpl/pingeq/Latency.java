package me.mpl.pingeq;

final class Latency {
    private Latency() {}
    static long oneWayNanos(int targetMs, double naturalMs, boolean enabled) {
        if (!enabled || !Double.isFinite(naturalMs) || naturalMs < 0) return 0;
        return (long) (Math.max(0, targetMs - naturalMs) * 500_000.0);
    }
}
