package com.portfolio.analytics.model;

import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

/**
 * Mutable accumulator for one window bucket.
 *
 * <p>Uses {@link LongAdder}/{@link DoubleAdder} rather than {@code AtomicLong}. Under heavy
 * contention an {@code AtomicLong} degrades badly: every thread CAS-loops against the same cache
 * line, so throughput collapses as core count rises. {@code LongAdder} keeps per-thread cells and
 * sums them only on read — it trades a slightly more expensive read for a dramatically cheaper
 * write, which is exactly the right trade for a counter written millions of times and read once
 * per flush.
 *
 * <p>Min/max still need CAS loops because they are not reducible to addition; they are guarded so
 * a lost update cannot widen the range incorrectly.
 */
public final class Aggregate {

    private final LongAdder count = new LongAdder();
    private final DoubleAdder sum = new DoubleAdder();
    private final java.util.concurrent.atomic.AtomicLong minBits =
            new java.util.concurrent.atomic.AtomicLong(Double.doubleToLongBits(Double.POSITIVE_INFINITY));
    private final java.util.concurrent.atomic.AtomicLong maxBits =
            new java.util.concurrent.atomic.AtomicLong(Double.doubleToLongBits(Double.NEGATIVE_INFINITY));

    /** Folds in totals that were taken out earlier, so a failed write can be undone. */
    public void merge(long otherCount, double otherSum, double otherMin, double otherMax) {
        count.add(otherCount);
        sum.add(otherSum);
        updateMin(otherMin);
        updateMax(otherMax);
    }

    public void record(double value) {
        count.increment();
        sum.add(value);
        updateMin(value);
        updateMax(value);
    }

    private void updateMin(double value) {
        long candidate = Double.doubleToLongBits(value);
        long current;
        do {
            current = minBits.get();
            if (Double.longBitsToDouble(current) <= value) {
                return;                       // already smaller; nothing to do
            }
        } while (!minBits.compareAndSet(current, candidate));
    }

    private void updateMax(double value) {
        long candidate = Double.doubleToLongBits(value);
        long current;
        do {
            current = maxBits.get();
            if (Double.longBitsToDouble(current) >= value) {
                return;
            }
        } while (!maxBits.compareAndSet(current, candidate));
    }

    public long count() {
        return count.sum();
    }

    public double sum() {
        return sum.sum();
    }

    public double min() {
        double value = Double.longBitsToDouble(minBits.get());
        return Double.isInfinite(value) ? 0.0 : value;
    }

    public double max() {
        double value = Double.longBitsToDouble(maxBits.get());
        return Double.isInfinite(value) ? 0.0 : value;
    }
}
