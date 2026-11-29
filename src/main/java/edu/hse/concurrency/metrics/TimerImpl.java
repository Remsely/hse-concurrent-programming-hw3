package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

final class TimerImpl implements Timer {

    private final long[] upperBoundsNanos;
    private final AtomicReference<TimerSnapshot> state;

    TimerImpl(long... upperBoundsNanos) {
        this.upperBoundsNanos = copyBounds(upperBoundsNanos);
        state = new AtomicReference<>(new TimerSnapshot(0, 0, 0,
                Collections.nCopies(this.upperBoundsNanos.length + 1, 0L)));
    }

    static long[] copyBounds(long[] upperBoundsNanos) {
        long[] bounds = Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos").clone();
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("expected 1 to 20 timer bounds");
        }
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || (i > 0 && bounds[i] <= bounds[i - 1])) {
                throw new IllegalArgumentException("timer bounds must be nonnegative and strictly increasing");
            }
        }
        return bounds;
    }

    @Override
    public void record(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("nanos must be nonnegative");
        }
        TimerSnapshot previous;
        TimerSnapshot next;
        do {
            previous = state.get();
            next = updatedSnapshot(previous, nanos);
        } while (!state.compareAndSet(previous, next));
    }

    private TimerSnapshot updatedSnapshot(TimerSnapshot previous, long nanos) {
        var buckets = new ArrayList<>(previous.cumulativeBuckets());
        for (int i = 0; i < upperBoundsNanos.length; i++) {
            if (nanos <= upperBoundsNanos[i]) {
                buckets.set(i, buckets.get(i) + 1);
            }
        }
        long count = previous.count() + 1;
        buckets.set(upperBoundsNanos.length, count);
        return new TimerSnapshot(count, previous.totalNanos() + nanos,
                Math.max(previous.maxNanos(), nanos), buckets);
    }

    @Override
    public TimerSnapshot snapshot() {
        return state.get();
    }
}
