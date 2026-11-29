package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicReference;

final class HistogramTimer implements Timer {

    private record State(long count, long totalNanos, long maxNanos, long[] buckets) {}

    private final long[] bounds;
    private final AtomicReference<State> state;

    HistogramTimer(long[] bounds) {
        this.bounds = bounds;
        state = new AtomicReference<>(new State(0, 0, 0, new long[bounds.length]));
    }

    @Override
    public void record(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("Timer measurement must be nonnegative");
        }
        state.updateAndGet(previous -> {
            long[] buckets = previous.buckets().clone();
            for (int index = bounds.length - 1; index >= 0 && nanos <= bounds[index]; index--) {
                buckets[index]++;
            }
            return new State(previous.count() + 1, previous.totalNanos() + nanos,
                    Math.max(previous.maxNanos(), nanos), buckets);
        });
    }

    @Override
    public TimerSnapshot snapshot() {
        State current = state.get();
        var buckets = new ArrayList<Long>(bounds.length + 1);
        for (long bucket : current.buckets()) {
            buckets.add(bucket);
        }
        buckets.add(current.count());
        return new TimerSnapshot(current.count(), current.totalNanos(), current.maxNanos(), buckets);
    }
}
