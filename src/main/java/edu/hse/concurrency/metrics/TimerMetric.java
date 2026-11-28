package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;

final class TimerMetric implements Timer, Metric {
    private final long[] bounds;
    private final AtomicReference<State> state;

    TimerMetric(long[] bounds) {
        this.bounds = bounds;
        state = new AtomicReference<>(new State(0, 0, 0, new long[bounds.length]));
    }

    @Override
    public void record(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("A duration must be nonnegative");
        }
        int bucket = Arrays.binarySearch(bounds, nanos);
        if (bucket < 0) {
            bucket = -bucket - 1;
        }

        State previous;
        State updated;
        do {
            previous = state.get();
            updated = previous.withMeasurement(nanos, bucket);
        } while (!state.compareAndSet(previous, updated));
    }

    @Override
    public TimerSnapshot snapshot() {
        State current = state.get();
        var cumulativeBuckets = new ArrayList<Long>(bounds.length + 1);
        long cumulativeCount = 0;
        for (long bucketCount : current.bucketCounts()) {
            cumulativeCount += bucketCount;
            cumulativeBuckets.add(cumulativeCount);
        }
        cumulativeBuckets.add(current.count());
        return new TimerSnapshot(current.count(), current.totalNanos(), current.maxNanos(), cumulativeBuckets);
    }

    @Override
    public void appendTo(PrometheusText text, MetricId id) {
        text.appendHistogram(id, bounds, snapshot());
    }

    private record State(long count, long totalNanos, long maxNanos, long[] bucketCounts) {
        private State withMeasurement(long nanos, int bucket) {
            long[] nextBucketCounts = bucketCounts;
            if (bucket < bucketCounts.length) {
                nextBucketCounts = bucketCounts.clone();
                nextBucketCounts[bucket]++;
            }
            return new State(count + 1, totalNanos + nanos, Math.max(maxNanos, nanos), nextBucketCounts);
        }
    }
}
