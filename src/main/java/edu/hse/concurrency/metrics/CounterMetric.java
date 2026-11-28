package edu.hse.concurrency.metrics;

import java.util.concurrent.atomic.LongAdder;

final class CounterMetric implements Counter, Metric {
    private final LongAdder count = new LongAdder();

    @Override
    public void increment() {
        count.increment();
    }

    @Override
    public long count() {
        return count.sum();
    }

    @Override
    public void appendTo(PrometheusText text, MetricId id) {
        text.appendSample(id, count());
    }
}
