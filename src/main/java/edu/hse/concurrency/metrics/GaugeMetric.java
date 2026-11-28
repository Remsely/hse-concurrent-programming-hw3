package edu.hse.concurrency.metrics;

import java.util.concurrent.atomic.AtomicLong;

final class GaugeMetric implements Gauge, Metric {
    private final AtomicLong value = new AtomicLong();

    @Override
    public void set(long value) {
        this.value.set(value);
    }

    @Override
    public long get() {
        return value.get();
    }

    @Override
    public void appendTo(PrometheusText text, MetricId id) {
        text.appendSample(id, get());
    }
}
