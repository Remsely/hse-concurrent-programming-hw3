package edu.hse.concurrency.metrics;

import java.util.concurrent.atomic.AtomicLong;

final class GaugeImpl implements Gauge {

    private final AtomicLong value = new AtomicLong();

    @Override
    public void set(long value) {
        this.value.set(value);
    }

    @Override
    public long get() {
        return value.get();
    }
}
