package edu.hse.concurrency.metrics;

import java.util.concurrent.atomic.LongAdder;

final class CounterImpl implements Counter {

    private final LongAdder value = new LongAdder();

    @Override
    public void increment() {
        value.increment();
    }

    @Override
    public long count() {
        return value.sum();
    }
}
