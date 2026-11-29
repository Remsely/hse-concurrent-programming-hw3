package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class CounterImplTest {

    @Test
    void startsAtZeroAndCountsEvents() {
        Counter counter = new CounterImpl();
        assertEquals(0, counter.count());
        counter.increment();
        counter.increment();
        assertEquals(2, counter.count());
    }

    @Test
    void preservesConcurrentIncrements() throws Exception {
        Counter counter = new CounterImpl();
        int workers = 8;
        int increments = 10_000;
        var start = new CyclicBarrier(workers + 1);
        var executor = Executors.newFixedThreadPool(workers);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < increments; i++) {
                        counter.increment();
                    }
                    return null;
                }));
            }
            start.await(5, TimeUnit.SECONDS);
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertEquals((long) workers * increments, counter.count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
