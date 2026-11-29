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
class GaugeImplTest {

    @Test
    void startsAtZeroAndAcceptsFullLongRange() {
        Gauge gauge = new GaugeImpl();
        assertEquals(0, gauge.get());
        for (long value : new long[]{-1, Long.MIN_VALUE, Long.MAX_VALUE, 0}) {
            gauge.set(value);
            assertEquals(value, gauge.get());
        }
    }

    @Test
    void readsUpdatesFromAnotherThread() throws Exception {
        Gauge gauge = new GaugeImpl();
        var executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(() -> gauge.set(Long.MIN_VALUE)).get(5, TimeUnit.SECONDS);
            assertEquals(Long.MIN_VALUE, gauge.get());
            gauge.set(Long.MAX_VALUE);
            assertEquals(Long.MAX_VALUE,
                    executor.submit(gauge::get).get(5, TimeUnit.SECONDS).longValue());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentReadsNeverCombinePartsOfDifferentWrites() throws Exception {
        Gauge gauge = new GaugeImpl();
        long first = 0x55555555AAAAAAAAL;
        long second = 0xAAAAAAAA55555555L;
        var start = new CyclicBarrier(3);
        var executor = Executors.newFixedThreadPool(3);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (long value : new long[]{first, second}) {
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < 30_000; i++) {
                        gauge.set(value);
                    }
                    return null;
                }));
            }
            tasks.add(executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                for (int i = 0; i < 60_000; i++) {
                    long value = gauge.get();
                    assertTrue(value == 0 || value == first || value == second);
                }
                return null;
            }));
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            gauge.set(42);
            assertEquals(42, gauge.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
