package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class MetricsConcurrencyTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void snapshotsAndScrapesStayConsistentUnderLoad() throws Exception {
        int writers = 16;
        int iterations = 24_000;
        var start = new CountDownLatch(1);
        Counter counter = registry.counter("work_total", Map.of());
        Timer timer = registry.timer("work_seconds", Map.of(), 0, 2);
        long[] measurements = {0, 2, 5};

        try (var executor = Executors.newFixedThreadPool(writers + 2)) {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < writers; worker++) {
                String workerId = Integer.toString(worker);
                tasks.add(executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < iterations; i++) {
                        counter.increment();
                        timer.record(measurements[i % measurements.length]);
                        if (i % 500 == 0) {
                            registry.gauge("work_queue", Map.of("worker", workerId, "step", Integer.toString(i)))
                                    .set(-i);
                        }
                    }
                    return null;
                }));
            }
            tasks.add(executor.submit(() -> {
                start.await();
                for (int i = 0; i < 10_000; i++) {
                    TimerSnapshot snapshot = timer.snapshot();
                    var buckets = snapshot.cumulativeBuckets();
                    assertEquals(snapshot.count(), buckets.getLast());
                    assertHistogram(snapshot.count(), snapshot.totalNanos(), buckets.getFirst(), buckets.get(1));
                    long max = snapshot.count() > buckets.get(1) ? 5 : buckets.get(1) > buckets.getFirst() ? 2 : 0;
                    assertEquals(max, snapshot.maxNanos());
                }
                return null;
            }));
            tasks.add(executor.submit(() -> {
                start.await();
                for (int i = 0; i < 100; i++) {
                    assertScrape(registry.scrape());
                }
                return null;
            }));

            start.countDown();
            for (var task : tasks) {
                task.get();
            }
        }

        long count = (long) writers * iterations;
        assertEquals(count, counter.count());
        assertEquals(new TimerSnapshot(count, count / 3 * 7, 5, List.of(count / 3, count / 3 * 2, count)),
                timer.snapshot());
        assertEquals((long) writers * (iterations / 500),
                registry.scrape().lines().filter(line -> line.startsWith("work_queue{")).count());
    }

    @Test
    void concurrentTimersWithConflictingBoundsLeaveOneFamily() throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var attempts = new ArrayList<Future<Boolean>>();
            for (long bound : new long[]{1, 2}) {
                attempts.add(executor.submit(() -> {
                    start.await();
                    try {
                        registry.timer("race_seconds", Map.of("bound", Long.toString(bound)), bound);
                        return true;
                    } catch (IllegalArgumentException ignored) {
                        return false;
                    }
                }));
            }
            start.countDown();
            boolean firstWon = attempts.getFirst().get();
            assertEquals(!firstWon, attempts.getLast().get());
            long winningBound = firstWon ? 1 : 2;
            long losingBound = firstWon ? 2 : 1;
            assertEquals(1, registry.scrape().lines().filter(line -> line.startsWith("race_seconds_count")).count());
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("race_seconds", Map.of("bound", "new"), losingBound));
            registry.timer("race_seconds", Map.of("bound", "new"), winningBound);
        }
    }

    @Test
    void callbacksUseCapturedSubscriptionsAndRunAfterPublication() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var removedEvents = new ConcurrentLinkedQueue<String>();
        var lateEvents = new ConcurrentLinkedQueue<String>();
        var observed = new ConcurrentLinkedQueue<String>();
        registry.onRegistration((id, type) -> {
            if (id.name().equals("parent_total")) {
                entered.countDown();
                try {
                    assertTrue(release.await(5, SECONDS));
                } catch (InterruptedException error) {
                    throw new AssertionError(error);
                }
                registry.gauge("nested", Map.of());
                throw new IllegalStateException();
            }
        });
        Registration removed = registry.onRegistration((id, type) -> removedEvents.add(id.name()));
        registry.onRegistration((id, type) -> observed.add(id.name()));

        try (var executor = Executors.newSingleThreadExecutor()) {
            var pending = executor.submit(() -> registry.counter("parent_total", Map.of()));
            Counter published;
            try {
                assertTrue(entered.await(5, SECONDS));
                published = registry.counter("parent_total", Map.of());
                removed.close();
                removed.close();
                registry.onRegistration((id, type) -> lateEvents.add(id.name()));
                assertTrue(lateEvents.isEmpty());
            } finally {
                release.countDown();
            }
            assertSame(published, pending.get());
        }

        assertEquals(List.of("parent_total"), List.copyOf(removedEvents));
        assertEquals(List.of("nested"), List.copyOf(lateEvents));
        assertEquals(2, observed.size());
        assertEquals(Set.of("nested", "parent_total"), Set.copyOf(observed));
    }

    private static void assertScrape(String scrape) {
        var samples = scrape.lines().filter(line -> line.startsWith("work_seconds_"))
                .map(line -> line.split(" ", 2)).collect(toMap(parts -> parts[0], parts -> parts[1]));
        long count = Long.parseLong(samples.get("work_seconds_count"));
        assertEquals(count, Long.parseLong(samples.get("work_seconds_bucket{le=\"+Inf\"}")));
        assertHistogram(count, new BigDecimal(samples.get("work_seconds_sum")).movePointRight(9).longValueExact(),
                Long.parseLong(samples.get("work_seconds_bucket{le=\"0\"}")),
                Long.parseLong(samples.get("work_seconds_bucket{le=\"0.000000002\"}")));
    }

    private static void assertHistogram(long count, long total, long first, long second) {
        assertTrue(0 <= first && first <= second && second <= count);
        assertEquals(2 * (second - first) + 5 * (count - second), total);
    }
}
