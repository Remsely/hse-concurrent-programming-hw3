package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class RegistryRegistrationTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void reusesEachMetricRegardlessOfTagOrder() {
        var tags = new LinkedHashMap<String, String>();
        tags.put("route", "/orders");
        tags.put("method", "get");
        var reversed = new LinkedHashMap<String, String>();
        reversed.put("method", "get");
        reversed.put("route", "/orders");

        Counter counter = registry.counter("requests_total", tags);
        Gauge gauge = registry.gauge("queue", tags);
        Timer timer = registry.timer("request_seconds", tags, 10, 20);

        assertSame(counter, registry.counter("requests_total", reversed));
        assertSame(gauge, registry.gauge("queue", reversed));
        assertSame(timer, registry.timer("request_seconds", reversed, 10, 20));
        assertNotSame(counter, registry.counter("requests_total", Map.of("route", "/cart")));
        assertNotSame(gauge, registry.gauge("queue", Map.of()));
        assertNotSame(timer, registry.timer("request_seconds", Map.of(), 10, 20));
    }

    @Test
    void copiesTagsForAllMetricTypes() {
        var tags = new HashMap<>(Map.of("node", "a"));
        Counter counter = registry.counter("requests_total", tags);
        Gauge gauge = registry.gauge("queue", tags);
        Timer timer = registry.timer("request_seconds", tags, 10);
        tags.put("node", "b");
        assertSame(counter, registry.counter("requests_total", Map.of("node", "a")));
        assertSame(gauge, registry.gauge("queue", Map.of("node", "a")));
        assertSame(timer, registry.timer("request_seconds", Map.of("node", "a"), 10));
    }

    @Test
    void enforcesMetricSuffixes() {
        for (String name : List.of("requests", "requests_seconds", "requests_total_extra")) {
            assertThrows(IllegalArgumentException.class, () -> registry.counter(name, Map.of()));
        }
        for (String name : List.of("request", "request_total", "request_seconds_extra")) {
            assertThrows(IllegalArgumentException.class, () -> registry.timer(name, Map.of(), 10));
        }
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            assertThrows(IllegalArgumentException.class, () -> registry.gauge("metric" + suffix, Map.of()));
        }
        registry.counter("requests_total", Map.of());
        assertThrows(IllegalArgumentException.class, () -> registry.gauge("requests_total", Map.of()));
        registry.gauge("queue_size", Map.of());
        registry.timer("request_seconds", Map.of(), 0);
    }

    @Test
    void validatesNamesAndTagKeysForAllMetricTypes() {
        for (String name : List.of("", "1metric", "bad-name", "bad:name", "bad name")) {
            assertThrows(IllegalArgumentException.class, () -> registry.counter(name, Map.of()));
            assertThrows(IllegalArgumentException.class, () -> registry.gauge(name, Map.of()));
            assertThrows(IllegalArgumentException.class, () -> registry.timer(name, Map.of(), 10));
        }
        for (String key : List.of("", "1tag", "bad-tag", "__internal", "le")) {
            Map<String, String> tags = Map.of(key, "value");
            assertThrows(IllegalArgumentException.class, () -> registry.counter("requests_total", tags));
            assertThrows(IllegalArgumentException.class, () -> registry.gauge("queue", tags));
            assertThrows(IllegalArgumentException.class, () -> registry.timer("request_seconds", tags, 10));
        }
    }

    @Test
    void checksNullBeforeInvalidValues() {
        assertThrows(NullPointerException.class, () -> registry.counter(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.gauge(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.timer(null, Map.of(), 10));
        assertThrows(NullPointerException.class, () -> registry.counter("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", null, -1));
        assertThrows(NullPointerException.class,
                () -> registry.timer("bad-name", Map.of("le", "value"), (long[]) null));

        var tags = new HashMap<String, String>();
        tags.put("node", null);
        assertNullTagsRejected(tags);
        tags.clear();
        tags.put(null, "value");
        assertNullTagsRejected(tags);
    }

    @Test
    void validatesBoundsEvenForAnExistingTimer() {
        Timer timer = registry.timer("request_seconds", Map.of(), 10, 20);
        for (long[] bounds : new long[][]{{}, {-1}, {10, 10}, {20, 10}, new long[21]}) {
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("request_seconds", Map.of(), bounds));
        }
        assertThrows(NullPointerException.class,
                () -> registry.timer("request_seconds", Map.of(), (long[]) null));
        assertSame(timer, registry.timer("request_seconds", Map.of(), 10, 20));
    }

    @Test
    void keepsBoundsForTheWholeNameAndCopiesInput() {
        long[] bounds = {10, 20};
        Timer timer = registry.timer("request_seconds", Map.of(), bounds);
        bounds[0] = 5;
        timer.record(10);
        assertEquals(List.of(1L, 1L, 1L), timer.snapshot().cumulativeBuckets());
        assertSame(timer, registry.timer("request_seconds", Map.of(), 10, 20));
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of(), 5, 20));
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of("node", "b"), 5, 20));
        Timer other = registry.timer("request_seconds", Map.of("node", "b"), 10, 20);
        assertNotSame(timer, other);
    }

    @Test
    void invalidCallsDoNotReserveNamesOrNotify() {
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of(), 20, 10));
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of("le", "bad"), 5));
        assertEquals(0, notifications.get());

        Timer timer = registry.timer("request_seconds", Map.of(), 10);
        assertEquals(1, notifications.get());
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of("node", "b"), 20));
        assertEquals(1, notifications.get());
        assertSame(timer, registry.timer("request_seconds", Map.of(), 10));
        registry.timer("request_seconds", Map.of("node", "b"), 10);
        assertEquals(2, notifications.get());
    }

    @Test
    void concurrentRegistrationPublishesOneObjectAndOneNotificationPerKey() throws Exception {
        int workers = 8;
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        var executor = Executors.newFixedThreadPool(workers);
        try {
            for (MetricType type : MetricType.values()) {
                var start = new CyclicBarrier(workers + 1);
                var tasks = new ArrayList<Future<Object>>();
                for (int worker = 0; worker < workers; worker++) {
                    tasks.add(executor.submit(() -> {
                        start.await(5, TimeUnit.SECONDS);
                        return switch (type) {
                            case COUNTER -> registry.counter("requests_total", Map.of());
                            case GAUGE -> registry.gauge("queue", Map.of());
                            case TIMER -> registry.timer("request_seconds", Map.of(), 10, 20);
                        };
                    }));
                }
                start.await(5, TimeUnit.SECONDS);
                Object metric = tasks.getFirst().get(5, TimeUnit.SECONDS);
                for (var task : tasks) {
                    assertSame(metric, task.get(5, TimeUnit.SECONDS));
                }
            }
            assertEquals(3, notifications.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentConflictingBoundsHaveOneWinnerForTheSameKey() throws Exception {
        assertOneBoundsWinner(Map.of(), Map.of());
    }

    @Test
    void concurrentConflictingBoundsHaveOneWinnerForDifferentTags() throws Exception {
        assertOneBoundsWinner(Map.of("node", "a"), Map.of("node", "b"));
    }

    @Test
    void invalidCallsLeaveExistingMetricsAndScrapeUnchanged() {
        registry.counter("requests_total", Map.of()).increment();
        registry.gauge("queue", Map.of()).set(-5);
        registry.timer("request_seconds", Map.of(), 10).record(7);
        String before = registry.scrape();
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());

        List<Runnable> invalidValues = List.of(
                () -> registry.counter("new_counter", Map.of()),
                () -> registry.gauge("new_total", Map.of()),
                () -> registry.timer("new_timer", Map.of(), 10),
                () -> registry.counter("requests_total", Map.of("le", "bad")),
                () -> registry.gauge("queue", Map.of("__private", "bad")),
                () -> registry.timer("request_seconds", Map.of(), 20),
                () -> registry.timer("request_seconds", Map.of("node", "b"), 20),
                () -> registry.timer("new_seconds", Map.of(), 10, 5));
        for (Runnable call : invalidValues) {
            assertThrows(IllegalArgumentException.class, call::run);
            assertEquals(before, registry.scrape());
            assertEquals(0, notifications.get());
        }

        var nullTags = new HashMap<String, String>();
        nullTags.put("le", "bad");
        nullTags.put("node", null);
        List<Runnable> nullValues = List.of(
                () -> registry.counter("bad-name", nullTags),
                () -> registry.gauge("bad-name", nullTags),
                () -> registry.timer("bad-name", nullTags, -1),
                () -> registry.timer("bad-name", Map.of("le", "bad"), (long[]) null));
        for (Runnable call : nullValues) {
            assertThrows(NullPointerException.class, call::run);
            assertEquals(before, registry.scrape());
            assertEquals(0, notifications.get());
        }
    }

    @Test
    void concurrentDifferentKeysPreserveAllMetricTypesAndNotifications() throws Exception {
        int workers = 8;
        int series = 16;
        var notified = ConcurrentHashMap.<MetricId>newKeySet();
        registry.onRegistration((id, type) -> assertTrue(notified.add(id)));
        var start = new CyclicBarrier(workers + 1);
        var executor = Executors.newFixedThreadPool(workers);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                String node = Integer.toString(worker);
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < series; i++) {
                        Map<String, String> tags = Map.of("node", node, "series", Integer.toString(i));
                        registry.counter("requests_total", tags).increment();
                        registry.gauge("queue", tags).set(-i);
                        registry.timer("request_seconds", tags, 0, 10, 20).record(i);
                    }
                    return null;
                }));
            }
            start.await(5, TimeUnit.SECONDS);
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertEquals(workers * series * 3, notified.size());
            for (int worker = 0; worker < workers; worker++) {
                for (int i = 0; i < series; i++) {
                    Map<String, String> tags = Map.of("node", Integer.toString(worker),
                            "series", Integer.toString(i));
                    assertEquals(1, registry.counter("requests_total", tags).count());
                    assertEquals(-i, registry.gauge("queue", tags).get());
                    TimerSnapshot snapshot = registry.timer("request_seconds", tags, 0, 10, 20).snapshot();
                    assertEquals(new TimerSnapshot(1, i, i,
                            List.of(i == 0 ? 1L : 0L, i <= 10 ? 1L : 0L, 1L, 1L)), snapshot);
                }
            }
            assertEquals(workers * series * 3, notified.size());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void assertNullTagsRejected(Map<String, String> tags) {
        assertThrows(NullPointerException.class, () -> registry.counter("bad-name", tags));
        assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", tags));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", tags, -1));
    }

    private void assertOneBoundsWinner(Map<String, String> firstTags, Map<String, String> secondTags)
            throws Exception {
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        var start = new CyclicBarrier(3);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> registerAtBarrier(start, firstTags, 10));
            var second = executor.submit(() -> registerAtBarrier(start, secondTags, 20));
            start.await(5, TimeUnit.SECONDS);
            Object firstResult = first.get(5, TimeUnit.SECONDS);
            Object secondResult = second.get(5, TimeUnit.SECONDS);
            assertTrue((firstResult instanceof Timer && secondResult instanceof IllegalArgumentException)
                    || (secondResult instanceof Timer && firstResult instanceof IllegalArgumentException));
            assertEquals(1, notifications.get());

            long winningBound = firstResult instanceof Timer ? 10 : 20;
            Map<String, String> winningTags = firstResult instanceof Timer ? firstTags : secondTags;
            Map<String, String> losingTags = firstResult instanceof Timer ? secondTags : firstTags;
            Object winner = firstResult instanceof Timer ? firstResult : secondResult;
            assertSame(winner, registry.timer("request_seconds", winningTags, winningBound));
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("request_seconds", losingTags, winningBound == 10 ? 20 : 10));
            registry.timer("request_seconds", losingTags, winningBound);
            assertEquals(firstTags.equals(secondTags) ? 1 : 2, notifications.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private Object registerAtBarrier(CyclicBarrier start, Map<String, String> tags, long bound)
            throws Exception {
        start.await(5, TimeUnit.SECONDS);
        try {
            return registry.timer("request_seconds", tags, bound);
        } catch (IllegalArgumentException exception) {
            return exception;
        }
    }
}
