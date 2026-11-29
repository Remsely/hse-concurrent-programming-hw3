package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class PrometheusExporterTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void emptyRegistryProducesEmptyText() {
        assertEquals("", registry.scrape());
    }

    @Test
    void writesIntegersWithoutLabelsOrTimestamps() {
        Counter counter = registry.counter("requests_total", Map.of());
        counter.increment();
        counter.increment();
        registry.gauge("queue", Map.of()).set(Long.MIN_VALUE);
        String text = registry.scrape();
        assertEquals(Set.of("# TYPE requests_total counter", "requests_total 2",
                "# TYPE queue gauge", "queue -9223372036854775808"), lines(text));
        assertTrue(text.endsWith("\n"));
        assertFalse(text.contains("{}"));
    }

    @Test
    void writesZeroValuesBeforeAnyUpdates() {
        registry.counter("requests_total", Map.of());
        registry.gauge("queue", Map.of());
        registry.timer("request_seconds", Map.of(), 0, 1_000_000_000);
        assertEquals(Set.of(
                "# TYPE requests_total counter", "requests_total 0",
                "# TYPE queue gauge", "queue 0",
                "# TYPE request_seconds histogram",
                "request_seconds_bucket{le=\"0\"} 0",
                "request_seconds_bucket{le=\"1\"} 0",
                "request_seconds_bucket{le=\"+Inf\"} 0",
                "request_seconds_count 0", "request_seconds_sum 0"), lines(registry.scrape()));
    }

    @Test
    void writesOrderedCumulativeBucketsAndOmitsMaximum() {
        Timer timer = registry.timer("request_seconds", Map.of("route", "/orders"),
                0, 1_000_000, 3_000_000);
        timer.record(0);
        timer.record(1_000_000);
        timer.record(2_000_000);
        timer.record(4_000_000);
        String text = registry.scrape();
        assertEquals(List.of(
                "request_seconds_bucket{route=\"/orders\",le=\"0\"} 1",
                "request_seconds_bucket{route=\"/orders\",le=\"0.001\"} 2",
                "request_seconds_bucket{route=\"/orders\",le=\"0.003\"} 3",
                "request_seconds_bucket{route=\"/orders\",le=\"+Inf\"} 4"),
                text.lines().filter(line -> line.startsWith("request_seconds_bucket")).toList());
        assertTrue(text.contains("request_seconds_count{route=\"/orders\"} 4\n"));
        assertTrue(text.contains("request_seconds_sum{route=\"/orders\"} 0.007\n"));
        assertEquals(7, text.lines().count());
        assertFalse(text.contains("_max"));
        assertFalse(text.contains("# HELP"));
    }

    @Test
    void convertsNanosExactlyWithoutExponentsOrTrailingZeros() {
        long[] nanos = {0, 1, 500_000, 1_000_000_000, 1_000_000_001, Long.MAX_VALUE};
        String[] seconds = {"0", "0.000000001", "0.0005", "1", "1.000000001", "9223372036.854775807"};
        for (int i = 0; i < nanos.length; i++) {
            String name = "duration_" + i + "_seconds";
            registry.timer(name, Map.of(), nanos[i]).record(nanos[i]);
        }
        Set<String> actual = lines(registry.scrape());
        for (int i = 0; i < nanos.length; i++) {
            String name = "duration_" + i + "_seconds";
            assertTrue(actual.contains(name + "_bucket{le=\"" + seconds[i] + "\"} 1"));
            assertTrue(actual.contains(name + "_sum " + seconds[i]));
        }
        assertEquals(nanos.length * 5, actual.size());
    }

    @Test
    void escapesLabelsForEveryMetricTypeAndPreservesEmptyValues() {
        Map<String, String> tags = Map.of("route", "a\\b\"c\nd}=,🙂");
        String escaped = "route=\"a\\\\b\\\"c\\nd}=,🙂\"";
        registry.counter("requests_total", tags).increment();
        registry.gauge("queue", tags).set(-1);
        registry.gauge("empty_queue", Map.of("node", ""));
        registry.timer("request_seconds", tags, 1).record(1);
        Set<String> actual = lines(registry.scrape());
        assertTrue(actual.contains("requests_total{" + escaped + "} 1"));
        assertTrue(actual.contains("queue{" + escaped + "} -1"));
        assertTrue(actual.contains("empty_queue{node=\"\"} 0"));
        assertTrue(actual.contains("request_seconds_bucket{" + escaped + ",le=\"0.000000001\"} 1"));
        assertTrue(actual.contains("request_seconds_bucket{" + escaped + ",le=\"+Inf\"} 1"));
        assertTrue(actual.contains("request_seconds_count{" + escaped + "} 1"));
        assertTrue(actual.contains("request_seconds_sum{" + escaped + "} 0.000000001"));
    }

    @Test
    void separatesMultipleLabelsAndAddsBucketBoundary() {
        Map<String, String> tags = Map.of("route", "/orders", "method", "get");
        registry.counter("requests_total", tags);
        registry.gauge("queue", tags);
        registry.timer("request_seconds", tags, 1);
        for (String line : registry.scrape().lines().filter(line -> !line.startsWith("#")).toList()) {
            String[] labels = line.substring(line.indexOf('{') + 1, line.indexOf('}')).split(",");
            var actual = new HashSet<>(List.of(labels));
            assertEquals(labels.length, actual.size());
            assertTrue(actual.remove("route=\"/orders\""));
            assertTrue(actual.remove("method=\"get\""));
            if (line.startsWith("request_seconds_bucket")) {
                assertTrue(actual.equals(Set.of("le=\"0.000000001\""))
                        || actual.equals(Set.of("le=\"+Inf\"")), line);
            } else {
                assertTrue(actual.isEmpty(), line);
            }
        }
    }

    @Test
    void emitsOneTypeHeaderFollowedByAllSeriesOfThatName() {
        for (String route : List.of("a", "b", "c")) {
            Map<String, String> tags = Map.of("route", route);
            registry.counter("first_total", tags);
            registry.counter("second_total", tags);
            registry.gauge("first_queue", tags);
            registry.gauge("second_queue", tags);
            registry.timer("first_seconds", tags, 10);
            registry.timer("second_seconds", tags, 20);
        }
        String text = registry.scrape();
        assertGroupedTypes(text);
        assertEquals(6, text.lines().filter(line -> line.startsWith("# TYPE ")).count());
        assertEquals(42, text.lines().count());
    }

    @Test
    void readsExactlyOneSnapshotPerTimer() {
        var snapshots = new AtomicInteger();
        Timer timer = new Timer() {
            @Override
            public void record(long nanos) {
                throw new AssertionError("unexpected record");
            }

            @Override
            public TimerSnapshot snapshot() {
                long count = snapshots.incrementAndGet();
                return new TimerSnapshot(count, count * 7, 7, List.of(count, count));
            }
        };
        var id = new MetricId("request_seconds", Map.of());
        String text = PrometheusExporter.export(Map.of(), Map.of(), Map.of(id, timer),
                Map.of(id.name(), List.of(7L)));
        assertEquals(1, snapshots.get());
        assertEquals(Set.of("# TYPE request_seconds histogram",
                "request_seconds_bucket{le=\"0.000000007\"} 1",
                "request_seconds_bucket{le=\"+Inf\"} 1",
                "request_seconds_count 1", "request_seconds_sum 0.000000007"), lines(text));
    }

    @Test
    void seesPublishedMetricBeforeItsRegistrationCallbackReturns() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try (var registration = registry.onRegistration((id, type) -> {
            entered.countDown();
            await(release);
        })) {
            var task = executor.submit(() -> registry.timer("request_seconds", Map.of(), 10));
            await(entered);
            Set<String> actual = lines(registry.scrape());
            assertTrue(actual.contains("# TYPE request_seconds histogram"));
            assertTrue(actual.contains("request_seconds_count 0"));
            assertTrue(actual.contains("request_seconds_bucket{le=\"0.00000001\"} 0"));
            release.countDown();
            task.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void metricUpdatesContinueWhileExporterIsReadingAnotherMetric() throws Exception {
        Counter counter = registry.counter("requests_total", Map.of());
        Gauge gauge = registry.gauge("queue", Map.of());
        Timer timer = registry.timer("request_seconds", Map.of(), 10);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Counter blockedRead = new Counter() {
            @Override
            public void increment() {
                counter.increment();
            }

            @Override
            public long count() {
                entered.countDown();
                await(release);
                return counter.count();
            }
        };
        var executor = Executors.newFixedThreadPool(2);
        try {
            var scrape = executor.submit(() -> PrometheusExporter.export(
                    Map.of(new MetricId("requests_total", Map.of()), blockedRead),
                    Map.of(new MetricId("queue", Map.of()), gauge),
                    Map.of(new MetricId("request_seconds", Map.of()), timer),
                    Map.of("request_seconds", List.of(10L))));
            await(entered);
            executor.submit(() -> {
                blockedRead.increment();
                gauge.set(-3);
                timer.record(7);
                registry.counter("other_total", Map.of()).increment();
            }).get(3, TimeUnit.SECONDS);
            assertFalse(scrape.isDone());
            assertEquals(1, counter.count());
            assertEquals(-3, gauge.get());
            assertEquals(1, timer.snapshot().count());
            release.countDown();
            Set<String> actual = lines(scrape.get(5, TimeUnit.SECONDS));
            assertTrue(actual.contains("requests_total 1"));
            assertTrue(actual.contains("queue -3"));
            assertTrue(actual.contains("request_seconds_count 1"));
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    static void assertGroupedTypes(String text) {
        var names = new HashSet<String>();
        String currentName = "";
        String currentType = "";
        for (String line : text.lines().toList()) {
            if (line.startsWith("# TYPE ")) {
                String[] parts = line.split(" ");
                assertEquals(4, parts.length);
                currentName = parts[2];
                currentType = parts[3];
                assertTrue(names.add(currentName), line);
                assertTrue(Set.of("counter", "gauge", "histogram").contains(currentType), line);
            } else {
                assertFalse(line.startsWith("#"), line);
                int separator = line.indexOf('{');
                if (separator < 0) {
                    separator = line.indexOf(' ');
                }
                assertTrue(separator > 0, line);
                String name = line.substring(0, separator);
                if (currentType.equals("histogram")) {
                    assertTrue(name.equals(currentName + "_bucket") || name.equals(currentName + "_count")
                            || name.equals(currentName + "_sum"), line);
                } else {
                    assertEquals(currentName, name, line);
                }
            }
        }
    }

    private static Set<String> lines(String text) {
        List<String> lines = text.lines().toList();
        var unique = new HashSet<>(lines);
        assertEquals(lines.size(), unique.size());
        assertTrue(text.endsWith("\n"));
        return unique;
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }
}
