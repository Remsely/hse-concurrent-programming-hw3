package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class ConcurrentScrapeTest {

    @Test
    void scrapesConsistentTimersWhileRegisteringAndUpdatingSeries() throws Exception {
        MetricsRegistry registry = new MetricsRegistryImpl();
        int records = 3_000;
        int series = 64;
        var published = new AtomicInteger();
        var firstRegistration = new CountDownLatch(1);
        var start = new CyclicBarrier(5);
        var executor = Executors.newFixedThreadPool(5);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (String route : List.of("a", "b")) {
                Map<String, String> tags = Map.of("route", route);
                Counter counter = registry.counter("requests_total", tags);
                Gauge gauge = registry.gauge("queue", tags);
                Timer timer = registry.timer("request_seconds", tags, 0, 7, 14);
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < records; i++) {
                        counter.increment();
                        gauge.set(-i);
                        timer.record(7);
                    }
                    return null;
                }));
            }
            tasks.add(executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                for (int i = 0; i < series; i++) {
                    Map<String, String> tags = Map.of("route", "dynamic_" + i);
                    registry.counter("requests_total", tags).increment();
                    registry.gauge("queue", tags).set(-i);
                    registry.timer("request_seconds", tags, 0, 7, 14).record(7);
                    published.set(i + 1);
                    firstRegistration.countDown();
                }
                return null;
            }));
            for (int reader = 0; reader < 2; reader++) {
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    assertTrue(firstRegistration.await(5, TimeUnit.SECONDS));
                    for (int i = 0; i < 50; i++) {
                        int expectedSeries = published.get();
                        assertConsistentScrape(registry.scrape(), expectedSeries);
                    }
                    return null;
                }));
            }
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            String text = registry.scrape();
            assertConsistentScrape(text, series);
            Map<String, String> samples = samples(text);
            for (String route : List.of("a", "b")) {
                String tags = "{route=\"" + route + "\"}";
                assertEquals(Integer.toString(records), samples.get("requests_total" + tags));
                assertEquals(Integer.toString(records), samples.get("request_seconds_count" + tags));
                assertEquals(Integer.toString(1 - records), samples.get("queue" + tags));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void assertConsistentScrape(String text, int expectedSeries) {
        assertTrue(text.endsWith("\n"));
        PrometheusExporterTest.assertGroupedTypes(text);
        assertEquals(3, text.lines().filter(line -> line.startsWith("# TYPE ")).count());
        Map<String, String> samples = samples(text);
        for (int i = 0; i < expectedSeries; i++) {
            String tags = "{route=\"dynamic_" + i + "\"}";
            assertNotNull(samples.get("requests_total" + tags));
            assertNotNull(samples.get("queue" + tags));
            assertEquals("1", samples.get("request_seconds_count" + tags));
        }
        for (var sample : samples.entrySet()) {
            assertTrue(sample.getValue().matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?"), sample.toString());
            if (sample.getKey().startsWith("request_seconds_count{")) {
                String tags = sample.getKey().substring("request_seconds_count".length());
                String bucketTags = tags.substring(0, tags.length() - 1) + ",le=\"";
                String count = sample.getValue();
                assertEquals("0", samples.get("request_seconds_bucket" + bucketTags + "0\"}"));
                for (String bound : List.of("0.000000007", "0.000000014", "+Inf")) {
                    assertEquals(count, samples.get("request_seconds_bucket" + bucketTags + bound + "\"}"));
                }
                String sum = samples.get("request_seconds_sum" + tags);
                assertNotNull(sum);
                assertEquals(0, BigDecimal.valueOf(Long.parseLong(count) * 7, 9)
                        .compareTo(new BigDecimal(sum)));
            }
        }
    }

    private static Map<String, String> samples(String text) {
        var samples = new HashMap<String, String>();
        for (String line : text.lines().filter(line -> !line.startsWith("#")).toList()) {
            int separator = line.lastIndexOf(' ');
            assertTrue(separator > 0, line);
            String key = line.substring(0, separator);
            assertNull(samples.put(key, line.substring(separator + 1)), key);
        }
        return samples;
    }
}
