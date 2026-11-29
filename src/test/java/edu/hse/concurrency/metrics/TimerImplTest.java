package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class TimerImplTest {

    @Test
    void startsWithAnEmptySnapshot() {
        Timer timer = new TimerImpl(0, 10);
        assertEquals(new TimerSnapshot(0, 0, 0, List.of(0L, 0L, 0L)), timer.snapshot());
    }

    @Test
    void includesZeroAndExactBoundsInCumulativeBuckets() {
        Timer timer = new TimerImpl(0, 10, 20);
        for (long nanos : new long[]{0, 9, 10, 11, 20, 21}) {
            timer.record(nanos);
        }
        assertEquals(new TimerSnapshot(6, 71, 21, List.of(1L, 3L, 5L, 6L)), timer.snapshot());
    }

    @Test
    void copiesBoundsAndPreservesImmutableSnapshots() {
        long[] bounds = {10, 20};
        Timer timer = new TimerImpl(bounds);
        bounds[0] = 0;
        timer.record(10);
        TimerSnapshot snapshot = timer.snapshot();
        timer.record(20);
        assertEquals(new TimerSnapshot(1, 10, 10, List.of(1L, 1L, 1L)), snapshot);
        assertEquals(new TimerSnapshot(2, 30, 20, List.of(1L, 2L, 2L)), timer.snapshot());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.cumulativeBuckets().set(0, 9L));
    }

    @Test
    void rejectsInvalidBounds() {
        assertThrows(NullPointerException.class, () -> new TimerImpl((long[]) null));
        long[] tooManyBounds = new long[21];
        for (int i = 0; i < tooManyBounds.length; i++) {
            tooManyBounds[i] = i;
        }
        for (long[] bounds : new long[][]{{}, {-1}, {0, -1}, {1, 1}, {2, 1}, tooManyBounds}) {
            assertThrows(IllegalArgumentException.class, () -> new TimerImpl(bounds));
        }
    }

    @Test
    void acceptsTwentyBounds() {
        long[] bounds = new long[20];
        for (int i = 0; i < bounds.length; i++) {
            bounds[i] = i;
        }
        Timer timer = new TimerImpl(bounds);
        timer.record(19);
        assertEquals(21, timer.snapshot().cumulativeBuckets().size());
        assertEquals(0L, timer.snapshot().cumulativeBuckets().get(18).longValue());
        assertEquals(1L, timer.snapshot().cumulativeBuckets().get(19).longValue());
        assertEquals(1L, timer.snapshot().cumulativeBuckets().get(20).longValue());
    }

    @Test
    void rejectsNegativeMeasurementsWithoutChangingState() {
        Timer timer = new TimerImpl(10);
        timer.record(5);
        TimerSnapshot before = timer.snapshot();
        assertThrows(IllegalArgumentException.class, () -> timer.record(-1));
        assertThrows(IllegalArgumentException.class, () -> timer.record(Long.MIN_VALUE));
        assertEquals(before, timer.snapshot());
    }

    @Test
    void acceptsLongMaxValueAndAllowsSumOverflow() {
        Timer timer = new TimerImpl(Long.MAX_VALUE);
        timer.record(Long.MAX_VALUE);
        assertEquals(new TimerSnapshot(1, Long.MAX_VALUE, Long.MAX_VALUE, List.of(1L, 1L)),
                timer.snapshot());
        timer.record(Long.MAX_VALUE);
        assertEquals(new TimerSnapshot(2, -2, Long.MAX_VALUE, List.of(2L, 2L)), timer.snapshot());
    }

    @Test
    void preservesAllFieldsAfterConcurrentRecords() throws Exception {
        Timer timer = new TimerImpl(0, 20, 40, 60);
        int workers = 8;
        int records = 2_000;
        var start = new CyclicBarrier(workers + 1);
        var executor = Executors.newFixedThreadPool(workers);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                long nanos = worker * 10L;
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < records; i++) {
                        timer.record(nanos);
                    }
                    return null;
                }));
            }
            start.await(5, TimeUnit.SECONDS);
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertEquals(new TimerSnapshot(16_000, 560_000, 70,
                    List.of(2_000L, 6_000L, 10_000L, 14_000L, 16_000L)), timer.snapshot());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void snapshotsStayConsistentDuringConcurrentRecords() throws Exception {
        Timer timer = new TimerImpl(0, 6, 7, 14);
        int workers = 4;
        int rounds = 500;
        var startRound = new CyclicBarrier(workers + 1);
        var finishRound = new CyclicBarrier(workers + 1);
        var executor = Executors.newFixedThreadPool(workers + 1);
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                tasks.add(executor.submit(() -> {
                    for (int round = 0; round < rounds; round++) {
                        startRound.await(5, TimeUnit.SECONDS);
                        timer.record(7);
                        finishRound.await(5, TimeUnit.SECONDS);
                    }
                    return null;
                }));
            }
            tasks.add(executor.submit(() -> {
                for (int round = 0; round < rounds; round++) {
                    startRound.await(5, TimeUnit.SECONDS);
                    for (int sample = 0; sample < 10; sample++) {
                        assertConsistentSnapshot(timer.snapshot());
                    }
                    finishRound.await(5, TimeUnit.SECONDS);
                    assertEquals((long) (round + 1) * workers, timer.snapshot().count());
                }
                return null;
            }));
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertConsistentSnapshot(timer.snapshot());
            assertEquals((long) workers * rounds, timer.snapshot().count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void snapshotsMatchAWholePrefixOfVaryingMeasurements() throws Exception {
        Timer timer = new TimerImpl(0, 10, 20);
        long[] measurements = {0, 1, 10, 20, 30};
        int records = 10_000;
        var start = new CyclicBarrier(3);
        var executor = Executors.newFixedThreadPool(3);
        try {
            var tasks = new ArrayList<Future<?>>();
            tasks.add(executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                for (int i = 0; i < records; i++) {
                    timer.record(measurements[i % measurements.length]);
                }
                return null;
            }));
            for (int reader = 0; reader < 2; reader++) {
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < records; i++) {
                        assertMeasurementPrefix(timer.snapshot());
                    }
                    return null;
                }));
            }
            for (var task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
            assertMeasurementPrefix(timer.snapshot());
            assertEquals(records, timer.snapshot().count());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void assertMeasurementPrefix(TimerSnapshot snapshot) {
        long count = snapshot.count();
        long cycles = count / 5;
        int remainder = (int) (count % 5);
        long[] prefixSums = {0, 0, 1, 11, 31};
        long[] initialMaxima = {0, 0, 1, 10, 20};
        assertEquals(cycles * 61 + prefixSums[remainder], snapshot.totalNanos());
        assertEquals(cycles > 0 ? 30 : initialMaxima[remainder], snapshot.maxNanos());
        assertEquals(List.of(cycles + Math.min(remainder, 1), cycles * 3 + Math.min(remainder, 3),
                cycles * 4 + Math.min(remainder, 4), count), snapshot.cumulativeBuckets());
    }

    private static void assertConsistentSnapshot(TimerSnapshot snapshot) {
        long count = snapshot.count();
        assertEquals(count * 7, snapshot.totalNanos());
        assertEquals(count == 0 ? 0 : 7, snapshot.maxNanos());
        assertEquals(List.of(0L, 0L, count, count, count), snapshot.cumulativeBuckets());
    }
}
