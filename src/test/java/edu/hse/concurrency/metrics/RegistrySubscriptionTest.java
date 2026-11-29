package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class RegistrySubscriptionTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void notifiesSynchronouslyAboutNewMetricsOnly() {
        registry.gauge("existing_queue", Map.of());
        var events = new ArrayList<Event>();
        try (var registration = registry.onRegistration((id, type) -> events.add(new Event(id, type)))) {
            assertTrue(events.isEmpty());
            registry.counter("requests_total", Map.of("route", "/orders"));
            registry.counter("requests_total", Map.of("route", "/orders"));
            registry.gauge("queue", Map.of());
            registry.timer("request_seconds", Map.of(), 10);
            assertEquals(List.of(
                    new Event(new MetricId("requests_total", Map.of("route", "/orders")), MetricType.COUNTER),
                    new Event(new MetricId("queue", Map.of()), MetricType.GAUGE),
                    new Event(new MetricId("request_seconds", Map.of()), MetricType.TIMER)), events);
        }
        registry.gauge("next_queue", Map.of());
        assertEquals(3, events.size());
    }

    @Test
    void duplicateListenersHaveIndependentIdempotentRegistrations() {
        var notifications = new AtomicInteger();
        RegistrationListener listener = (id, type) -> notifications.incrementAndGet();
        Registration first = registry.onRegistration(listener);
        Registration second = registry.onRegistration(listener);
        registry.counter("first_total", Map.of());
        assertEquals(2, notifications.get());
        first.close();
        first.close();
        registry.counter("second_total", Map.of());
        assertEquals(3, notifications.get());
        second.close();
        second.close();
        registry.counter("third_total", Map.of());
        assertEquals(3, notifications.get());
    }

    @Test
    void rejectsNullListener() {
        assertThrows(NullPointerException.class, () -> registry.onRegistration(null));
        assertDoesNotThrow(() -> registry.counter("requests_total", Map.of()));
    }

    @Test
    void runtimeExceptionDoesNotStopOtherListenersOrUndoRegistration() {
        var failedCalls = new AtomicInteger();
        var successfulCalls = new AtomicInteger();
        registry.onRegistration((id, type) -> {
            failedCalls.incrementAndGet();
            throw new IllegalStateException("listener failed");
        });
        registry.onRegistration((id, type) -> successfulCalls.incrementAndGet());
        Counter counter = assertDoesNotThrow(() -> registry.counter("requests_total", Map.of()));
        assertSame(counter, registry.counter("requests_total", Map.of()));
        assertEquals(1, failedCalls.get());
        assertEquals(1, successfulCalls.get());
        assertDoesNotThrow(() -> registry.gauge("queue", Map.of()));
        assertEquals(2, failedCalls.get());
        assertEquals(2, successfulCalls.get());
    }

    @Test
    void listenerCanReadPublishedMetricAndRegisterAnotherMetric() {
        var events = new ArrayList<String>();
        registry.onRegistration((id, type) -> {
            events.add(id.name());
            Counter counter = registry.counter(id.name(), id.tags());
            counter.increment();
            if (id.name().equals("requests_total")) {
                registry.counter("nested_total", Map.of());
            }
        });
        Counter counter = registry.counter("requests_total", Map.of());
        assertEquals(1, counter.count());
        assertEquals(1, registry.counter("nested_total", Map.of()).count());
        assertEquals(List.of("requests_total", "nested_total"), events);
    }

    @Test
    void listenerDoesNotHoldRegistryLock() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var events = new AtomicInteger();
        try {
            registry.onRegistration((id, type) -> {
                events.incrementAndGet();
                if (id.name().equals("requests_total")) {
                    Counter same = assertDoesNotThrow(() -> executor.submit(
                            () -> registry.counter(id.name(), id.tags())).get(3, TimeUnit.SECONDS));
                    same.increment();
                    assertDoesNotThrow(() -> executor.submit(
                            () -> registry.counter("nested_total", Map.of())).get(3, TimeUnit.SECONDS));
                }
            });
            Counter counter = registry.counter("requests_total", Map.of());
            assertEquals(1, counter.count());
            assertEquals(2, events.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void notificationUsesCapturedSubscriptionsDespiteConcurrentChanges() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var removedCalls = new AtomicInteger();
        var addedCalls = new AtomicInteger();
        Registration blocker = registry.onRegistration((id, type) -> {
            entered.countDown();
            await(release);
        });
        Registration removed = registry.onRegistration((id, type) -> removedCalls.incrementAndGet());
        var executor = Executors.newSingleThreadExecutor();
        try {
            var registration = executor.submit(() -> registry.counter("first_total", Map.of()));
            await(entered);
            removed.close();
            removed.close();
            Registration added = registry.onRegistration((id, type) -> addedCalls.incrementAndGet());
            blocker.close();
            release.countDown();
            registration.get(5, TimeUnit.SECONDS);
            assertEquals(1, removedCalls.get());
            assertEquals(0, addedCalls.get());
            registry.counter("second_total", Map.of());
            assertEquals(1, removedCalls.get());
            assertEquals(1, addedCalls.get());
            added.close();
        } finally {
            release.countDown();
            blocker.close();
            removed.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void repeatedRegistrationReturnsWhileCreatorIsStillNotifying() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var creatorThread = new AtomicReference<Thread>();
        var notifyingThread = new AtomicReference<Thread>();
        registry.onRegistration((id, type) -> {
            assertEquals(1, calls.incrementAndGet());
            notifyingThread.set(Thread.currentThread());
            entered.countDown();
            await(release);
        });
        var executor = Executors.newFixedThreadPool(2);
        try {
            var creator = executor.submit(() -> {
                creatorThread.set(Thread.currentThread());
                return registry.counter("requests_total", Map.of());
            });
            await(entered);
            var repeated = executor.submit(() -> registry.counter("requests_total", Map.of()));
            Counter counter = repeated.get(3, TimeUnit.SECONDS);
            assertFalse(creator.isDone());
            assertSame(creatorThread.get(), notifyingThread.get());
            counter.increment();
            release.countDown();
            assertSame(counter, creator.get(5, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
            assertEquals(1, counter.count());
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void listenerCanReplaceItsSubscriptionBeforeNestedRegistration() {
        var self = new AtomicReference<Registration>();
        var originalCalls = new AtomicInteger();
        var replacementCalls = new AtomicInteger();
        var remainingCalls = new AtomicInteger();
        self.set(registry.onRegistration((id, type) -> {
            originalCalls.incrementAndGet();
            self.get().close();
            self.get().close();
            registry.onRegistration((nestedId, nestedType) -> replacementCalls.incrementAndGet());
            registry.counter("nested_total", Map.of());
        }));
        registry.onRegistration((id, type) -> remainingCalls.incrementAndGet());
        registry.counter("requests_total", Map.of());
        assertEquals(1, originalCalls.get());
        assertEquals(1, replacementCalls.get());
        assertEquals(2, remainingCalls.get());
        registry.counter("next_total", Map.of());
        assertEquals(1, originalCalls.get());
        assertEquals(2, replacementCalls.get());
        assertEquals(3, remainingCalls.get());
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }

    private record Event(MetricId id, MetricType type) {
    }
}
