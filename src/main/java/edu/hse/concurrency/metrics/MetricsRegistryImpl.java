package edu.hse.concurrency.metrics;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final Object registrationLock = new Object();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();
    private volatile RegistryState state = new RegistryState(Map.of(), Map.of(), Map.of(), Map.of());

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("counter name must end with _total");
        }
        Counter counter;
        synchronized (registrationLock) {
            RegistryState current = state;
            counter = current.counters().get(id);
            if (counter != null) {
                return counter;
            }
            counter = new CounterImpl();
            state = new RegistryState(withEntry(current.counters(), id, counter),
                    current.gauges(), current.timers(), current.timerBounds());
        }
        notifyRegistration(id, MetricType.COUNTER);
        return counter;
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("gauge name has a reserved suffix");
        }
        Gauge gauge;
        synchronized (registrationLock) {
            RegistryState current = state;
            gauge = current.gauges().get(id);
            if (gauge != null) {
                return gauge;
            }
            gauge = new GaugeImpl();
            state = new RegistryState(current.counters(), withEntry(current.gauges(), id, gauge),
                    current.timers(), current.timerBounds());
        }
        notifyRegistration(id, MetricType.GAUGE);
        return gauge;
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("timer name must end with _seconds");
        }
        long[] copiedBounds = TimerImpl.copyBounds(upperBoundsNanos);
        List<Long> bounds = Arrays.stream(copiedBounds).boxed().toList();
        Timer timer;
        synchronized (registrationLock) {
            RegistryState current = state;
            List<Long> existingBounds = current.timerBounds().get(name);
            if (existingBounds != null && !existingBounds.equals(bounds)) {
                throw new IllegalArgumentException("timer bounds differ for the same name");
            }
            timer = current.timers().get(id);
            if (timer != null) {
                return timer;
            }
            timer = new TimerImpl(copiedBounds);
            Map<String, List<Long>> timerBounds = existingBounds == null
                    ? withEntry(current.timerBounds(), name, bounds) : current.timerBounds();
            state = new RegistryState(current.counters(), current.gauges(),
                    withEntry(current.timers(), id, timer), timerBounds);
        }
        notifyRegistration(id, MetricType.TIMER);
        return timer;
    }

    @Override
    public String scrape() {
        RegistryState current = state;
        return PrometheusExporter.export(current.counters(), current.gauges(),
                current.timers(), current.timerBounds());
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private void notifyRegistration(MetricId id, MetricType type) {
        Subscription[] listeners = subscriptions.toArray(Subscription[]::new);
        for (Subscription subscription : listeners) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static <K, V> Map<K, V> withEntry(Map<K, V> entries, K key, V value) {
        var updated = new HashMap<>(entries);
        updated.put(key, value);
        return Map.copyOf(updated);
    }

    private record RegistryState(Map<MetricId, Counter> counters, Map<MetricId, Gauge> gauges,
                                 Map<MetricId, Timer> timers, Map<String, List<Long>> timerBounds) {
    }

    private final class Subscription implements Registration {

        private final RegistrationListener listener;

        private Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            subscriptions.remove(this);
        }
    }
}
