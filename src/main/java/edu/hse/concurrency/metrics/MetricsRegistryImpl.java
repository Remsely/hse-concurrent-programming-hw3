package edu.hse.concurrency.metrics;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class MetricsRegistryImpl implements MetricsRegistry {

    private static final long[] NO_BOUNDS = new long[0];

    private final ConcurrentMap<String, MetricFamily> families = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        requireSuffix(name, "_total");
        return (Counter) register(id, MetricType.COUNTER, NO_BOUNDS);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Reserved suffix for gauge: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, NO_BOUNDS);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        var id = new MetricId(name, tags);
        requireSuffix(name, "_seconds");
        return (Timer) register(id, MetricType.TIMER, copyAndValidateBounds(upperBoundsNanos));
    }

    @Override
    public String scrape() {
        var text = new PrometheusText();
        for (var entry : families.entrySet()) {
            MetricFamily family = entry.getValue();
            text.beginFamily(entry.getKey(), family.type);
            family.series.forEach((id, metric) -> metric.appendTo(text, id));
        }
        return text.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private static void requireSuffix(String name, String suffix) {
        if (!name.endsWith(suffix)) {
            throw new IllegalArgumentException("Metric name must end in " + suffix + ": " + name);
        }
    }

    private static long[] copyAndValidateBounds(long[] upperBoundsNanos) {
        if (upperBoundsNanos.length < 1 || upperBoundsNanos.length > 20) {
            throw new IllegalArgumentException("A timer requires 1 to 20 bucket boundaries");
        }
        long[] bounds = upperBoundsNanos.clone();
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Bucket boundaries must be nonnegative and strictly increasing");
            }
            previous = bound;
        }
        return bounds;
    }

    private Metric register(MetricId id, MetricType type, long[] bounds) {
        MetricFamily family = families.get(id.name());
        if (family == null) {
            var newFamily = new MetricFamily(type, bounds);
            Metric first = newFamily.newMetric();
            newFamily.series.put(id, first);
            family = families.putIfAbsent(id.name(), newFamily);
            if (family == null) {
                notifySubscribers(id, type);
                return first;
            }
        }

        if (!Arrays.equals(family.bounds, bounds)) {
            throw new IllegalArgumentException("Different bucket boundaries for timer: " + id.name());
        }
        Metric existing = family.series.get(id);
        if (existing != null) {
            return existing;
        }

        Metric metric = family.newMetric();
        existing = family.series.putIfAbsent(id, metric);
        if (existing != null) {
            return existing;
        }
        notifySubscribers(id, type);
        return metric;
    }

    private void notifySubscribers(MetricId id, MetricType type) {
        for (Subscription subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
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

    private static final class MetricFamily {
        private final MetricType type;
        private final long[] bounds;
        private final ConcurrentMap<MetricId, Metric> series = new ConcurrentHashMap<>();

        private MetricFamily(MetricType type, long[] bounds) {
            this.type = type;
            this.bounds = bounds;
        }

        private Metric newMetric() {
            return switch (type) {
                case COUNTER -> new CounterMetric();
                case GAUGE -> new GaugeMetric();
                case TIMER -> new TimerMetric(bounds);
            };
        }
    }
}
