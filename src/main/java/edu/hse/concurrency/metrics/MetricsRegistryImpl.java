package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {

    private record Family(MetricType type, long[] bounds, Map<MetricId, Object> series) {}

    private final Map<String, Family> families = new HashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total: " + name);
        }
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Invalid gauge suffix: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        var id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds: " + name);
        }
        if (upperBoundsNanos.length < 1 || upperBoundsNanos.length > 20) {
            throw new IllegalArgumentException("A timer requires 1 to 20 bounds");
        }
        long[] bounds = upperBoundsNanos.clone();
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
            previous = bound;
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    private Object register(MetricId id, MetricType type, long[] bounds) {
        Object metric;
        synchronized (families) {
            var family = families.computeIfAbsent(id.name(), name -> new Family(type, bounds, new HashMap<>()));
            if (!Arrays.equals(family.bounds(), bounds)) {
                throw new IllegalArgumentException("Conflicting timer bounds: " + id.name());
            }
            var existing = family.series().get(id);
            if (existing != null) {
                return existing;
            }
            metric = switch (type) {
                case COUNTER -> new RegistryCounter();
                case GAUGE -> new RegistryGauge();
                case TIMER -> new HistogramTimer(family.bounds());
            };
            family.series().put(id, metric);
        }

        for (var subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return metric;
    }

    @Override
    public String scrape() {
        Map<String, Family> snapshot = new HashMap<>();
        synchronized (families) {
            families.forEach((name, family) -> snapshot.put(name,
                    new Family(family.type(), family.bounds(), Map.copyOf(family.series()))));
        }

        var output = new StringBuilder();
        snapshot.forEach((name, family) -> {
            String type = switch (family.type()) {
                case COUNTER -> "counter";
                case GAUGE -> "gauge";
                case TIMER -> "histogram";
            };
            output.append("# TYPE ").append(name).append(' ').append(type).append('\n');
            family.series().forEach((id, metric) -> {
                String labels = labels(id.tags());
                switch (family.type()) {
                    case COUNTER -> sample(output, name, labels, Long.toString(((Counter) metric).count()));
                    case GAUGE -> sample(output, name, labels, Long.toString(((Gauge) metric).get()));
                    case TIMER -> histogram(output, name, labels, family.bounds(), ((Timer) metric).snapshot());
                }
            });
        });
        return output.toString();
    }

    private static void histogram(StringBuilder output, String name, String labels, long[] bounds,
                                  TimerSnapshot snapshot) {
        String bucketName = name + "_bucket";
        String prefix = labels.isEmpty() ? "le=\"" : labels + ",le=\"";
        for (int index = 0; index < bounds.length; index++) {
            sample(output, bucketName, prefix + seconds(bounds[index]) + '"',
                    Long.toString(snapshot.cumulativeBuckets().get(index)));
        }
        sample(output, bucketName, prefix + "+Inf\"", Long.toString(snapshot.count()));
        sample(output, name + "_count", labels, Long.toString(snapshot.count()));
        sample(output, name + "_sum", labels, seconds(snapshot.totalNanos()));
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String labels(Map<String, String> tags) {
        var labels = new StringJoiner(",");
        tags.forEach((key, value) -> labels.add(key + "=\""
                + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + '"'));
        return labels.toString();
    }

    private static void sample(StringBuilder output, String name, String labels, String value) {
        output.append(name);
        if (!labels.isEmpty()) {
            output.append('{').append(labels).append('}');
        }
        output.append(' ').append(value).append('\n');
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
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

    private static final class RegistryCounter implements Counter {
        private final LongAdder value = new LongAdder();

        @Override
        public void increment() {
            value.increment();
        }

        @Override
        public long count() {
            return value.sum();
        }
    }

    private static final class RegistryGauge implements Gauge {
        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }
}
