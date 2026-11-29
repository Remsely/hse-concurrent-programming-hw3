package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final ConcurrentHashMap<MetricId, Metric> metrics = new ConcurrentHashMap<>();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total");
        }
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            if (name.endsWith(suffix)) {
                throw new IllegalArgumentException("Reserved gauge suffix: " + suffix);
            }
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds");
        }
        long[] bounds = upperBoundsNanos.clone();
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Timer must have 1 to 20 bounds");
        }
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || (i > 0 && bounds[i] <= bounds[i - 1])) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    private Object register(MetricId id, MetricType type, long[] bounds) {
        Object value;
        synchronized (metrics) {
            if (type == MetricType.TIMER) {
                long[] existingBounds = timerBounds.get(id.name());
                if (existingBounds != null && !Arrays.equals(existingBounds, bounds)) {
                    throw new IllegalArgumentException("Conflicting timer bounds: " + id.name());
                }
            }
            Metric existing = metrics.get(id);
            if (existing != null) {
                return existing.value();
            }
            value = switch (type) {
                case COUNTER -> new CounterImpl();
                case GAUGE -> new GaugeImpl();
                case TIMER -> new TimerImpl(bounds);
            };
            if (type == MetricType.TIMER) {
                timerBounds.putIfAbsent(id.name(), bounds);
            }
            metrics.put(id, new Metric(id, type, value, bounds));
        }
        for (Subscription subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return value;
    }

    @Override
    public String scrape() {
        Map<String, List<Metric>> families = new HashMap<>();
        for (Metric metric : metrics.values()) {
            families.computeIfAbsent(metric.id().name(), name -> new ArrayList<>()).add(metric);
        }
        StringBuilder output = new StringBuilder();
        for (var family : families.entrySet()) {
            String name = family.getKey();
            MetricType type = family.getValue().getFirst().type();
            String prometheusType = switch (type) {
                case COUNTER -> "counter";
                case GAUGE -> "gauge";
                case TIMER -> "histogram";
            };
            output.append("# TYPE ").append(name).append(' ').append(prometheusType).append('\n');
            for (Metric metric : family.getValue()) {
                String labels = labels(metric.id().tags(), null);
                switch (type) {
                    case COUNTER -> appendSample(output, name, labels, ((Counter) metric.value()).count());
                    case GAUGE -> appendSample(output, name, labels, ((Gauge) metric.value()).get());
                    case TIMER -> {
                        TimerSnapshot snapshot = ((Timer) metric.value()).snapshot();
                        for (int i = 0; i < snapshot.cumulativeBuckets().size(); i++) {
                            String bound = i < metric.bounds().length ? seconds(metric.bounds()[i]) : "+Inf";
                            appendSample(output, name + "_bucket", labels(metric.id().tags(), bound),
                                    snapshot.cumulativeBuckets().get(i));
                        }
                        appendSample(output, name + "_count", labels, snapshot.count());
                        appendSample(output, name + "_sum", labels, seconds(snapshot.totalNanos()));
                    }
                }
            }
        }
        return output.toString();
    }

    private static void appendSample(StringBuilder output, String name, String labels, Object value) {
        output.append(name).append(labels).append(' ').append(value).append('\n');
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String labels(Map<String, String> tags, String bound) {
        StringJoiner labels = new StringJoiner(",", "{", "}").setEmptyValue("");
        tags.forEach((key, value) -> labels.add(key + "=\"" + value.replace("\\", "\\\\")
                .replace("\"", "\\\"").replace("\n", "\\n") + "\""));
        if (bound != null) {
            labels.add("le=\"" + bound + "\"");
        }
        return labels.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Subscription subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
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

    private record Metric(MetricId id, MetricType type, Object value, long[] bounds) {
    }

    private static final class CounterImpl implements Counter {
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

    private static final class GaugeImpl implements Gauge {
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

    private static final class TimerImpl implements Timer {
        private final long[] bounds;
        private final AtomicReference<TimerSnapshot> state;

        private TimerImpl(long[] bounds) {
            this.bounds = bounds;
            state = new AtomicReference<>(new TimerSnapshot(0, 0, 0,
                    Collections.nCopies(bounds.length + 1, 0L)));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Timer measurement must be nonnegative");
            }
            TimerSnapshot previous;
            TimerSnapshot next;
            do {
                previous = state.get();
                List<Long> buckets = new ArrayList<>(bounds.length + 1);
                for (int i = 0; i < bounds.length; i++) {
                    buckets.add(previous.cumulativeBuckets().get(i) + (nanos <= bounds[i] ? 1 : 0));
                }
                buckets.add(previous.count() + 1);
                next = new TimerSnapshot(previous.count() + 1, previous.totalNanos() + nanos,
                        Math.max(previous.maxNanos(), nanos), buckets);
            } while (!state.compareAndSet(previous, next));
        }

        @Override
        public TimerSnapshot snapshot() {
            return state.get();
        }
    }
}
