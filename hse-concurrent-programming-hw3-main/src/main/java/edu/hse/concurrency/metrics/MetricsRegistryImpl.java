package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

public class MetricsRegistryImpl implements MetricsRegistry {

    private static final long[] NO_BOUNDS = new long[0];
    private static final List<String> RESERVED_SUFFIXES = List.of("_total", "_seconds", "_bucket", "_count", "_sum");

    private final ConcurrentHashMap<String, MetricFamily<Counter>> counters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MetricFamily<Gauge>> gauges = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MetricFamily<AtomicTimer>> timers = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end in _total: " + name);
        }
        return register(counters, id, MetricType.COUNTER, NO_BOUNDS, bounds -> new AdderCounter());
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (RESERVED_SUFFIXES.stream().anyMatch(name::endsWith)) {
            throw new IllegalArgumentException("Gauge name has a reserved suffix: " + name);
        }
        return register(gauges, id, MetricType.GAUGE, NO_BOUNDS, bounds -> new AtomicGauge());
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end in _seconds: " + name);
        }
        if (upperBoundsNanos.length < 1 || upperBoundsNanos.length > 20) {
            throw new IllegalArgumentException("A timer must have between 1 and 20 bounds");
        }
        long[] bounds = upperBoundsNanos.clone();
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Timer bounds must be non-negative and strictly increasing");
            }
            previous = bound;
        }
        return register(timers, id, MetricType.TIMER, bounds, AtomicTimer::new);
    }

    @Override
    public String scrape() {
        var output = new StringBuilder();
        appendFamilies(output, counters, "counter", (text, id, metric) -> appendValue(text, id, metric.count()));
        appendFamilies(output, gauges, "gauge", (text, id, metric) -> appendValue(text, id, metric.get()));
        appendFamilies(output, timers, "histogram", MetricsRegistryImpl::appendTimer);
        return output.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private <M> M register(ConcurrentHashMap<String, MetricFamily<M>> families, MetricId id,
                           MetricType type, long[] bounds, Function<long[], M> createMetric) {
        MetricFamily<M> family = families.get(id.name());
        if (family == null) {
            M metric = createMetric.apply(bounds);
            var candidate = new MetricFamily<M>(bounds);
            candidate.series.put(id, metric);
            family = families.putIfAbsent(id.name(), candidate);
            if (family == null) {
                notifySubscribers(id, type);
                return metric;
            }
        }

        if (!Arrays.equals(family.bounds, bounds)) {
            throw new IllegalArgumentException("Timer bounds do not match the existing family: " + id.name());
        }
        M existing = family.series.get(id);
        if (existing != null) {
            return existing;
        }
        M metric = createMetric.apply(family.bounds);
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

    private static <M> void appendFamilies(StringBuilder output, ConcurrentHashMap<String, MetricFamily<M>> families,
                                           String type, SampleWriter<M> writer) {
        families.forEach((name, family) -> {
            output.append("# TYPE ").append(name).append(' ').append(type).append('\n');
            family.series.forEach((id, metric) -> writer.append(output, id, metric));
        });
    }

    private static void appendValue(StringBuilder output, MetricId id, long value) {
        output.append(id.name()).append(bracedTags(formatTags(id))).append(' ').append(value).append('\n');
    }

    private static void appendTimer(StringBuilder output, MetricId id, AtomicTimer timer) {
        TimerSnapshot snapshot = timer.snapshot();
        String tags = formatTags(id);
        String labels = bracedTags(tags);
        String bucketPrefix = id.name() + "_bucket{" + (tags.isEmpty() ? "" : tags + ',') + "le=\"";
        for (int i = 0; i < timer.bounds.length; i++) {
            output.append(bucketPrefix).append(seconds(timer.bounds[i])).append("\"} ")
                    .append(snapshot.cumulativeBuckets().get(i)).append('\n');
        }
        output.append(bucketPrefix).append("+Inf\"} ").append(snapshot.cumulativeBuckets().getLast()).append('\n');
        output.append(id.name()).append("_count").append(labels).append(' ').append(snapshot.count()).append('\n');
        output.append(id.name()).append("_sum").append(labels).append(' ').append(seconds(snapshot.totalNanos())).append('\n');
    }

    private static String formatTags(MetricId id) {
        var tags = new StringJoiner(",");
        id.tags().forEach((key, value) -> tags.add(key + "=\""
                + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + '"'));
        return tags.toString();
    }

    private static String bracedTags(String tags) {
        return tags.isEmpty() ? "" : "{" + tags + '}';
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private interface SampleWriter<M> {
        void append(StringBuilder output, MetricId id, M metric);
    }

    private static final class MetricFamily<M> {
        private final long[] bounds;
        private final ConcurrentHashMap<MetricId, M> series = new ConcurrentHashMap<>();

        private MetricFamily(long[] bounds) {
            this.bounds = bounds;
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

    private static final class AdderCounter implements Counter {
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

    private static final class AtomicGauge implements Gauge {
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

    private static final class AtomicTimer implements Timer {
        private final long[] bounds;
        private final AtomicReference<TimerState> state;

        private AtomicTimer(long[] bounds) {
            this.bounds = bounds;
            state = new AtomicReference<>(new TimerState(0, 0, 0, new long[bounds.length]));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Timer measurements must be non-negative");
            }
            int index = Arrays.binarySearch(bounds, nanos);
            int firstBucket = index >= 0 ? index : -index - 1;
            TimerState current;
            TimerState updated;
            do {
                current = state.get();
                long[] buckets = current.buckets.clone();
                for (int i = firstBucket; i < buckets.length; i++) {
                    buckets[i]++;
                }
                updated = new TimerState(current.count + 1, current.totalNanos + nanos,
                        Math.max(current.maxNanos, nanos), buckets);
            } while (!state.compareAndSet(current, updated));
        }

        @Override
        public TimerSnapshot snapshot() {
            TimerState current = state.get();
            var buckets = new ArrayList<Long>(current.buckets.length + 1);
            for (long bucket : current.buckets) {
                buckets.add(bucket);
            }
            buckets.add(current.count);
            return new TimerSnapshot(current.count, current.totalNanos, current.maxNanos, buckets);
        }
    }

    private record TimerState(long count, long totalNanos, long maxNanos, long[] buckets) {
    }
}
