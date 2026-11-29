package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

final class PrometheusExporter {

    private final StringBuilder output = new StringBuilder();

    private PrometheusExporter() {
    }

    static String export(Map<MetricId, Counter> counters, Map<MetricId, Gauge> gauges,
                         Map<MetricId, Timer> timers, Map<String, List<Long>> timerBounds) {
        var exporter = new PrometheusExporter();
        exporter.appendGroups(counters, "counter", (id, counter) ->
                exporter.appendSample(id.name(), id.tags(), null, Long.toString(counter.count())));
        exporter.appendGroups(gauges, "gauge", (id, gauge) ->
                exporter.appendSample(id.name(), id.tags(), null, Long.toString(gauge.get())));
        exporter.appendGroups(timers, "histogram", (id, timer) ->
                exporter.appendTimer(id, timer, timerBounds.get(id.name())));
        return exporter.output.toString();
    }

    private <T> void appendGroups(Map<MetricId, T> metrics, String type, BiConsumer<MetricId, T> appendSeries) {
        Map<String, List<Map.Entry<MetricId, T>>> groups = metrics.entrySet().stream()
                .collect(Collectors.groupingBy(entry -> entry.getKey().name()));
        for (var group : groups.entrySet()) {
            output.append("# TYPE ").append(group.getKey()).append(' ').append(type).append('\n');
            for (var entry : group.getValue()) {
                appendSeries.accept(entry.getKey(), entry.getValue());
            }
        }
    }

    private void appendTimer(MetricId id, Timer timer, List<Long> bounds) {
        TimerSnapshot snapshot = timer.snapshot();
        for (int i = 0; i < bounds.size(); i++) {
            appendSample(id.name() + "_bucket", id.tags(), seconds(bounds.get(i)),
                    Long.toString(snapshot.cumulativeBuckets().get(i)));
        }
        appendSample(id.name() + "_bucket", id.tags(), "+Inf",
                Long.toString(snapshot.cumulativeBuckets().get(bounds.size())));
        appendSample(id.name() + "_count", id.tags(), null, Long.toString(snapshot.count()));
        appendSample(id.name() + "_sum", id.tags(), null, seconds(snapshot.totalNanos()));
    }

    private void appendSample(String name, Map<String, String> tags, String upperBound, String value) {
        output.append(name);
        if (!tags.isEmpty() || upperBound != null) {
            output.append('{');
            boolean separator = false;
            for (var tag : tags.entrySet()) {
                if (separator) {
                    output.append(',');
                }
                output.append(tag.getKey()).append("=\"").append(escape(tag.getValue())).append('"');
                separator = true;
            }
            if (upperBound != null) {
                if (separator) {
                    output.append(',');
                }
                output.append("le=\"").append(upperBound).append('"');
            }
            output.append('}');
        }
        output.append(' ').append(value).append('\n');
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
