package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.Map;

final class PrometheusText {

    private final StringBuilder text = new StringBuilder();

    void beginFamily(String name, MetricType type) {
        String prometheusType = switch (type) {
            case COUNTER -> "counter";
            case GAUGE -> "gauge";
            case TIMER -> "histogram";
        };
        text.append("# TYPE ").append(name).append(' ').append(prometheusType).append('\n');
    }

    void appendSample(MetricId id, long value) {
        appendSample(id, "", null, Long.toString(value));
    }

    void appendHistogram(MetricId id, long[] bounds, TimerSnapshot snapshot) {
        var buckets = snapshot.cumulativeBuckets();
        for (int i = 0; i < bounds.length; i++) {
            appendSample(id, "_bucket", seconds(bounds[i]), Long.toString(buckets.get(i)));
        }
        appendSample(id, "_bucket", "+Inf", Long.toString(buckets.getLast()));
        appendSample(id, "_count", null, Long.toString(snapshot.count()));
        appendSample(id, "_sum", null, seconds(snapshot.totalNanos()));
    }

    private void appendSample(MetricId id, String suffix, String bound, String value) {
        text.append(id.name()).append(suffix);
        appendLabels(id.tags(), bound);
        text.append(' ').append(value).append('\n');
    }

    private void appendLabels(Map<String, String> tags, String bound) {
        if (tags.isEmpty() && bound == null) {
            return;
        }
        text.append('{');
        String separator = "";
        for (var tag : tags.entrySet()) {
            text.append(separator).append(tag.getKey()).append("=\"");
            appendEscaped(tag.getValue());
            text.append('"');
            separator = ",";
        }
        if (bound != null) {
            text.append(separator).append("le=\"").append(bound).append('"');
        }
        text.append('}');
    }

    private void appendEscaped(String value) {
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            switch (character) {
                case '\\' -> text.append("\\\\");
                case '"' -> text.append("\\\"");
                case '\n' -> text.append("\\n");
                default -> text.append(character);
            }
        }
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    @Override
    public String toString() {
        return text.toString();
    }
}
