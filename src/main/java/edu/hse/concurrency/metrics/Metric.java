package edu.hse.concurrency.metrics;

interface Metric {
    void appendTo(PrometheusText text, MetricId id);
}
