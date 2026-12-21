package com.blinkut.ops.service;

import com.blinkut.ops.api.OpsDtos;
import com.blinkut.ops.client.LokiClient;
import com.blinkut.ops.client.PrometheusClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Service
public class OpsQueryService {

    private final PrometheusClient prometheus;
    private final LokiClient loki;
    private final int maxWindowMinutes;
    private final int maxLogLimit;

    public OpsQueryService(
            PrometheusClient prometheus,
            LokiClient loki,
            @Value("${blinkut.ops.max-window-minutes:360}") int maxWindowMinutes,
            @Value("${blinkut.ops.max-log-limit:100}") int maxLogLimit
    ) {
        this.prometheus = prometheus;
        this.loki = loki;
        this.maxWindowMinutes = maxWindowMinutes;
        this.maxLogLimit = maxLogLimit;
    }

    public OpsDtos.HealthSummaryResponse healthSummary() {
        OpsDtos.MetricSample up = prometheus.queryInstant("up", "up");
        OpsDtos.LogsResponse lokiCheck = loki.queryErrorAndWarnLogs(null, 5, 1);
        return new OpsDtos.HealthSummaryResponse(
                up.available(),
                lokiCheck.available(),
                up.values(),
                Instant.now()
        );
    }

    public OpsDtos.MetricsSnapshotResponse metricsSnapshot(int minutes) {
        int w = clampMinutes(minutes);
        String range = w + "m";
        List<OpsDtos.MetricSample> samples = List.of(
                prometheus.queryInstant("request_throughput_rps",
                        "sum by (service) (rate(http_server_requests_seconds_count[" + range + "]))"),
                prometheus.queryInstant("latency_p50_seconds",
                        "histogram_quantile(0.50, sum by (le, service) (rate(http_server_requests_seconds_bucket[" + range + "])))"),
                prometheus.queryInstant("latency_p95_seconds",
                        "histogram_quantile(0.95, sum by (le, service) (rate(http_server_requests_seconds_bucket[" + range + "])))"),
                prometheus.queryInstant("latency_p99_seconds",
                        "histogram_quantile(0.99, sum by (le, service) (rate(http_server_requests_seconds_bucket[" + range + "])))"),
                prometheus.queryInstant("http_5xx_rps",
                        "sum by (service) (rate(http_server_requests_seconds_count{status=~\"5..\"}[" + range + "]))"),
                prometheus.queryInstant("rate_limit_rejections",
                        "sum by (policy) (increase(blinkut_gateway_ratelimit_rejected_total[" + range + "]))"),
                prometheus.queryInstant("inventory_reservation_success",
                        "sum(increase(blinkut_inventory_reservation_success_total[" + range + "]))"),
                prometheus.queryInstant("inventory_reservation_conflicts",
                        "sum(increase(blinkut_inventory_reservation_conflict_total[" + range + "]))"),
                prometheus.queryInstant("checkout_confirmed",
                        "sum(increase(blinkut_checkout_orders_confirmed_total[" + range + "]))"),
                prometheus.queryInstant("checkout_failed",
                        "sum(increase(blinkut_checkout_orders_failed_total[" + range + "]))"),
                prometheus.queryInstant("checkout_compensations",
                        "sum(increase(blinkut_checkout_compensation_triggered_total[" + range + "]))"),
                prometheus.queryInstant("catalog_projection_lag_max_seconds",
                        "max(blinkut_catalog_projection_lag_seconds_max)"),
                prometheus.queryInstant("outbox_backlog",
                        "sum by (service) ({__name__=~\"blinkut_(inventory|checkout)_outbox_backlog\"})"),
                prometheus.queryInstant("notification_failures",
                        "sum(increase(blinkut_notification_failed_total[" + range + "]))")
        );
        return new OpsDtos.MetricsSnapshotResponse(Instant.now(), samples);
    }

    public OpsDtos.LogsResponse logsSummary(String service, int minutes, int limit) {
        int w = clampMinutes(minutes);
        int l = Math.max(1, Math.min(limit, maxLogLimit));
        return loki.queryErrorAndWarnLogs(service, w, l);
    }

    public Map<String, Object> flashSaleStatus(int minutes) {
        OpsDtos.MetricsSnapshotResponse metrics = metricsSnapshot(minutes);
        OpsDtos.LogsResponse recentLogs = logsSummary(null, minutes, 25);
        return Map.of(
                "captured_at", metrics.capturedAt(),
                "window_minutes", clampMinutes(minutes),
                "metrics", metrics.metrics(),
                "recent_warn_error_count", recentLogs.entries().size(),
                "loki_available", recentLogs.available()
        );
    }

    public int clampMinutes(int minutes) {
        return Math.max(1, Math.min(minutes, maxWindowMinutes));
    }
}
