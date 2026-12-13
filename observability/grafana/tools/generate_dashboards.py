import os
from dashlib import *

OUT = os.path.join(os.path.dirname(__file__), "..", "dashboards")
os.makedirs(OUT, exist_ok=True)

API = 'service_name="hookroute-api"'
WORKER = 'service_name="hookroute-worker"'
INGEST = 'uri="/api/ingestion/webhooks", method="POST"'
RATE = "$__rate_interval"
LOGS_ALL = '{service_name=~"hookroute-.*"}'

def q(metric_expr_template, **kw):
    return metric_expr_template.format(**kw)

d = Dashboard("hookroute-overview", "HookRoute · Command Center",
              "End-to-end health of the webhook pipeline: ingestion, outbox, queue, delivery, resilience, traces and logs.",
              ["hookroute", "overview", "slo"], time_from="now-30m")
d.links = [
    {"title": "Logs explorer", "type": "link", "url": "/d/hookroute-logs/hookroute-logs-explorer", "icon": "doc", "targetBlank": False},
    {"title": "Traces & service map", "type": "link", "url": "/d/hookroute-traces/hookroute-traces-service-map", "icon": "bolt", "targetBlank": False},
    {"title": "JVM & infrastructure", "type": "link", "url": "/d/hookroute-infra/hookroute-jvm-infrastructure", "icon": "dashboard", "targetBlank": False},
]

d.row("Service level at a glance")
ok_red = thresholds((None, RED), (0.9, YELLOW), (0.99, GREEN))
d.add(stat("Ingestion throughput", [prom('sum(rate(hookroute_ingestion_events_total{result="accepted"}[%s]))' % RATE)],
           unit="reqps", decimals=2,
           description="Webhooks accepted per second (excludes duplicates)."), 0, 4, 4)
d.add(stat("Delivery success rate", [prom(
    'sum(increase(hookroute_delivery_attempts_total{outcome="delivered"}[$__range])) / clamp_min(sum(increase(hookroute_delivery_attempts_total{outcome=~"delivered|retry_scheduled|dead_lettered"}[$__range])), 1)')],
    unit="percentunit", steps=ok_red, decimals=1,
    description="Share of delivery attempts that succeeded in the selected range (retries count as failures)."), 4, 4, 4)
d.add(stat("Ingestion p95", [prom(
    'histogram_quantile(0.95, sum by (le) (rate(http_server_requests_bucket{%s, %s}[%s])))' % (API, INGEST, RATE))],
    unit="ms", decimals=0, steps=thresholds((None, GREEN), (250, YELLOW), (1000, RED)),
    description="95th percentile latency of POST /api/ingestion/webhooks."), 8, 4, 4)
d.add(stat("End-to-end p95", [prom(
    'histogram_quantile(0.95, sum by (le) (rate(hookroute_event_end_to_end_bucket[%s])))' % RATE)],
    unit="ms", decimals=0, steps=thresholds((None, GREEN), (2000, YELLOW), (10000, RED)),
    description="Ingestion to successful delivery (includes retry backoff)."), 12, 4, 4)
d.add(stat("Dead-lettered", [prom('max(hookroute_events_stored{status="dead_lettered"}) or vector(0)')],
           unit="short", decimals=0, steps=thresholds((None, GREEN), (1, RED)),
           description="Events currently in dead_lettered state (durable across worker restarts)."), 16, 4, 4)
d.add(stat("In flight", [prom('sum(max by (status) (hookroute_events_stored{status=~"queued|processing|failed"}))')],
           unit="short", decimals=0, steps=thresholds((None, GREEN), (50, YELLOW), (500, RED)),
           description="Events queued, processing or waiting for a retry right now."), 20, 4, 4)
d.next_line(4)

d.add(stat("Circuit breaker", [prom('max(hookroute_egress_circuit_state{%s})' % WORKER)], unit="none",
           steps=thresholds((None, GREEN), (1, YELLOW), (2, RED)),
           mappings=[{"type": "value", "options": {"0": {"text": "CLOSED", "color": "green"},
                                                    "1": {"text": "HALF-OPEN", "color": "yellow"},
                                                    "2": {"text": "OPEN", "color": "red"}}}],
           graph=False, description="Worst state across egress destinations."), 0, 4, 3)
d.add(stat("Outbox backlog", [prom('sum(hookroute_outbox_pending)')], unit="short", decimals=0,
           steps=thresholds((None, GREEN), (100, YELLOW), (1000, RED)),
           description="Messages persisted but not yet published to Redis."), 4, 4, 3)
d.add(stat("Oldest outbox age", [prom('max(hookroute_outbox_oldest_age_seconds)')], unit="s", decimals=0,
           steps=thresholds((None, GREEN), (10, YELLOW), (60, RED)),
           description="Age of the oldest pending outbox row; grows when the publisher or Redis is unhealthy."), 8, 4, 3)
d.add(stat("Duplicate ratio", [prom(
    'sum(increase(hookroute_ingestion_events_total{result="duplicate"}[$__range])) / clamp_min(sum(increase(hookroute_ingestion_events_total[$__range])), 1)')],
    unit="percentunit", decimals=1, steps=thresholds((None, GREEN), (0.2, YELLOW), (0.5, RED)),
    description="Idempotent replays of an already-known eventId."), 12, 4, 3)
d.add(stat("Signature rejects", [prom('sum(increase(hookroute_ingestion_signature_rejected_total[$__range])) or vector(0)')],
           unit="short", decimals=0, steps=thresholds((None, GREEN), (1, YELLOW), (50, RED)),
           description="Requests rejected by HMAC verification."), 16, 4, 3)
d.add(stat("Errors in logs", [{"datasource": LOKI, "expr": 'sum(count_over_time(%s | detected_level="ERROR" [$__range])) or vector(0)' % LOGS_ALL,
                               "refId": "A", "queryType": "instant", "instant": True}],
           unit="short", decimals=0, steps=thresholds((None, GREEN), (1, YELLOW), (20, RED)), datasource=LOKI,
           description="ERROR-level log records in the selected range."), 20, 4, 3)
d.next_line(3)

d.row("Ingestion API")
d.add(timeseries("Ingestion throughput by result", [prom(
    'sum by (result) (rate(hookroute_ingestion_events_total[%s]))' % RATE, "{{result}}")],
    unit="reqps", stack=True, overrides=[color_override("accepted", GREEN), color_override("duplicate", BLUE)],
    legend="table", legend_calcs=["mean", "max"]), 0, 8, 8)
d.add(timeseries("Ingestion latency (ms)", [
    prom('histogram_quantile(0.50, sum by (le) (rate(http_server_requests_bucket{%s, %s}[%s])))' % (API, INGEST, RATE), "p50", "A"),
    prom('histogram_quantile(0.95, sum by (le) (rate(http_server_requests_bucket{%s, %s}[%s])))' % (API, INGEST, RATE), "p95", "B"),
    prom('histogram_quantile(0.99, sum by (le) (rate(http_server_requests_bucket{%s, %s}[%s])))' % (API, INGEST, RATE), "p99", "C")],
    unit="ms", fill=8, overrides=[color_override("p50", GREEN), color_override("p95", YELLOW), color_override("p99", RED)],
    legend="table", legend_calcs=["mean", "max"]), 8, 8, 8)
d.add(timeseries("HTTP responses by status", [prom(
    'sum by (status) (rate(http_server_requests_count{%s, uri!~"/actuator.*"}[%s]))' % (API, RATE), "{{status}}")],
    unit="reqps", stack=True, description="Includes 400 (validation), 401 (signature/admin key) and 5xx.",
    overrides=[color_override("202", GREEN), color_override("200", GREEN), color_override("400", YELLOW),
               color_override("401", ORANGE), color_override("500", RED)],
    legend="table", legend_calcs=["sum"]), 16, 8, 8)
d.next_line(8)

d.row("Pipeline: outbox → Redis Streams → worker")
d.add(timeseries("Events by lifecycle status", [prom(
    'max by (status) (hookroute_events_stored)', "{{status}}")], unit="short", stack=True,
    description="Rows in webhook_event by status (sampled every 5s by the worker).",
    overrides=[color_override("delivered", GREEN), color_override("queued", BLUE), color_override("processing", PURPLE),
               color_override("failed", ORANGE), color_override("dead_lettered", RED), color_override("received", GREY)],
    legend="table", legend_calcs=["last"]), 0, 8, 8)
d.add(timeseries("Queue depth", [
    prom('max by (stream) (hookroute_stream_length)', "length · {{stream}}", "A"),
    prom('max by (stream) (hookroute_stream_pending)', "pending (unacked) · {{stream}}", "B"),
    prom('max(hookroute_outbox_pending)', "outbox pending", "C")],
    unit="short", description="Redis stream length, unacknowledged messages and the Postgres outbox backlog."), 8, 8, 8)
d.add(timeseries("Outbox publish lag & backlog age", [
    prom('histogram_quantile(0.95, sum by (le) (rate(hookroute_outbox_publish_lag_bucket[%s])))' % RATE, "publish lag p95 (ms)", "A"),
    prom('max(hookroute_outbox_oldest_age_seconds) * 1000', "oldest pending row (ms)", "B")],
    unit="ms", description="Time between a message becoming due and Redis acknowledging the XADD."), 16, 8, 8)
d.next_line(8)

d.row("Delivery & resilience")
d.add(timeseries("Delivery attempts by outcome", [prom(
    'sum by (outcome) (rate(hookroute_delivery_attempts_total[%s]))' % RATE, "{{outcome}}")],
    unit="ops", stack=True, overrides=[color_override("delivered", GREEN), color_override("retry_scheduled", ORANGE),
                                       color_override("dead_lettered", RED), color_override("superseded", GREY)],
    legend="table", legend_calcs=["sum"]), 0, 8, 8)
d.add(timeseries("Egress latency by outcome (ms)", [
    prom('histogram_quantile(0.95, sum by (le, outcome) (rate(hookroute_egress_bucket[%s])))' % RATE, "p95 · {{outcome}}", "A"),
    prom('histogram_quantile(0.50, sum by (le, outcome) (rate(hookroute_egress_bucket[%s])))' % RATE, "p50 · {{outcome}}", "B")],
    unit="ms", fill=5, description="Latency of the outbound HTTP call (or simulated call)."), 8, 8, 8)
d.add(timeseries("Egress result classes", [prom(
    'sum by (outcome, status_class) (rate(hookroute_egress_count[%s]))' % RATE, "{{outcome}} {{status_class}}")],
    unit="ops", stack=True, description="success/failure by HTTP class; circuit_open short-circuits without a call."), 16, 8, 8)
d.next_line(8)
d.add(timeseries("Retries by attempt number", [prom(
    'sum by (attempt) (increase(hookroute_delivery_attempts_total{outcome="retry_scheduled"}[$__interval]))', "attempt {{attempt}}")],
    unit="short", draw="bars", fill=70, stack=True,
    description="How deep into the backoff schedule (1s, 2s, 4s, 8s) retries go."), 0, 8, 7)
d.add(timeseries("Circuit breaker", [
    prom('max(hookroute_egress_circuit_state{%s})' % WORKER, "state (0 closed · 1 half-open · 2 open)", "A"),
    prom('sum by (to) (increase(hookroute_egress_circuit_transitions_total[$__interval]))', "→ {{to}}", "B")],
    unit="short", min_value=0, steps=thresholds((None, GREEN), (1, YELLOW), (2, RED)), threshold_style="line+area",
    description="Per-destination breakers; the line is the worst state, bars are transitions."), 8, 8, 7)
d.add(timeseries("Dead-letter queue by reason", [prom(
    'sum by (reason) (increase(hookroute_dlq_messages_total[$__interval]))', "{{reason}}")],
    unit="short", draw="bars", fill=80, stack=True, overrides=[color_override("max_attempts_exhausted", RED),
                                                              color_override("malformed_message", ORANGE)]), 16, 8, 7)
d.next_line(7)
d.add(heatmap("Worker processing time distribution (ms)", [prom(
    'sum by (le) (increase(hookroute_consume_bucket[%s]))' % RATE, "{{le}}")], unit="ms",
    description="Heatmap of consume spans (lease + egress + persistence)."), 0, 12, 8)
d.add(table("Outcome mix per attempt number", [prom(
    'sum by (attempt, outcome) (increase(hookroute_delivery_attempts_total[$__range]))', "", instant=True, fmt="table")],
    transformations=[{"id": "organize", "options": {"excludeByName": {"Time": True}, "renameByName": {"Value": "attempts"}}}],
    overrides=[], sort_by="attempts", description="Cumulative attempts in the selected range."), 12, 12, 8)
d.next_line(8)

d.row("Traces (Tempo)")
d.add(traces_table("Slowest consumer traces (> 500 ms)", '{ name = "consume webhook-event" && duration > 500ms }',
                   "Click a trace ID to see API → outbox → worker → egress in one waterfall."), 0, 12, 8)
d.add(traces_table("Failed traces", '{ resource.service.name =~ "hookroute-.*" && status = error }',
                   "Spans that finished with an error (failed egress, 5xx, exceptions)."), 12, 12, 8)
d.next_line(8)

d.row("Logs (Loki)")
d.add(timeseries("Log volume by level", [{
    "datasource": LOKI, "expr": 'sum by (detected_level) (count_over_time(%s [$__auto]))' % LOGS_ALL,
    "legendFormat": "{{detected_level}}", "refId": "A", "queryType": "range"}],
    unit="short", datasource=LOKI, draw="bars", fill=80, stack=True,
    overrides=[color_override("INFO", GREEN), color_override("WARN", YELLOW), color_override("ERROR", RED),
               color_override("DEBUG", BLUE)]), 0, 8, 8)
d.add(logs("Warnings and errors", [loki('%s | detected_level=~"WARN|ERROR"' % LOGS_ALL, max_lines=200)],
           "Click a log line, then the TraceID field to jump to the trace."), 8, 16, 8)
d.write(os.path.join(OUT, "hookroute-overview.json"))

d = Dashboard("hookroute-logs", "HookRoute · Logs Explorer",
              "Structured logs from every service. Filter by level, event, job, correlation id, or free text; "
              "each line links to its trace.", ["hookroute", "logs", "loki"], time_from="now-1h")
d.links = [{"title": "Command center", "type": "link", "url": "/d/hookroute-overview/hookroute-command-center", "icon": "dashboard"}]
d.custom_var("service", "Service", ["hookroute-.*", "hookroute-api", "hookroute-worker"], "hookroute-.*")
d.custom_var("level", "Level", ["INFO|WARN|ERROR|DEBUG", "WARN|ERROR", "ERROR", "WARN", "INFO", "DEBUG"], "INFO|WARN|ERROR|DEBUG")
d.textbox_var("search", "Contains", "")
d.textbox_var("eventId", "Event ID (regex)", ".*")
d.textbox_var("jobId", "Job ID (regex)", ".*")
d.textbox_var("correlationId", "Correlation ID (regex)", ".*")
SEL = '{service_name=~"$service"} | detected_level=~"$level" | eventId=~"$eventId" | jobId=~"$jobId" | correlationId=~"$correlationId" |~ "(?i)$search"'
SEL_OPT = '{service_name=~"$service"} | detected_level=~"$level"'

d.row("Overview")
d.add(stat("Matching lines", [{"datasource": LOKI, "expr": 'sum(count_over_time(%s [$__range])) or vector(0)' % SEL, "refId": "A",
                               "queryType": "instant", "instant": True}], datasource=LOKI, color_mode="value",
           graph=False, unit="short"), 0, 4, 4)
d.add(stat("Errors", [{"datasource": LOKI, "expr": 'sum(count_over_time({service_name=~"$service"} | detected_level="ERROR" [$__range])) or vector(0)',
                       "refId": "A", "queryType": "instant", "instant": True}], datasource=LOKI,
           steps=thresholds((None, GREEN), (1, RED)), unit="short", graph=False), 4, 4, 4)
d.add(stat("Warnings", [{"datasource": LOKI, "expr": 'sum(count_over_time({service_name=~"$service"} | detected_level="WARN" [$__range])) or vector(0)',
                         "refId": "A", "queryType": "instant", "instant": True}], datasource=LOKI,
           steps=thresholds((None, GREEN), (1, YELLOW)), unit="short", graph=False), 8, 4, 4)
d.add(timeseries("Volume by level", [{"datasource": LOKI, "expr": 'sum by (detected_level) (count_over_time(%s [$__auto]))' % SEL_OPT,
                                      "legendFormat": "{{detected_level}}", "refId": "A", "queryType": "range"}],
                 datasource=LOKI, draw="bars", fill=80, stack=True,
                 overrides=[color_override("INFO", GREEN), color_override("WARN", YELLOW), color_override("ERROR", RED),
                            color_override("DEBUG", BLUE)]), 12, 12, 4)
d.next_line(4)
d.add(timeseries("Volume by service", [{"datasource": LOKI, "expr": 'sum by (service_name) (count_over_time(%s [$__auto]))' % SEL_OPT,
                                        "legendFormat": "{{service_name}}", "refId": "A", "queryType": "range"}],
                 datasource=LOKI, draw="bars", fill=80, stack=True), 0, 8, 6)
d.add(timeseries("Delivery outcomes (from logs)", [{
    "datasource": LOKI, "expr": 'sum by (outcome) (count_over_time({service_name="hookroute-worker"} | outcome != "" [$__auto]))',
    "legendFormat": "{{outcome}}", "refId": "A", "queryType": "range"}], datasource=LOKI, draw="bars", fill=80, stack=True,
    overrides=[color_override("delivered", GREEN), color_override("retry_scheduled", ORANGE),
               color_override("dead_lettered", RED), color_override("superseded", GREY)]), 8, 8, 6)
d.add(bargauge("Top log sources (code)", [{"datasource": LOKI, "refId": "A", "queryType": "range",
                                           "expr": 'topk(8, sum by (code_function) (count_over_time({service_name=~"$service"} | detected_level=~"WARN|ERROR" [$__range])))',
                                           "legendFormat": "{{code_function}}"}], datasource=LOKI,
               description="Which methods emit the most warnings and errors."), 16, 8, 6)
d.next_line(6)
d.row("Logs")
d.add(logs("Log stream", [loki(SEL, max_lines=1000)],
           "Every record carries traceId/spanId/eventId/jobId/correlationId. Open a line and click the TraceID link."), 0, 24, 18)
d.next_line(18)
d.write(os.path.join(OUT, "hookroute-logs.json"))

d = Dashboard("hookroute-traces", "HookRoute · Traces & Service Map",
              "Distributed traces across API, outbox, Redis and worker, plus RED metrics derived from spans by Tempo.",
              ["hookroute", "tracing", "tempo"], time_from="now-30m")
d.links = [{"title": "Command center", "type": "link", "url": "/d/hookroute-overview/hookroute-command-center", "icon": "dashboard"}]
SPAN_FILTER = 'service=~"hookroute-.*"'
d.row("Service map")
smap = node_graph("Service graph", [{"datasource": TEMPO, "queryType": "serviceMap", "refId": "A"}],
                  "Built by Tempo's metrics-generator from span relationships (API → worker → Redis / Postgres).")
smap["datasource"] = TEMPO
d.add(smap, 0, 12, 11)
d.add(timeseries("Service graph request rate", [prom(
    'sum by (client, server) (rate(traces_service_graph_request_total[%s]))' % RATE, "{{client}} → {{server}}")],
    unit="reqps", description="Edges of the service graph over time."), 12, 12, 11)
d.next_line(11)
d.row("RED metrics from spans")
d.add(timeseries("Span rate by service (server & consumer spans)", [prom(
    'sum by (service) (rate(traces_spanmetrics_calls_total{%s, span_kind=~"SPAN_KIND_SERVER|SPAN_KIND_CONSUMER"}[%s]))' % (SPAN_FILTER, RATE),
    "{{service}}")], unit="ops", stack=True), 0, 8, 7)
d.add(timeseries("Span error ratio", [prom(
    'sum by (service) (rate(traces_spanmetrics_calls_total{%s, status_code="STATUS_CODE_ERROR"}[%s])) / clamp_min(sum by (service) (rate(traces_spanmetrics_calls_total{%s}[%s])), 0.001)' % (SPAN_FILTER, RATE, SPAN_FILTER, RATE),
    "{{service}}")], unit="percentunit", min_value=0, steps=thresholds((None, GREEN), (0.05, RED)), threshold_style="line"), 8, 8, 7)
d.add(timeseries("Span latency p95 by operation", [prom(
    'histogram_quantile(0.95, sum by (le, span_name) (rate(traces_spanmetrics_latency_bucket{%s, span_name=~"http post.*|enqueue.*|consume.*|egress.*|xadd|xack"}[%s])))' % (SPAN_FILTER, RATE),
    "{{span_name}}")], unit="s"), 16, 8, 7)
d.next_line(7)
d.row("Trace search")
d.add(traces_table("Recent ingestion traces", '{ resource.service.name = "hookroute-api" && name =~ "http post.*" }',
                   "API → outbox → consumer in one trace (W3C traceparent stored in the outbox envelope).", limit=15), 0, 12, 9)
d.add(traces_table("Retried or failed deliveries", '{ name = "egress dispatch" && status = error }',
                   "Failed egress attempts; open one to see the retry hop that follows.", limit=15), 12, 12, 9)
d.next_line(9)
d.add(traces_table("Slow ingestion requests (> 250 ms)", '{ resource.service.name = "hookroute-api" && duration > 250ms }', limit=15), 0, 12, 8)
d.add(traces_table("Slow egress calls (> 1 s)", '{ name = "egress dispatch" && duration > 1s }', limit=15), 12, 12, 8)
d.next_line(8)
d.write(os.path.join(OUT, "hookroute-traces.json"))

d = Dashboard("hookroute-infra", "HookRoute · JVM & Infrastructure",
              "Runtime health of the JVMs, PostgreSQL, Redis and the LGTM stack itself.",
              ["hookroute", "jvm", "infrastructure"], time_from="now-30m")
d.links = [{"title": "Command center", "type": "link", "url": "/d/hookroute-overview/hookroute-command-center", "icon": "dashboard"}]
d.query_var("service", "Service", 'label_values(jvm_info{service_namespace="hookroute"}, service_name)')
S = 'service_name=~"$service"'
d.row("JVM")
d.add(timeseries("Heap used vs committed", [
    prom('sum by (service_name) (jvm_memory_used{%s, area="heap"})' % S, "used · {{service_name}}", "A"),
    prom('sum by (service_name) (jvm_memory_committed{%s, area="heap"})' % S, "committed · {{service_name}}", "B")], unit="bytes", fill=10), 0, 8, 8)
d.add(timeseries("GC pause (ms/s) and rate", [
    prom('sum by (service_name) (rate(jvm_gc_pause_sum{%s}[%s]))' % (S, RATE), "pause ms/s · {{service_name}}", "A"),
    prom('sum by (service_name) (rate(jvm_gc_pause_count{%s}[%s]))' % (S, RATE), "collections/s · {{service_name}}", "B")], unit="short"), 8, 8, 8)
d.add(timeseries("CPU usage", [
    prom('process_cpu_usage{%s}' % S, "process · {{service_name}}", "A"),
    prom('system_cpu_usage{%s}' % S, "system · {{service_name}}", "B")], unit="percentunit", min_value=0), 16, 8, 8)
d.next_line(8)
d.add(timeseries("Threads", [prom('sum by (service_name, state) (jvm_threads_states{%s})' % S, "{{service_name}} {{state}}")],
                 unit="short", stack=True), 0, 8, 7)
d.add(timeseries("Non-heap & buffers", [
    prom('sum by (service_name) (jvm_memory_used{%s, area="nonheap"})' % S, "non-heap · {{service_name}}", "A"),
    prom('sum by (service_name) (jvm_buffer_memory_used{%s})' % S, "buffers · {{service_name}}", "B")], unit="bytes"), 8, 8, 7)
d.add(timeseries("Log events by level (Micrometer)", [prom(
    'sum by (service_name, level) (rate(logback_events{%s}[%s]))' % (S, RATE), "{{service_name}} {{level}}")], unit="ops"), 16, 8, 7)
d.next_line(7)
d.row("Connection pools & clients")
d.add(timeseries("Hikari connections", [
    prom('hikaricp_connections_active{%s}' % S, "active · {{service_name}}", "A"),
    prom('hikaricp_connections_idle{%s}' % S, "idle · {{service_name}}", "B"),
    prom('hikaricp_connections_pending{%s}' % S, "pending · {{service_name}}", "C"),
    prom('hikaricp_connections_max{%s}' % S, "max · {{service_name}}", "D")], unit="short"), 0, 8, 7)
d.add(timeseries("Hikari acquire latency (ms)", [
    prom('max by (service_name) (hikaricp_connections_acquire_max{%s})' % S, "max · {{service_name}}", "A"),
    prom('sum by (service_name) (rate(hikaricp_connections_acquire_sum{%s}[%s])) / clamp_min(sum by (service_name) (rate(hikaricp_connections_acquire_count{%s}[%s])), 1e-6)' % (S, RATE, S, RATE),
         "mean · {{service_name}}", "B")], unit="ms"), 8, 8, 7)
d.add(timeseries("Redis client (Lettuce) latency (ms)", [
    prom('max by (service_name) (lettuce_max{%s})' % S, "max · {{service_name}}", "A"),
    prom('sum by (service_name) (rate(lettuce_sum{%s}[%s])) / clamp_min(sum by (service_name) (rate(lettuce_count{%s}[%s])), 1e-6)' % (S, RATE, S, RATE),
         "mean · {{service_name}}", "B")], unit="ms"), 16, 8, 7)
d.next_line(7)
d.row("PostgreSQL")
d.add(stat("Postgres up", [prom('max(pg_up)')], unit="none",
           mappings=[{"type": "value", "options": {"1": {"text": "UP", "color": "green"}, "0": {"text": "DOWN", "color": "red"}}}],
           steps=thresholds((None, RED), (1, GREEN)), graph=False), 0, 3, 4)
d.add(timeseries("Connections", [prom('sum by (state) (pg_stat_activity_count{datname="hookroute"})', "{{state}}")], unit="short", stack=True), 3, 7, 7)
d.add(timeseries("Transactions", [
    prom('sum(rate(pg_stat_database_xact_commit{datname="hookroute"}[%s]))' % RATE, "commits/s", "A"),
    prom('sum(rate(pg_stat_database_xact_rollback{datname="hookroute"}[%s]))' % RATE, "rollbacks/s", "B")], unit="ops",
    overrides=[color_override("rollbacks/s", RED)]), 10, 7, 7)
d.add(timeseries("Row operations", [
    prom('sum(rate(pg_stat_database_tup_inserted{datname="hookroute"}[%s]))' % RATE, "inserted", "A"),
    prom('sum(rate(pg_stat_database_tup_updated{datname="hookroute"}[%s]))' % RATE, "updated", "B"),
    prom('sum(rate(pg_stat_database_tup_returned{datname="hookroute"}[%s]))' % RATE, "returned", "C")], unit="ops"), 17, 7, 7)
d.next_line(7)
d.row("Redis")
d.add(stat("Redis up", [prom('max(redis_up)')], unit="none",
           mappings=[{"type": "value", "options": {"1": {"text": "UP", "color": "green"}, "0": {"text": "DOWN", "color": "red"}}}],
           steps=thresholds((None, RED), (1, GREEN)), graph=False), 0, 3, 4)
d.add(timeseries("Commands/s and clients", [
    prom('sum(rate(redis_commands_processed_total[%s]))' % RATE, "commands/s", "A"),
    prom('max(redis_connected_clients)', "clients", "B")], unit="short"), 3, 7, 7)
d.add(timeseries("Memory used", [prom('max(redis_memory_used_bytes)', "used")], unit="bytes"), 10, 7, 7)
d.add(timeseries("Stream consumer group", [
    prom('max by (stream) (redis_stream_length)', "length · {{stream}}", "A"),
    prom('max by (stream, group) (redis_stream_group_messages_pending)', "pending · {{stream}}", "B"),
    prom('max by (stream, group) (redis_stream_group_lag)', "lag · {{stream}}", "C")], unit="short"), 17, 7, 7)
d.next_line(7)
d.row("LGTM stack health")
d.add(stat("Scrape targets up", [prom('sum(up{job=~"redis|postgres|loki|tempo|mimir|grafana|otel-collector"})')], unit="short",
           steps=thresholds((None, RED), (7, GREEN)), graph=False, description="Expected: 7."), 0, 4, 4)
d.add(timeseries("Collector throughput (accepted)", [
    prom('sum by (receiver) (rate(otelcol_receiver_accepted_spans[%s]))' % RATE, "spans · {{receiver}}", "A"),
    prom('sum by (receiver) (rate(otelcol_receiver_accepted_metric_points[%s]))' % RATE, "metric points · {{receiver}}", "B"),
    prom('sum by (receiver) (rate(otelcol_receiver_accepted_log_records[%s]))' % RATE, "logs · {{receiver}}", "C")], unit="ops"), 4, 10, 7)
d.add(timeseries("Collector exported & refused", [
    prom('sum by (exporter) (rate(otelcol_exporter_sent_spans[%s]))' % RATE, "sent spans · {{exporter}}", "A"),
    prom('sum by (exporter) (rate(otelcol_exporter_sent_metric_points[%s]))' % RATE, "sent metrics · {{exporter}}", "B"),
    prom('sum by (exporter) (rate(otelcol_exporter_sent_log_records[%s]))' % RATE, "sent logs · {{exporter}}", "C"),
    prom('sum(rate(otelcol_receiver_refused_spans[%s])) + sum(rate(otelcol_receiver_refused_metric_points[%s])) + sum(rate(otelcol_receiver_refused_log_records[%s]))' % (RATE, RATE, RATE), "refused total", "D")],
    unit="ops", description="Exported telemetry rate across LGTM backends plus any refused items."), 14, 10, 7)
d.next_line(7)
d.add(timeseries("Tempo spans received", [prom('sum(rate(tempo_distributor_spans_received_total[%s]))' % RATE, "spans/s")], unit="ops"), 0, 8, 6)
d.add(timeseries("Mimir ingested samples", [prom('sum(rate(cortex_distributor_received_samples_total[%s]))' % RATE, "samples/s")], unit="ops"), 8, 8, 6)
d.add(timeseries("Loki request rate", [prom('sum by (route) (rate(loki_request_duration_seconds_count{route=~"loki_api_v1_push|otlp_v1_logs"}[%s]))' % RATE, "{{route}}")], unit="reqps"), 16, 8, 6)
d.next_line(6)
d.write(os.path.join(OUT, "hookroute-infra.json"))
print("dashboards written to", os.path.abspath(OUT))
