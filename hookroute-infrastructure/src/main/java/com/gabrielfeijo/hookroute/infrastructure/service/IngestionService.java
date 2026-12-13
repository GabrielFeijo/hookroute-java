package com.gabrielfeijo.hookroute.infrastructure.service;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import com.gabrielfeijo.hookroute.application.IngestionCommand;
import com.gabrielfeijo.hookroute.application.IngestionResult;
import com.gabrielfeijo.hookroute.application.port.IngestionPort;
import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IngestionService implements IngestionPort {
    public static final String TRACEPARENT_FIELD = "traceparent";
    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final WebhookEventRepository events;
    private final OutboxMessageRepository outbox;
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final HookRouteProperties properties;
    private final Clock clock;
    private final Tracer tracer;
    private final HookRouteMetrics metrics;
    private final ObservationRegistry observations;

    public IngestionService(WebhookEventRepository events, OutboxMessageRepository outbox, JdbcTemplate jdbc,
                            ObjectMapper objectMapper, HookRouteProperties properties, Clock clock,
                            Tracer tracer, HookRouteMetrics metrics) {
        this(events, outbox, jdbc, objectMapper, properties, clock, tracer, metrics, ObservationRegistry.NOOP);
    }

    @Autowired
    public IngestionService(WebhookEventRepository events, OutboxMessageRepository outbox, JdbcTemplate jdbc,
                            ObjectMapper objectMapper, HookRouteProperties properties, Clock clock,
                            Tracer tracer, HookRouteMetrics metrics, ObservationRegistry observations) {
        this.events = events;
        this.outbox = outbox;
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
        this.tracer = tracer;
        this.metrics = metrics;
        this.observations = observations;
    }

    @Override
    @Transactional
    public IngestionResult ingest(IngestionCommand command) {
        var input = command.payload();
        if (input.idempotencyKey() != null) {
            jdbc.query("SELECT pg_advisory_xact_lock(hashtext(?))", (ResultSetExtractor<Void>) resultSet -> null,
                    input.idempotencyKey());
            var existing = events.findByIdempotencyKey(input.idempotencyKey());
            if (existing.isPresent()) {
                metrics.ingested(true);
                log.atInfo().addKeyValue("eventId", existing.get().id).addKeyValue("jobId", existing.get().jobId)
                        .addKeyValue("eventType", input.eventType()).addKeyValue("duplicate", true)
                        .log("Duplicate webhook ignored");
                return duplicate(existing.get());
            }
        }

        Instant now = clock.instant();
        UUID eventId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        ObjectNode payload = objectMapper.createObjectNode();
        payload.put("eventType", input.eventType());
        payload.set("data", objectMapper.valueToTree(input.data()));
        payload.put("receivedAt", input.receivedAt().toString());
        payload.put("source", input.source());
        if (input.idempotencyKey() != null) payload.put("idempotencyKey", input.idempotencyKey());
        payload.put("auditEventId", eventId.toString());
        payload.put("jobId", jobId.toString());

        var event = new WebhookEventEntity();
        event.id = eventId;
        event.eventType = input.eventType();
        event.provider = input.source();
        event.jobId = jobId.toString();
        event.idempotencyKey = input.idempotencyKey();
        event.payload = payload.toString();
        event.status = WebhookEventStatus.QUEUED;
        event.correlationId = command.correlationId();
        event.createdAt = now;
        event.updatedAt = now;
        events.save(event);

        outbox.save(newOutbox(eventId, properties.getQueue().getMainStream(), envelope(event, jobId, 1), now));
        metrics.ingested(false);
        log.atInfo().addKeyValue("eventId", eventId).addKeyValue("jobId", jobId)
                .addKeyValue("eventType", input.eventType()).addKeyValue("duplicate", false)
                .log("Webhook accepted and queued");
        return new IngestionResult(false, jobId.toString(), eventId.toString(), objectMapper.convertValue(payload, MAP_TYPE));
    }

    private IngestionResult duplicate(WebhookEventEntity event) {
        return new IngestionResult(true, event.jobId, event.id.toString(),
                objectMapper.convertValue(objectMapper.readTree(event.payload), MAP_TYPE));
    }

    ObjectNode envelope(WebhookEventEntity event, UUID jobId, int attempt) {
        ObjectNode node = objectMapper.createObjectNode();
        node.put("jobName", "webhook-event");
        node.put("jobId", jobId.toString());
        node.put("eventId", event.id.toString());
        node.put("attempt", attempt);
        node.put("correlationId", event.correlationId);
        node.set("payload", objectMapper.readTree(event.payload));

        var sender = new SenderContext<ObjectNode>((carrier, key, value) -> {
            if (carrier != null) carrier.put(key, value);
        }, Kind.PRODUCER);
        sender.setCarrier(node);
        sender.setRemoteServiceName("hookroute-worker");
        Observation.createNotStarted("hookroute.outbox.enqueue", () -> sender, observations)
                .contextualName("enqueue webhook-event")
                .lowCardinalityKeyValue("attempt", Integer.toString(attempt))
                .observe(() -> {
                    if (!node.hasNonNull(TRACEPARENT_FIELD)) {
                        var span = tracer.currentSpan();
                        if (span != null) node.put(TRACEPARENT_FIELD, traceparent(span.context()));
                    }
                });
        return node;
    }

    private static String traceparent(TraceContext context) {
        boolean sampled = Boolean.TRUE.equals(context.sampled());
        return "00-" + context.traceId() + "-" + context.spanId() + (sampled ? "-01" : "-00");
    }

    OutboxMessageEntity newOutbox(UUID eventId, String stream, ObjectNode payload, Instant availableAt) {
        var message = new OutboxMessageEntity();
        message.id = UUID.randomUUID();
        message.aggregateId = eventId;
        message.streamName = stream;
        message.payload = payload.toString();
        message.status = OutboxStatus.PENDING;
        message.attempts = 0;
        message.availableAt = availableAt;
        message.createdAt = clock.instant();
        return message;
    }
}
