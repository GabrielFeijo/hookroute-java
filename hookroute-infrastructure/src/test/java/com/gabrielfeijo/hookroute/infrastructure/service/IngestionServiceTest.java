package com.gabrielfeijo.hookroute.infrastructure.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.application.IngestionCommand;
import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.domain.WebhookPayload;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.ObjectMapper;

class IngestionServiceTest {
    private static final Instant NOW = Instant.parse("2026-08-01T12:00:00Z");

    private final WebhookEventRepository events = mock(WebhookEventRepository.class);
    private final OutboxMessageRepository outbox = mock(OutboxMessageRepository.class);
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final Tracer tracer = mock(Tracer.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private IngestionService service;

    @BeforeEach
    void setUp() {
        service = new IngestionService(events, outbox, jdbc, objectMapper, new HookRouteProperties(),
                Clock.fixed(NOW, ZoneOffset.UTC), tracer, new HookRouteMetrics(registry));
    }

    @Test
    void persistsQueuedEventAndPendingOutboxWithW3cTraceparent() {
        var span = mock(Span.class);
        var context = mock(TraceContext.class);
        when(tracer.currentSpan()).thenReturn(span);
        when(span.context()).thenReturn(context);
        when(context.traceId()).thenReturn("4bf92f3577b34da6a3ce929d0e0e4736");
        when(context.spanId()).thenReturn("00f067aa0ba902b7");
        when(context.sampled()).thenReturn(true);
        when(events.findByIdempotencyKey("evt-1")).thenReturn(Optional.empty());

        var result = service.ingest(new IngestionCommand(
                new WebhookPayload("order.created", Map.of("orderId", 42), NOW, "ingestion-api", "evt-1"),
                "corr-1"));

        assertFalse(result.duplicate());
        var savedEvent = ArgumentCaptor.forClass(WebhookEventEntity.class);
        var savedOutbox = ArgumentCaptor.forClass(OutboxMessageEntity.class);
        verify(events).save(savedEvent.capture());
        verify(outbox).save(savedOutbox.capture());

        assertEquals(WebhookEventStatus.QUEUED, savedEvent.getValue().status);
        assertEquals(OutboxStatus.PENDING, savedOutbox.getValue().status);
        var envelope = objectMapper.readTree(savedOutbox.getValue().payload);
        assertEquals("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                envelope.path("traceparent").asString());
        assertEquals(1.0, registry.get("hookroute.ingestion.events.total").tag("result", "accepted").counter().count());
    }

    @Test
    void returnsExistingEventAndIncrementsDuplicateCounterWithoutQueuingNewOutbox() {
        var existing = new WebhookEventEntity();
        existing.id = UUID.fromString("00000000-0000-0000-0000-000000000010");
        existing.jobId = "00000000-0000-0000-0000-000000000020";
        existing.status = WebhookEventStatus.DELIVERED;
        existing.payload = "{\"eventType\":\"order.created\",\"data\":{\"orderId\":42}}";
        when(events.findByIdempotencyKey("evt-dup")).thenReturn(Optional.of(existing));

        var result = service.ingest(new IngestionCommand(
                new WebhookPayload("order.created", Map.of("orderId", 42), NOW, "ingestion-api", "evt-dup"),
                "corr-2"));

        assertTrue(result.duplicate());
        assertEquals(existing.id.toString(), result.eventId());
        assertEquals(existing.jobId, result.jobId());
        verify(events, never()).save(any());
        verify(outbox, never()).save(any());
        assertEquals(1.0, registry.get("hookroute.ingestion.events.total").tag("result", "duplicate").counter().count());
    }
}
