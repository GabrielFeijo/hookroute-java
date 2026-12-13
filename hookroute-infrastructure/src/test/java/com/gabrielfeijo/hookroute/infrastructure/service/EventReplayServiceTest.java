package com.gabrielfeijo.hookroute.infrastructure.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.tracing.Tracer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.ObjectMapper;

class EventReplayServiceTest {
    private static final Instant NOW = Instant.parse("2026-08-01T12:00:00Z");

    private final WebhookEventRepository events = mock(WebhookEventRepository.class);
    private final OutboxMessageRepository outbox = mock(OutboxMessageRepository.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private EventReplayService replayService;

    @BeforeEach
    void setUp() {
        var clock = Clock.fixed(NOW, ZoneOffset.UTC);
        var properties = new HookRouteProperties();
        var metrics = new HookRouteMetrics(registry);
        var ingestion = new IngestionService(events, outbox, mock(JdbcTemplate.class), objectMapper, properties,
                clock, mock(Tracer.class), metrics);
        replayService = new EventReplayService(events, outbox, ingestion, properties, clock, objectMapper, metrics);
    }

    @Test
    void queuesNewJobAndResetsEventToQueuedStatusAndIncrementsReplayCounter() {
        var id = UUID.fromString("00000000-0000-0000-0000-000000000055");
        var event = new WebhookEventEntity();
        event.id = id;
        event.jobId = "old-job-id";
        event.status = WebhookEventStatus.DEAD_LETTERED;
        event.lastError = "503 Service Unavailable";
        event.payload = "{\"eventType\":\"payment.failed\",\"data\":{\"orderId\":99}}";
        when(events.findById(id)).thenReturn(Optional.of(event));

        var response = replayService.replay(id.toString());

        assertEquals(true, response.get("replayed"));
        assertEquals(202, response.get("statusCode"));
        assertEquals(WebhookEventStatus.QUEUED, event.status);
        assertNull(event.lastError);
        assertNotEquals("old-job-id", event.jobId);

        var outboxCaptor = ArgumentCaptor.forClass(OutboxMessageEntity.class);
        verify(outbox).save(outboxCaptor.capture());
        assertEquals(OutboxStatus.PENDING, outboxCaptor.getValue().status);
        assertEquals(1.0, registry.get("hookroute.replay.requests.total").counter().count());
    }

    @Test
    void rejectsMalformedOrUnknownEventIds() {
        assertThrows(EventReplayService.EventNotFoundException.class, () -> replayService.replay("not-a-uuid"));

        var id = UUID.randomUUID();
        when(events.findById(any())).thenReturn(Optional.empty());
        assertThrows(EventReplayService.EventNotFoundException.class, () -> replayService.replay(id.toString()));
    }
}
