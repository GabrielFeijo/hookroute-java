package com.gabrielfeijo.hookroute.infrastructure.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

class PipelineGaugeCollectorTest {
    private static final Instant NOW = Instant.parse("2026-08-01T12:00:00Z");

    @Test
    @SuppressWarnings("unchecked")
    void samplesDatabaseAndRedisStreamGauges() {
        var events = mock(WebhookEventRepository.class);
        var outbox = mock(OutboxMessageRepository.class);
        var redis = mock(StringRedisTemplate.class);
        StreamOperations<String, Object, Object> streamOps = mock(StreamOperations.class);
        var summary = mock(PendingMessagesSummary.class);
        var registry = new SimpleMeterRegistry();
        var metrics = new HookRouteMetrics(registry);
        var properties = new HookRouteProperties();

        when(redis.opsForStream()).thenReturn(streamOps);
        when(events.countByStatus(WebhookEventStatus.DELIVERED)).thenReturn(25L);
        when(events.countByStatus(WebhookEventStatus.QUEUED)).thenReturn(4L);
        when(outbox.countByStatus(OutboxStatus.PENDING)).thenReturn(2L);
        when(outbox.oldestCreatedAt(OutboxStatus.PENDING)).thenReturn(Optional.of(NOW.minusSeconds(12)));
        when(streamOps.size("webhook-events")).thenReturn(6L);
        when(streamOps.size("webhook-events-dlq")).thenReturn(1L);
        when(streamOps.pending("webhook-events", "hookroute-workers")).thenReturn(summary);
        when(summary.getTotalPendingMessages()).thenReturn(3L);

        var collector = new PipelineGaugeCollector(events, outbox, redis, properties, metrics,
                Clock.fixed(NOW, ZoneOffset.UTC));
        collector.refresh();

        assertEquals(25.0, registry.get("hookroute.events.stored").tag("status", "delivered").gauge().value());
        assertEquals(4.0, registry.get("hookroute.events.stored").tag("status", "queued").gauge().value());
        assertEquals(2.0, registry.get("hookroute.outbox.pending").gauge().value());
        assertEquals(12.0, registry.get("hookroute.outbox.oldest.age.seconds").gauge().value());
        assertEquals(6.0, registry.get("hookroute.stream.length").tag("stream", "webhook-events").gauge().value());
        assertEquals(1.0, registry.get("hookroute.stream.length").tag("stream", "webhook-events-dlq").gauge().value());
        assertEquals(3.0, registry.get("hookroute.stream.pending").tag("stream", "webhook-events").gauge().value());
    }
}
