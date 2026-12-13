package com.gabrielfeijo.hookroute.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

class OutboxPublisherTest {
    private static final Instant NOW = Instant.parse("2026-08-01T12:00:00Z");

    private final OutboxMessageRepository outbox = mock(OutboxMessageRepository.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final StreamOperations<String, Object, Object> streamOps = mock(StreamOperations.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        when(redis.opsForStream()).thenReturn(streamOps);
        publisher = new OutboxPublisher(outbox, redis, Clock.fixed(NOW, ZoneOffset.UTC),
                new HookRouteMetrics(registry));
    }

    @Test
    void marksMessagePublishedAndRecordsPublishLagMetrics() {
        var msg = pendingMessage();
        when(outbox.lockDue(any(), any(), any())).thenReturn(List.of(msg));
        when(streamOps.add(any())).thenReturn(RecordId.of("1-0"));

        publisher.publishDue();

        assertEquals(OutboxStatus.PUBLISHED, msg.status);
        assertEquals(NOW, msg.publishedAt);
        assertNull(msg.lastError);
        assertEquals(1.0, registry.get("hookroute.outbox.published.total")
                .tag("stream", "webhook-events").counter().count());
        assertEquals(1L, registry.get("hookroute.outbox.publish.lag")
                .tag("stream", "webhook-events").timer().count());
    }

    @Test
    void schedulesExponentialBackoffAndIncrementsFailureMetricWhenRedisFails() {
        var msg = pendingMessage();
        when(outbox.lockDue(any(), any(), any())).thenReturn(List.of(msg));
        when(streamOps.add(any())).thenThrow(new RedisSystemException("redis down", new RuntimeException("io")));

        publisher.publishDue();

        assertEquals(OutboxStatus.PENDING, msg.status);
        assertEquals(1, msg.attempts);
        assertNotNull(msg.lastError);
        assertEquals(NOW.plusMillis(2_000), msg.availableAt);
        assertEquals(1.0, registry.get("hookroute.outbox.publish.failures.total")
                .tag("stream", "webhook-events").counter().count());
    }

    private OutboxMessageEntity pendingMessage() {
        var msg = new OutboxMessageEntity();
        msg.id = UUID.randomUUID();
        msg.aggregateId = UUID.randomUUID();
        msg.streamName = "webhook-events";
        msg.payload = "{\"jobId\":\"1\"}";
        msg.status = OutboxStatus.PENDING;
        msg.attempts = 0;
        msg.availableAt = NOW.minusMillis(50);
        msg.createdAt = NOW.minusMillis(50);
        return msg;
    }
}
