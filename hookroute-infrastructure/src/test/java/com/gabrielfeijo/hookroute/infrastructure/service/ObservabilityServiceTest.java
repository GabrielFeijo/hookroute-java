package com.gabrielfeijo.hookroute.infrastructure.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.domain.HealthStatus;
import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;

class ObservabilityServiceTest {
    private static final Instant NOW = Instant.parse("2026-08-01T12:00:00Z");

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final RedisConnectionFactory redisFactory = mock(RedisConnectionFactory.class);
    private final WebhookEventRepository events = mock(WebhookEventRepository.class);
    private final OutboxMessageRepository outbox = mock(OutboxMessageRepository.class);
    private ObservabilityService service;

    @BeforeEach
    void setUp() {
        service = new ObservabilityService(jdbc, redisFactory, events, outbox,
                new HookRouteProperties(), Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    @SuppressWarnings("unchecked")
    void reportsOkWhenDatabaseAndRedisAreUp() {
        var connection = mock(RedisConnection.class);
        when(jdbc.queryForObject("SELECT 1", Integer.class)).thenReturn(1);
        when(redisFactory.getConnection()).thenReturn(connection);

        var health = service.health();
        var checks = (Map<String, Map<String, Object>>) health.get("checks");

        assertEquals(HealthStatus.OK.value(), health.get("status"));
        assertEquals(HealthStatus.UP.value(), checks.get("database").get("status"));
        assertEquals(HealthStatus.UP.value(), checks.get("queues").get("status"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void reportsDegradedWhenDatabaseIsDown() {
        var connection = mock(RedisConnection.class);
        when(jdbc.queryForObject("SELECT 1", Integer.class)).thenThrow(new DataAccessResourceFailureException("db down"));
        when(redisFactory.getConnection()).thenReturn(connection);

        var health = service.health();
        var checks = (Map<String, Map<String, Object>>) health.get("checks");

        assertEquals(HealthStatus.DEGRADED.value(), health.get("status"));
        assertEquals(HealthStatus.DOWN.value(), checks.get("database").get("status"));
        assertEquals(HealthStatus.UP.value(), checks.get("queues").get("status"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aggregatesEventAndOutboxCountsUsingTypedEnums() {
        when(events.countByStatus(WebhookEventStatus.QUEUED)).thenReturn(3L);
        when(events.countByStatus(WebhookEventStatus.DELIVERED)).thenReturn(12L);
        when(events.countByStatus(WebhookEventStatus.FAILED)).thenReturn(2L);
        when(events.countByStatus(WebhookEventStatus.DEAD_LETTERED)).thenReturn(1L);
        when(events.count()).thenReturn(18L);
        when(outbox.countByStatus(OutboxStatus.PENDING)).thenReturn(4L);

        var snapshot = service.metrics();
        var eventsSummary = (Map<String, Object>) snapshot.get("events");
        var byStatus = (Map<String, Long>) eventsSummary.get("byStatus");

        assertEquals(18L, eventsSummary.get("total"));
        assertEquals(12L, byStatus.get("delivered"));
        assertEquals(3L, byStatus.get("queued"));
        assertEquals(Map.of("pending", 4L), snapshot.get("outbox"));
    }
}
