package com.gabrielfeijo.hookroute.infrastructure.service;

import com.gabrielfeijo.hookroute.domain.HealthStatus;
import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class ObservabilityService {
    private final JdbcTemplate jdbc;
    private final RedisConnectionFactory redis;
    private final WebhookEventRepository events;
    private final OutboxMessageRepository outbox;
    private final HookRouteProperties properties;
    private final Clock clock;

    public ObservabilityService(JdbcTemplate jdbc, RedisConnectionFactory redis, WebhookEventRepository events,
                                OutboxMessageRepository outbox, HookRouteProperties properties, Clock clock) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.events = events;
        this.outbox = outbox;
        this.properties = properties;
        this.clock = clock;
    }

    public Map<String, Object> health() {
        Map<String, Object> database = checkDatabase();
        Map<String, Object> queues = checkRedis();
        boolean ok = HealthStatus.UP.value().equals(database.get("status"))
                && HealthStatus.UP.value().equals(queues.get("status"));
        return Map.of("status", (ok ? HealthStatus.OK : HealthStatus.DEGRADED).value(), "checkedAt", clock.instant(),
                "checks", Map.of("database", database, "queues", queues));
    }

    public Map<String, Object> metrics() {
        long queued = events.countByStatus(WebhookEventStatus.QUEUED);
        long processing = events.countByStatus(WebhookEventStatus.PROCESSING);
        long delivered = events.countByStatus(WebhookEventStatus.DELIVERED);
        long failed = events.countByStatus(WebhookEventStatus.FAILED);
        long dead = events.countByStatus(WebhookEventStatus.DEAD_LETTERED);
        long pendingOutbox = outbox.countByStatus(OutboxStatus.PENDING);
        Map<String, Long> main = queueCounts(queued, processing, delivered, failed + dead, pendingOutbox);
        Map<String, Long> dlq = queueCounts(dead, 0, 0, 0, 0);
        Map<String, Object> byStatus = new LinkedHashMap<>();
        for (WebhookEventStatus status : WebhookEventStatus.values()) {
            long count = events.countByStatus(status);
            if (count > 0) byStatus.put(status.value(), count);
        }
        return Map.of(
                "generatedAt", clock.instant(),
                "queues", Map.of(properties.getQueue().getMainStream(), main,
                        properties.getQueue().getDeadLetterStream(), dlq),
                "events", Map.of("total", events.count(), "byStatus", byStatus),
                "outbox", Map.of("pending", pendingOutbox));
    }

    private Map<String, Long> queueCounts(long waiting, long active, long completed, long failed, long delayed) {
        Map<String, Long> result = new LinkedHashMap<>();
        result.put("waiting", waiting);
        result.put("active", active);
        result.put("completed", completed);
        result.put("failed", failed);
        result.put("delayed", delayed);
        result.put("paused", 0L);
        return result;
    }

    private Map<String, Object> checkDatabase() {
        try { jdbc.queryForObject("SELECT 1", Integer.class); return Map.of("status", HealthStatus.UP.value()); }
        catch (RuntimeException error) { return Map.of("status", HealthStatus.DOWN.value(), "message", safeMessage(error)); }
    }

    private Map<String, Object> checkRedis() {
        try {
            try (var connection = redis.getConnection()) { connection.ping(); }
            return Map.of("status", HealthStatus.UP.value());
        } catch (RuntimeException error) { return Map.of("status", HealthStatus.DOWN.value(), "message", safeMessage(error)); }
    }

    private String safeMessage(RuntimeException error) {
        return error.getMessage() == null ? "Unknown failure" : error.getMessage();
    }
}
