package com.gabrielfeijo.hookroute.infrastructure.observability;

import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import java.time.Clock;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "hookroute.worker.enabled", havingValue = "true")
public class PipelineGaugeCollector {
    private static final Logger log = LoggerFactory.getLogger(PipelineGaugeCollector.class);

    private final WebhookEventRepository events;
    private final OutboxMessageRepository outbox;
    private final StringRedisTemplate redis;
    private final HookRouteProperties properties;
    private final HookRouteMetrics metrics;
    private final Clock clock;

    public PipelineGaugeCollector(WebhookEventRepository events, OutboxMessageRepository outbox,
                                  StringRedisTemplate redis, HookRouteProperties properties,
                                  HookRouteMetrics metrics, Clock clock) {
        this.events = events;
        this.outbox = outbox;
        this.redis = redis;
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${hookroute.observability.gauge-refresh-ms:5000}")
    public void refresh() {
        try {
            for (WebhookEventStatus status : WebhookEventStatus.values()) {
                metrics.pipelineGauge("hookroute.events.stored", "Stored webhook events by status",
                        events.countByStatus(status), "status", status.value());
            }
            metrics.pipelineGauge("hookroute.outbox.pending", "Outbox messages waiting to be published",
                    outbox.countByStatus(OutboxStatus.PENDING));
            long oldestAgeSeconds = outbox.oldestCreatedAt(OutboxStatus.PENDING)
                    .map(created -> Math.max(0, Duration.between(created, clock.instant()).toSeconds())).orElse(0L);
            metrics.pipelineGauge("hookroute.outbox.oldest.age.seconds",
                    "Age of the oldest pending outbox message", oldestAgeSeconds);
        } catch (RuntimeException error) {
            log.atWarn().setCause(error).log("Could not sample database pipeline gauges");
        }
        try {
            var queue = properties.getQueue();
            sampleStream(queue.getMainStream(), queue.getConsumerGroup());
            Long dlq = redis.opsForStream().size(queue.getDeadLetterStream());
            metrics.pipelineGauge("hookroute.stream.length", "Messages currently stored in the stream",
                    dlq == null ? 0 : dlq, "stream", queue.getDeadLetterStream());
        } catch (RuntimeException error) {
            log.atWarn().setCause(error).log("Could not sample Redis pipeline gauges");
        }
    }

    private void sampleStream(String stream, String group) {
        Long length = redis.opsForStream().size(stream);
        metrics.pipelineGauge("hookroute.stream.length", "Messages currently stored in the stream",
                length == null ? 0 : length, "stream", stream);
        var summary = redis.opsForStream().pending(stream, group);
        metrics.pipelineGauge("hookroute.stream.pending", "Messages delivered to consumers but not acknowledged",
                summary == null ? 0 : summary.getTotalPendingMessages(), "stream", stream);
    }
}
