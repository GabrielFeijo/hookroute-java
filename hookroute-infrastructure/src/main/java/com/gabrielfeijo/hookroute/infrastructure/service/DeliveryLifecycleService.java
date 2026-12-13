package com.gabrielfeijo.hookroute.infrastructure.service;

import tools.jackson.databind.node.ObjectNode;
import com.gabrielfeijo.hookroute.domain.DeliveryAttemptStatus;
import com.gabrielfeijo.hookroute.domain.DeliveryJob;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.persistence.DeliveryAttemptEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.DeliveryAttemptRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.OutboxMessageRepository;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventEntity;
import com.gabrielfeijo.hookroute.infrastructure.persistence.WebhookEventRepository;
import com.gabrielfeijo.hookroute.infrastructure.observability.DeadLetterReason;
import com.gabrielfeijo.hookroute.infrastructure.observability.DeliveryOutcome;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class DeliveryLifecycleService {
    private static final Logger log = LoggerFactory.getLogger(DeliveryLifecycleService.class);
    private final WebhookEventRepository events;
    private final DeliveryAttemptRepository attempts;
    private final OutboxMessageRepository outbox;
    private final IngestionService ingestion;
    private final HookRouteProperties properties;
    private final Clock clock;
    private final tools.jackson.databind.ObjectMapper objectMapper;
    private final HookRouteMetrics metrics;

    public DeliveryLifecycleService(WebhookEventRepository events, DeliveryAttemptRepository attempts,
                                    OutboxMessageRepository outbox, IngestionService ingestion,
                                    HookRouteProperties properties, Clock clock, tools.jackson.databind.ObjectMapper objectMapper,
                                    HookRouteMetrics metrics) {
        this.events = events;
        this.attempts = attempts;
        this.outbox = outbox;
        this.ingestion = ingestion;
        this.properties = properties;
        this.clock = clock;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    @Transactional
    public Acquisition begin(DeliveryJob job) {
        WebhookEventEntity event = findEventForUpdate(job.eventId());
        if (!isCurrentJob(event, job)) return Acquisition.ignored();

        var now = clock.instant();
        int acquired = attempts.acquire(UUID.randomUUID(), event.id, job.jobId(), job.attempt(), now,
                now.minusMillis(properties.getQueue().getVisibilityTimeoutMs()));
        if (acquired == 0) return acquisitionAfterConflict(job);

        event.status = WebhookEventStatus.PROCESSING;
        event.updatedAt = now;
        var work = new WorkItem(event.eventType, objectMapper.readTree(event.payload), event.correlationId);
        return Acquisition.acquired(work);
    }

    @Transactional
    public void delivered(DeliveryJob job, String destination) {
        var attempt = attempts.findByJobIdAndAttemptNumber(job.jobId(), job.attempt()).orElseThrow();
        var event = findEventForUpdate(job.eventId());
        if (!isCurrentJob(event, job)) {
            supersede(job, attempt, destination, null);
            return;
        }

        attempt.status = DeliveryAttemptStatus.DELIVERED;
        attempt.destination = destination;
        attempt.finishedAt = clock.instant();
        event.status = WebhookEventStatus.DELIVERED;
        event.lastError = null;
        event.updatedAt = clock.instant();
        metrics.deliveryAttempt(DeliveryOutcome.DELIVERED, job.attempt());
        metrics.endToEnd(Duration.between(event.createdAt, event.updatedAt));
        log.atInfo().addKeyValue("eventId", job.eventId()).addKeyValue("jobId", job.jobId())
                .addKeyValue("attempt", job.attempt()).addKeyValue("destination", destination)
                .addKeyValue("outcome", DeliveryOutcome.DELIVERED.tag())
                .log("Webhook delivered");
    }

    @Transactional
    public void failed(DeliveryJob job, String destination, RuntimeException error) {
        var attempt = attempts.findByJobIdAndAttemptNumber(job.jobId(), job.attempt()).orElseThrow();
        var event = findEventForUpdate(job.eventId());
        if (!isCurrentJob(event, job)) {
            supersede(job, attempt, destination, error.getMessage());
            return;
        }

        attempt.destination = destination;
        attempt.error = error.getMessage();
        attempt.finishedAt = clock.instant();
        event.lastError = error.getMessage();
        event.updatedAt = clock.instant();

        if (job.attempt() < DeliveryJob.MAX_ATTEMPTS) {
            scheduleRetry(job, attempt, event);
            return;
        }
        deadLetter(job, attempt, event, error);
    }

    private Acquisition acquisitionAfterConflict(DeliveryJob job) {
        var attempt = attempts.findByJobIdAndAttemptNumber(job.jobId(), job.attempt()).orElseThrow();
        return attempt.status == DeliveryAttemptStatus.PROCESSING ? Acquisition.busy() : Acquisition.ignored();
    }

    private void scheduleRetry(DeliveryJob job, DeliveryAttemptEntity attempt, WebhookEventEntity event) {
        attempt.status = DeliveryAttemptStatus.FAILED;
        event.status = WebhookEventStatus.FAILED;
        ObjectNode envelope = ingestion.envelope(event, job.jobId(), job.attempt() + 1);
        outbox.save(ingestion.newOutbox(event.id, properties.getQueue().getMainStream(), envelope,
                clock.instant().plusMillis(job.nextBackoffMillis())));
        metrics.deliveryAttempt(DeliveryOutcome.RETRY_SCHEDULED, job.attempt());
        log.atWarn().addKeyValue("eventId", job.eventId()).addKeyValue("jobId", job.jobId())
                .addKeyValue("attempt", job.attempt()).addKeyValue("nextAttempt", job.attempt() + 1)
                .addKeyValue("backoffMs", job.nextBackoffMillis()).addKeyValue("error", event.lastError)
                .addKeyValue("outcome", DeliveryOutcome.RETRY_SCHEDULED.tag())
                .log("Delivery failed; retry scheduled");
    }

    private void deadLetter(DeliveryJob job, DeliveryAttemptEntity attempt, WebhookEventEntity event,
                            RuntimeException error) {
        attempt.status = DeliveryAttemptStatus.DEAD_LETTERED;
        event.status = WebhookEventStatus.DEAD_LETTERED;
        ObjectNode envelope = ingestion.envelope(event, job.jobId(), job.attempt());
        envelope.put("failedReason", error.getMessage());
        envelope.put("failedAt", clock.instant().toString());
        outbox.save(ingestion.newOutbox(event.id, properties.getQueue().getDeadLetterStream(), envelope, clock.instant()));
        metrics.deliveryAttempt(DeliveryOutcome.DEAD_LETTERED, job.attempt());
        metrics.deadLettered(DeadLetterReason.MAX_ATTEMPTS_EXHAUSTED);
        log.atError().addKeyValue("eventId", job.eventId()).addKeyValue("jobId", job.jobId())
                .addKeyValue("attempt", job.attempt()).addKeyValue("error", error.getMessage())
                .addKeyValue("outcome", DeliveryOutcome.DEAD_LETTERED.tag())
                .log("Delivery attempts exhausted; event dead-lettered");
    }

    private WebhookEventEntity findEventForUpdate(UUID eventId) {
        return events.findByIdForUpdate(eventId)
                .orElseThrow(() -> new IllegalArgumentException("Event not found"));
    }

    private boolean isCurrentJob(WebhookEventEntity event, DeliveryJob job) {
        return job.jobId().toString().equals(event.jobId);
    }

    private void supersede(DeliveryJob job, DeliveryAttemptEntity attempt, String destination, String error) {
        metrics.deliveryAttempt(DeliveryOutcome.SUPERSEDED, job.attempt());
        log.atInfo().addKeyValue("eventId", job.eventId()).addKeyValue("jobId", job.jobId())
                .addKeyValue("attempt", job.attempt()).addKeyValue("outcome", DeliveryOutcome.SUPERSEDED.tag())
                .log("Delivery result discarded; job superseded by a replay");
        attempt.status = DeliveryAttemptStatus.SUPERSEDED;
        attempt.destination = destination;
        attempt.error = error;
        attempt.finishedAt = clock.instant();
    }

    public record WorkItem(String eventType, tools.jackson.databind.JsonNode payload, String correlationId) {}

    public record Acquisition(WorkItem workItem, boolean retryLater) {
        static Acquisition acquired(WorkItem workItem) { return new Acquisition(workItem, false); }
        static Acquisition ignored() { return new Acquisition(null, false); }
        static Acquisition busy() { return new Acquisition(null, true); }
    }
}
