package com.gabrielfeijo.hookroute.infrastructure.messaging;

import tools.jackson.databind.ObjectMapper;
import com.gabrielfeijo.hookroute.domain.DeliveryJob;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.ConsumeOutcome;
import com.gabrielfeijo.hookroute.infrastructure.observability.DeadLetterReason;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.service.DeliveryLifecycleService;
import com.gabrielfeijo.hookroute.infrastructure.service.EgressService;
import com.gabrielfeijo.hookroute.infrastructure.service.IngestionService;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;
import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.domain.Range;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "hookroute.worker.enabled", havingValue = "true")
public class WebhookStreamConsumer {
    private static final Logger log = LoggerFactory.getLogger(WebhookStreamConsumer.class);
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final DeliveryLifecycleService lifecycle;
    private final EgressService egress;
    private final HookRouteProperties.Queue queue;
    private final ObservationRegistry observations;
    private final HookRouteMetrics metrics;

    public WebhookStreamConsumer(StringRedisTemplate redis, ObjectMapper objectMapper,
                                 DeliveryLifecycleService lifecycle, EgressService egress,
                                 HookRouteProperties properties, ObservationRegistry observations,
                                 HookRouteMetrics metrics) {
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.lifecycle = lifecycle;
        this.egress = egress;
        this.queue = properties.getQueue();
        this.observations = observations;
        this.metrics = metrics;
    }

    @PostConstruct
    void initializeGroup() {
        try {
            redis.opsForStream().createGroup(queue.getMainStream(), ReadOffset.from("0-0"), queue.getConsumerGroup());
        } catch (RedisSystemException error) {
            Throwable root = org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error);
            if (root.getMessage() == null || !root.getMessage().contains("BUSYGROUP")) {
                log.atWarn().addKeyValue("stream", queue.getMainStream()).addKeyValue("group", queue.getConsumerGroup())
                        .setCause(error).log("Could not initialize Redis consumer group; it will be retried while polling");
            }
        }
    }

    @Scheduled(fixedDelayString = "${hookroute.queue.poll-delay-ms:250}")
    public void poll() {
        try {
            var records = readNewMessages();
            if (records == null) return;
            for (var record : records) process(record);
        } catch (RuntimeException error) {
            log.atWarn().addKeyValue("stream", queue.getMainStream()).setCause(error)
                    .log("Redis stream polling failed");
        }
    }

    @SuppressWarnings("unchecked")
    private List<MapRecord<String, Object, Object>> readNewMessages() {
        StreamOffset<String> stream = StreamOffset.create(queue.getMainStream(), ReadOffset.lastConsumed());
        return redis.opsForStream().read(
                Consumer.from(queue.getConsumerGroup(), queue.getConsumerName()),
                StreamReadOptions.empty().count(queue.getBatchSize()), stream);
    }

    @Scheduled(fixedDelayString = "${hookroute.queue.recovery-delay-ms:30000}")
    public void recoverAbandonedMessages() {
        try {
            var pending = redis.opsForStream().pending(queue.getMainStream(), queue.getConsumerGroup(), Range.unbounded(),
                    queue.getBatchSize(), Duration.ofMillis(queue.getVisibilityTimeoutMs()));
            if (pending == null || pending.isEmpty()) return;
            var ids = pending.stream().map(message -> message.getId()).toArray(org.springframework.data.redis.connection.stream.RecordId[]::new);
            var claimed = redis.opsForStream().claim(queue.getMainStream(), queue.getConsumerGroup(), queue.getConsumerName(),
                    Duration.ofMillis(queue.getVisibilityTimeoutMs()), ids);
            if (claimed != null) for (var record : claimed) process(record);
        } catch (RuntimeException error) {
            log.atWarn().addKeyValue("stream", queue.getMainStream()).setCause(error)
                    .log("Redis pending-message recovery failed");
        }
    }

    void process(MapRecord<String, Object, Object> record) {
        Envelope envelope;
        try {
            envelope = parse(record);
        } catch (Exception error) {
            deadLetterMalformed(record, error);
            return;
        }
        var job = envelope.job();

        var receiver = new ReceiverContext<Map<String, String>>((carrier, key) -> carrier.get(key), Kind.CONSUMER);
        receiver.setCarrier(envelope.traceHeaders());
        receiver.setRemoteServiceName("hookroute-api");
        var observation = Observation.createNotStarted("hookroute.consume", () -> receiver, observations)
                .contextualName("consume webhook-event")
                .lowCardinalityKeyValue("outcome", ConsumeOutcome.UNKNOWN.tag())
                .lowCardinalityKeyValue("attempt", Integer.toString(job.attempt()))
                .highCardinalityKeyValue("job.id", job.jobId().toString())
                .highCardinalityKeyValue("event.id", job.eventId().toString())
                .highCardinalityKeyValue("stream.record.id", record.getId().getValue())
                .start();
        try (var ignored = observation.openScope();
             var jobMdc = MDC.putCloseable("jobId", job.jobId().toString());
             var eventMdc = MDC.putCloseable("eventId", job.eventId().toString());
             var attemptMdc = MDC.putCloseable("attempt", Integer.toString(job.attempt()));
             var correlationMdc = MDC.putCloseable("correlationId", job.correlationId() == null ? "" : job.correlationId())) {
            handle(record, job, observation);
        } catch (RuntimeException error) {
            observation.lowCardinalityKeyValue("outcome", ConsumeOutcome.ERROR.tag());
            observation.error(error);
            log.atWarn().addKeyValue("recordId", record.getId().getValue()).setCause(error)
                    .log("Redis message processing failed; leaving it pending for retry");
        } finally {
            observation.stop();
        }
    }

    private void handle(MapRecord<String, Object, Object> record, DeliveryJob job, Observation observation) {
        var acquisition = lifecycle.begin(job);
        if (acquisition.retryLater()) {
            observation.lowCardinalityKeyValue("outcome", ConsumeOutcome.BUSY.tag());
            log.atDebug().addKeyValue("recordId", record.getId().getValue())
                    .log("Attempt is held by another worker; leaving message pending");
            return;
        }
        if (acquisition.workItem() != null) {
            log.atInfo().addKeyValue("eventType", acquisition.workItem().eventType())
                    .log("Delivery attempt started");
            observation.highCardinalityKeyValue("event.type", acquisition.workItem().eventType());
            boolean delivered = deliver(job, acquisition.workItem());
            observation.lowCardinalityKeyValue("outcome", (delivered ? ConsumeOutcome.DELIVERED : ConsumeOutcome.FAILED).tag());
        } else {
            observation.lowCardinalityKeyValue("outcome", ConsumeOutcome.IGNORED.tag());
        }
        acknowledge(record);
    }

    private Envelope parse(MapRecord<String, Object, Object> record) {
        Object rawBody = record.getValue().get("body");
        var envelope = objectMapper.readTree(String.valueOf(rawBody));
        var job = new DeliveryJob(
                UUID.fromString(envelope.path("jobId").asString()),
                UUID.fromString(envelope.path("eventId").asString()),
                envelope.path("attempt").asInt(),
                envelope.path("correlationId").asString(null));
        String traceparent = envelope.path(IngestionService.TRACEPARENT_FIELD).asString(null);
        return new Envelope(job, traceparent == null ? Map.of() : Map.of(IngestionService.TRACEPARENT_FIELD, traceparent));
    }

    private record Envelope(DeliveryJob job, Map<String, String> traceHeaders) {}

    private boolean deliver(DeliveryJob job, DeliveryLifecycleService.WorkItem work) {
        String destination = egress.destination(work.eventType());
        try {
            egress.dispatch(work.eventType(), work.payload(), job.jobId().toString(), work.correlationId());
            lifecycle.delivered(job, destination);
            return true;
        } catch (EgressService.EgressException error) {
            lifecycle.failed(job, destination, error);
            return false;
        }
    }

    private void deadLetterMalformed(MapRecord<String, Object, Object> record, Exception error) {
        metrics.deadLettered(DeadLetterReason.MALFORMED_MESSAGE);
        log.atError().addKeyValue("recordId", record.getId().getValue()).setCause(error)
                .log("Malformed Redis message moved to dead-letter stream");
        redis.opsForStream().add(StreamRecords.string(Map.of(
                "originalRecordId", record.getId().getValue(),
                "failedReason", error.getMessage() == null ? "Unknown failure" : error.getMessage(),
                "body", String.valueOf(record.getValue().get("body"))
        )).withStreamKey(queue.getDeadLetterStream()));
        acknowledge(record);
    }

    private void acknowledge(MapRecord<String, Object, Object> record) {
        redis.opsForStream().acknowledge(queue.getMainStream(), queue.getConsumerGroup(), record.getId());
        redis.opsForStream().delete(queue.getMainStream(), record.getId());
    }
}
