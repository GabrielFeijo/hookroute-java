package com.gabrielfeijo.hookroute.infrastructure.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.gabrielfeijo.hookroute.domain.CircuitState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class HookRouteMetricsTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final HookRouteMetrics metrics = new HookRouteMetrics(registry);

    @Test
    void countsIngestionByResult() {
        metrics.ingested(false);
        metrics.ingested(false);
        metrics.ingested(true);

        assertEquals(2.0, registry.get("hookroute.ingestion.events.total").tag("result", "accepted").counter().count());
        assertEquals(1.0, registry.get("hookroute.ingestion.events.total").tag("result", "duplicate").counter().count());
    }

    @Test
    void tagsDeliveryAttemptsWithBoundedOutcomeAndAttemptNumber() {
        metrics.deliveryAttempt(DeliveryOutcome.RETRY_SCHEDULED, 2);
        metrics.deliveryAttempt(DeliveryOutcome.DEAD_LETTERED, 5);

        assertEquals(1.0, registry.get("hookroute.delivery.attempts.total")
                .tag("outcome", "retry_scheduled").tag("attempt", "2").counter().count());
        assertEquals(1.0, registry.get("hookroute.delivery.attempts.total")
                .tag("outcome", "dead_lettered").tag("attempt", "5").counter().count());
    }

    @Test
    void recordsSignatureRejectionsDeadLettersReplaysAndOutboxFailuresWithBoundedEnumTags() {
        metrics.signatureRejected(SignatureRejectionReason.SIGNATURE_MISMATCH);
        metrics.signatureRejected(SignatureRejectionReason.MISSING_HEADERS);
        metrics.deadLettered(DeadLetterReason.MAX_ATTEMPTS_EXHAUSTED);
        metrics.deadLettered(DeadLetterReason.MALFORMED_MESSAGE);
        metrics.replayRequested();
        metrics.outboxPublishFailed("webhook-events");
        metrics.circuitTransition(CircuitState.OPEN);

        assertEquals(1.0, registry.get("hookroute.ingestion.signature.rejected.total")
                .tag("reason", "signature_mismatch").counter().count());
        assertEquals(1.0, registry.get("hookroute.ingestion.signature.rejected.total")
                .tag("reason", "missing_headers").counter().count());
        assertEquals(1.0, registry.get("hookroute.dlq.messages.total")
                .tag("reason", "max_attempts_exhausted").counter().count());
        assertEquals(1.0, registry.get("hookroute.dlq.messages.total")
                .tag("reason", "malformed_message").counter().count());
        assertEquals(1.0, registry.get("hookroute.replay.requests.total").counter().count());
        assertEquals(1.0, registry.get("hookroute.outbox.publish.failures.total")
                .tag("stream", "webhook-events").counter().count());
        assertEquals(1.0, registry.get("hookroute.egress.circuit.transitions.total")
                .tag("to", "open").counter().count());
    }

    @Test
    void clampsNegativeDurationsToZero() {
        metrics.endToEnd(Duration.ofSeconds(-3));
        metrics.outboxPublished("webhook-events", Duration.ofMillis(-1));

        assertEquals(0.0, registry.get("hookroute.event.end_to_end").timer().totalTime(TimeUnit.MILLISECONDS));
        assertEquals(1L, registry.get("hookroute.outbox.publish.lag").timer().count());
    }

    @Test
    void circuitGaugeReportsTheWorstDestinationState() {
        metrics.circuitState("a", CircuitState.CLOSED);
        metrics.circuitState("b", CircuitState.OPEN);
        assertEquals(2.0, registry.get("hookroute.egress.circuit.state").gauge().value());

        metrics.circuitState("b", CircuitState.HALF_OPEN);
        assertEquals(1.0, registry.get("hookroute.egress.circuit.state").gauge().value());

        metrics.circuitState("b", CircuitState.CLOSED);
        assertEquals(0.0, registry.get("hookroute.egress.circuit.state").gauge().value());
    }

    @Test
    void pipelineGaugesAreRegisteredOnceAndUpdated() {
        metrics.pipelineGauge("hookroute.events.stored", "d", 3, "status", "queued");
        metrics.pipelineGauge("hookroute.events.stored", "d", 7, "status", "queued");
        metrics.pipelineGauge("hookroute.events.stored", "d", 1, "status", "failed");

        assertEquals(7.0, registry.get("hookroute.events.stored").tag("status", "queued").gauge().value());
        assertEquals(1.0, registry.get("hookroute.events.stored").tag("status", "failed").gauge().value());
    }
}
