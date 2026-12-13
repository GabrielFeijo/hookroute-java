package com.gabrielfeijo.hookroute.infrastructure.observability;

import com.gabrielfeijo.hookroute.domain.CircuitState;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class HookRouteMetrics {
    private final MeterRegistry registry;
    private final Map<String, AtomicLong> pipelineGauges = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> circuitStates = new ConcurrentHashMap<>();
    private final AtomicInteger worstCircuit = new AtomicInteger();

    public HookRouteMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("hookroute.egress.circuit.state", worstCircuit, AtomicInteger::get)
                .description("Highest circuit state across destinations (0 closed, 1 half-open, 2 open)")
                .register(registry);
        for (var outcome : IngestionOutcome.values()) {
            Counter.builder("hookroute.ingestion.events.total")
                    .description("Webhooks received by the ingestion API")
                    .tag("result", outcome.tag()).register(registry);
        }
        for (var reason : DeadLetterReason.values()) {
            Counter.builder("hookroute.dlq.messages.total")
                    .description("Messages sent to the dead-letter stream")
                    .tag("reason", reason.tag()).register(registry);
        }
        for (var reason : SignatureRejectionReason.values()) {
            Counter.builder("hookroute.ingestion.signature.rejected.total")
                    .description("Webhooks rejected by HMAC signature verification")
                    .tag("reason", reason.tag()).register(registry);
        }
    }

    public void ingested(boolean duplicate) {
        var outcome = duplicate ? IngestionOutcome.DUPLICATE : IngestionOutcome.ACCEPTED;
        Counter.builder("hookroute.ingestion.events.total")
                .description("Webhooks received by the ingestion API")
                .tag("result", outcome.tag())
                .register(registry).increment();
    }

    public void signatureRejected(SignatureRejectionReason reason) {
        Counter.builder("hookroute.ingestion.signature.rejected.total")
                .description("Webhooks rejected by HMAC signature verification")
                .tag("reason", reason.tag())
                .register(registry).increment();
    }

    public void replayRequested() {
        Counter.builder("hookroute.replay.requests.total").description("Manual event replays").register(registry).increment();
    }

    public void outboxPublished(String stream, Duration lag) {
        Counter.builder("hookroute.outbox.published.total")
                .description("Outbox messages published to Redis Streams")
                .tag("stream", stream).register(registry).increment();
        Timer.builder("hookroute.outbox.publish.lag")
                .description("Time between a message becoming available and being published")
                .publishPercentileHistogram().tag("stream", stream)
                .register(registry).record(lag.isNegative() ? Duration.ZERO : lag);
    }

    public void outboxPublishFailed(String stream) {
        Counter.builder("hookroute.outbox.publish.failures.total")
                .description("Failed attempts to publish outbox messages")
                .tag("stream", stream).register(registry).increment();
    }

    public void deliveryAttempt(DeliveryOutcome outcome, int attempt) {
        Counter.builder("hookroute.delivery.attempts.total")
                .description("Delivery attempts by outcome and attempt number")
                .tag("outcome", outcome.tag()).tag("attempt", Integer.toString(attempt))
                .register(registry).increment();
    }

    public void endToEnd(Duration duration) {
        Timer.builder("hookroute.event.end_to_end")
                .description("Time from ingestion to successful delivery")
                .publishPercentileHistogram()
                .register(registry).record(duration.isNegative() ? Duration.ZERO : duration);
    }

    public void deadLettered(DeadLetterReason reason) {
        Counter.builder("hookroute.dlq.messages.total")
                .description("Messages sent to the dead-letter stream")
                .tag("reason", reason.tag()).register(registry).increment();
    }

    public void circuitTransition(CircuitState to) {
        Counter.builder("hookroute.egress.circuit.transitions.total")
                .description("Circuit breaker state transitions")
                .tag("to", to.value()).register(registry).increment();
    }

    public void circuitState(String destination, CircuitState state) {
        circuitStates.computeIfAbsent(destination, key -> new AtomicInteger()).set(state.gaugeValue());
        worstCircuit.set(circuitStates.values().stream().mapToInt(AtomicInteger::get).max().orElse(0));
    }

    public void pipelineGauge(String name, String description, long value, String... tags) {
        String key = name + String.join("|", tags);
        pipelineGauges.computeIfAbsent(key, ignored -> {
            var holder = new AtomicLong();
            Gauge.builder(name, holder, AtomicLong::get).description(description).tags(tags).register(registry);
            return holder;
        }).set(value);
    }
}
