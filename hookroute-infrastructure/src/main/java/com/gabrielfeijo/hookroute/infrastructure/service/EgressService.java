package com.gabrielfeijo.hookroute.infrastructure.service;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.gabrielfeijo.hookroute.domain.CircuitState;
import com.gabrielfeijo.hookroute.domain.EgressMode;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.EgressOutcome;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.util.UriUtils;

@Service
public class EgressService {
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final HookRouteProperties.Egress properties;
    private final Clock clock;
    private static final Logger log = LoggerFactory.getLogger(EgressService.class);
    private final Map<String, Circuit> circuits = new ConcurrentHashMap<>();
    private final ObservationRegistry observations;
    private final HookRouteMetrics metrics;

    public EgressService(HttpClient httpClient, ObjectMapper objectMapper, HookRouteProperties root, Clock clock,
                         ObservationRegistry observations, HookRouteMetrics metrics) {
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.properties = root.getEgress();
        this.clock = clock;
        this.observations = observations;
        this.metrics = metrics;
    }

    public DispatchResult dispatch(String eventType, JsonNode payload, String jobId, String correlationId) {
        String destination = destination(eventType);
        Map<String, String> traceHeaders = new HashMap<>();
        var sender = new SenderContext<Map<String, String>>((carrier, key, value) -> {
            if (carrier != null) carrier.put(key, value);
        }, Kind.CLIENT);
        sender.setCarrier(traceHeaders);
        sender.setRemoteServiceName("webhook-destination");
        var observation = Observation.createNotStarted("hookroute.egress", () -> sender, observations)
                .contextualName("egress dispatch")
                .lowCardinalityKeyValue("mode", properties.getMode().value())
                .lowCardinalityKeyValue("outcome", EgressOutcome.UNKNOWN.tag())
                .highCardinalityKeyValue("destination", destination)
                .highCardinalityKeyValue("job.id", jobId)
                .start();
        try (var ignored = observation.openScope()) {
            return doDispatch(destination, payload, jobId, correlationId, traceHeaders, observation);
        } catch (RuntimeException error) {
            observation.error(error);
            throw error;
        } finally {
            observation.stop();
        }
    }

    private DispatchResult doDispatch(String destination, JsonNode payload, String jobId, String correlationId,
                                      Map<String, String> traceHeaders, Observation observation) {
        Circuit circuit = circuits.computeIfAbsent(destination, ignored -> new Circuit());
        CircuitState initialState;
        synchronized (circuit) {
            if (circuit.state == CircuitState.OPEN && circuit.openedUntil <= clock.millis()) {
                transition(circuit, destination, CircuitState.HALF_OPEN);
            }
            if (circuit.state == CircuitState.OPEN) {
                observation.lowCardinalityKeyValue("outcome", EgressOutcome.CIRCUIT_OPEN.tag());
                throw new EgressException("Circuit breaker is open for " + destination);
            }
            initialState = circuit.state;
        }
        observation.lowCardinalityKeyValue("circuit_state", initialState.value());
        long startedAt = clock.millis();
        try {
            int statusCode = dispatchPayload(destination, payload, jobId, correlationId, traceHeaders);
            observation.lowCardinalityKeyValue("status_class", statusCode / 100 + "xx");
            requireSuccessfulStatus(statusCode);
            synchronized (circuit) {
                circuit.failures = 0;
                circuit.openedUntil = 0;
                transition(circuit, destination, CircuitState.CLOSED);
            }
            observation.lowCardinalityKeyValue("outcome", EgressOutcome.SUCCESS.tag());
            return new DispatchResult(destination, statusCode, clock.millis() - startedAt, initialState);
        } catch (RuntimeException error) {
            observation.lowCardinalityKeyValue("outcome", EgressOutcome.FAILURE.tag());
            synchronized (circuit) {
                circuit.failures++;
                if (circuit.failures >= properties.getCircuitFailureThreshold()) {
                    circuit.openedUntil = clock.millis() + properties.getCircuitOpenMs();
                    transition(circuit, destination, CircuitState.OPEN);
                }
            }
            throw error;
        }
    }

    private void transition(Circuit circuit, String destination, CircuitState to) {
        CircuitState from = circuit.state;
        if (from == to) return;
        circuit.state = to;
        metrics.circuitTransition(to);
        metrics.circuitState(destination, to);
        var event = to == CircuitState.OPEN ? log.atWarn() : log.atInfo();
        event.addKeyValue("destination", destination).addKeyValue("from", from.value()).addKeyValue("to", to.value())
                .addKeyValue("consecutiveFailures", circuit.failures)
                .log("Circuit breaker state changed");
    }

    private void requireSuccessfulStatus(int statusCode) {
        if (statusCode < 400) return;
        if (statusCode >= 500) {
            throw new EgressException("Egress destination failed with status " + statusCode);
        }
        throw new EgressException("Egress destination rejected payload with status " + statusCode);
    }

    public String destination(String eventType) {
        String base = properties.getDestinationBaseUrl().replaceAll("/+$", "");
        return base + "/" + UriUtils.encodePathSegment(eventType, java.nio.charset.StandardCharsets.UTF_8);
    }

    public CircuitSnapshot circuitSnapshot(String destination) {
        Circuit circuit = circuits.computeIfAbsent(destination, ignored -> new Circuit());
        synchronized (circuit) {
            if (circuit.state == CircuitState.OPEN && circuit.openedUntil <= clock.millis()) {
                transition(circuit, destination, CircuitState.HALF_OPEN);
            }
            return new CircuitSnapshot(circuit.state, circuit.failures,
                    circuit.openedUntil > clock.millis() ? java.time.Instant.ofEpochMilli(circuit.openedUntil).toString() : null);
        }
    }

    private int dispatchPayload(String destination, JsonNode payload, String jobId, String correlationId,
                                Map<String, String> traceHeaders) {
        JsonNode simulation = payload.path("data").path("simulate");
        boolean requestedSimulation = properties.isAllowPayloadSimulation() && simulation.isObject()
                && ((simulation.path("statusCode").isNumber() && simulation.path("statusCode").asInt() != 0)
                || (simulation.path("delayMs").isNumber() && simulation.path("delayMs").asLong() != 0));
        if (properties.getMode() != EgressMode.REAL || requestedSimulation) return dispatchSimulated(payload);

        try {
            var builder = HttpRequest.newBuilder(URI.create(destination))
                    .timeout(Duration.ofMillis(properties.getTimeoutMs()))
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .header("User-Agent", "HookRoute/0.1.0")
                    .header("Idempotency-Key", jobId)
                    .header("X-Correlation-ID", correlationId == null ? "" : correlationId);
            traceHeaders.forEach(builder::header);
            var request = builder
                    .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(payload)))
                    .build();
            return httpClient.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (java.net.http.HttpTimeoutException error) {
            throw new EgressException("Egress dispatch timed out after " + properties.getTimeoutMs() + "ms", error);
        } catch (Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new EgressException(error.getMessage() == null ? "Egress dispatch failed" : error.getMessage(), error);
        }
    }

    private int dispatchSimulated(JsonNode payload) {
        JsonNode simulation = payload.path("data").path("simulate");
        boolean payloadSimulation = properties.isAllowPayloadSimulation() && simulation.isObject();
        int status = payloadSimulation && simulation.path("statusCode").isNumber()
                ? simulation.path("statusCode").asInt() : 200;
        long delay = payloadSimulation && simulation.path("delayMs").isNumber()
                ? simulation.path("delayMs").asLong() : properties.getSimulatedLatencyMs();
        if (delay > properties.getTimeoutMs()) {
            sleep(properties.getTimeoutMs());
            throw new EgressException("Egress dispatch timed out after " + properties.getTimeoutMs() + "ms");
        }
        sleep(Math.max(0, delay));
        return status;
    }

    private void sleep(long millis) {
        try { Thread.sleep(millis); }
        catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new EgressException("Egress dispatch interrupted", error);
        }
    }

    private static final class Circuit {
        CircuitState state = CircuitState.CLOSED;
        int failures;
        long openedUntil;
    }

    public record DispatchResult(String destination, int statusCode, long durationMs, CircuitState circuitState) {}
    public record CircuitSnapshot(CircuitState state, int consecutiveFailures, String openedUntil) {}
    public static class EgressException extends RuntimeException {
        public EgressException(String message) { super(message); }
        public EgressException(String message, Throwable cause) { super(message, cause); }
    }
}
