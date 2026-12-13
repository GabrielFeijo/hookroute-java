package com.gabrielfeijo.hookroute.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class StatusEnumsTest {
    @Test
    void webhookEventStatusRoundTripsEveryWireValue() {
        for (var status : WebhookEventStatus.values()) {
            assertEquals(status, WebhookEventStatus.fromValue(status.value()));
        }
    }

    @Test
    void deliveryAttemptStatusRoundTripsEveryWireValue() {
        for (var status : DeliveryAttemptStatus.values()) {
            assertEquals(status, DeliveryAttemptStatus.fromValue(status.value()));
        }
        assertEquals("dead_lettered", DeliveryAttemptStatus.DEAD_LETTERED.value());
    }

    @Test
    void unknownWireValuesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> WebhookEventStatus.fromValue("bogus"));
        assertThrows(IllegalArgumentException.class, () -> DeliveryAttemptStatus.fromValue("bogus"));
    }

    @Test
    void circuitStateGaugeValuesAreOrderedBySeverity() {
        assertEquals(0, CircuitState.CLOSED.gaugeValue());
        assertEquals(1, CircuitState.HALF_OPEN.gaugeValue());
        assertEquals(2, CircuitState.OPEN.gaugeValue());
        assertEquals("half_open", CircuitState.HALF_OPEN.value());
    }

    @Test
    void egressModeAndHealthStatusExposeLowercaseWireValues() {
        assertEquals("simulated", EgressMode.SIMULATED.value());
        assertEquals("real", EgressMode.REAL.value());
        assertEquals("ok", HealthStatus.OK.value());
        assertEquals("degraded", HealthStatus.DEGRADED.value());
        assertEquals("up", HealthStatus.UP.value());
        assertEquals("down", HealthStatus.DOWN.value());
        assertEquals(2, OutboxStatus.values().length);
    }
}
