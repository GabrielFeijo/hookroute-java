package com.gabrielfeijo.hookroute.infrastructure.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.gabrielfeijo.hookroute.domain.DeliveryAttemptStatus;
import com.gabrielfeijo.hookroute.domain.WebhookEventStatus;
import org.junit.jupiter.api.Test;

class StatusConvertersTest {
    private final WebhookEventStatusConverter eventConverter = new WebhookEventStatusConverter();
    private final DeliveryAttemptStatusConverter attemptConverter = new DeliveryAttemptStatusConverter();

    @Test
    void persistsEventStatusUsingTheStableLowercaseWireValue() {
        assertEquals("dead_lettered", eventConverter.convertToDatabaseColumn(WebhookEventStatus.DEAD_LETTERED));
        assertEquals(WebhookEventStatus.QUEUED, eventConverter.convertToEntityAttribute("queued"));
        assertNull(eventConverter.convertToDatabaseColumn(null));
        assertNull(eventConverter.convertToEntityAttribute(null));
    }

    @Test
    void persistsAttemptStatusUsingTheStableLowercaseWireValue() {
        assertEquals("superseded", attemptConverter.convertToDatabaseColumn(DeliveryAttemptStatus.SUPERSEDED));
        assertEquals(DeliveryAttemptStatus.PROCESSING, attemptConverter.convertToEntityAttribute("processing"));
        assertNull(attemptConverter.convertToDatabaseColumn(null));
    }
}
