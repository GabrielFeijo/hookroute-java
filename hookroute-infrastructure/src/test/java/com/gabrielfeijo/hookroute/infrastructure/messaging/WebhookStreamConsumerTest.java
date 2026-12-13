package com.gabrielfeijo.hookroute.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.service.DeliveryLifecycleService;
import com.gabrielfeijo.hookroute.infrastructure.service.EgressService;
import com.gabrielfeijo.hookroute.infrastructure.service.EgressService.EgressException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.ReceiverContext;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.ObjectMapper;

class WebhookStreamConsumerTest {
    @Test
    void leavesMessagePendingWhenLifecycleStorageIsUnavailable() {
        var redis = mock(StringRedisTemplate.class);
        var lifecycle = mock(DeliveryLifecycleService.class);
        var egress = mock(EgressService.class);
        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(), lifecycle, egress,
                new HookRouteProperties(), ObservationRegistry.NOOP,
                new HookRouteMetrics(new SimpleMeterRegistry()));
        var record = record(null);
        when(lifecycle.begin(any())).thenThrow(new DataAccessResourceFailureException("database unavailable"));

        consumer.process(record);

        verifyNoInteractions(redis, egress);
    }

    @Test
    void leavesMessagePendingWhenDeliveredStateCannotBePersisted() {
        var redis = mock(StringRedisTemplate.class);
        var lifecycle = mock(DeliveryLifecycleService.class);
        var egress = mock(EgressService.class);
        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(), lifecycle, egress,
                new HookRouteProperties(), ObservationRegistry.NOOP,
                new HookRouteMetrics(new SimpleMeterRegistry()));
        var record = record(null);
        var work = new DeliveryLifecycleService.WorkItem("order.created",
                new ObjectMapper().readTree("{\"data\":{}}"), "correlation");
        when(lifecycle.begin(any())).thenReturn(new DeliveryLifecycleService.Acquisition(work, false));
        when(egress.destination("order.created")).thenReturn("https://example.test/order.created");
        doThrow(new DataAccessResourceFailureException("database unavailable"))
                .when(lifecycle).delivered(any(), any());

        consumer.process(record);

        verify(egress).dispatch(any(), any(), any(), any());
        verifyNoInteractions(redis);
    }

    @Test
    void keepsBusyDuplicatePendingWithoutDispatching() {
        var redis = mock(StringRedisTemplate.class);
        var lifecycle = mock(DeliveryLifecycleService.class);
        var egress = mock(EgressService.class);
        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(), lifecycle, egress,
                new HookRouteProperties(), ObservationRegistry.NOOP,
                new HookRouteMetrics(new SimpleMeterRegistry()));
        when(lifecycle.begin(any())).thenReturn(new DeliveryLifecycleService.Acquisition(null, true));

        consumer.process(record(null));

        verifyNoInteractions(redis, egress);
    }

    @Test
    void leavesMessagePendingWhenFailedStateCannotBePersisted() {
        var redis = mock(StringRedisTemplate.class);
        var lifecycle = mock(DeliveryLifecycleService.class);
        var egress = mock(EgressService.class);
        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(), lifecycle, egress,
                new HookRouteProperties(), ObservationRegistry.NOOP,
                new HookRouteMetrics(new SimpleMeterRegistry()));
        var work = new DeliveryLifecycleService.WorkItem("order.created",
                new ObjectMapper().readTree("{\"data\":{}}"), "correlation");
        when(lifecycle.begin(any())).thenReturn(new DeliveryLifecycleService.Acquisition(work, false));
        when(egress.destination("order.created")).thenReturn("https://example.test/order.created");
        when(egress.dispatch(any(), any(), any(), any())).thenThrow(new EgressException("temporary failure"));
        doThrow(new DataAccessResourceFailureException("database unavailable"))
                .when(lifecycle).failed(any(), any(), any());

        consumer.process(record(null));

        verify(lifecycle).failed(any(), any(), any());
        verifyNoInteractions(redis);
    }

    @Test
    @SuppressWarnings("unchecked")
    void extractsW3cTraceparentIntoConsumerObservationAndAcknowledgesDeliveredRecord() {
        var redis = mock(StringRedisTemplate.class);
        StreamOperations<String, Object, Object> streamOps = mock(StreamOperations.class);
        when(redis.opsForStream()).thenReturn(streamOps);
        var lifecycle = mock(DeliveryLifecycleService.class);
        var egress = mock(EgressService.class);
        var observations = ObservationRegistry.create();
        var capturedTraceparent = new AtomicReference<String>();
        var capturedOutcome = new AtomicReference<String>();
        observations.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return context instanceof ReceiverContext<?>;
            }

            @Override
            public void onStop(Observation.Context context) {
                if (context instanceof ReceiverContext<?> rc && rc.getCarrier() instanceof Map<?, ?> map) {
                    capturedTraceparent.set(String.valueOf(map.get("traceparent")));
                }
                var kv = context.getLowCardinalityKeyValue("outcome");
                if (kv != null) capturedOutcome.set(kv.getValue());
            }
        });

        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(), lifecycle, egress,
                new HookRouteProperties(), observations, new HookRouteMetrics(new SimpleMeterRegistry()));
        var work = new DeliveryLifecycleService.WorkItem("order.created",
                new ObjectMapper().readTree("{\"data\":{}}"), "correlation");
        when(lifecycle.begin(any())).thenReturn(new DeliveryLifecycleService.Acquisition(work, false));
        when(egress.destination("order.created")).thenReturn("https://example.test/order.created");

        String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        var rec = record(traceparent);
        consumer.process(rec);

        assertEquals(traceparent, capturedTraceparent.get());
        assertEquals("delivered", capturedOutcome.get());
        verify(streamOps).acknowledge("webhook-events", "hookroute-workers", RecordId.of("1-0"));
        verify(streamOps).delete("webhook-events", RecordId.of("1-0"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void movesMalformedRecordToDeadLetterStreamAndRecordsMetric() {
        var redis = mock(StringRedisTemplate.class);
        StreamOperations<String, Object, Object> streamOps = mock(StreamOperations.class);
        when(redis.opsForStream()).thenReturn(streamOps);
        var registry = new SimpleMeterRegistry();
        var consumer = new WebhookStreamConsumer(redis, new ObjectMapper(),
                mock(DeliveryLifecycleService.class), mock(EgressService.class),
                new HookRouteProperties(), ObservationRegistry.NOOP, new HookRouteMetrics(registry));
        MapRecord<String, Object, Object> malformed = mock(MapRecord.class);
        when(malformed.getId()).thenReturn(RecordId.of("9-0"));
        when(malformed.getValue()).thenReturn(Map.of("body", "{not-json"));

        consumer.process(malformed);

        verify(streamOps).add(any());
        verify(streamOps).acknowledge("webhook-events", "hookroute-workers", RecordId.of("9-0"));
        assertEquals(1.0, registry.get("hookroute.dlq.messages.total")
                .tag("reason", "malformed_message").counter().count());
    }

    @SuppressWarnings("unchecked")
    private MapRecord<String, Object, Object> record(String traceparent) {
        MapRecord<String, Object, Object> record = mock(MapRecord.class);
        when(record.getId()).thenReturn(RecordId.of("1-0"));
        String tpField = traceparent == null ? "" : ",\"traceparent\":\"" + traceparent + "\"";
        when(record.getValue()).thenReturn(Map.of("body", """
                {"jobId":"00000000-0000-0000-0000-000000000001",
                 "eventId":"00000000-0000-0000-0000-000000000002",
                 "attempt":1,"correlationId":"correlation"%s}
                """.formatted(tpField)));
        return record;
    }
}
