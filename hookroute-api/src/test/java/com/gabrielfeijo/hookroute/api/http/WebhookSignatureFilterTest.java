package com.gabrielfeijo.hookroute.api.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.observability.SignatureRejectionReason;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.ObjectMapper;

class WebhookSignatureFilterTest {
    @Test
    void verifiesRawBodyAndTimestampAndClassifiesRejectionReasons() throws Exception {
        var properties = new HookRouteProperties();
        properties.getSecurity().setWebhookSecret("secret");
        Clock clock = Clock.fixed(Instant.parse("2026-08-01T12:00:00Z"), ZoneOffset.UTC);
        var registry = new SimpleMeterRegistry();
        var filter = new WebhookSignatureFilter(properties, clock, new ObjectMapper(),
                new HookRouteMetrics(registry));
        byte[] body = "{\"eventType\":\"order.created\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
        String timestamp = String.valueOf(clock.millis());
        String validSignature = sign(body, timestamp, "secret");

        assertTrue(filter.verify(body, timestamp, validSignature));
        assertNull(filter.rejectionReason(body, timestamp, validSignature));
        assertEquals(SignatureRejectionReason.MISSING_HEADERS, filter.rejectionReason(body, null, validSignature));
        assertEquals(SignatureRejectionReason.MALFORMED_TIMESTAMP, filter.rejectionReason(body, "not-a-long", validSignature));
        assertEquals(SignatureRejectionReason.TIMESTAMP_OUT_OF_TOLERANCE,
                filter.rejectionReason(body, String.valueOf(clock.millis() - 300_001), validSignature));
        assertEquals(SignatureRejectionReason.SIGNATURE_MISMATCH,
                filter.rejectionReason("{}".getBytes(StandardCharsets.UTF_8), timestamp, validSignature));
        assertFalse(filter.verify("{}".getBytes(StandardCharsets.UTF_8), timestamp, validSignature));

        var req = new MockHttpServletRequest("POST", "/api/ingestion/webhooks");
        req.setContent(body);
        var res = new MockHttpServletResponse();
        filter.doFilter(req, res, new MockFilterChain());

        assertEquals(401, res.getStatus());
        assertEquals(1.0, registry.get("hookroute.ingestion.signature.rejected.total")
                .tag("reason", "missing_headers").counter().count());
    }

    private String sign(byte[] body, String timestamp, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
        mac.update((byte) '.');
        return "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
    }
}
