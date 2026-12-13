package com.gabrielfeijo.hookroute.api.http;

import tools.jackson.databind.ObjectMapper;
import com.gabrielfeijo.hookroute.infrastructure.config.HookRouteProperties;
import com.gabrielfeijo.hookroute.infrastructure.observability.HookRouteMetrics;
import com.gabrielfeijo.hookroute.infrastructure.observability.SignatureRejectionReason;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HexFormat;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class WebhookSignatureFilter extends OncePerRequestFilter {
    private static final Logger log = LoggerFactory.getLogger(WebhookSignatureFilter.class);
    private final HookRouteProperties.Security security;
    private final Clock clock;
    private final ObjectMapper objectMapper;
    private final HookRouteMetrics metrics;

    public WebhookSignatureFilter(HookRouteProperties properties, Clock clock, ObjectMapper objectMapper,
                                  HookRouteMetrics metrics) {
        this.security = properties.getSecurity();
        this.clock = clock;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getMethod().equals("POST") || !request.getRequestURI().equals("/api/ingestion/webhooks");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (security.getWebhookSecret().isBlank()) {
            chain.doFilter(request, response);
            return;
        }
        byte[] body = request.getInputStream().readAllBytes();
        var wrapped = new CachedBodyRequest(request, body);
        var rejection = rejectionReason(body,
                request.getHeader("x-webhook-timestamp"), request.getHeader("x-webhook-signature"));
        if (rejection != null) {
            metrics.signatureRejected(rejection);
            log.atWarn().addKeyValue("reason", rejection.tag()).addKeyValue("path", request.getRequestURI())
                    .log("Webhook rejected by signature verification");
            response.setStatus(401);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            objectMapper.writeValue(response.getOutputStream(), Map.of(
                    "statusCode", 401, "message", "Invalid webhook signature.", "error", "Unauthorized"));
            return;
        }
        chain.doFilter(wrapped, response);
    }

    boolean verify(byte[] body, String timestamp, String signature) {
        return rejectionReason(body, timestamp, signature) == null;
    }

    SignatureRejectionReason rejectionReason(byte[] body, String timestamp, String signature) {
        if (timestamp == null || signature == null) return SignatureRejectionReason.MISSING_HEADERS;
        try {
            long timestampMs = Long.parseLong(timestamp);
            if (Math.abs(clock.millis() - timestampMs) > security.getSignatureToleranceMs()) {
                return SignatureRejectionReason.TIMESTAMP_OUT_OF_TOLERANCE;
            }
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(security.getWebhookSecret().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            String expected = "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
            boolean valid = MessageDigest.isEqual(signature.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
            return valid ? null : SignatureRejectionReason.SIGNATURE_MISMATCH;
        } catch (NumberFormatException ignored) {
            return SignatureRejectionReason.MALFORMED_TIMESTAMP;
        } catch (Exception ignored) {
            return SignatureRejectionReason.VERIFICATION_ERROR;
        }
    }

    private static final class CachedBodyRequest extends HttpServletRequestWrapper {
        private final byte[] body;
        CachedBodyRequest(HttpServletRequest request, byte[] body) { super(request); this.body = body; }
        @Override public ServletInputStream getInputStream() {
            var input = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override public int read() { return input.read(); }
                @Override public boolean isFinished() { return input.available() == 0; }
                @Override public boolean isReady() { return true; }
                @Override public void setReadListener(ReadListener listener) { }
            };
        }
        @Override public BufferedReader getReader() { return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8)); }
    }
}
