package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum SignatureRejectionReason {
    MISSING_HEADERS,
    TIMESTAMP_OUT_OF_TOLERANCE,
    SIGNATURE_MISMATCH,
    MALFORMED_TIMESTAMP,
    VERIFICATION_ERROR;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
