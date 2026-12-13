package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum DeadLetterReason {
    MAX_ATTEMPTS_EXHAUSTED,
    MALFORMED_MESSAGE;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
