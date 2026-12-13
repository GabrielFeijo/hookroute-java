package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum ConsumeOutcome {
    UNKNOWN,
    DELIVERED,
    FAILED,
    BUSY,
    IGNORED,
    ERROR;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
