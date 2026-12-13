package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum DeliveryOutcome {
    DELIVERED,
    RETRY_SCHEDULED,
    DEAD_LETTERED,
    SUPERSEDED;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
