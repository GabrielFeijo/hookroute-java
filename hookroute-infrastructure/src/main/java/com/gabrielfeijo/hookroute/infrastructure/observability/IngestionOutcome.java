package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum IngestionOutcome {
    ACCEPTED,
    DUPLICATE;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
