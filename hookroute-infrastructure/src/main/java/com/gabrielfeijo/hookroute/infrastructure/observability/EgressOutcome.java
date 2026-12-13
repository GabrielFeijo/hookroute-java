package com.gabrielfeijo.hookroute.infrastructure.observability;

import java.util.Locale;

public enum EgressOutcome {
    UNKNOWN,
    SUCCESS,
    FAILURE,
    CIRCUIT_OPEN;

    public String tag() {
        return name().toLowerCase(Locale.ROOT);
    }
}
