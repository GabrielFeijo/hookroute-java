package com.gabrielfeijo.hookroute.domain;

import java.util.Locale;

public enum EgressMode {
    SIMULATED,
    REAL;

    public String value() {
        return name().toLowerCase(Locale.ROOT);
    }
}
