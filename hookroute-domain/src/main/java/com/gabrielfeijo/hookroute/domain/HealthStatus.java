package com.gabrielfeijo.hookroute.domain;

public enum HealthStatus {
    OK("ok"),
    DEGRADED("degraded"),
    UP("up"),
    DOWN("down");

    private final String value;

    HealthStatus(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }
}
