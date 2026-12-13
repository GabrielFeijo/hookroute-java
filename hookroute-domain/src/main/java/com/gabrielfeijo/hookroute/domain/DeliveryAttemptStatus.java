package com.gabrielfeijo.hookroute.domain;

public enum DeliveryAttemptStatus {
    PROCESSING("processing"),
    DELIVERED("delivered"),
    FAILED("failed"),
    DEAD_LETTERED("dead_lettered"),
    SUPERSEDED("superseded");

    private final String value;

    DeliveryAttemptStatus(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }

    public static DeliveryAttemptStatus fromValue(String value) {
        for (var status : values()) {
            if (status.value.equals(value)) return status;
        }
        throw new IllegalArgumentException("Unknown delivery attempt status: " + value);
    }
}
