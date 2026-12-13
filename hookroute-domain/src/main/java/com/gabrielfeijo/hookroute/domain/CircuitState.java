package com.gabrielfeijo.hookroute.domain;

public enum CircuitState {
    CLOSED("closed", 0),
    HALF_OPEN("half_open", 1),
    OPEN("open", 2);

    private final String value;
    private final int gaugeValue;

    CircuitState(String value, int gaugeValue) {
        this.value = value;
        this.gaugeValue = gaugeValue;
    }

    public String value() {
        return value;
    }

    public int gaugeValue() {
        return gaugeValue;
    }
}
