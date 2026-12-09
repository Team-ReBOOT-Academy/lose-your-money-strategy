package ru.kutalev.strategy.domain.model;

import java.util.Objects;

public class StrategyState {

    private final InstrumentKey key;
    private Long lastSequenceNumber;

    public StrategyState(InstrumentKey key) {
        this.key = Objects.requireNonNull(key, "InstrumentKey must not be null");
    }

    public DataQuality evaluateOrderAndAdvance(long sequenceNumber) {
        if (lastSequenceNumber == null) {
            lastSequenceNumber = sequenceNumber;
            return DataQuality.OK;
        }
        if (sequenceNumber <= lastSequenceNumber) {
            return DataQuality.DEGRADED;
        }
        lastSequenceNumber = sequenceNumber;
        return DataQuality.OK;
    }

    public InstrumentKey getKey() {
        return key;
    }

    public Long getLastSequenceNumber() {
        return lastSequenceNumber;
    }
}
