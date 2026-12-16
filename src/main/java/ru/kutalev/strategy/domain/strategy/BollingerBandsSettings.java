package ru.kutalev.strategy.domain.strategy;

import java.math.BigDecimal;
import java.util.Objects;

public record BollingerBandsSettings(
        int windowSize,
        BigDecimal stdDevMultiplier,
        int orderQuantityLots,
        BigDecimal minBandwidthRatio
) {
    public static final int DEFAULT_WINDOW_SIZE = 20;
    public static final BigDecimal DEFAULT_STD_DEV_MULTIPLIER = new BigDecimal("2.0");
    public static final int DEFAULT_ORDER_QUANTITY_LOTS = 1;
    public static final BigDecimal DEFAULT_MIN_BANDWIDTH_RATIO = new BigDecimal("0.0005");

    public BollingerBandsSettings {
        if (windowSize < 2) {
            throw new IllegalArgumentException("windowSize must be >= 2");
        }
        Objects.requireNonNull(stdDevMultiplier, "stdDevMultiplier must not be null");
        if (stdDevMultiplier.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("stdDevMultiplier must be positive");
        }
        if (orderQuantityLots < 1) {
            throw new IllegalArgumentException("orderQuantityLots must be >= 1");
        }
        Objects.requireNonNull(minBandwidthRatio, "minBandwidthRatio must not be null");
        if (minBandwidthRatio.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("minBandwidthRatio must not be negative");
        }
    }

    public static BollingerBandsSettings defaults() {
        return new BollingerBandsSettings(
                DEFAULT_WINDOW_SIZE,
                DEFAULT_STD_DEV_MULTIPLIER,
                DEFAULT_ORDER_QUANTITY_LOTS,
                DEFAULT_MIN_BANDWIDTH_RATIO
        );
    }
}
