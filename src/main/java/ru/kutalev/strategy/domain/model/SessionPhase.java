package ru.kutalev.strategy.domain.model;

import java.util.Locale;

public enum SessionPhase {
    OUTSIDE_MAIN_SESSION,
    MAIN_SESSION_WARMUP,
    MAIN_SESSION,
    FLATTEN;

    public static SessionPhase fromRaw(String raw) {
        if (raw == null || raw.isBlank()) {
            // Backward compatibility for historical messages without sessionPhase (Chapter 7).
            return MAIN_SESSION;
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "MAIN_SESSION" -> MAIN_SESSION;
            case "MAIN_SESSION_WARMUP" -> MAIN_SESSION_WARMUP;
            case "FLATTEN" -> FLATTEN;
            case "OUTSIDE_MAIN_SESSION" -> OUTSIDE_MAIN_SESSION;
            default -> OUTSIDE_MAIN_SESSION;
        };
    }

    public boolean allowsNewEntries() {
        return this == MAIN_SESSION;
    }

    public boolean requiresFlatten() {
        return this == FLATTEN || this == OUTSIDE_MAIN_SESSION;
    }
}
