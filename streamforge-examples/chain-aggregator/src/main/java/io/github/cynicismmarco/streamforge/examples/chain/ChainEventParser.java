package io.github.cynicismmarco.streamforge.examples.chain;

import io.github.cynicismmarco.streamforge.core.util.JsonUtils;

import java.util.Locale;

/**
 * Parses and normalizes chain step events.
 */
public final class ChainEventParser {

    private ChainEventParser() {
    }

    public static ChainEvent parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Chain event payload is empty");
        }
        ChainEvent event = JsonUtils.fromJson(raw, ChainEvent.class);
        if (event == null) {
            throw new IllegalArgumentException("Chain event payload is null");
        }
        if (event.chainId == null || event.chainId.isBlank()) {
            throw new IllegalArgumentException("Chain id is required");
        }
        if (event.step == null || event.step.isBlank()) {
            throw new IllegalArgumentException("Chain step is required");
        }
        event.status = normalizeStatus(event.status);
        if (event.timestamp <= 0) {
            event.timestamp = System.currentTimeMillis();
        }
        return event;
    }

    private static String normalizeStatus(String status) {
        if (status == null || status.isBlank()) {
            return "SUCCEEDED";
        }
        return switch (status.trim().toUpperCase(Locale.ROOT)) {
            case "OK", "SUCCESS", "SUCCEEDED", "DONE" -> "SUCCEEDED";
            case "FAILED", "ERROR" -> "FAILED";
            default -> throw new IllegalArgumentException("Unsupported chain status: " + status);
        };
    }
}
