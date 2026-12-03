package io.github.cynicismmarco.streamforge.examples.forwarder;

import io.github.cynicismmarco.streamforge.core.util.JsonUtils;

/**
 * Parses and validates the demo event envelope.
 */
public final class EventParser {

    private EventParser() {
    }

    public static ForwardEvent parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Event payload is empty");
        }
        ForwardEvent event = JsonUtils.fromJson(raw, ForwardEvent.class);
        if (event == null) {
            throw new IllegalArgumentException("Event payload is null");
        }
        if (event.id == null || event.id.isBlank()) {
            throw new IllegalArgumentException("Event id is required");
        }
        if (event.type == null || event.type.isBlank()) {
            throw new IllegalArgumentException("Event type is required");
        }
        if (event.timestamp <= 0) {
            event.timestamp = System.currentTimeMillis();
        }
        return event;
    }
}
