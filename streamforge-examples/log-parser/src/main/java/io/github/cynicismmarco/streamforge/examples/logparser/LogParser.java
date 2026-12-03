package io.github.cynicismmarco.streamforge.examples.logparser;

import io.github.cynicismmarco.streamforge.core.util.JsonUtils;

import java.util.Locale;

/**
 * Parses a JSON log line and applies minimal normalization.
 */
public final class LogParser {

    private LogParser() {
    }

    public static LogRecord parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Log payload is empty");
        }
        LogRecord record = JsonUtils.fromJson(raw, LogRecord.class);
        if (record == null) {
            throw new IllegalArgumentException("Log payload is null");
        }
        if (record.message == null || record.message.isBlank()) {
            throw new IllegalArgumentException("Log message is required");
        }
        if (record.level == null || record.level.isBlank()) {
            record.level = "INFO";
        } else {
            record.level = record.level.trim().toUpperCase(Locale.ROOT);
        }
        if (record.timestamp <= 0) {
            record.timestamp = System.currentTimeMillis();
        }
        return record;
    }
}
