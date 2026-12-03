package io.github.cynicismmarco.streamforge.examples.logparser;

/**
 * Stable key derivation for deduplication and Redis storage.
 */
public final class LogKeys {

    private LogKeys() {
    }

    public static String dedupKey(LogRecord record) {
        if (record.traceId != null && !record.traceId.isBlank()) {
            return record.traceId;
        }
        String logger = record.logger == null || record.logger.isBlank() ? "unknown" : record.logger;
        String message = record.message == null ? "" : record.message;
        return logger + ':' + Integer.toHexString(message.hashCode());
    }

    public static String redisKey(String prefix, LogRecord record) {
        return prefix + dedupKey(record) + ':' + record.timestamp;
    }
}
