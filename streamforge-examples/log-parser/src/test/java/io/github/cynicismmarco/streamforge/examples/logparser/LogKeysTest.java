package io.github.cynicismmarco.streamforge.examples.logparser;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LogKeysTest {

    @Test
    void prefersTraceId() {
        LogRecord record = record("payment", "failed", "trace-9");

        assertThat(LogKeys.dedupKey(record)).isEqualTo("trace-9");
    }

    @Test
    void fallsBackToLoggerAndMessage() {
        LogRecord first = record("payment", "failed", null);
        LogRecord second = record("payment", "failed", " ");
        LogRecord other = record("payment", "timeout", null);

        assertThat(LogKeys.dedupKey(first)).isEqualTo(LogKeys.dedupKey(second));
        assertThat(LogKeys.dedupKey(first)).isNotEqualTo(LogKeys.dedupKey(other));
    }

    @Test
    void buildsStableRedisKey() {
        LogRecord record = record("payment", "failed", "trace-9");
        record.timestamp = 42L;

        assertThat(LogKeys.redisKey("log:", record)).isEqualTo("log:trace-9:42");
    }

    private LogRecord record(String logger, String message, String traceId) {
        LogRecord record = new LogRecord();
        record.logger = logger;
        record.message = message;
        record.traceId = traceId;
        return record;
    }
}
