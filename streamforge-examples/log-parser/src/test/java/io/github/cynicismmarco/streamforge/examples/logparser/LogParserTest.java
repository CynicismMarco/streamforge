package io.github.cynicismmarco.streamforge.examples.logparser;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LogParserTest {

    @Test
    void parsesStructuredLogAndNormalizesLevel() {
        LogRecord record = LogParser.parse(
                "{\"timestamp\":100,\"level\":\"error\",\"logger\":\"demo\","
                        + "\"message\":\"boom\",\"traceId\":\"t-1\"}");

        assertThat(record.level).isEqualTo("ERROR");
        assertThat(record.message).isEqualTo("boom");
        assertThat(record.traceId).isEqualTo("t-1");
        assertThat(record.timestamp).isEqualTo(100L);
    }

    @Test
    void defaultsToInfoWhenLevelIsMissing() {
        LogRecord record = LogParser.parse("{\"message\":\"hello\"}");

        assertThat(record.level).isEqualTo("INFO");
        assertThat(record.timestamp).isPositive();
    }

    @Test
    void rejectsLogWithoutMessage() {
        assertThatThrownBy(() -> LogParser.parse("{\"level\":\"ERROR\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("message");
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> LogParser.parse("{broken"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Invalid JSON");
    }
}
