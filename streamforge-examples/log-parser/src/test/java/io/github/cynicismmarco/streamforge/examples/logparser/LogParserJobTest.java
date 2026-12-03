package io.github.cynicismmarco.streamforge.examples.logparser;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import io.github.cynicismmarco.streamforge.core.JobConfig;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LogParserJobTest {

    private final LogParserJob job = new LogParserJob();

    @Test
    void acceptsKafkaSinkConfiguration() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "logs",
                "kafka.input.group", "group",
                "kafka.output.topic", "errors",
                "sink.type", "kafka");

        assertThatCode(() -> job.validate(JobConfig.of(values)))
                .doesNotThrowAnyException();
    }

    @Test
    void acceptsConsoleSinkConfiguration() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "logs",
                "kafka.input.group", "group",
                "sink.type", "log");

        assertThatCode(() -> job.validate(JobConfig.of(values)))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMissingOutputTopicForKafkaSink() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "logs",
                "kafka.input.group", "group",
                "sink.type", "kafka");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("kafka.output.topic");
    }

    @Test
    void rejectsUnsupportedSinkType() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "logs",
                "kafka.input.group", "group",
                "sink.type", "elasticsearch");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Unsupported sink.type");
    }
}
