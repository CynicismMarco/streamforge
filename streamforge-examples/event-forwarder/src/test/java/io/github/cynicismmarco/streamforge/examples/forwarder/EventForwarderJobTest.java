package io.github.cynicismmarco.streamforge.examples.forwarder;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import io.github.cynicismmarco.streamforge.core.JobConfig;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventForwarderJobTest {

    private final EventForwarderJob job = new EventForwarderJob();

    @Test
    void acceptsKafkaSinkConfiguration() {
        assertThatCode(() -> job.validate(config("kafka")))
                .doesNotThrowAnyException();
    }

    @Test
    void acceptsRedisSinkConfiguration() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "events.in",
                "kafka.input.group", "group",
                "sink.type", "redis",
                "redis.host", "localhost");

        assertThatCode(() -> job.validate(JobConfig.of(values)))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMissingOutputTopicForKafkaSink() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "events.in",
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
                "kafka.input.topic", "events.in",
                "kafka.input.group", "group",
                "sink.type", "s3");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Unsupported sink.type");
    }

    private JobConfig config(String sinkType) {
        return JobConfig.of(Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "events.in",
                "kafka.input.group", "group",
                "kafka.output.topic", "events.out",
                "sink.type", sinkType));
    }
}
