package io.github.cynicismmarco.streamforge.examples.chain;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import io.github.cynicismmarco.streamforge.core.JobConfig;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChainAggregatorJobTest {

    private final ChainAggregatorJob job = new ChainAggregatorJob();

    @Test
    void acceptsKafkaSinkConfiguration() {
        assertThatCode(() -> job.validate(config("kafka")))
                .doesNotThrowAnyException();
    }

    @Test
    void acceptsConsoleSinkConfiguration() {
        assertThatCode(() -> job.validate(config("log")))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMissingExpectedSteps() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "chains",
                "kafka.input.group", "group",
                "kafka.output.topic", "results",
                "sink.type", "kafka");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("chain.expected-steps");
    }

    @Test
    void rejectsNonPositiveTimeout() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "chains",
                "kafka.input.group", "group",
                "kafka.output.topic", "results",
                "chain.expected-steps", "a,b",
                "chain.timeout.ms", "0",
                "sink.type", "kafka");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("chain.timeout.ms");
    }

    @Test
    void rejectsMissingOutputTopicForKafkaSink() {
        Map<String, String> values = Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "chains",
                "kafka.input.group", "group",
                "chain.expected-steps", "a,b",
                "sink.type", "kafka");

        assertThatThrownBy(() -> job.validate(JobConfig.of(values)))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("kafka.output.topic");
    }

    private JobConfig config(String sinkType) {
        return JobConfig.of(Map.of(
                "kafka.bootstrap.servers", "localhost:9092",
                "kafka.input.topic", "chains",
                "kafka.input.group", "group",
                "kafka.output.topic", "results",
                "chain.expected-steps", "validate,reserve,confirm",
                "sink.type", sinkType));
    }
}
