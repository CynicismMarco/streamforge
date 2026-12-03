package io.github.cynicismmarco.streamforge.core;

import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlinkEnvironmentConfigurerTest {

    @Test
    void appliesParallelismAndCheckpointSettings() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        JobConfig config = JobConfig.of(Map.of(
                "flink.parallelism", "2",
                "flink.checkpoint.interval.ms", "30000",
                "flink.checkpoint.mode", "at-least-once",
                "flink.checkpoint.timeout.ms", "120000",
                "flink.checkpoint.min-pause.ms", "1000",
                "flink.checkpoint.max-concurrent", "2"));

        FlinkEnvironmentConfigurer.configure(environment, config);

        CheckpointConfig checkpointConfig = environment.getCheckpointConfig();
        assertThat(environment.getParallelism()).isEqualTo(2);
        assertThat(checkpointConfig.isCheckpointingEnabled()).isTrue();
        assertThat(checkpointConfig.getCheckpointInterval()).isEqualTo(30_000L);
        assertThat(checkpointConfig.getCheckpointingMode())
                .isEqualTo(CheckpointingMode.AT_LEAST_ONCE);
        assertThat(checkpointConfig.getCheckpointTimeout()).isEqualTo(120_000L);
        assertThat(checkpointConfig.getMinPauseBetweenCheckpoints()).isEqualTo(1_000L);
        assertThat(checkpointConfig.getMaxConcurrentCheckpoints()).isEqualTo(2);
    }

    @Test
    void supportsLegacyCheckpointIntervalKey() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();

        FlinkEnvironmentConfigurer.configure(environment,
                JobConfig.of(Map.of("checkpoint.interval.ms", "15000")));

        assertThat(environment.getCheckpointConfig().getCheckpointInterval())
                .isEqualTo(15_000L);
    }

    @Test
    void leavesCheckpointingDisabledWhenNoIntervalIsConfigured() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();

        FlinkEnvironmentConfigurer.configure(environment, JobConfig.of(Map.of()));

        assertThat(environment.getCheckpointConfig().isCheckpointingEnabled()).isFalse();
    }

    @Test
    void rejectsUnknownCheckpointMode() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        JobConfig config = JobConfig.of(Map.of(
                "flink.checkpoint.interval.ms", "30000",
                "flink.checkpoint.mode", "sometimes"));

        assertThatThrownBy(() -> FlinkEnvironmentConfigurer.configure(environment, config))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("flink.checkpoint.mode");
    }

    @Test
    void rejectsNonPositiveParallelism() {
        assertThatThrownBy(() -> FlinkEnvironmentConfigurer.configure(
                StreamExecutionEnvironment.getExecutionEnvironment(),
                JobConfig.of(Map.of("flink.parallelism", "0"))))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("flink.parallelism");
    }

    @Test
    void appliesRestartStrategyAndExternalizedCheckpoints() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        JobConfig config = JobConfig.of(Map.of(
                "flink.checkpoint.interval.ms", "30000",
                "flink.checkpoint.externalized", "retain-on-cancellation",
                "flink.restart.fixed-delay.count", "3",
                "flink.restart.fixed-delay.interval.ms", "5000"));

        FlinkEnvironmentConfigurer.configure(environment, config);

        assertThat(environment.getCheckpointConfig().getExternalizedCheckpointCleanup())
                .isEqualTo(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        assertThat(environment.getConfig().getRestartStrategy().toString())
                .contains("fixed delay")
                .contains("3 restart attempts");
    }
}
