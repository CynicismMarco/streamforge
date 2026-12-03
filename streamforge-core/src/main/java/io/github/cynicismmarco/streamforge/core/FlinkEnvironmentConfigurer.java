package io.github.cynicismmarco.streamforge.core;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Applies common Flink runtime settings from a {@link JobConfig}.
 *
 * <p>Supported keys:</p>
 * <ul>
 *   <li>{@code flink.parallelism}</li>
 *   <li>{@code flink.checkpoint.interval.ms} (legacy alias: {@code checkpoint.interval.ms})</li>
 *   <li>{@code flink.checkpoint.mode}: exactly-once or at-least-once</li>
 *   <li>{@code flink.checkpoint.timeout.ms}</li>
 *   <li>{@code flink.checkpoint.min-pause.ms}</li>
 *   <li>{@code flink.checkpoint.max-concurrent}</li>
 *   <li>{@code flink.checkpoint.storage}</li>
 *   <li>{@code flink.checkpoint.externalized}: none, retain-on-cancellation,
 *       delete-on-cancellation</li>
 *   <li>{@code flink.restart.fixed-delay.count} and
 *       {@code flink.restart.fixed-delay.interval.ms}</li>
 * </ul>
 */
public final class FlinkEnvironmentConfigurer {

    private FlinkEnvironmentConfigurer() {
    }

    public static void configure(StreamExecutionEnvironment environment, JobConfig config) {
        configureParallelism(environment, config);
        configureCheckpointing(environment, config);
        configureRestartStrategy(environment, config);
    }

    private static void configureParallelism(StreamExecutionEnvironment environment,
                                             JobConfig config) {
        int parallelism = config.getInt("flink.parallelism", -1);
        if (parallelism > 0) {
            environment.setParallelism(parallelism);
        } else if (config.contains("flink.parallelism")) {
            throw new ConfigurationException("flink.parallelism must be greater than zero.");
        }
    }

    private static void configureCheckpointing(StreamExecutionEnvironment environment,
                                               JobConfig config) {
        long interval = config.contains("flink.checkpoint.interval.ms")
                ? config.getLong("flink.checkpoint.interval.ms", 0L)
                : config.getLong("checkpoint.interval.ms", 0L);
        if (interval <= 0) {
            return;
        }

        CheckpointingMode mode = parseCheckpointingMode(
                config.getOrDefault("flink.checkpoint.mode", "exactly-once"));
        environment.enableCheckpointing(interval, mode);

        CheckpointConfig checkpointConfig = environment.getCheckpointConfig();
        long timeout = config.getLong("flink.checkpoint.timeout.ms", 60_000L);
        long minPause = config.getLong("flink.checkpoint.min-pause.ms", 5_000L);
        int maxConcurrent = config.getInt("flink.checkpoint.max-concurrent", 1);
        if (timeout <= 0) {
            throw new ConfigurationException(
                    "flink.checkpoint.timeout.ms must be greater than zero.");
        }
        if (minPause < 0) {
            throw new ConfigurationException(
                    "flink.checkpoint.min-pause.ms must not be negative.");
        }
        if (maxConcurrent <= 0) {
            throw new ConfigurationException(
                    "flink.checkpoint.max-concurrent must be greater than zero.");
        }
        checkpointConfig.setCheckpointTimeout(timeout);
        checkpointConfig.setMinPauseBetweenCheckpoints(minPause);
        checkpointConfig.setMaxConcurrentCheckpoints(maxConcurrent);

        String storage = config.get("flink.checkpoint.storage");
        if (storage != null && !storage.isBlank()) {
            checkpointConfig.setCheckpointStorage(storage.trim());
        }

        String externalized = config.getOrDefault("flink.checkpoint.externalized", "none");
        switch (JobConfig.normalize(externalized)) {
            case "none", "off", "false" -> {
                // leave externalized checkpoints disabled
            }
            case "retain-on-cancellation" -> checkpointConfig.setExternalizedCheckpointCleanup(
                    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
            case "delete-on-cancellation" -> checkpointConfig.setExternalizedCheckpointCleanup(
                    CheckpointConfig.ExternalizedCheckpointCleanup.DELETE_ON_CANCELLATION);
            default -> throw new ConfigurationException(
                    "Unsupported flink.checkpoint.externalized value: " + externalized);
        }
    }

    private static void configureRestartStrategy(StreamExecutionEnvironment environment,
                                                 JobConfig config) {
        int restartCount = config.getInt("flink.restart.fixed-delay.count", -1);
        if (restartCount < 0) {
            return;
        }
        long restartInterval = config.getLong(
                "flink.restart.fixed-delay.interval.ms", 10_000L);
        if (restartInterval <= 0) {
            throw new ConfigurationException(
                    "flink.restart.fixed-delay.interval.ms must be greater than zero.");
        }
        environment.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(restartCount, restartInterval));
    }

    private static CheckpointingMode parseCheckpointingMode(String value) {
        return switch (JobConfig.normalize(value)) {
            case "exactly-once", "exactly_once", "exactlyonce" -> CheckpointingMode.EXACTLY_ONCE;
            case "at-least-once", "at_least_once", "atleastonce" ->
                    CheckpointingMode.AT_LEAST_ONCE;
            default -> throw new ConfigurationException(
                    "Unsupported flink.checkpoint.mode value: " + value);
        };
    }
}
