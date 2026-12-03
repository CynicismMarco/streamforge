package io.github.cynicismmarco.streamforge.core;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Objects;

/**
 * Execution context handed to a {@link StreamJob}.
 */
public final class JobContext {

    private final JobConfig config;
    private final StreamExecutionEnvironment environment;

    private JobContext(JobConfig config, StreamExecutionEnvironment environment) {
        this.config = config;
        this.environment = environment;
    }

    /**
     * Creates a context backed by Flink's default environment for the current runtime.
     */
    public static JobContext create(JobConfig config) {
        return of(config, StreamExecutionEnvironment.getExecutionEnvironment());
    }

    /**
     * Creates a context with an explicit environment, useful for tests and embedded runtimes.
     */
    public static JobContext of(JobConfig config, StreamExecutionEnvironment environment) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(environment, "environment");
        environment.getConfig().setGlobalJobParameters(config.toParameterTool());
        return new JobContext(config, environment);
    }

    public JobConfig config() {
        return config;
    }

    public StreamExecutionEnvironment environment() {
        return environment;
    }
}
