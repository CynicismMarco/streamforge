package io.github.cynicismmarco.streamforge.core;

/**
 * A self-contained streaming job discovered through {@link java.util.ServiceLoader}.
 *
 * <p>Implementations must have a public no-argument constructor and be registered in
 * {@code META-INF/services/io.github.cynicismmarco.streamforge.core.StreamJob}.</p>
 */
public interface StreamJob {

    /**
     * Unique, stable job name used by the launcher.
     */
    String name();

    /**
     * Short human-readable description shown in launcher logs.
     */
    default String description() {
        return "";
    }

    /**
     * Validates required configuration before the execution environment is created.
     * Implementations should fail fast with {@link ConfigurationException}.
     */
    default void validate(JobConfig config) {
    }

    /**
     * Builds and submits the Flink pipeline. Implementations normally call
     * {@code context.environment().execute(...)} before returning.
     */
    void run(JobContext context) throws Exception;
}
