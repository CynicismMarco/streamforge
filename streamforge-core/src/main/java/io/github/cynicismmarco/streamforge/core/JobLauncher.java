package io.github.cynicismmarco.streamforge.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/**
 * Entry point for running a StreamForge job by name.
 *
 * <pre>
 * java -cp streamforge-job.jar io.github.cynicismmarco.streamforge.core.JobLauncher \
 *      --job event-forwarder --env prod
 * </pre>
 */
public final class JobLauncher {

    private static final Logger LOG = LoggerFactory.getLogger(JobLauncher.class);

    private JobLauncher() {
    }

    public static void main(String[] args) {
        int exitCode = execute(args);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    /**
     * Runs a job and returns a process exit code: 0 success, 1 execution failure,
     * 2 configuration failure.
     */
    public static int execute(String[] args) {
        try {
            JobConfig config = JobConfig.load(args);
            String jobName = config.getRequired(JobConfig.JOB_KEY);
            StreamJob job = findJob(jobName);
            job.validate(config);
            LOG.info("Starting StreamForge job '{}'{} (env={})",
                    job.name(),
                    job.description().isBlank() ? "" : " - " + job.description(),
                    config.getEnvironment());
            job.run(JobContext.create(config));
            return 0;
        } catch (ConfigurationException e) {
            LOG.error("Configuration error: {}", e.getMessage());
            return 2;
        } catch (Exception e) {
            LOG.error("Job execution failed", e);
            return 1;
        }
    }

    /**
     * Finds a job by name, case-insensitively.
     */
    public static StreamJob findJob(String name) {
        return discoverJobs().stream()
                .filter(job -> job.name().equalsIgnoreCase(name))
                .findFirst()
                .orElseThrow(() -> new JobNotFoundException(name, availableJobs()));
    }

    /**
     * Discovers all jobs registered through {@link ServiceLoader}, sorted by name.
     */
    public static List<StreamJob> discoverJobs() {
        List<StreamJob> jobs = new ArrayList<>();
        try {
            ServiceLoader.load(StreamJob.class).forEach(jobs::add);
        } catch (ServiceConfigurationError e) {
            throw new StreamForgeException(
                    "Failed to discover StreamJob implementations. "
                            + "Make sure the Flink runtime is on the classpath.", e);
        }
        jobs.sort(Comparator.comparing(StreamJob::name));
        return jobs;
    }

    public static List<String> availableJobs() {
        return discoverJobs().stream().map(StreamJob::name).sorted().toList();
    }
}
