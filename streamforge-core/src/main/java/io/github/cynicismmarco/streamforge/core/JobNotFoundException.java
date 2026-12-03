package io.github.cynicismmarco.streamforge.core;

import java.util.List;

/**
 * Raised when no {@link StreamJob} matches the requested job name.
 */
public class JobNotFoundException extends StreamForgeException {

    public JobNotFoundException(String jobName, List<String> availableJobs) {
        super("Job '" + jobName + "' not found. Available jobs: " + availableJobs);
    }
}
