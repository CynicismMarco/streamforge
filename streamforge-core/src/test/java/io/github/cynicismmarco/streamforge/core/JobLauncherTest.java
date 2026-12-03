package io.github.cynicismmarco.streamforge.core;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobLauncherTest {

    @Test
    void discoversJobsRegisteredThroughServiceLoader() {
        assertThat(JobLauncher.availableJobs()).contains("test-job");
    }

    @Test
    void findsJobNameCaseInsensitively() {
        StreamJob job = JobLauncher.findJob("TEST-JOB");

        assertThat(job).isInstanceOf(TestJob.class);
    }

    @Test
    void reportsAvailableJobsForUnknownName() {
        assertThatThrownBy(() -> JobLauncher.findJob("missing-job"))
                .isInstanceOf(JobNotFoundException.class)
                .hasMessageContaining("test-job");
    }
}
