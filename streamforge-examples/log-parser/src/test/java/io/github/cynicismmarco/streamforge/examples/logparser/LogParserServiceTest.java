package io.github.cynicismmarco.streamforge.examples.logparser;

import io.github.cynicismmarco.streamforge.core.JobLauncher;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LogParserServiceTest {

    @Test
    void registersJobForServiceLoader() {
        assertThat(JobLauncher.availableJobs()).contains("log-parser");
    }
}
