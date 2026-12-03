package io.github.cynicismmarco.streamforge.examples.forwarder;

import io.github.cynicismmarco.streamforge.core.JobLauncher;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventForwarderServiceTest {

    @Test
    void registersJobForServiceLoader() {
        assertThat(JobLauncher.availableJobs()).contains("event-forwarder");
    }
}
