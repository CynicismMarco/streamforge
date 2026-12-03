package io.github.cynicismmarco.streamforge.examples.chain;

import io.github.cynicismmarco.streamforge.core.JobLauncher;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ChainAggregatorServiceTest {

    @Test
    void registersJobForServiceLoader() {
        assertThat(JobLauncher.availableJobs()).contains("chain-aggregator");
    }
}
