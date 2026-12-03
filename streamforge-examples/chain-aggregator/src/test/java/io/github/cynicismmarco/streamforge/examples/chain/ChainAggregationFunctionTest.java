package io.github.cynicismmarco.streamforge.examples.chain;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ChainAggregationFunctionTest {

    private static final List<String> STEPS = List.of("validate", "reserve", "confirm");

    @Test
    void emitsCompletedResultWhenAllStepsArrive() throws Exception {
        try (var harness = harness(60_000L)) {
            harness.processElement(event("c-1", "validate", "SUCCEEDED", 1L), 1L);
            harness.processElement(event("c-1", "reserve", "SUCCEEDED", 2L), 2L);

            assertThat(harness.extractOutputValues()).isEmpty();

            harness.processElement(event("c-1", "confirm", "SUCCEEDED", 3L), 3L);

            assertThat(harness.extractOutputValues()).hasSize(1);
            ChainResult result = harness.extractOutputValues().get(0);
            assertThat(result.status).isEqualTo("COMPLETED");
            assertThat(result.completedSteps).containsExactly("validate", "reserve", "confirm");
        }
    }

    @Test
    void emitsFailedResultWithCompletedSteps() throws Exception {
        try (var harness = harness(60_000L)) {
            harness.processElement(event("c-2", "validate", "SUCCEEDED", 1L), 1L);
            harness.processElement(event("c-2", "reserve", "FAILED", 2L), 2L);

            assertThat(harness.extractOutputValues()).hasSize(1);
            ChainResult result = harness.extractOutputValues().get(0);
            assertThat(result.status).isEqualTo("FAILED");
            assertThat(result.failedStep).isEqualTo("reserve");
            assertThat(result.completedSteps).containsExactly("validate");
        }
    }

    @Test
    void emitsTimeoutThroughSideOutput() throws Exception {
        try (var harness = harness(60_000L)) {
            harness.processElement(event("c-3", "validate", "SUCCEEDED", 1L), 0L);
            assertThat(harness.extractOutputValues()).isEmpty();

            harness.setProcessingTime(60_001L);

            assertThat(harness.extractOutputValues()).isEmpty();
            var timeouts = harness.getSideOutput(ChainAggregationFunction.TIMEOUT);
            assertThat(timeouts).hasSize(1);
            assertThat(timeouts.peek().getValue().status).isEqualTo("TIMEOUT");
        }
    }

    @Test
    void ignoresEventsAfterCompletion() throws Exception {
        try (var harness = harness(60_000L)) {
            harness.processElement(event("c-4", "validate", "SUCCEEDED", 1L), 1L);
            harness.processElement(event("c-4", "reserve", "SUCCEEDED", 2L), 2L);
            harness.processElement(event("c-4", "confirm", "SUCCEEDED", 3L), 3L);
            harness.processElement(event("c-4", "validate", "SUCCEEDED", 4L), 4L);

            assertThat(harness.extractOutputValues()).hasSize(1);
            assertThat(harness.extractOutputValues().get(0).status).isEqualTo("COMPLETED");
        }
    }

    private KeyedOneInputStreamOperatorTestHarness<String, ChainEvent, ChainResult> harness(
            long timeoutMs) throws Exception {
        ChainAggregationFunction function =
                new ChainAggregationFunction(STEPS, timeoutMs, 3_600_000L);
        KeyedProcessOperator<String, ChainEvent, ChainResult> operator =
                new KeyedProcessOperator<>(function);
        var harness = new KeyedOneInputStreamOperatorTestHarness<>(
                operator, event -> event.chainId, Types.STRING);
        harness.open();
        return harness;
    }

    private ChainEvent event(String chainId, String step, String status, long timestamp) {
        ChainEvent event = new ChainEvent();
        event.chainId = chainId;
        event.step = step;
        event.status = status;
        event.timestamp = timestamp;
        return event;
    }
}
