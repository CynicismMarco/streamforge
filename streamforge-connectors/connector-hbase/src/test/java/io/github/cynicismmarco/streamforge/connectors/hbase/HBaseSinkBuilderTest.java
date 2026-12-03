package io.github.cynicismmarco.streamforge.connectors.hbase;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HBaseSinkBuilderTest {

    @Test
    void requiresQuorum() {
        assertThatThrownBy(() -> HBaseSinkBuilder.<String>builder()
                .table("events")
                .columnFamily("data")
                .qualifier("payload")
                .rowKeyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("quorum");
    }

    @Test
    void requiresTable() {
        assertThatThrownBy(() -> HBaseSinkBuilder.<String>builder()
                .quorum("localhost")
                .columnFamily("data")
                .qualifier("payload")
                .rowKeyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("table");
    }

    @Test
    void requiresMappers() {
        assertThatThrownBy(() -> HBaseSinkBuilder.<String>builder()
                .quorum("localhost")
                .table("events")
                .columnFamily("data")
                .qualifier("payload")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("rowKeyMapper");
    }
}
