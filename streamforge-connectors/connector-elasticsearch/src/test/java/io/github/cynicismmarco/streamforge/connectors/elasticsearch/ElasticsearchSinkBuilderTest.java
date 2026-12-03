package io.github.cynicismmarco.streamforge.connectors.elasticsearch;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ElasticsearchSinkBuilderTest {

    @Test
    void requiresUrls() {
        assertThatThrownBy(() -> ElasticsearchSinkBuilder.<String>builder()
                .index("events")
                .idMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("urls");
    }

    @Test
    void requiresIndex() {
        assertThatThrownBy(() -> ElasticsearchSinkBuilder.<String>builder()
                .urls("http://localhost:9200")
                .idMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("index");
    }

    @Test
    void requiresIdMapper() {
        assertThatThrownBy(() -> ElasticsearchSinkBuilder.<String>builder()
                .urls("http://localhost:9200")
                .index("events")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("idMapper");
    }
}
