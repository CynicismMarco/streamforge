package io.github.cynicismmarco.streamforge.examples.chain;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChainEventParserTest {

    @Test
    void parsesEventAndDefaultsStatus() {
        ChainEvent event = ChainEventParser.parse(
                "{\"chainId\":\"c-1\",\"step\":\"validate\",\"timestamp\":10}");

        assertThat(event.chainId).isEqualTo("c-1");
        assertThat(event.step).isEqualTo("validate");
        assertThat(event.status).isEqualTo("SUCCEEDED");
        assertThat(event.timestamp).isEqualTo(10L);
    }

    @Test
    void normalizesStatusAliases() {
        assertThat(ChainEventParser.parse(
                "{\"chainId\":\"c-1\",\"step\":\"validate\",\"status\":\"ok\"}").status)
                .isEqualTo("SUCCEEDED");
        assertThat(ChainEventParser.parse(
                "{\"chainId\":\"c-1\",\"step\":\"validate\",\"status\":\"error\"}").status)
                .isEqualTo("FAILED");
    }

    @Test
    void rejectsMissingChainId() {
        assertThatThrownBy(() -> ChainEventParser.parse("{\"step\":\"validate\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Chain id");
    }

    @Test
    void rejectsMissingStep() {
        assertThatThrownBy(() -> ChainEventParser.parse("{\"chainId\":\"c-1\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("step");
    }

    @Test
    void rejectsUnknownStatus() {
        assertThatThrownBy(() -> ChainEventParser.parse(
                "{\"chainId\":\"c-1\",\"step\":\"validate\",\"status\":\"maybe\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported chain status");
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> ChainEventParser.parse("{broken"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Invalid JSON");
    }
}
