package io.github.cynicismmarco.streamforge.examples.forwarder;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventParserTest {

    @Test
    void parsesValidEvent() {
        ForwardEvent event = EventParser.parse(
                "{\"id\":\"e-1\",\"type\":\"created\",\"payload\":\"{}\",\"timestamp\":100}");

        assertThat(event.id).isEqualTo("e-1");
        assertThat(event.type).isEqualTo("created");
        assertThat(event.timestamp).isEqualTo(100L);
    }

    @Test
    void fillsMissingTimestamp() {
        ForwardEvent event = EventParser.parse("{\"id\":\"e-2\",\"type\":\"updated\"}");

        assertThat(event.timestamp).isPositive();
    }

    @Test
    void rejectsMissingIdentifier() {
        assertThatThrownBy(() -> EventParser.parse("{\"type\":\"created\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("id");
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> EventParser.parse("{broken"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Invalid JSON");
    }
}
