package io.github.cynicismmarco.streamforge.core.util;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.cynicismmarco.streamforge.core.StreamForgeException;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonUtilsTest {

    @Test
    void roundTripsJson() {
        String json = JsonUtils.toJson(Map.of("name", "streamforge", "enabled", true));

        JsonNode node = JsonUtils.readTree(json);

        assertThat(node.get("name").asText()).isEqualTo("streamforge");
        assertThat(node.get("enabled").asBoolean()).isTrue();
    }

    @Test
    void rejectsInvalidJson() {
        assertThatThrownBy(() -> JsonUtils.fromJson("{not-json}", Map.class))
                .isInstanceOf(StreamForgeException.class)
                .hasMessageContaining("Invalid JSON");
    }
}
