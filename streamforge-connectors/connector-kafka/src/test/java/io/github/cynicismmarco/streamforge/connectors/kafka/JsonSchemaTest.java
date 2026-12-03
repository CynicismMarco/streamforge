package io.github.cynicismmarco.streamforge.connectors.kafka;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonSchemaTest {

    @Test
    void serializesAndDeserializesPojo() throws Exception {
        Sample sample = new Sample();
        sample.name = "streamforge";
        sample.count = 3;

        byte[] payload = new JsonSerializationSchema<Sample>().serialize(sample);
        Sample parsed = new JsonDeserializationSchema<>(Sample.class).deserialize(payload);

        assertThat(new String(payload, StandardCharsets.UTF_8)).contains("\"streamforge\"");
        assertThat(parsed.name).isEqualTo("streamforge");
        assertThat(parsed.count).isEqualTo(3);
    }

    @Test
    void rejectsInvalidJson() {
        assertThatThrownBy(() -> new JsonDeserializationSchema<>(Sample.class)
                .deserialize("{broken".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IOException.class);
    }

    @Test
    void sourceBuilderFailsFastOnMissingBootstrapServers() {
        assertThatThrownBy(() -> KafkaSourceBuilder.<String>topic("events")
                .groupId("group")
                .deserializer(new SimpleStringSchema())
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("bootstrapServers");
    }

    @Test
    void exactlyOnceSinkRequiresTransactionalPrefix() {
        assertThatThrownBy(() -> KafkaSinkBuilder.<String>topic("events.out")
                .bootstrapServers("localhost:9092")
                .serializer(new SimpleStringSchema())
                .deliveryGuarantee("exactly-once")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("transactionalIdPrefix");
    }

    @Test
    void rejectsUnknownDeliveryGuarantee() {
        assertThatThrownBy(() -> KafkaSinkBuilder.<String>topic("events.out")
                .bootstrapServers("localhost:9092")
                .serializer(new SimpleStringSchema())
                .deliveryGuarantee("sometimes")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("delivery guarantee");
    }

    public static class Sample {
        public String name;
        public int count;
    }
}
