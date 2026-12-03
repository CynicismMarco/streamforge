package io.github.cynicismmarco.streamforge.connectors.kafka;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.util.Locale;
import java.util.Properties;

/**
 * Fluent builder for a Flink {@link KafkaSource}.
 *
 * <pre>{@code
 * KafkaSource<String> source = KafkaSourceBuilder.<String>topic("events.in")
 *         .bootstrapServers("localhost:9092")
 *         .groupId("streamforge-demo")
 *         .startingOffsets("earliest")
 *         .deserializer(new SimpleStringSchema())
 *         .build();
 * }</pre>
 */
public final class KafkaSourceBuilder<T> {

    private final String topic;
    private String bootstrapServers;
    private String groupId;
    private DeserializationSchema<T> deserializer;
    private OffsetsInitializer startingOffsets =
            OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
    private final Properties properties = new Properties();

    private KafkaSourceBuilder(String topic) {
        if (topic == null || topic.isBlank()) {
            throw new ConfigurationException("Kafka source topic must not be blank.");
        }
        this.topic = topic;
    }

    public static <T> KafkaSourceBuilder<T> topic(String topic) {
        return new KafkaSourceBuilder<>(topic);
    }

    public KafkaSourceBuilder<T> bootstrapServers(String value) {
        this.bootstrapServers = value;
        return this;
    }

    public KafkaSourceBuilder<T> groupId(String value) {
        this.groupId = value;
        return this;
    }

    public KafkaSourceBuilder<T> deserializer(DeserializationSchema<T> value) {
        this.deserializer = value;
        return this;
    }

    /**
     * Accepts {@code earliest}, {@code latest} or {@code committed}.
     */
    public KafkaSourceBuilder<T> startingOffsets(String value) {
        if (value == null || value.isBlank()) {
            return this;
        }
        switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "earliest" -> this.startingOffsets = OffsetsInitializer.earliest();
            case "latest" -> this.startingOffsets = OffsetsInitializer.latest();
            case "committed" -> this.startingOffsets =
                    OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            default -> throw new ConfigurationException(
                    "Unsupported Kafka starting offset '" + value + "'. Use earliest, latest or committed.");
        }
        return this;
    }

    public KafkaSourceBuilder<T> property(String key, String value) {
        properties.setProperty(key, value);
        return this;
    }

    public KafkaSource<T> build() {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new ConfigurationException("Kafka bootstrapServers is required.");
        }
        if (groupId == null || groupId.isBlank()) {
            throw new ConfigurationException("Kafka consumer groupId is required.");
        }
        if (deserializer == null) {
            throw new ConfigurationException("Kafka deserializer is required.");
        }
        return KafkaSource.<T>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(startingOffsets)
                .setValueOnlyDeserializer(deserializer)
                .setProperties(properties)
                .build();
    }
}
