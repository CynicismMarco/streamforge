package io.github.cynicismmarco.streamforge.connectors.kafka;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;

import java.util.Locale;
import java.util.Properties;

/**
 * Fluent builder for a Flink {@link KafkaSink}.
 */
public final class KafkaSinkBuilder<T> {

    private final String topic;
    private String bootstrapServers;
    private SerializationSchema<T> serializer;
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;
    private String transactionalIdPrefix;
    private final Properties properties = new Properties();

    private KafkaSinkBuilder(String topic) {
        if (topic == null || topic.isBlank()) {
            throw new ConfigurationException("Kafka sink topic must not be blank.");
        }
        this.topic = topic;
    }

    public static <T> KafkaSinkBuilder<T> topic(String topic) {
        return new KafkaSinkBuilder<>(topic);
    }

    public KafkaSinkBuilder<T> bootstrapServers(String value) {
        this.bootstrapServers = value;
        return this;
    }

    public KafkaSinkBuilder<T> serializer(SerializationSchema<T> value) {
        this.serializer = value;
        return this;
    }

    /**
     * Accepts {@code none}, {@code at-least-once} or {@code exactly-once}.
     */
    public KafkaSinkBuilder<T> deliveryGuarantee(String value) {
        if (value == null || value.isBlank()) {
            return this;
        }
        switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "none" -> this.deliveryGuarantee = DeliveryGuarantee.NONE;
            case "at-least-once" -> this.deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;
            case "exactly-once" -> this.deliveryGuarantee = DeliveryGuarantee.EXACTLY_ONCE;
            default -> throw new ConfigurationException(
                    "Unsupported Kafka delivery guarantee '" + value
                            + "'. Use none, at-least-once or exactly-once.");
        }
        return this;
    }

    public KafkaSinkBuilder<T> transactionalIdPrefix(String value) {
        this.transactionalIdPrefix = value;
        return this;
    }

    public KafkaSinkBuilder<T> property(String key, String value) {
        properties.setProperty(key, value);
        return this;
    }

    public KafkaSink<T> build() {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new ConfigurationException("Kafka bootstrapServers is required.");
        }
        if (serializer == null) {
            throw new ConfigurationException("Kafka serializer is required.");
        }
        if (deliveryGuarantee == DeliveryGuarantee.EXACTLY_ONCE
                && (transactionalIdPrefix == null || transactionalIdPrefix.isBlank())) {
            throw new ConfigurationException(
                    "Kafka transactionalIdPrefix is required for exactly-once delivery.");
        }

        KafkaRecordSerializationSchema<T> recordSerializer = KafkaRecordSerializationSchema.builder()
                .setTopic(topic)
                .setValueSerializationSchema(serializer)
                .build();

        var builder = KafkaSink.<T>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(recordSerializer)
                .setDeliveryGuarantee(deliveryGuarantee);

        if (deliveryGuarantee == DeliveryGuarantee.EXACTLY_ONCE) {
            builder.setTransactionalIdPrefix(transactionalIdPrefix);
        }
        properties.forEach((key, value) -> builder.setProperty(String.valueOf(key), String.valueOf(value)));
        return builder.build();
    }
}
