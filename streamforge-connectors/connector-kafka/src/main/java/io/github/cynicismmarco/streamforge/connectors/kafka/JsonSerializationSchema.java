package io.github.cynicismmarco.streamforge.connectors.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.cynicismmarco.streamforge.core.StreamForgeException;
import io.github.cynicismmarco.streamforge.core.util.JsonUtils;
import org.apache.flink.api.common.serialization.SerializationSchema;

/**
 * Serializes POJOs to UTF-8 JSON.
 */
public final class JsonSerializationSchema<T> implements SerializationSchema<T> {

    private transient ObjectMapper mapper;

    @Override
    public byte[] serialize(T element) {
        if (element == null) {
            return null;
        }
        try {
            return mapper().writeValueAsBytes(element);
        } catch (Exception e) {
            throw new StreamForgeException("Unable to serialize " + element.getClass().getName(), e);
        }
    }

    private ObjectMapper mapper() {
        if (mapper == null) {
            mapper = JsonUtils.mapper();
        }
        return mapper;
    }
}
