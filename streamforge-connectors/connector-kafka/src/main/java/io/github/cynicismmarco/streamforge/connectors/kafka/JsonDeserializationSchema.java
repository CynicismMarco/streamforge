package io.github.cynicismmarco.streamforge.connectors.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.cynicismmarco.streamforge.core.util.JsonUtils;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

/**
 * Deserializes JSON payloads into a concrete POJO type.
 */
public final class JsonDeserializationSchema<T> implements DeserializationSchema<T> {

    private final Class<T> type;
    private transient ObjectMapper mapper;

    public JsonDeserializationSchema(Class<T> type) {
        this.type = type;
    }

    @Override
    public T deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        return mapper().readValue(message, type);
    }

    @Override
    public boolean isEndOfStream(T nextElement) {
        return false;
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return TypeInformation.of(type);
    }

    private ObjectMapper mapper() {
        if (mapper == null) {
            mapper = JsonUtils.mapper();
        }
        return mapper;
    }
}
