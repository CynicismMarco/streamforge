package io.github.cynicismmarco.streamforge.connectors.elasticsearch;

import java.io.Serializable;

/**
 * Converts a stream record into a JSON document.
 */
@FunctionalInterface
public interface ElasticsearchDocumentMapper<T> extends Serializable {

    String toJson(T value);
}
