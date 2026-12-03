package io.github.cynicismmarco.streamforge.connectors.elasticsearch;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import io.github.cynicismmarco.streamforge.core.util.JsonUtils;

/**
 * Fluent builder for a batched Elasticsearch sink.
 *
 * <pre>{@code
 * ElasticsearchSink<Event> sink = ElasticsearchSinkBuilder.<Event>builder()
 *         .urls("http://localhost:9200")
 *         .index("events")
 *         .idMapper(event -> event.id)
 *         .build();
 * }</pre>
 */
public final class ElasticsearchSinkBuilder<T> {

    private String urls;
    private String index;
    private String username;
    private String password;
    private int batchSize = 500;
    private long batchIntervalMs = 1_000L;
    private boolean refresh;
    private ElasticsearchIdMapper<T> idMapper;
    private ElasticsearchDocumentMapper<T> documentMapper = JsonUtils::toJson;

    private ElasticsearchSinkBuilder() {
    }

    public static <T> ElasticsearchSinkBuilder<T> builder() {
        return new ElasticsearchSinkBuilder<>();
    }

    /**
     * Comma separated Elasticsearch HTTP endpoints, for example
     * {@code http://host1:9200,http://host2:9200}.
     */
    public ElasticsearchSinkBuilder<T> urls(String value) {
        this.urls = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> index(String value) {
        this.index = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> username(String value) {
        this.username = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> password(String value) {
        this.password = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> batchSize(int value) {
        this.batchSize = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> batchIntervalMs(long value) {
        this.batchIntervalMs = value;
        return this;
    }

    /**
     * Requests a refresh after each successful bulk write, useful for demos but
     * expensive in production.
     */
    public ElasticsearchSinkBuilder<T> refresh(boolean value) {
        this.refresh = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> idMapper(ElasticsearchIdMapper<T> value) {
        this.idMapper = value;
        return this;
    }

    public ElasticsearchSinkBuilder<T> documentMapper(ElasticsearchDocumentMapper<T> value) {
        this.documentMapper = value;
        return this;
    }

    public ElasticsearchSink<T> build() {
        if (urls == null || urls.isBlank()) {
            throw new ConfigurationException("Elasticsearch urls are required.");
        }
        if (index == null || index.isBlank()) {
            throw new ConfigurationException("Elasticsearch index is required.");
        }
        if (idMapper == null) {
            throw new ConfigurationException("Elasticsearch idMapper is required.");
        }
        if (documentMapper == null) {
            throw new ConfigurationException("Elasticsearch documentMapper is required.");
        }
        if (batchSize <= 0) {
            throw new ConfigurationException("Elasticsearch batchSize must be greater than zero.");
        }
        if (batchIntervalMs < 0) {
            throw new ConfigurationException(
                    "Elasticsearch batchIntervalMs must not be negative.");
        }
        return new ElasticsearchSink<>(urls, index, username, password,
                batchSize, batchIntervalMs, refresh, idMapper, documentMapper);
    }
}
