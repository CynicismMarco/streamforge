package io.github.cynicismmarco.streamforge.connectors.elasticsearch;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import io.github.cynicismmarco.streamforge.core.StreamForgeException;
import io.github.cynicismmarco.streamforge.core.util.JsonUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.client.RestClient;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Batched Elasticsearch sink that flushes before checkpoints and reports bulk errors.
 */
public final class ElasticsearchSink<T> extends RichSinkFunction<T>
        implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;

    private final String urls;
    private final String index;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long batchIntervalMs;
    private final boolean refresh;
    private final ElasticsearchIdMapper<T> idMapper;
    private final ElasticsearchDocumentMapper<T> documentMapper;

    private transient RestClient restClient;
    private transient ElasticsearchTransport transport;
    private transient ElasticsearchClient client;
    private transient List<T> buffer;
    private transient long lastFlushAt;

    ElasticsearchSink(String urls, String index, String username, String password,
                      int batchSize, long batchIntervalMs, boolean refresh,
                      ElasticsearchIdMapper<T> idMapper,
                      ElasticsearchDocumentMapper<T> documentMapper) {
        this.urls = urls;
        this.index = index;
        this.username = username;
        this.password = password;
        this.batchSize = batchSize;
        this.batchIntervalMs = batchIntervalMs;
        this.refresh = refresh;
        this.idMapper = idMapper;
        this.documentMapper = documentMapper;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        HttpHost[] hosts = Arrays.stream(urls.split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .map(HttpHost::create)
                .toArray(HttpHost[]::new);
        if (hosts.length == 0) {
            throw new StreamForgeException("No Elasticsearch endpoint configured.");
        }

        var builder = RestClient.builder(hosts);
        if (username != null && !username.isBlank()) {
            CredentialsProvider credentials = new BasicCredentialsProvider();
            credentials.setCredentials(AuthScope.ANY,
                    new UsernamePasswordCredentials(username, password == null ? "" : password));
            builder.setHttpClientConfigCallback(http -> http.setDefaultCredentialsProvider(credentials));
        }
        restClient = builder.build();
        transport = new RestClientTransport(
                restClient, new JacksonJsonpMapper(JsonUtils.mapper()));
        client = new ElasticsearchClient(transport);
        buffer = new ArrayList<>();
        lastFlushAt = System.currentTimeMillis();
    }

    @Override
    public void invoke(T value, Context context) {
        buffer.add(value);
        if (buffer.size() >= batchSize
                || System.currentTimeMillis() - lastFlushAt >= batchIntervalMs) {
            flush();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // stateless sink
    }

    @Override
    public void close() throws Exception {
        try {
            flush();
        } finally {
            if (transport != null) {
                transport.close();
                transport = null;
                restClient = null;
            } else if (restClient != null) {
                restClient.close();
                restClient = null;
            }
        }
    }

    private void flush() {
        if (buffer == null || buffer.isEmpty()) {
            return;
        }
        BulkRequest.Builder request = new BulkRequest.Builder();
        for (T value : buffer) {
            String document = documentMapper.toJson(value);
            if (document == null) {
                throw new StreamForgeException(
                        "Elasticsearch documentMapper returned null for " + value);
            }
            String id = idMapper.map(value);
            JsonData payload = JsonData.fromJson(document);
            request.operations(operation -> operation.index(indexOperation -> {
                indexOperation.index(index).document(payload);
                if (id != null && !id.isBlank()) {
                    indexOperation.id(id);
                }
                return indexOperation;
            }));
        }
        if (refresh) {
            request.refresh(Refresh.WaitFor);
        }

        BulkResponse response;
        try {
            response = client.bulk(request.build());
        } catch (IOException e) {
            throw new StreamForgeException("Elasticsearch bulk request failed", e);
        }
        if (response.errors()) {
            String reason = response.items().stream()
                    .filter(item -> item.error() != null)
                    .findFirst()
                    .map(item -> String.valueOf(item.error().reason()))
                    .orElse("unknown error");
            throw new StreamForgeException("Elasticsearch bulk request failed: " + reason);
        }
        buffer.clear();
        lastFlushAt = System.currentTimeMillis();
    }
}
