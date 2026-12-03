package io.github.cynicismmarco.streamforge.connectors.jdbc;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;

/**
 * Fluent builder for a batched JDBC sink.
 *
 * <pre>{@code
 * JdbcBatchSink<Event> sink = JdbcSinkBuilder.<Event>builder()
 *         .url("jdbc:postgresql://localhost:5432/app")
 *         .username("app")
 *         .password("secret")
 *         .sql("INSERT INTO events (id, payload) VALUES (?, ?)")
 *         .fieldSetter((statement, event) -> {
 *             statement.setString(1, event.id);
 *             statement.setString(2, event.payload);
 *         })
 *         .build();
 * }</pre>
 */
public final class JdbcSinkBuilder<T> {

    private String url;
    private String username;
    private String password;
    private String driverClassName;
    private String sql;
    private int batchSize = 500;
    private long batchIntervalMs = 1_000L;
    private int maxRetries = 3;
    private JdbcFieldSetter<T> fieldSetter;

    private JdbcSinkBuilder() {
    }

    public static <T> JdbcSinkBuilder<T> builder() {
        return new JdbcSinkBuilder<>();
    }

    public JdbcSinkBuilder<T> url(String value) {
        this.url = value;
        return this;
    }

    public JdbcSinkBuilder<T> username(String value) {
        this.username = value;
        return this;
    }

    public JdbcSinkBuilder<T> password(String value) {
        this.password = value;
        return this;
    }

    public JdbcSinkBuilder<T> driverClassName(String value) {
        this.driverClassName = value;
        return this;
    }

    public JdbcSinkBuilder<T> sql(String value) {
        this.sql = value;
        return this;
    }

    public JdbcSinkBuilder<T> batchSize(int value) {
        this.batchSize = value;
        return this;
    }

    public JdbcSinkBuilder<T> batchIntervalMs(long value) {
        this.batchIntervalMs = value;
        return this;
    }

    public JdbcSinkBuilder<T> maxRetries(int value) {
        this.maxRetries = value;
        return this;
    }

    public JdbcSinkBuilder<T> fieldSetter(JdbcFieldSetter<T> value) {
        this.fieldSetter = value;
        return this;
    }

    public JdbcBatchSink<T> build() {
        if (url == null || url.isBlank()) {
            throw new ConfigurationException("JDBC url is required.");
        }
        if (sql == null || sql.isBlank()) {
            throw new ConfigurationException("JDBC sql is required.");
        }
        if (fieldSetter == null) {
            throw new ConfigurationException("JDBC fieldSetter is required.");
        }
        if (batchSize <= 0) {
            throw new ConfigurationException("JDBC batchSize must be greater than zero.");
        }
        if (batchIntervalMs < 0) {
            throw new ConfigurationException("JDBC batchIntervalMs must not be negative.");
        }
        if (maxRetries < 0) {
            throw new ConfigurationException("JDBC maxRetries must not be negative.");
        }
        return new JdbcBatchSink<>(url, username, password, driverClassName, sql,
                batchSize, batchIntervalMs, maxRetries, fieldSetter);
    }
}
