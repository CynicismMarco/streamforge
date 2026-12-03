package io.github.cynicismmarco.streamforge.connectors.jdbc;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;

/**
 * Fluent builder for a polling JDBC source.
 *
 * <pre>{@code
 * JdbcPollingSource<Dimension> source = JdbcSourceBuilder.<Dimension>builder()
 *         .url("jdbc:postgresql://localhost:5432/app")
 *         .username("app")
 *         .password("secret")
 *         .sql("SELECT id, name FROM dimension")
 *         .intervalMs(60_000)
 *         .rowMapper(resultSet -> new Dimension(
 *                 resultSet.getString("id"),
 *                 resultSet.getString("name")))
 *         .build();
 * }</pre>
 */
public final class JdbcSourceBuilder<T> {

    private String url;
    private String username;
    private String password;
    private String driverClassName;
    private String sql;
    private long intervalMs;
    private int fetchSize = 1_000;
    private JdbcRowMapper<T> rowMapper;

    private JdbcSourceBuilder() {
    }

    public static <T> JdbcSourceBuilder<T> builder() {
        return new JdbcSourceBuilder<>();
    }

    public JdbcSourceBuilder<T> url(String value) {
        this.url = value;
        return this;
    }

    public JdbcSourceBuilder<T> username(String value) {
        this.username = value;
        return this;
    }

    public JdbcSourceBuilder<T> password(String value) {
        this.password = value;
        return this;
    }

    public JdbcSourceBuilder<T> driverClassName(String value) {
        this.driverClassName = value;
        return this;
    }

    public JdbcSourceBuilder<T> sql(String value) {
        this.sql = value;
        return this;
    }

    /**
     * Polling interval in milliseconds. Zero or a negative value performs one
     * snapshot and stops.
     */
    public JdbcSourceBuilder<T> intervalMs(long value) {
        this.intervalMs = value;
        return this;
    }

    public JdbcSourceBuilder<T> fetchSize(int value) {
        this.fetchSize = value;
        return this;
    }

    public JdbcSourceBuilder<T> rowMapper(JdbcRowMapper<T> value) {
        this.rowMapper = value;
        return this;
    }

    public JdbcPollingSource<T> build() {
        if (url == null || url.isBlank()) {
            throw new ConfigurationException("JDBC source url is required.");
        }
        if (sql == null || sql.isBlank()) {
            throw new ConfigurationException("JDBC source sql is required.");
        }
        if (rowMapper == null) {
            throw new ConfigurationException("JDBC source rowMapper is required.");
        }
        if (fetchSize <= 0) {
            throw new ConfigurationException(
                    "JDBC source fetchSize must be greater than zero.");
        }
        return new JdbcPollingSource<>(url, username, password, driverClassName,
                sql, intervalMs, fetchSize, rowMapper);
    }
}
