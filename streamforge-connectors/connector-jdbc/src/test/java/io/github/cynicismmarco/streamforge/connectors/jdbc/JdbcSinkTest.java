package io.github.cynicismmarco.streamforge.connectors.jdbc;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcSinkTest {

    @Test
    void flushesBatchesToTheDatabase() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE events (id VARCHAR(32) PRIMARY KEY, name VARCHAR(64))");
        }

        JdbcBatchSink<Row> sink = JdbcSinkBuilder.<Row>builder()
                .url(url)
                .driverClassName("org.h2.Driver")
                .sql("INSERT INTO events (id, name) VALUES (?, ?)")
                .batchSize(2)
                .batchIntervalMs(60_000)
                .fieldSetter((statement, row) -> {
                    statement.setString(1, row.id);
                    statement.setString(2, row.name);
                })
                .build();

        sink.open(new Configuration());
        sink.invoke(new Row("1", "first"), null);
        sink.invoke(new Row("2", "second"), null);
        sink.invoke(new Row("3", "third"), null);
        sink.close();

        try (Connection connection = DriverManager.getConnection(url);
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) FROM events")) {
            assertThat(resultSet.next()).isTrue();
            assertThat(resultSet.getInt(1)).isEqualTo(3);
        }
    }

    @Test
    void failsFastWhenSqlIsMissing() {
        assertThatThrownBy(() -> JdbcSinkBuilder.<Row>builder()
                .url("jdbc:h2:mem:missing")
                .fieldSetter((statement, row) -> {
                })
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("sql");
    }

    public static class Row {
        public final String id;
        public final String name;

        public Row(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }
}
