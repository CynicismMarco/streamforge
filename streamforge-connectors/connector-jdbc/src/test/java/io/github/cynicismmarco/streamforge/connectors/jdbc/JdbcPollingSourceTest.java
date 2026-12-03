package io.github.cynicismmarco.streamforge.connectors.jdbc;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SuppressWarnings("deprecation")
class JdbcPollingSourceTest {

    @Test
    void readsRowsInOneSnapshot() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE dimension (id VARCHAR(32) PRIMARY KEY, name VARCHAR(64))");
            statement.execute("INSERT INTO dimension (id, name) VALUES ('1', 'first'), ('2', 'second')");
        }

        JdbcPollingSource<Row> source = JdbcSourceBuilder.<Row>builder()
                .url(url)
                .driverClassName("org.h2.Driver")
                .sql("SELECT id, name FROM dimension ORDER BY id")
                .rowMapper(resultSet -> new Row(
                        resultSet.getString("id"), resultSet.getString("name")))
                .build();

        CollectingContext<Row> context = new CollectingContext<>();
        source.open(new Configuration());
        source.run(context);
        source.close();

        assertThat(context.values).extracting(row -> row.id).containsExactly("1", "2");
        assertThat(context.values).extracting(row -> row.name)
                .containsExactly("first", "second");
    }

    @Test
    void failsFastWhenSqlIsMissing() {
        assertThatThrownBy(() -> JdbcSourceBuilder.<Row>builder()
                .url("jdbc:h2:mem:missing")
                .rowMapper(resultSet -> new Row("1", "name"))
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("sql");
    }

    private static final class CollectingContext<T>
            implements SourceFunction.SourceContext<T> {

        private final List<T> values = new ArrayList<>();

        @Override
        public void collect(T element) {
            values.add(element);
        }

        @Override
        public void collectWithTimestamp(T element, long timestamp) {
            values.add(element);
        }

        @Override
        public void emitWatermark(Watermark mark) {
            // no-op
        }

        @Override
        public void markAsTemporarilyIdle() {
            // no-op
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }

        @Override
        public void close() {
            // no-op
        }
    }

    public static final class Row {
        public final String id;
        public final String name;

        public Row(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }
}
