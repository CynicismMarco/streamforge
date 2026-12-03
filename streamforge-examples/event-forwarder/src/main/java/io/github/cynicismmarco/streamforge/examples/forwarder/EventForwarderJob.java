package io.github.cynicismmarco.streamforge.examples.forwarder;

import io.github.cynicismmarco.streamforge.connectors.jdbc.JdbcBatchSink;
import io.github.cynicismmarco.streamforge.connectors.jdbc.JdbcSinkBuilder;
import io.github.cynicismmarco.streamforge.connectors.kafka.JsonSerializationSchema;
import io.github.cynicismmarco.streamforge.connectors.kafka.KafkaSinkBuilder;
import io.github.cynicismmarco.streamforge.connectors.kafka.KafkaSourceBuilder;
import io.github.cynicismmarco.streamforge.connectors.redis.RedisSink;
import io.github.cynicismmarco.streamforge.connectors.redis.RedisSinkBuilder;
import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import io.github.cynicismmarco.streamforge.core.FlinkEnvironmentConfigurer;
import io.github.cynicismmarco.streamforge.core.JobConfig;
import io.github.cynicismmarco.streamforge.core.JobContext;
import io.github.cynicismmarco.streamforge.core.StreamJob;
import io.github.cynicismmarco.streamforge.core.util.JsonUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

/**
 * Reference job: read JSON events from Kafka, validate them, and forward them to
 * Kafka, JDBC or Redis. Invalid records go to a side output and are either logged
 * or forwarded to a dead-letter topic.
 */
public final class EventForwarderJob implements StreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(EventForwarderJob.class);
    private static final OutputTag<String> INVALID_EVENTS =
            new OutputTag<>("invalid-events", Types.STRING);

    @Override
    public String name() {
        return "event-forwarder";
    }

    @Override
    public String description() {
        return "Validate JSON events and forward them to Kafka, JDBC or Redis";
    }

    @Override
    public void validate(JobConfig config) {
        config.getRequired("kafka.bootstrap.servers");
        config.getRequired("kafka.input.topic");
        config.getRequired("kafka.input.group");

        String sinkType = JobConfig.normalize(config.getOrDefault("sink.type", "kafka"));
        switch (sinkType) {
            case "kafka" -> config.getRequired("kafka.output.topic");
            case "jdbc" -> {
                config.getRequired("jdbc.url");
                config.getRequired("jdbc.sql");
            }
            case "redis" -> config.getRequired("redis.host");
            default -> throw new ConfigurationException(
                    "Unsupported sink.type '" + sinkType + "'. Use kafka, jdbc or redis.");
        }
    }

    @Override
    public void run(JobContext context) throws Exception {
        JobConfig config = context.config();
        StreamExecutionEnvironment env = context.environment();

        FlinkEnvironmentConfigurer.configure(env, config);

        DataStream<String> rawEvents = env.fromSource(
                buildSource(config), WatermarkStrategy.noWatermarks(), "event-source");

        SingleOutputStreamOperator<ForwardEvent> events = rawEvents
                .process(new ParseAndValidateFunction())
                .name("parse-and-validate")
                .uid("parse-and-validate");

        routeInvalidEvents(config, events);

        String sinkType = JobConfig.normalize(config.getOrDefault("sink.type", "kafka"));
        switch (sinkType) {
            case "kafka" -> events
                    .sinkTo(buildKafkaSink(config))
                    .name("event-kafka-sink")
                    .uid("event-kafka-sink");
            case "jdbc" -> events
                    .addSink(buildJdbcSink(config))
                    .name("event-jdbc-sink")
                    .uid("event-jdbc-sink");
            case "redis" -> events
                    .addSink(buildRedisSink(config))
                    .name("event-redis-sink")
                    .uid("event-redis-sink");
            default -> throw new ConfigurationException("Unsupported sink.type: " + sinkType);
        }

        env.execute("streamforge-event-forwarder");
    }

    private KafkaSource<String> buildSource(JobConfig config) {
        KafkaSourceBuilder<String> builder = KafkaSourceBuilder
                .<String>topic(config.getRequired("kafka.input.topic"))
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .groupId(config.getRequired("kafka.input.group"))
                .startingOffsets(config.getOrDefault("kafka.input.starting-offsets", "committed"))
                .deserializer(new SimpleStringSchema());
        config.forEachWithPrefix("kafka.input.property.", builder::property);
        return builder.build();
    }

    private KafkaSink<ForwardEvent> buildKafkaSink(JobConfig config) {
        String delivery = config.getOrDefault("kafka.output.delivery", "at-least-once");
        KafkaSinkBuilder<ForwardEvent> builder = KafkaSinkBuilder
                .<ForwardEvent>topic(config.getRequired("kafka.output.topic"))
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .serializer(new JsonSerializationSchema<>())
                .deliveryGuarantee(delivery);
        if ("exactly-once".equals(delivery.toLowerCase(Locale.ROOT))) {
            builder.transactionalIdPrefix(config.getOrDefault(
                    "kafka.output.transactional-id-prefix", "streamforge-event-forwarder"));
        }
        config.forEachWithPrefix("kafka.output.property.", builder::property);
        return builder.build();
    }

    private KafkaSink<String> buildDeadLetterSink(JobConfig config, String topic) {
        KafkaSinkBuilder<String> builder = KafkaSinkBuilder.<String>topic(topic)
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .serializer(new SimpleStringSchema())
                .deliveryGuarantee("at-least-once");
        config.forEachWithPrefix("kafka.output.property.", builder::property);
        return builder.build();
    }

    private JdbcBatchSink<ForwardEvent> buildJdbcSink(JobConfig config) {
        return JdbcSinkBuilder.<ForwardEvent>builder()
                .url(config.getRequired("jdbc.url"))
                .username(config.get("jdbc.username"))
                .password(config.get("jdbc.password"))
                .driverClassName(config.get("jdbc.driver"))
                .sql(config.getRequired("jdbc.sql"))
                .batchSize(config.getInt("jdbc.batch-size", 500))
                .batchIntervalMs(config.getLong("jdbc.batch-interval-ms", 1_000L))
                .maxRetries(config.getInt("jdbc.max-retries", 3))
                .fieldSetter((statement, event) -> {
                    statement.setString(1, event.id);
                    statement.setString(2, event.type);
                    statement.setString(3, event.payload);
                    statement.setLong(4, event.timestamp);
                })
                .build();
    }

    private RedisSink<ForwardEvent> buildRedisSink(JobConfig config) {
        String keyPrefix = config.getOrDefault("redis.key-prefix", "event:");
        return RedisSinkBuilder.<ForwardEvent>builder()
                .host(config.getRequired("redis.host"))
                .port(config.getInt("redis.port", 6379))
                .password(config.get("redis.password"))
                .database(config.getInt("redis.database", 0))
                .ttlSeconds(config.getLong("redis.ttl-seconds", 0))
                .batchSize(config.getInt("redis.batch-size", 500))
                .keyMapper(event -> keyPrefix + event.id)
                .valueMapper(JsonUtils::toJson)
                .build();
    }

    private void routeInvalidEvents(JobConfig config,
                                    SingleOutputStreamOperator<ForwardEvent> events) {
        DataStream<String> invalid = events.getSideOutput(INVALID_EVENTS);
        String deadLetterTopic = config.get("kafka.dead-letter.topic");
        if (deadLetterTopic != null && !deadLetterTopic.isBlank()) {
            invalid.sinkTo(buildDeadLetterSink(config, deadLetterTopic))
                    .name("dead-letter-sink")
                    .uid("dead-letter-sink");
        } else {
            invalid.addSink(new InvalidRecordLogger())
                    .name("invalid-record-logger")
                    .uid("invalid-record-logger");
        }
    }

    static final class ParseAndValidateFunction extends ProcessFunction<String, ForwardEvent> {

        @Override
        public void processElement(String raw, Context context, Collector<ForwardEvent> out) {
            try {
                out.collect(EventParser.parse(raw));
            } catch (RuntimeException e) {
                LOG.debug("Invalid event: {}", e.getMessage());
                context.output(INVALID_EVENTS, raw);
            }
        }
    }

    static final class InvalidRecordLogger extends RichSinkFunction<String> {

        @Override
        public void invoke(String value, Context context) {
            LOG.warn("Discarding invalid event: {}", value);
        }
    }
}
