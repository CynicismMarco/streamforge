package io.github.cynicismmarco.streamforge.examples.logparser;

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

import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Reference job: read JSON logs from Kafka, keep configured levels, deduplicate
 * repeated entries in a time window and write the result to Kafka or Redis.
 */
public final class LogParserJob implements StreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(LogParserJob.class);
    private static final OutputTag<String> INVALID_LOGS =
            new OutputTag<>("invalid-logs", Types.STRING);
    private static final Set<String> DEFAULT_LEVELS = Set.of("ERROR");

    @Override
    public String name() {
        return "log-parser";
    }

    @Override
    public String description() {
        return "Parse JSON logs, filter by level and deduplicate repeated entries";
    }

    @Override
    public void validate(JobConfig config) {
        config.getRequired("kafka.bootstrap.servers");
        config.getRequired("kafka.input.topic");
        config.getRequired("kafka.input.group");

        String sinkType = JobConfig.normalize(config.getOrDefault("sink.type", "kafka"));
        switch (sinkType) {
            case "kafka" -> config.getRequired("kafka.output.topic");
            case "redis" -> config.getRequired("redis.host");
            case "log" -> {
                // logging only
            }
            default -> throw new ConfigurationException(
                    "Unsupported sink.type '" + sinkType + "'. Use kafka, redis or log.");
        }
    }

    @Override
    public void run(JobContext context) throws Exception {
        JobConfig config = context.config();
        StreamExecutionEnvironment env = context.environment();

        FlinkEnvironmentConfigurer.configure(env, config);

        DataStream<String> rawLogs = env.fromSource(
                buildSource(config), WatermarkStrategy.noWatermarks(), "log-source");

        SingleOutputStreamOperator<LogRecord> parsed = rawLogs
                .process(new ParseFunction())
                .name("parse-logs")
                .uid("parse-logs");

        routeInvalidLogs(config, parsed);

        Set<String> levels = resolveLevels(config.getList("log.levels"));
        DataStream<LogRecord> filtered = parsed
                .filter(record -> levels.contains(record.level))
                .name("level-filter")
                .uid("level-filter");

        long dedupWindowMs = config.getLong("dedup.window.ms", 60_000L);
        DataStream<LogRecord> deduplicated = filtered
                .keyBy(record -> LogKeys.dedupKey(record))
                .process(new DeduplicationFunction(dedupWindowMs))
                .name("deduplicate")
                .uid("deduplicate");

        String sinkType = JobConfig.normalize(config.getOrDefault("sink.type", "kafka"));
        switch (sinkType) {
            case "kafka" -> deduplicated
                    .sinkTo(buildKafkaSink(config))
                    .name("log-kafka-sink")
                    .uid("log-kafka-sink");
            case "redis" -> deduplicated
                    .addSink(buildRedisSink(config))
                    .name("log-redis-sink")
                    .uid("log-redis-sink");
            case "log" -> deduplicated
                    .addSink(new LoggingSink())
                    .name("log-console-sink")
                    .uid("log-console-sink");
            default -> throw new ConfigurationException("Unsupported sink.type: " + sinkType);
        }

        env.execute("streamforge-log-parser");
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

    private KafkaSink<LogRecord> buildKafkaSink(JobConfig config) {
        String delivery = config.getOrDefault("kafka.output.delivery", "at-least-once");
        KafkaSinkBuilder<LogRecord> builder = KafkaSinkBuilder
                .<LogRecord>topic(config.getRequired("kafka.output.topic"))
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .serializer(new JsonSerializationSchema<>())
                .deliveryGuarantee(delivery);
        if ("exactly-once".equals(delivery.toLowerCase(Locale.ROOT))) {
            builder.transactionalIdPrefix(config.getOrDefault(
                    "kafka.output.transactional-id-prefix", "streamforge-log-parser"));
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

    private RedisSink<LogRecord> buildRedisSink(JobConfig config) {
        String keyPrefix = config.getOrDefault("redis.key-prefix", "log:");
        return RedisSinkBuilder.<LogRecord>builder()
                .host(config.getRequired("redis.host"))
                .port(config.getInt("redis.port", 6379))
                .password(config.get("redis.password"))
                .database(config.getInt("redis.database", 0))
                .ttlSeconds(config.getLong("redis.ttl-seconds", 3_600L))
                .batchSize(config.getInt("redis.batch-size", 500))
                .keyMapper(record -> LogKeys.redisKey(keyPrefix, record))
                .valueMapper(JsonUtils::toJson)
                .build();
    }

    private void routeInvalidLogs(JobConfig config,
                                  SingleOutputStreamOperator<LogRecord> parsed) {
        DataStream<String> invalid = parsed.getSideOutput(INVALID_LOGS);
        String deadLetterTopic = config.get("kafka.dead-letter.topic");
        if (deadLetterTopic != null && !deadLetterTopic.isBlank()) {
            invalid.sinkTo(buildDeadLetterSink(config, deadLetterTopic))
                    .name("log-dead-letter-sink")
                    .uid("log-dead-letter-sink");
        } else {
            invalid.addSink(new InvalidLogLogger())
                    .name("invalid-log-logger")
                    .uid("invalid-log-logger");
        }
    }

    private Set<String> resolveLevels(List<String> configured) {
        if (configured.isEmpty()) {
            return DEFAULT_LEVELS;
        }
        return configured.stream()
                .map(level -> level.toUpperCase(Locale.ROOT))
                .collect(Collectors.toUnmodifiableSet());
    }

    static final class ParseFunction extends ProcessFunction<String, LogRecord> {

        @Override
        public void processElement(String raw, Context context, Collector<LogRecord> out) {
            try {
                out.collect(LogParser.parse(raw));
            } catch (RuntimeException e) {
                LOG.debug("Invalid log line: {}", e.getMessage());
                context.output(INVALID_LOGS, raw);
            }
        }
    }

    static final class InvalidLogLogger extends RichSinkFunction<String> {

        @Override
        public void invoke(String value, Context context) {
            LOG.warn("Discarding invalid log line: {}", value);
        }
    }

    static final class LoggingSink extends RichSinkFunction<LogRecord> {

        @Override
        public void invoke(LogRecord value, Context context) {
            LOG.info("Matched log: {}", JsonUtils.toJson(value));
        }
    }
}
