package io.github.cynicismmarco.streamforge.examples.chain;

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

/**
 * Reference job: aggregate ordered business-chain steps with keyed state, a
 * processing-time timeout timer and side outputs for failures and timeouts.
 */
public final class ChainAggregatorJob implements StreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(ChainAggregatorJob.class);
    private static final OutputTag<String> INVALID_EVENTS =
            new OutputTag<>("invalid-chain-events", Types.STRING);

    @Override
    public String name() {
        return "chain-aggregator";
    }

    @Override
    public String description() {
        return "Aggregate business-chain steps with keyed state, timers and side outputs";
    }

    @Override
    public void validate(JobConfig config) {
        config.getRequired("kafka.bootstrap.servers");
        config.getRequired("kafka.input.topic");
        config.getRequired("kafka.input.group");

        if (config.getList("chain.expected-steps").isEmpty()) {
            throw new ConfigurationException(
                    "chain.expected-steps must contain at least one step.");
        }
        if (config.getLong("chain.timeout.ms", 300_000L) <= 0) {
            throw new ConfigurationException("chain.timeout.ms must be greater than zero.");
        }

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

        DataStream<String> rawEvents = env.fromSource(
                buildSource(config), WatermarkStrategy.noWatermarks(), "chain-source");

        SingleOutputStreamOperator<ChainEvent> events = rawEvents
                .process(new ParseFunction())
                .name("parse-chain-events")
                .uid("parse-chain-events");

        routeInvalidEvents(config, events);

        List<String> expectedSteps = config.getList("chain.expected-steps");
        long timeoutMs = config.getLong("chain.timeout.ms", 300_000L);
        long stateTtlMs = config.getLong("chain.state.ttl.ms", 86_400_000L);

        SingleOutputStreamOperator<ChainResult> results = events
                .keyBy(event -> event.chainId)
                .process(new ChainAggregationFunction(expectedSteps, timeoutMs, stateTtlMs))
                .name("aggregate-chains")
                .uid("aggregate-chains");

        routeTimeouts(config, results.getSideOutput(ChainAggregationFunction.TIMEOUT));

        String sinkType = JobConfig.normalize(config.getOrDefault("sink.type", "kafka"));
        switch (sinkType) {
            case "kafka" -> results
                    .sinkTo(buildKafkaSink(config, config.getRequired("kafka.output.topic"),
                            "kafka.output.transactional-id-prefix",
                            "streamforge-chain-aggregator"))
                    .name("chain-kafka-sink")
                    .uid("chain-kafka-sink");
            case "redis" -> results
                    .addSink(buildRedisSink(config))
                    .name("chain-redis-sink")
                    .uid("chain-redis-sink");
            case "log" -> results
                    .addSink(new LoggingSink())
                    .name("chain-console-sink")
                    .uid("chain-console-sink");
            default -> throw new ConfigurationException("Unsupported sink.type: " + sinkType);
        }

        env.execute("streamforge-chain-aggregator");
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

    private KafkaSink<ChainResult> buildKafkaSink(JobConfig config, String topic,
                                                  String transactionalPrefixKey,
                                                  String defaultTransactionalPrefix) {
        String delivery = config.getOrDefault("kafka.output.delivery", "at-least-once");
        KafkaSinkBuilder<ChainResult> builder = KafkaSinkBuilder
                .<ChainResult>topic(topic)
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .serializer(new JsonSerializationSchema<>())
                .deliveryGuarantee(delivery);
        if ("exactly-once".equals(delivery.toLowerCase(Locale.ROOT))) {
            builder.transactionalIdPrefix(config.getOrDefault(
                    transactionalPrefixKey, defaultTransactionalPrefix));
        }
        config.forEachWithPrefix("kafka.output.property.", builder::property);
        return builder.build();
    }

    private KafkaSink<String> buildStringSink(JobConfig config, String topic) {
        KafkaSinkBuilder<String> builder = KafkaSinkBuilder.<String>topic(topic)
                .bootstrapServers(config.getRequired("kafka.bootstrap.servers"))
                .serializer(new SimpleStringSchema())
                .deliveryGuarantee("at-least-once");
        config.forEachWithPrefix("kafka.output.property.", builder::property);
        return builder.build();
    }

    private RedisSink<ChainResult> buildRedisSink(JobConfig config) {
        String keyPrefix = config.getOrDefault("redis.key-prefix", "chain:");
        return RedisSinkBuilder.<ChainResult>builder()
                .host(config.getRequired("redis.host"))
                .port(config.getInt("redis.port", 6379))
                .password(config.get("redis.password"))
                .database(config.getInt("redis.database", 0))
                .ttlSeconds(config.getLong("redis.ttl-seconds", 3_600L))
                .batchSize(config.getInt("redis.batch-size", 500))
                .keyMapper(result -> keyPrefix + result.chainId)
                .valueMapper(JsonUtils::toJson)
                .build();
    }

    private void routeInvalidEvents(JobConfig config,
                                    SingleOutputStreamOperator<ChainEvent> events) {
        DataStream<String> invalid = events.getSideOutput(INVALID_EVENTS);
        String topic = config.get("chain.dead-letter.topic");
        if (topic != null && !topic.isBlank()) {
            invalid.sinkTo(buildStringSink(config, topic))
                    .name("chain-dead-letter-sink")
                    .uid("chain-dead-letter-sink");
        } else {
            invalid.addSink(new InvalidEventLogger())
                    .name("invalid-chain-event-logger")
                    .uid("invalid-chain-event-logger");
        }
    }

    private void routeTimeouts(JobConfig config, DataStream<ChainResult> timeouts) {
        String topic = config.get("chain.timeout.topic");
        if (topic != null && !topic.isBlank()) {
            timeouts.sinkTo(buildKafkaSink(config, topic,
                            "chain.timeout.transactional-id-prefix",
                            "streamforge-chain-aggregator-timeout"))
                    .name("chain-timeout-sink")
                    .uid("chain-timeout-sink");
        } else {
            timeouts.addSink(new TimeoutLogger())
                    .name("chain-timeout-logger")
                    .uid("chain-timeout-logger");
        }
    }

    static final class ParseFunction extends ProcessFunction<String, ChainEvent> {

        @Override
        public void processElement(String raw, Context context, Collector<ChainEvent> out) {
            try {
                out.collect(ChainEventParser.parse(raw));
            } catch (RuntimeException e) {
                LOG.debug("Invalid chain event: {}", e.getMessage());
                context.output(INVALID_EVENTS, raw);
            }
        }
    }

    static final class InvalidEventLogger extends RichSinkFunction<String> {

        @Override
        public void invoke(String value, Context context) {
            LOG.warn("Discarding invalid chain event: {}", value);
        }
    }

    static final class TimeoutLogger extends RichSinkFunction<ChainResult> {

        @Override
        public void invoke(ChainResult value, Context context) {
            LOG.warn("Chain timed out: {}", JsonUtils.toJson(value));
        }
    }

    static final class LoggingSink extends RichSinkFunction<ChainResult> {

        @Override
        public void invoke(ChainResult value, Context context) {
            LOG.info("Chain result: {}", JsonUtils.toJson(value));
        }
    }
}
