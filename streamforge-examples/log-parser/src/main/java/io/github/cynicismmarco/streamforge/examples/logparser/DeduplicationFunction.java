package io.github.cynicismmarco.streamforge.examples.logparser;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Drops repeated occurrences of the same key inside a configurable time window.
 */
public final class DeduplicationFunction extends KeyedProcessFunction<String, LogRecord, LogRecord> {

    private static final long serialVersionUID = 1L;

    private final long windowMs;
    private transient ValueState<Long> lastSeen;

    public DeduplicationFunction(long windowMs) {
        this.windowMs = windowMs;
    }

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("last-seen", Types.LONG);
        if (windowMs > 0) {
            long ttlMs = Math.max(windowMs * 2, 60_000L);
            StateTtlConfig ttl = StateTtlConfig
                    .newBuilder(Time.milliseconds(ttlMs))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build();
            descriptor.enableTimeToLive(ttl);
        }
        lastSeen = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(LogRecord value, Context context, Collector<LogRecord> out)
            throws Exception {
        long now = System.currentTimeMillis();
        Long previous = lastSeen.value();
        if (previous != null && now - previous < windowMs) {
            return;
        }
        lastSeen.update(now);
        out.collect(value);
    }
}
