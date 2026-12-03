package io.github.cynicismmarco.streamforge.examples.chain;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.List;

/**
 * Tracks the steps of a business chain per key. Emits a completed result when all
 * expected steps have arrived, a failed result on failure, and a timeout result
 * through a side output when the chain does not finish in time.
 */
public final class ChainAggregationFunction
        extends KeyedProcessFunction<String, ChainEvent, ChainResult> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<ChainResult> TIMEOUT =
            new OutputTag<>("chain-timeout", TypeInformation.of(ChainResult.class));

    private final List<String> expectedSteps;
    private final long timeoutMs;
    private final long stateTtlMs;

    private transient MapState<String, Long> completedSteps;
    private transient ValueState<Long> startedAt;
    private transient ValueState<Long> scheduledTimer;
    private transient ValueState<Boolean> finished;

    public ChainAggregationFunction(List<String> expectedSteps, long timeoutMs, long stateTtlMs) {
        this.expectedSteps = new ArrayList<>(expectedSteps);
        this.timeoutMs = timeoutMs;
        this.stateTtlMs = stateTtlMs;
    }

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttl = StateTtlConfig
                .newBuilder(Time.milliseconds(stateTtlMs))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        MapStateDescriptor<String, Long> stepsDescriptor =
                new MapStateDescriptor<>("chain-completed-steps", Types.STRING, Types.LONG);
        stepsDescriptor.enableTimeToLive(ttl);
        completedSteps = getRuntimeContext().getMapState(stepsDescriptor);

        startedAt = getRuntimeContext().getState(
                new ValueStateDescriptor<>("chain-started-at", Types.LONG));
        scheduledTimer = getRuntimeContext().getState(
                new ValueStateDescriptor<>("chain-scheduled-timer", Types.LONG));

        ValueStateDescriptor<Boolean> finishedDescriptor =
                new ValueStateDescriptor<>("chain-finished", Types.BOOLEAN);
        finishedDescriptor.enableTimeToLive(ttl);
        finished = getRuntimeContext().getState(finishedDescriptor);
    }

    @Override
    public void processElement(ChainEvent event, Context context, Collector<ChainResult> out)
            throws Exception {
        if (Boolean.TRUE.equals(finished.value())) {
            return;
        }
        if (!expectedSteps.contains(event.step)) {
            return;
        }

        long now = context.timerService().currentProcessingTime();
        if ("FAILED".equals(event.status)) {
            ChainResult result = buildResult(event.chainId, "FAILED", event.step, now);
            finish(context);
            out.collect(result);
            return;
        }

        completedSteps.put(event.step, event.timestamp);
        if (startedAt.value() == null) {
            startedAt.update(now);
            long fireAt = now + timeoutMs;
            scheduledTimer.update(fireAt);
            context.timerService().registerProcessingTimeTimer(fireAt);
        }

        if (isComplete()) {
            ChainResult result = buildResult(event.chainId, "COMPLETED", null, now);
            finish(context);
            out.collect(result);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<ChainResult> out)
            throws Exception {
        if (Boolean.TRUE.equals(finished.value())) {
            return;
        }
        Long scheduled = scheduledTimer.value();
        if (scheduled == null || scheduled != timestamp) {
            return;
        }
        ChainResult result = buildResult(context.getCurrentKey(), "TIMEOUT", null, timestamp);
        context.output(TIMEOUT, result);
        finish(context);
    }

    private boolean isComplete() throws Exception {
        for (String step : expectedSteps) {
            if (!completedSteps.contains(step)) {
                return false;
            }
        }
        return true;
    }

    private ChainResult buildResult(String chainId, String status, String failedStep,
                                    long finishedAt) throws Exception {
        ChainResult result = new ChainResult();
        result.chainId = chainId;
        result.status = status;
        result.failedStep = failedStep;
        result.finishedAt = finishedAt;
        Long started = startedAt.value();
        result.startedAt = started == null ? finishedAt : started;
        List<String> completed = new ArrayList<>();
        for (String step : expectedSteps) {
            if (completedSteps.contains(step)) {
                completed.add(step);
            }
        }
        result.completedSteps = completed.toArray(new String[0]);
        return result;
    }

    private void finish(Context context) throws Exception {
        Long timer = scheduledTimer.value();
        if (timer != null) {
            context.timerService().deleteProcessingTimeTimer(timer);
        }
        completedSteps.clear();
        startedAt.clear();
        scheduledTimer.clear();
        finished.update(true);
    }
}
