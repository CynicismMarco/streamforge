package io.github.cynicismmarco.streamforge.core;

public final class TestJob implements StreamJob {

    @Override
    public String name() {
        return "test-job";
    }

    @Override
    public String description() {
        return "job used by unit tests";
    }

    @Override
    public void run(JobContext context) {
        // no-op
    }
}
