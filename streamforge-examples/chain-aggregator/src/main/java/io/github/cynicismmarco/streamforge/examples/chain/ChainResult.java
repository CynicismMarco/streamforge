package io.github.cynicismmarco.streamforge.examples.chain;

/**
 * Aggregated outcome of a chain: completed, failed or timed out.
 */
public class ChainResult {

    public String chainId;
    public String status;
    public String[] completedSteps = new String[0];
    public long startedAt;
    public long finishedAt;
    public String failedStep;
    public String payload;

    public ChainResult() {
    }
}
