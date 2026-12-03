package io.github.cynicismmarco.streamforge.examples.chain;

/**
 * One step of a business chain.
 */
public class ChainEvent {

    public String chainId;
    public String step;
    public String status;
    public long timestamp;
    public String payload;

    public ChainEvent() {
    }
}
