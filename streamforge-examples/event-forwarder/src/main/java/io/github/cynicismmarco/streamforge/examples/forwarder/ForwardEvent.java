package io.github.cynicismmarco.streamforge.examples.forwarder;

/**
 * Minimal, business-neutral event envelope used by the example job.
 */
public class ForwardEvent {

    public String id;
    public String type;
    public String payload;
    public long timestamp;

    public ForwardEvent() {
    }

    public ForwardEvent(String id, String type, String payload, long timestamp) {
        this.id = id;
        this.type = type;
        this.payload = payload;
        this.timestamp = timestamp;
    }
}
