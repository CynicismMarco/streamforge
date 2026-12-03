package io.github.cynicismmarco.streamforge.examples.logparser;

/**
 * Business-neutral structured log record.
 */
public class LogRecord {

    public long timestamp;
    public String level;
    public String logger;
    public String message;
    public String traceId;
    public String stackTrace;

    public LogRecord() {
    }
}
