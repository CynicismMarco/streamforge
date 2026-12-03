package io.github.cynicismmarco.streamforge.core;

/**
 * Base unchecked exception for StreamForge runtime and configuration failures.
 */
public class StreamForgeException extends RuntimeException {

    public StreamForgeException(String message) {
        super(message);
    }

    public StreamForgeException(String message, Throwable cause) {
        super(message, cause);
    }
}
