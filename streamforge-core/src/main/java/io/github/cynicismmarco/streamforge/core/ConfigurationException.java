package io.github.cynicismmarco.streamforge.core;

/**
 * Raised when configuration is missing, malformed or cannot be loaded.
 */
public class ConfigurationException extends StreamForgeException {

    public ConfigurationException(String message) {
        super(message);
    }

    public ConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
