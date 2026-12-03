package io.github.cynicismmarco.streamforge.core;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Immutable, layered job configuration.
 *
 * <p>Resolution order (later wins):</p>
 * <ol>
 *   <li>{@code streamforge.properties} on the classpath</li>
 *   <li>{@code streamforge-{env}.properties} on the classpath</li>
 *   <li>an external file supplied through {@code --conf}, which replaces classpath files</li>
 *   <li>command-line arguments such as {@code --kafka.bootstrap.servers host:9092}</li>
 * </ol>
 *
 * <p>Values may reference environment variables or JVM system properties using
 * {@code $}{@code {NAME}} or {@code $}{@code {NAME:default}}. Missing values without a
 * default fail fast.</p>
 */
public final class JobConfig implements Serializable {

    public static final String ENV_KEY = "streamforge.env";
    public static final String JOB_KEY = "streamforge.job";
    public static final String CONF_KEY = "streamforge.conf";

    private static final String DEFAULT_ENV = "local";
    private static final String CLASSPATH_CONFIG = "/streamforge.properties";
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^}:]+)(?::([^}]*))?}");
    private static final Pattern SENSITIVE_KEY =
            Pattern.compile(".*(password|passwd|secret|token|credential).*", Pattern.CASE_INSENSITIVE);

    private final Map<String, String> values;

    private JobConfig(Map<String, String> values) {
        this.values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    /**
     * Loads configuration from the classpath, an optional external file and CLI arguments.
     */
    public static JobConfig load(String[] args) {
        Map<String, String> cli = parseArgs(args);
        String confPath = firstNonBlank(cli.get("conf"), cli.get(CONF_KEY));
        String env = firstNonBlank(cli.get("env"), cli.get(ENV_KEY));
        String job = firstNonBlank(cli.get("job"), cli.get(JOB_KEY));

        Map<String, String> merged = new LinkedHashMap<>();
        if (confPath != null) {
            loadFile(Path.of(confPath), merged);
            if (env == null) {
                env = firstNonBlank(merged.get(ENV_KEY), DEFAULT_ENV);
            }
        } else {
            loadClasspath(CLASSPATH_CONFIG, merged);
            if (env == null) {
                env = firstNonBlank(merged.get(ENV_KEY), DEFAULT_ENV);
            }
            loadClasspath("/streamforge-" + env + ".properties", merged);
        }

        merged.put(ENV_KEY, env);
        if (confPath != null) {
            merged.put(CONF_KEY, confPath);
        }
        if (job != null) {
            merged.put(JOB_KEY, job);
        }

        for (Map.Entry<String, String> entry : cli.entrySet()) {
            String key = entry.getKey();
            if (!"conf".equals(key) && !"env".equals(key) && !"job".equals(key)
                    && !CONF_KEY.equals(key) && !ENV_KEY.equals(key) && !JOB_KEY.equals(key)) {
                merged.put(key, entry.getValue());
            }
        }
        return new JobConfig(merged);
    }

    /**
     * Creates a configuration directly from a map, primarily for tests and embedded use.
     */
    public static JobConfig of(Map<String, String> values) {
        return new JobConfig(values);
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> parsed = new LinkedHashMap<>();
        if (args == null) {
            return parsed;
        }
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg == null || !arg.startsWith("--")) {
                throw new ConfigurationException(
                        "Unsupported argument '" + arg + "'. Use --key value or --key=value.");
            }
            String body = arg.substring(2);
            if (body.isEmpty()) {
                throw new ConfigurationException("Argument name must not be empty.");
            }
            int equals = body.indexOf('=');
            if (equals >= 0) {
                parsed.put(body.substring(0, equals), body.substring(equals + 1));
            } else {
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new ConfigurationException("Missing value for argument: --" + body);
                }
                parsed.put(body, args[++i]);
            }
        }
        return parsed;
    }

    private static void loadClasspath(String resource, Map<String, String> target) {
        try (InputStream input = JobConfig.class.getResourceAsStream(resource)) {
            if (input == null) {
                return;
            }
            Properties properties = new Properties();
            properties.load(new java.io.InputStreamReader(input, StandardCharsets.UTF_8));
            copy(properties, target);
        } catch (IOException e) {
            throw new ConfigurationException("Failed to read classpath configuration " + resource, e);
        }
    }

    private static void loadFile(Path path, Map<String, String> target) {
        if (!Files.isRegularFile(path)) {
            throw new ConfigurationException("Configuration file not found: " + path.toAbsolutePath());
        }
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            Properties properties = new Properties();
            properties.load(reader);
            copy(properties, target);
        } catch (IOException e) {
            throw new ConfigurationException("Failed to read configuration file " + path.toAbsolutePath(), e);
        }
    }

    private static void copy(Properties properties, Map<String, String> target) {
        for (String name : properties.stringPropertyNames()) {
            target.put(name, properties.getProperty(name));
        }
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    /**
     * Returns the raw value or {@code null}, resolving placeholders.
     */
    public String get(String key) {
        String raw = values.get(key);
        if (raw == null) {
            return null;
        }
        return resolvePlaceholders(key, raw);
    }

    public String getOrDefault(String key, String defaultValue) {
        String value = get(key);
        return value == null ? defaultValue : value;
    }

    public String getRequired(String key) {
        String value = get(key);
        if (value == null || value.isBlank()) {
            throw new ConfigurationException("Missing required configuration key: " + key);
        }
        return value;
    }

    public int getInt(String key, int defaultValue) {
        String value = get(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new ConfigurationException(
                    "Configuration key '" + key + "' is not a valid integer: " + value, e);
        }
    }

    public int getRequiredInt(String key) {
        try {
            return Integer.parseInt(getRequired(key).trim());
        } catch (NumberFormatException e) {
            throw new ConfigurationException(
                    "Configuration key '" + key + "' is not a valid integer.", e);
        }
    }

    public long getLong(String key, long defaultValue) {
        String value = get(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new ConfigurationException(
                    "Configuration key '" + key + "' is not a valid long: " + value, e);
        }
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        String value = get(key);
        return value == null || value.isBlank() ? defaultValue : Boolean.parseBoolean(value.trim());
    }

    public List<String> getList(String key) {
        String value = get(key);
        if (value == null || value.isBlank()) {
            return List.of();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(item -> !item.isEmpty())
                .toList();
    }

    public boolean contains(String key) {
        return values.containsKey(key);
    }

    public String getEnvironment() {
        return getOrDefault(ENV_KEY, DEFAULT_ENV);
    }

    /**
     * Returns an immutable snapshot with all placeholders resolved. Unresolved
     * placeholders fail fast. Sensitive values are intentionally not masked here
     * because Flink may need them at runtime.
     */
    public Map<String, String> asMap() {
        Map<String, String> resolved = new LinkedHashMap<>();
        values.keySet().forEach(key -> resolved.put(key, get(key)));
        return Collections.unmodifiableMap(resolved);
    }

    /**
     * Passes all entries under a prefix to a consumer with the prefix removed.
     * This keeps connector-specific Kafka or JDBC properties out of the job code.
     */
    public void forEachWithPrefix(String prefix, BiConsumer<String, String> consumer) {
        for (String key : values.keySet()) {
            if (key.startsWith(prefix)) {
                consumer.accept(key.substring(prefix.length()), get(key));
            }
        }
    }

    public ParameterTool toParameterTool() {
        return ParameterTool.fromMap(asMap());
    }

    private String resolvePlaceholders(String key, String raw) {
        Matcher matcher = PLACEHOLDER.matcher(raw);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String name = matcher.group(1);
            String fallback = matcher.group(2);
            String value = System.getProperty(name);
            if (value == null) {
                value = System.getenv(name);
            }
            if (value == null) {
                if (fallback != null) {
                    value = fallback;
                } else {
                    throw new ConfigurationException(
                            "Unresolved placeholder ${" + name + "} in configuration key '" + key + "'");
                }
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder("JobConfig{");
        boolean first = true;
        for (Map.Entry<String, String> entry : values.entrySet()) {
            if (!first) {
                builder.append(", ");
            }
            first = false;
            String display = SENSITIVE_KEY.matcher(entry.getKey()).matches() ? "******" : entry.getValue();
            builder.append(entry.getKey()).append('=').append(display);
        }
        return builder.append('}').toString();
    }

    /**
     * Lower-cases a value, useful for enum-like configuration keys.
     */
    public static String normalize(String value) {
        return value == null ? null : value.trim().toLowerCase(Locale.ROOT);
    }
}
