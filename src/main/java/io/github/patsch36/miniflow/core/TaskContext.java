package io.github.patsch36.miniflow.core;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe store that holds the results produced by completed tasks.
 *
 * <p>Tasks read upstream results via {@link #result(String)} and the executor
 * writes results via {@link #put(String, Object)} as each task completes.
 */
public final class TaskContext {

    private final Map<String, Object> results = new ConcurrentHashMap<>();

    /**
     * Returns the result produced by the task with the given name.
     *
     * @param taskName the name of the upstream task
     * @param <T>      the expected result type
     * @return the result value, or {@code null} if the task produced no value
     * @throws ClassCastException   if the stored result cannot be cast to {@code T}
     * @throws IllegalArgumentException if no result exists for the given task name
     */
    @SuppressWarnings("unchecked")
    public <T> T result(String taskName) {
        if (!results.containsKey(taskName)) {
            throw new IllegalArgumentException(
                    "No result found for task '" + taskName + "'. "
                    + "Ensure '" + taskName + "' is declared as a dependency.");
        }
        Object value = results.get(taskName);
        if (value instanceof NullSentinel) {
            return null;
        }
        return (T) value;
    }

    /**
     * Stores the result produced by a task. Called by the execution engine.
     *
     * @param taskName the name of the task that produced the result
     * @param value    the result value (may be {@code null})
     */
    public void put(String taskName, Object value) {
        if (value == null) {
            // ConcurrentHashMap does not permit null values — use a sentinel
            results.put(taskName, NullSentinel.INSTANCE);
        } else {
            results.put(taskName, value);
        }
    }

    /**
     * Returns true if a result has been stored for the given task name.
     *
     * @param taskName the task name to check
     * @return {@code true} if a result is present
     */
    public boolean hasResult(String taskName) {
        return results.containsKey(taskName);
    }

    /**
     * Returns an unmodifiable snapshot of all stored results.
     *
     * @return immutable view of the result map
     */
    public Map<String, Object> snapshot() {
        return Collections.unmodifiableMap(results);
    }

    /** Sentinel used internally to represent a {@code null} task result. */
    private static final class NullSentinel {
        static final NullSentinel INSTANCE = new NullSentinel();

        private NullSentinel() {}
    }
}
