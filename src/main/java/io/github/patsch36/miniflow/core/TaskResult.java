package io.github.patsch36.miniflow.core;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;

/**
 * The result of executing a single task.
 *
 * @param taskName  the name of the task
 * @param status    the final {@link TaskStatus}
 * @param value     the value returned by the task, or {@code null}
 * @param error     the exception that caused failure, or {@code null}
 * @param durationMs wall-clock time the task took to execute in milliseconds
 */
public record TaskResult(
        String taskName,
        TaskStatus status,
        Object value,
        Throwable error,
        long durationMs
) {

    /**
     * Creates a successful result.
     *
     * @param taskName   the task name
     * @param value      the produced value (may be {@code null})
     * @param durationMs execution time in milliseconds
     * @return a new {@code TaskResult} with {@link TaskStatus#SUCCESS}
     */
    public static TaskResult success(String taskName, Object value, long durationMs) {
        return new TaskResult(taskName, TaskStatus.SUCCESS, value, null, durationMs);
    }

    /**
     * Creates a failed result.
     *
     * @param taskName   the task name
     * @param error      the exception that caused the failure
     * @param durationMs execution time in milliseconds
     * @return a new {@code TaskResult} with {@link TaskStatus#FAILED}
     */
    public static TaskResult failure(String taskName, Throwable error, long durationMs) {
        return new TaskResult(taskName, TaskStatus.FAILED, null, error, durationMs);
    }

    /**
     * Creates a skipped result (set when upstream tasks failed under {@code FAIL_FAST}).
     *
     * @param taskName the task name
     * @return a new {@code TaskResult} with {@link TaskStatus#SKIPPED}
     */
    public static TaskResult skipped(String taskName) {
        return new TaskResult(taskName, TaskStatus.SKIPPED, null, null, 0L);
    }

    /** Returns {@code true} if the task completed successfully. */
    public boolean isSuccess() {
        return status == TaskStatus.SUCCESS;
    }

    /** Returns {@code true} if the task failed. */
    public boolean isFailed() {
        return status == TaskStatus.FAILED;
    }

    /** Returns {@code true} if the task was skipped. */
    public boolean isSkipped() {
        return status == TaskStatus.SKIPPED;
    }

    /** Returns the produced value wrapped in an {@link Optional}. */
    @SuppressWarnings("unchecked")
    public <T> Optional<T> valueAs(Class<T> type) {
        if (value == null) return Optional.empty();
        return Optional.of(type.cast(value));
    }
}
