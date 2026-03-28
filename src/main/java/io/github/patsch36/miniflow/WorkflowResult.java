package io.github.patsch36.miniflow;

import io.github.patsch36.miniflow.core.TaskResult;
import io.github.patsch36.miniflow.core.TaskStatus;

import java.util.Collections;
import java.util.Map;

/**
 * The aggregated result of a complete workflow execution.
 *
 * @param workflowId  the workflow identifier
 * @param status      the overall {@link WorkflowStatus}
 * @param taskResults per-task results keyed by task name
 * @param durationMs  total wall-clock time for the workflow in milliseconds
 */
public record WorkflowResult(
        String workflowId,
        WorkflowStatus status,
        Map<String, TaskResult> taskResults,
        long durationMs
) {

    /**
     * Canonical constructor — wraps the map in an unmodifiable view.
     */
    public WorkflowResult {
        taskResults = Collections.unmodifiableMap(taskResults);
    }

    /** Returns {@code true} if all tasks completed successfully. */
    public boolean isSuccess() {
        return status == WorkflowStatus.SUCCESS;
    }

    /** Returns {@code true} if at least one task failed. */
    public boolean isFailed() {
        return status == WorkflowStatus.FAILED;
    }

    /**
     * Returns the {@link TaskResult} for a specific task.
     *
     * @param taskName the task name
     * @return the result, or {@code null} if the task was not executed
     */
    public TaskResult taskResult(String taskName) {
        return taskResults.get(taskName);
    }

    /**
     * Returns the count of tasks that completed with the given status.
     *
     * @param status the status to count
     * @return number of tasks with that status
     */
    public long countByStatus(TaskStatus status) {
        return taskResults.values().stream()
                .filter(r -> r.status() == status)
                .count();
    }

    @Override
    public String toString() {
        return "WorkflowResult{id='%s', status=%s, tasks=%d, durationMs=%d}"
                .formatted(workflowId, status, taskResults.size(), durationMs);
    }
}
