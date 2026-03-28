package io.github.patsch36.miniflow.plugin;

import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskResult;

/**
 * Lifecycle listener for workflow and task events.
 *
 * <p>Register implementations via {@link io.github.patsch36.miniflow.WorkflowBuilder#withListener(WorkflowListener)}.
 * All methods have default no-op implementations so you only override what you need:
 *
 * <pre>{@code
 * workflow.withListener(new WorkflowListener() {
 *     public void onTaskFailed(String taskName, Throwable error) {
 *         alertingService.notify("Task " + taskName + " failed", error);
 *     }
 * });
 * }</pre>
 */
public interface WorkflowListener {

    /**
     * Called immediately before workflow execution begins.
     *
     * @param workflowId the workflow identifier
     */
    default void onWorkflowStart(String workflowId) {}

    /**
     * Called after all tasks have been attempted (successfully or not).
     *
     * @param result the aggregated workflow result
     */
    default void onWorkflowComplete(WorkflowResult result) {}

    /**
     * Called immediately before a task starts executing.
     *
     * @param taskName the name of the task about to run
     */
    default void onTaskStart(String taskName) {}

    /**
     * Called after a task completes successfully.
     *
     * @param taskName the name of the completed task
     * @param result   the task result
     */
    default void onTaskComplete(String taskName, TaskResult result) {}

    /**
     * Called after a task fails (all retries exhausted).
     *
     * @param taskName the name of the failed task
     * @param error    the exception that caused the failure
     */
    default void onTaskFailed(String taskName, Throwable error) {}

    /**
     * Called when a task is skipped due to an upstream failure.
     *
     * @param taskName the name of the skipped task
     */
    default void onTaskSkipped(String taskName) {}
}
