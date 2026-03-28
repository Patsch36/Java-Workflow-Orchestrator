package io.github.patsch36.miniflow.core;

/**
 * Status of an individual task within a workflow execution.
 */
public enum TaskStatus {
    /** Task is waiting for its dependencies to complete. */
    PENDING,
    /** Task is currently executing. */
    RUNNING,
    /** Task completed successfully. */
    SUCCESS,
    /** Task threw an exception and all retry attempts were exhausted. */
    FAILED,
    /** Task was skipped because an upstream dependency failed and the workflow uses {@code FAIL_FAST}. */
    SKIPPED
}
