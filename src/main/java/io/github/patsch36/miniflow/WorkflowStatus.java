package io.github.patsch36.miniflow;

/**
 * Overall status of a completed workflow execution.
 */
public enum WorkflowStatus {
    /** All tasks completed successfully. */
    SUCCESS,
    /** At least one task failed. */
    FAILED
}
