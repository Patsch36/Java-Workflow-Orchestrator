package io.github.patsch36.miniflow;

/**
 * Determines how a workflow behaves when a task fails.
 */
public enum FailureStrategy {

    /**
     * Stop executing as soon as any task fails.
     * All tasks that have not yet started are marked {@link io.github.patsch36.miniflow.core.TaskStatus#SKIPPED}.
     */
    FAIL_FAST,

    /**
     * Continue executing independent tasks even after a failure.
     * Tasks whose dependencies failed are marked
     * {@link io.github.patsch36.miniflow.core.TaskStatus#SKIPPED}.
     */
    CONTINUE
}
