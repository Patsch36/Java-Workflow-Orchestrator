package io.github.patsch36.miniflow;

import io.github.patsch36.miniflow.execution.WorkflowExecutor;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * A configured, executable workflow.
 *
 * <p>Create instances via the fluent builder:
 * <pre>{@code
 * Workflow wf = Workflow.builder()
 *     .task("fetch-data",  () -> fetchFromApi())
 *     .task("transform",   ctx -> transform(ctx.result("fetch-data")))
 *     .task("load",        ctx -> loadToDb(ctx.result("transform")))
 *     .dependsOn("transform", "fetch-data")
 *     .dependsOn("load",      "transform")
 *     .build();
 *
 * WorkflowResult result = wf.execute();
 * }</pre>
 *
 * <p>A {@code Workflow} instance is single-use. To re-run the same workflow,
 * call {@link #builder()} again and build a fresh instance.
 */
public final class Workflow {

    private final String workflowId;
    private final WorkflowExecutor executor;
    private final ExecutorService threadPool;

    Workflow(String workflowId, WorkflowExecutor executor, ExecutorService threadPool) {
        this.workflowId = workflowId;
        this.executor = executor;
        this.threadPool = threadPool;
    }

    /**
     * Returns a new {@link WorkflowBuilder}.
     *
     * @return a fresh builder
     */
    public static WorkflowBuilder builder() {
        return new WorkflowBuilder();
    }

    /**
     * Executes the workflow synchronously, blocking until all tasks complete.
     *
     * <p>The internal thread pool is shut down gracefully after execution.
     *
     * @return the aggregated {@link WorkflowResult}
     */
    public WorkflowResult execute() {
        try {
            return executor.execute();
        } finally {
            shutdownPool();
        }
    }

    /**
     * Returns the workflow identifier.
     *
     * @return the workflow id
     */
    public String getId() {
        return workflowId;
    }

    private void shutdownPool() {
        threadPool.shutdown();
        try {
            if (!threadPool.awaitTermination(30, TimeUnit.SECONDS)) {
                threadPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            threadPool.shutdownNow();
        }
    }
}
