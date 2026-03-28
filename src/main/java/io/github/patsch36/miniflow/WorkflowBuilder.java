package io.github.patsch36.miniflow;

import io.github.patsch36.miniflow.core.Task;
import io.github.patsch36.miniflow.dag.DependencyGraph;
import io.github.patsch36.miniflow.dag.TopologicalSort;
import io.github.patsch36.miniflow.execution.WorkflowExecutor;
import io.github.patsch36.miniflow.plugin.WorkflowListener;
import io.github.patsch36.miniflow.retry.RetryPolicy;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Fluent builder for constructing a {@link Workflow}.
 *
 * <p>Example:
 * <pre>{@code
 * Workflow wf = Workflow.builder()
 *     .task("fetch-data",  () -> fetchFromApi())
 *     .task("transform",   ctx -> transform(ctx.result("fetch-data")))
 *     .task("load",        ctx -> loadToDb(ctx.result("transform")))
 *     .dependsOn("transform", "fetch-data")
 *     .dependsOn("load",      "transform")
 *     .retryOn("fetch-data",  RetryPolicy.exponential(3, 500))
 *     .withListener(new LoggingListener())
 *     .failureStrategy(FailureStrategy.FAIL_FAST)
 *     .threadPoolSize(4)
 *     .build();
 *
 * WorkflowResult result = wf.execute();
 * }</pre>
 */
public final class WorkflowBuilder {

    private String workflowId = UUID.randomUUID().toString();
    private final Map<String, Task<?>> tasks = new LinkedHashMap<>();
    private final DependencyGraph graph = new DependencyGraph();
    private final Map<String, RetryPolicy> retryPolicies = new LinkedHashMap<>();
    private final List<WorkflowListener> listeners = new ArrayList<>();
    private FailureStrategy failureStrategy = FailureStrategy.FAIL_FAST;
    private int threadPoolSize = Runtime.getRuntime().availableProcessors();

    WorkflowBuilder() {}

    // -------------------------------------------------------------------------
    // Task registration
    // -------------------------------------------------------------------------

    /**
     * Registers a task that ignores the context (no upstream data needed).
     *
     * @param name     unique task name
     * @param supplier the work to perform
     * @param <T>      the produced type
     * @return this builder
     */
    public <T> WorkflowBuilder task(String name, Supplier<T> supplier) {
        return task(name, ctx -> supplier.get());
    }

    /**
     * Registers a task that receives the shared {@link io.github.patsch36.miniflow.core.TaskContext}.
     *
     * @param name unique task name
     * @param task the task implementation
     * @param <T>  the produced type
     * @return this builder
     */
    public <T> WorkflowBuilder task(String name, Task<T> task) {
        Objects.requireNonNull(name, "task name must not be null");
        Objects.requireNonNull(task, "task must not be null");
        if (tasks.containsKey(name)) {
            throw new WorkflowException("Duplicate task name: '" + name + "'");
        }
        tasks.put(name, task);
        graph.addNode(name);
        return this;
    }

    // -------------------------------------------------------------------------
    // Dependencies
    // -------------------------------------------------------------------------

    /**
     * Declares that {@code task} must not start until {@code dependsOnTask} has completed.
     *
     * @param task         the dependent task name
     * @param dependsOnTask the prerequisite task name
     * @return this builder
     */
    public WorkflowBuilder dependsOn(String task, String dependsOnTask) {
        graph.addEdge(task, dependsOnTask);
        return this;
    }

    // -------------------------------------------------------------------------
    // Retry
    // -------------------------------------------------------------------------

    /**
     * Attaches a retry policy to a specific task.
     *
     * @param taskName the task to configure
     * @param policy   the retry policy
     * @return this builder
     */
    public WorkflowBuilder retryOn(String taskName, RetryPolicy policy) {
        Objects.requireNonNull(taskName, "taskName must not be null");
        Objects.requireNonNull(policy, "policy must not be null");
        retryPolicies.put(taskName, policy);
        return this;
    }

    // -------------------------------------------------------------------------
    // Plugins / listeners
    // -------------------------------------------------------------------------

    /**
     * Registers a lifecycle listener.
     *
     * @param listener the listener to add
     * @return this builder
     */
    public WorkflowBuilder withListener(WorkflowListener listener) {
        Objects.requireNonNull(listener, "listener must not be null");
        listeners.add(listener);
        return this;
    }

    // -------------------------------------------------------------------------
    // Configuration
    // -------------------------------------------------------------------------

    /**
     * Sets the workflow identifier (used in logs and results).
     *
     * @param workflowId a human-readable identifier
     * @return this builder
     */
    public WorkflowBuilder id(String workflowId) {
        Objects.requireNonNull(workflowId, "workflowId must not be null");
        this.workflowId = workflowId;
        return this;
    }

    /**
     * Sets the failure strategy. Default is {@link FailureStrategy#FAIL_FAST}.
     *
     * @param strategy the failure strategy
     * @return this builder
     */
    public WorkflowBuilder failureStrategy(FailureStrategy strategy) {
        Objects.requireNonNull(strategy, "strategy must not be null");
        this.failureStrategy = strategy;
        return this;
    }

    /**
     * Sets the number of threads in the worker thread pool.
     * Defaults to {@link Runtime#availableProcessors()}.
     *
     * @param size thread pool size (must be >= 1)
     * @return this builder
     */
    public WorkflowBuilder threadPoolSize(int size) {
        if (size < 1) throw new IllegalArgumentException("threadPoolSize must be >= 1");
        this.threadPoolSize = size;
        return this;
    }

    // -------------------------------------------------------------------------
    // Build
    // -------------------------------------------------------------------------

    /**
     * Validates the workflow configuration and builds a {@link Workflow} ready to execute.
     *
     * @return a new {@link Workflow}
     * @throws WorkflowException         if the workflow has no tasks
     * @throws CyclicDependencyException if the dependency graph contains a cycle
     */
    public Workflow build() {
        if (tasks.isEmpty()) {
            throw new WorkflowException("A workflow must contain at least one task.");
        }
        // Validate: topological sort throws CyclicDependencyException if there's a cycle
        TopologicalSort.sort(graph);

        ExecutorService executorService = Executors.newFixedThreadPool(threadPoolSize,
                r -> {
                    Thread t = new Thread(r, "miniflow-worker");
                    t.setDaemon(true);
                    return t;
                });

        WorkflowExecutor executor = new WorkflowExecutor(
                workflowId, graph, tasks, retryPolicies,
                failureStrategy, listeners, executorService);

        return new Workflow(workflowId, executor, executorService);
    }
}
