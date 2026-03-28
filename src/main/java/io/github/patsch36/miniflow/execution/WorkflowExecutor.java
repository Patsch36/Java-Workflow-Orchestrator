package io.github.patsch36.miniflow.execution;

import io.github.patsch36.miniflow.FailureStrategy;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.WorkflowStatus;
import io.github.patsch36.miniflow.core.Task;
import io.github.patsch36.miniflow.core.TaskContext;
import io.github.patsch36.miniflow.core.TaskResult;
import io.github.patsch36.miniflow.dag.DependencyGraph;
import io.github.patsch36.miniflow.dag.TopologicalSort;
import io.github.patsch36.miniflow.plugin.WorkflowListener;
import io.github.patsch36.miniflow.retry.RetryPolicy;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Executes a workflow DAG respecting dependency ordering and enabling
 * maximum parallelism via {@link CompletableFuture}.
 *
 * <p>Each task's {@link CompletableFuture} is wired to its dependency futures
 * using {@link CompletableFuture#allOf}, so tasks become eligible as soon as
 * all their predecessors complete — enabling true parallel execution of
 * independent branches.
 *
 * <p>This class is not thread-safe for construction; a new instance must be
 * created per workflow execution.
 */
public final class WorkflowExecutor {

    private final String workflowId;
    private final DependencyGraph graph;
    private final Map<String, Task<?>> tasks;
    private final Map<String, RetryPolicy> retryPolicies;
    private final FailureStrategy failureStrategy;
    private final List<WorkflowListener> listeners;
    private final ExecutorService executor;

    private final TaskContext context = new TaskContext();
    private final Map<String, TaskResult> results = new ConcurrentHashMap<>();
    private final AtomicBoolean aborted = new AtomicBoolean(false);

    /**
     * Constructs a {@code WorkflowExecutor}.
     *
     * @param workflowId      workflow identifier for logging and results
     * @param graph           the task dependency graph
     * @param tasks           map of task name → task implementation
     * @param retryPolicies   map of task name → retry policy (may be empty)
     * @param failureStrategy behaviour when a task fails
     * @param listeners       lifecycle listeners (may be empty)
     * @param executor        thread pool to run tasks in
     */
    public WorkflowExecutor(String workflowId,
                            DependencyGraph graph,
                            Map<String, Task<?>> tasks,
                            Map<String, RetryPolicy> retryPolicies,
                            FailureStrategy failureStrategy,
                            List<WorkflowListener> listeners,
                            ExecutorService executor) {
        this.workflowId = workflowId;
        this.graph = graph;
        this.tasks = Map.copyOf(tasks);
        this.retryPolicies = Map.copyOf(retryPolicies);
        this.failureStrategy = failureStrategy;
        this.listeners = List.copyOf(listeners);
        this.executor = executor;
    }

    /**
     * Runs the workflow and blocks until all tasks have completed or been skipped.
     *
     * @return the aggregated {@link WorkflowResult}
     */
    public WorkflowResult execute() {
        long workflowStart = System.currentTimeMillis();
        notifyWorkflowStart();

        // Process tasks in topological order so each task can look up its deps' futures
        List<String> sortedTasks = TopologicalSort.sort(graph);
        Map<String, CompletableFuture<TaskResult>> taskFutures = new LinkedHashMap<>();

        for (String taskName : sortedTasks) {
            List<CompletableFuture<TaskResult>> depFutures = graph.getDependencies(taskName)
                    .stream()
                    .map(taskFutures::get)
                    .toList();

            CompletableFuture<TaskResult> taskFuture;

            if (depFutures.isEmpty()) {
                // No dependencies — submit immediately
                taskFuture = CompletableFuture.supplyAsync(() -> runTask(taskName), executor);
            } else {
                // Wait for all direct dependencies, then decide whether to run or skip
                CompletableFuture<Void> allDeps =
                        CompletableFuture.allOf(depFutures.toArray(new CompletableFuture<?>[0]));

                taskFuture = allDeps.thenApplyAsync(ignored -> {
                    // Skip if any direct dependency did not succeed, or workflow was aborted
                    boolean anyDepNotSuccess = depFutures.stream()
                            .map(f -> f.getNow(null))
                            .anyMatch(r -> r == null || !r.isSuccess());

                    if (anyDepNotSuccess || aborted.get()) {
                        TaskResult skipped = TaskResult.skipped(taskName);
                        results.put(taskName, skipped);
                        notifyTaskSkipped(taskName);
                        return skipped;
                    }
                    return runTask(taskName);
                }, executor);
            }

            taskFutures.put(taskName, taskFuture);
        }

        // Block until ALL task futures have resolved (successfully or as skipped/failed)
        try {
            CompletableFuture.allOf(
                    taskFutures.values().toArray(new CompletableFuture<?>[0])).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // Task-level exceptions are captured inside runTask; futures never complete exceptionally
        }

        long workflowEnd = System.currentTimeMillis();

        // Defensive: mark any unreached tasks as SKIPPED
        for (String node : graph.getNodes()) {
            results.computeIfAbsent(node, TaskResult::skipped);
        }

        boolean anyFailed = results.values().stream().anyMatch(TaskResult::isFailed);
        WorkflowStatus status = anyFailed ? WorkflowStatus.FAILED : WorkflowStatus.SUCCESS;

        WorkflowResult result = new WorkflowResult(workflowId, status, results, workflowEnd - workflowStart);
        notifyWorkflowComplete(result);
        return result;
    }

    // -------------------------------------------------------------------------
    // Internal machinery
    // -------------------------------------------------------------------------

    private TaskResult runTask(String taskName) {
        if (aborted.get()) {
            TaskResult skipped = TaskResult.skipped(taskName);
            results.put(taskName, skipped);
            notifyTaskSkipped(taskName);
            return skipped;
        }

        notifyTaskStart(taskName);
        long start = System.currentTimeMillis();

        try {
            RetryPolicy policy = retryPolicies.getOrDefault(taskName, RetryPolicy.fixed(1));
            Task<?> task = tasks.get(taskName);

            Object value = policy.execute(taskName, () -> task.execute(context));
            context.put(taskName, value);

            long duration = System.currentTimeMillis() - start;
            TaskResult result = TaskResult.success(taskName, value, duration);
            results.put(taskName, result);
            notifyTaskComplete(taskName, result);
            return result;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long duration = System.currentTimeMillis() - start;
            TaskResult result = TaskResult.failure(taskName, e, duration);
            results.put(taskName, result);
            notifyTaskFailed(taskName, e);
            handleFailure();
            return result;
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - start;
            TaskResult result = TaskResult.failure(taskName, e, duration);
            results.put(taskName, result);
            notifyTaskFailed(taskName, e);
            handleFailure();
            return result;
        }
    }

    private void handleFailure() {
        if (failureStrategy == FailureStrategy.FAIL_FAST) {
            aborted.set(true);
        }
    }

    // -------------------------------------------------------------------------
    // Listener notification helpers
    // -------------------------------------------------------------------------

    private void notifyWorkflowStart() {
        listeners.forEach(l -> l.onWorkflowStart(workflowId));
    }

    private void notifyWorkflowComplete(WorkflowResult result) {
        listeners.forEach(l -> l.onWorkflowComplete(result));
    }

    private void notifyTaskStart(String taskName) {
        listeners.forEach(l -> l.onTaskStart(taskName));
    }

    private void notifyTaskComplete(String taskName, TaskResult result) {
        listeners.forEach(l -> l.onTaskComplete(taskName, result));
    }

    private void notifyTaskFailed(String taskName, Throwable error) {
        listeners.forEach(l -> l.onTaskFailed(taskName, error));
    }

    private void notifyTaskSkipped(String taskName) {
        listeners.forEach(l -> l.onTaskSkipped(taskName));
    }
}
