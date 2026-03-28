# MiniFlow — API Documentation

Complete reference for all public classes, interfaces, and methods in MiniFlow `0.1.0`.

---

## Table of Contents

1. [Getting Started](#1-getting-started)
2. [Public API — Entry Points](#2-public-api--entry-points)
   - [Workflow](#workflow)
   - [WorkflowBuilder](#workflowbuilder)
   - [WorkflowResult](#workflowresult)
3. [Task Definition](#3-task-definition)
   - [Task\<T\>](#taskt)
   - [TaskContext](#taskcontext)
   - [TaskResult](#taskresult)
   - [TaskStatus](#taskstatus)
4. [Retry Policies](#4-retry-policies)
   - [RetryPolicy](#retrypolicy)
   - [RetryConfig](#retryconfig)
5. [Failure Strategies](#5-failure-strategies)
   - [FailureStrategy](#failurestrategy)
6. [Plugin System](#6-plugin-system)
   - [WorkflowListener](#workflowlistener)
   - [LoggingListener](#logginglistener)
7. [DAG Internals](#7-dag-internals)
   - [DependencyGraph](#dependencygraph)
   - [TopologicalSort](#topologicalsort)
8. [Exception Hierarchy](#8-exception-hierarchy)
9. [Thread Safety](#9-thread-safety)
10. [Examples Index](#10-examples-index)

---

## 1. Getting Started

Add the dependency to your `pom.xml`:

```xml
<dependency>
    <groupId>io.github.patsch36</groupId>
    <artifactId>miniflow</artifactId>
    <version>0.1.0</version>
</dependency>
```

Minimal example:

```java
import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;

WorkflowResult result = Workflow.builder()
    .task("step-1", () -> "hello")
    .task("step-2", ctx -> ctx.<String>result("step-1") + " world")
    .dependsOn("step-2", "step-1")
    .build()
    .execute();

result.taskResult("step-2").valueAs(String.class).ifPresent(System.out::println);
// hello world
```

---

## 2. Public API — Entry Points

### Workflow

`io.github.patsch36.miniflow.Workflow`

The top-level handle to a built workflow. Obtained via `Workflow.builder()`.

```java
public final class Workflow
```

| Method | Return type | Description |
|---|---|---|
| `builder()` | `WorkflowBuilder` | Create a new fluent builder. Static factory. |
| `execute()` | `WorkflowResult` | Run the workflow synchronously. Blocks until all tasks finish (or are skipped). Shuts down the internal thread pool when done. |
| `getId()` | `String` | Returns the workflow identifier set via `.id(...)` on the builder, or a random UUID if not set. |

A `Workflow` is **single-use** — calling `execute()` a second time after the thread pool is shut down will throw.

---

### WorkflowBuilder

`io.github.patsch36.miniflow.WorkflowBuilder`

Fluent builder for composing a workflow. Obtained via `Workflow.builder()`.

```java
public final class WorkflowBuilder
```

#### Registering tasks

```java
// Task with no context access (uses Supplier<T>)
public <T> WorkflowBuilder task(String name, Supplier<T> supplier)

// Task with access to upstream results (uses Task<T>, can throw checked exceptions)
public <T> WorkflowBuilder task(String name, Task<T> task)
```

- `name` must be unique within the workflow.
- The return value of the task lambda is stored in `TaskContext` under `name` for downstream tasks.
- Both overloads are interchangeable; use the `ctx ->` form whenever you need upstream results or throw checked exceptions.

#### Declaring dependencies

```java
public WorkflowBuilder dependsOn(String task, String dependsOnTask)
```

Declares that `task` must not start until `dependsOnTask` has completed (successfully or otherwise). Both tasks must have been registered before calling this.

Multiple calls create a multi-dependency fan-in:

```java
.dependsOn("merge", "a")
.dependsOn("merge", "b")
.dependsOn("merge", "c")
// merge waits for a, b, and c
```

#### Attaching retry policies

```java
public WorkflowBuilder retryOn(String taskName, RetryPolicy policy)
```

Attaches a `RetryPolicy` to a specific task. See [Retry Policies](#4-retry-policies).

#### Observing execution

```java
public WorkflowBuilder withListener(WorkflowListener listener)
```

Registers a lifecycle listener. Multiple listeners can be registered; they are called in registration order. See [Plugin System](#6-plugin-system).

#### Configuring execution

```java
public WorkflowBuilder id(String workflowId)             // custom ID (default: random UUID)
public WorkflowBuilder failureStrategy(FailureStrategy)  // default: FAIL_FAST
public WorkflowBuilder threadPoolSize(int size)          // default: availableProcessors()
```

#### Building

```java
public Workflow build()
```

Validates the DAG (topological sort) and creates the `Workflow`. Throws:
- `WorkflowException` — if no tasks were registered.
- `CyclicDependencyException` — if the dependency graph contains a cycle.

---

### WorkflowResult

`io.github.patsch36.miniflow.WorkflowResult`

Immutable summary of a completed workflow execution. Java `record`.

```java
public record WorkflowResult(
    String workflowId,
    WorkflowStatus status,
    Map<String, TaskResult> taskResults,
    long durationMs
)
```

| Method | Return type | Description |
|---|---|---|
| `workflowId()` | `String` | The workflow's identifier. |
| `status()` | `WorkflowStatus` | `SUCCESS` if all tasks succeeded; `FAILED` if any task failed. |
| `taskResults()` | `Map<String, TaskResult>` | Unmodifiable map of all task results keyed by task name. |
| `durationMs()` | `long` | Total wall-clock execution time in milliseconds. |
| `taskResult(String name)` | `TaskResult` | Convenience: get a single task's result. Returns `null` if the task name is unknown. |
| `isSuccess()` | `boolean` | `true` when `status == SUCCESS`. |
| `isFailed()` | `boolean` | `true` when `status == FAILED`. |
| `countByStatus(TaskStatus)` | `long` | Count tasks in a given status across all results. |

### WorkflowStatus

`io.github.patsch36.miniflow.WorkflowStatus`

```java
public enum WorkflowStatus { SUCCESS, FAILED }
```

| Value | Meaning |
|---|---|
| `SUCCESS` | All tasks completed with `TaskStatus.SUCCESS`. |
| `FAILED` | At least one task completed with `TaskStatus.FAILED`. |

---

## 3. Task Definition

### Task\<T\>

`io.github.patsch36.miniflow.core.Task`

Functional interface representing one unit of work.

```java
@FunctionalInterface
public interface Task<T> {
    T execute(TaskContext context) throws Exception;
}
```

Use the `ctx ->` lambda form when:
- You need results from upstream tasks (`ctx.result("name")`).
- Your lambda throws a checked exception.

```java
// No upstream reads — Supplier shorthand
.task("fetch", () -> httpClient.get("/data"))

// Reads upstream result and throws checked IOException
.task("parse", ctx -> {
    String raw = ctx.result("fetch");
    return parser.parse(raw);   // throws IOException
})
```

---

### TaskContext

`io.github.patsch36.miniflow.core.TaskContext`

Shared, thread-safe blackboard for task results. Passed automatically to every `Task<T>` lambda. You never construct this yourself.

```java
public final class TaskContext
```

| Method | Signature | Description |
|---|---|---|
| `result` | `<T> T result(String taskName)` | Retrieve the result of an upstream task, cast to `T`. Throws `IllegalArgumentException` if not found. Throws `ClassCastException` on type mismatch. |
| `hasResult` | `boolean hasResult(String taskName)` | Check whether an upstream result exists without throwing. |
| `snapshot` | `Map<String, Object> snapshot()` | Unmodifiable snapshot of all currently stored results. Useful for diagnostics or bulk access. |
| `put` | `void put(String taskName, Object value)` | Stores a value (internal use; the executor calls this after each task). |

**Null values:** `ConcurrentHashMap` does not allow null keys or values. MiniFlow stores null results via an internal `NullSentinel` — `result()` transparently returns `null` when a task returned `null`.

```java
.task("maybe", () -> null)
.task("check", ctx -> {
    String val = ctx.result("maybe");  // val == null — safe
    return val == null ? "empty" : val;
})
.dependsOn("check", "maybe")
```

---

### TaskResult

`io.github.patsch36.miniflow.core.TaskResult`

Immutable result for a single task execution. Java `record`.

```java
public record TaskResult(
    String taskName,
    TaskStatus status,
    Object value,
    Throwable error,
    long durationMs
)
```

| Component | Type | Description |
|---|---|---|
| `taskName()` | `String` | Task name as registered in the builder. |
| `status()` | `TaskStatus` | Final status of this task. |
| `value()` | (internal) | Raw return value; access via `valueAs(Class<T>)`. |
| `error()` | `Throwable` | The exception that caused failure; `null` on success or skip. |
| `durationMs()` | `long` | Elapsed time for this task in milliseconds. `0` for skipped tasks. |

| Method | Return type | Description |
|---|---|---|
| `isSuccess()` | `boolean` | `status == SUCCESS`. |
| `isFailed()` | `boolean` | `status == FAILED`. |
| `isSkipped()` | `boolean` | `status == SKIPPED`. |
| `valueAs(Class<T>)` | `Optional<T>` | Type-safe access to the task's return value. Returns `Optional.empty()` for null, failed, or skipped results. |

```java
TaskResult r = result.taskResult("process");
r.valueAs(String.class).ifPresent(System.out::println);  // safe
r.error();           // non-null only when isFailed()
r.durationMs();      // 0 when isSkipped()
```

---

### TaskStatus

`io.github.patsch36.miniflow.core.TaskStatus`

```java
public enum TaskStatus { PENDING, RUNNING, SUCCESS, FAILED, SKIPPED }
```

| Value | Description |
|---|---|
| `PENDING` | Waiting for dependencies (internal state). |
| `RUNNING` | Currently executing (internal state). |
| `SUCCESS` | Completed and returned a value (or null). |
| `FAILED` | Threw an exception; all retry attempts exhausted. |
| `SKIPPED` | Not executed because an upstream dependency failed. |

---

## 4. Retry Policies

### RetryPolicy

`io.github.patsch36.miniflow.retry.RetryPolicy`

Wraps a `RetryConfig` and provides factory methods.

#### Factory methods

```java
// Retry immediately with no delay between attempts
RetryPolicy fixed(int maxAttempts)

// Retry with a constant delay between each attempt
RetryPolicy fixedDelay(int maxAttempts, long delayMs)

// Retry with exponentially growing delay (multiplier = 2.0)
// delays: initialDelayMs, initialDelayMs*2, initialDelayMs*4, ...
RetryPolicy exponential(int maxAttempts, long initialDelayMs)
```

#### Exception filtering

```java
// Only retry when the thrown exception is assignable to exceptionType
RetryPolicy onException(Class<? extends Throwable> exceptionType)

// Only retry when the thrown exception is assignable to one of the types
RetryPolicy onException(List<Class<? extends Throwable>> exceptionTypes)
```

These are **chained** onto the factory result:

```java
RetryPolicy.exponential(3, 100).onException(IOException.class)
// retry up to 3 times, with delays 100ms/200ms, but ONLY for IOException
```

#### Usage in builder

```java
.retryOn("task-name", RetryPolicy.fixed(3))
.retryOn("api-call",  RetryPolicy.exponential(5, 200).onException(IOException.class))
```

#### Retry behaviour table

| Strategy | Delays (3 attempts, 100 ms initial) |
|---|---|
| `fixed(3)` | immediate, immediate |
| `fixedDelay(3, 100)` | 100 ms, 100 ms |
| `exponential(3, 100)` | 100 ms, 200 ms |

The number of retries is `maxAttempts - 1` (first attempt + N-1 retries).

---

### RetryConfig

`io.github.patsch36.miniflow.retry.RetryConfig`

Immutable configuration record backing a `RetryPolicy`. Normally not used directly.

| Method | Return type | Description |
|---|---|---|
| `maxAttempts()` | `int` | Total attempts including first try (≥ 1). |
| `initialDelayMs()` | `long` | Delay before the second attempt (≥ 0). |
| `backoffMultiplier()` | `double` | Delay multiplier per subsequent attempt (≥ 1.0). |
| `retryOn()` | `List<Class<? extends Throwable>>` | Exception types that trigger a retry. Empty = retry on any. |
| `delayForAttempt(int attemptIndex)` | `long` | Compute delay before 0-based attempt index (0 = first attempt, delay = 0). |
| `isRetryable(Throwable)` | `boolean` | True if this exception should trigger a retry per the configured types. |

---

## 5. Failure Strategies

### FailureStrategy

`io.github.patsch36.miniflow.FailureStrategy`

Controls what happens to the workflow when a task fails.

```java
public enum FailureStrategy { FAIL_FAST, CONTINUE }
```

| Value | Behaviour |
|---|---|
| `FAIL_FAST` | *(default)* Sets an abort flag on first failure. Tasks that haven't started yet are marked `SKIPPED`. Running tasks complete. |
| `CONTINUE` | Continues executing all tasks whose upstream dependencies are still met. Only tasks that directly or transitively depend on the failed task are `SKIPPED`. |

Set via:

```java
.failureStrategy(FailureStrategy.CONTINUE)
```

**Failure propagation under CONTINUE:**

```
task-a (FAILS) → task-c (SKIPPED) → task-e (SKIPPED)
task-b (OK)    → task-d (OK)
```

Tasks `c` and `e` are skipped because their dependency chain includes a failure.
Task `d` runs normally because it depends only on the successful `b`.

---

## 6. Plugin System

### WorkflowListener

`io.github.patsch36.miniflow.plugin.WorkflowListener`

Interface for observing workflow lifecycle events. All methods have empty default implementations — implement only what you need.

```java
public interface WorkflowListener {

    default void onWorkflowStart(String workflowId) {}

    default void onWorkflowComplete(WorkflowResult result) {}

    default void onTaskStart(String taskName) {}

    default void onTaskComplete(String taskName, TaskResult result) {}

    default void onTaskFailed(String taskName, Throwable error) {}

    default void onTaskSkipped(String taskName) {}
}
```

| Method | Called when |
|---|---|
| `onWorkflowStart` | Just before the first task is submitted. |
| `onWorkflowComplete` | After all tasks have finished (succeeded, failed, or skipped). |
| `onTaskStart` | Immediately before a task's lambda is invoked. |
| `onTaskComplete` | After a task returns successfully. |
| `onTaskFailed` | After a task throws and all retries are exhausted. |
| `onTaskSkipped` | When a task is skipped due to an upstream failure. |

**Multiple listeners:** Call `.withListener(l)` multiple times. Listeners are invoked in registration order. Exceptions thrown inside a listener are silently swallowed to not affect workflow execution.

#### Custom listener example

```java
public class AuditListener implements WorkflowListener {

    @Override
    public void onTaskFailed(String taskName, Throwable error) {
        auditLog.write("FAILED " + taskName + ": " + error.getMessage());
    }

    @Override
    public void onWorkflowComplete(WorkflowResult result) {
        auditLog.write("DONE  " + result.workflowId() + " → " + result.status());
    }
}
```

---

### LoggingListener

`io.github.patsch36.miniflow.plugin.LoggingListener`

Built-in implementation that logs all lifecycle events via SLF4J.

```java
.withListener(new LoggingListener())
```

| Event | Log level | Message pattern |
|---|---|---|
| `onWorkflowStart` | INFO | `Workflow '{}' starting` |
| `onWorkflowComplete` | INFO | `Workflow '{}' completed with status {} in {} ms` |
| `onTaskStart` | INFO | `Task '{}' starting` |
| `onTaskComplete` | INFO | `Task '{}' completed in {} ms` |
| `onTaskFailed` | WARN | `Task '{}' failed: {}` (with stack trace) |
| `onTaskSkipped` | WARN | `Task '{}' skipped due to upstream failure` |

---

## 7. DAG Internals

These classes are part of the public API but typically used only for advanced scenarios (e.g., inspecting the execution plan before running).

### DependencyGraph

`io.github.patsch36.miniflow.dag.DependencyGraph`

Directed acyclic graph data structure. Nodes are task names. Edges represent "depends on" relationships.

```java
DependencyGraph graph = new DependencyGraph();
graph.addNode("a");
graph.addNode("b");
graph.addEdge("b", "a");   // b depends on a
```

| Method | Description |
|---|---|
| `addNode(String name)` | Register a task node (idempotent). |
| `addEdge(String dependent, String dependency)` | Add directed edge. Both nodes must exist. |
| `getNodes()` | Unmodifiable set of all node names. |
| `getDependents(String name)` | Tasks that depend on this task (outgoing edges). |
| `getDependencies(String name)` | Tasks this task depends on (incoming edges). |
| `computeInDegrees()` | Map of node → in-degree count (mutable copy, used by Kahn's algorithm). |
| `size()` | Number of nodes. |

---

### TopologicalSort

`io.github.patsch36.miniflow.dag.TopologicalSort`

Utility class implementing Kahn's BFS algorithm on a `DependencyGraph`.

```java
// Flat topological order — any valid execution order
List<String> order = TopologicalSort.sort(graph);

// Parallel levels — tasks in the same level can run concurrently
List<List<String>> levels = TopologicalSort.levels(graph);
```

| Method | Return type | Description |
|---|---|---|
| `sort(DependencyGraph)` | `List<String>` | Deterministic topological order (alphabetical within same level). Throws `CyclicDependencyException` if graph contains a cycle. |
| `levels(DependencyGraph)` | `List<List<String>>` | Groups tasks into parallel levels. Level 0 = tasks with no dependencies. Level N = tasks whose all dependencies are in levels 0..N-1. |

**levels() example:**

```
task-a ─────┐
task-b ─────┼── task-d ── task-e
task-c ─────┘

Level 0: [task-a, task-b, task-c]   ← run in parallel
Level 1: [task-d]
Level 2: [task-e]
```

---

## 8. Exception Hierarchy

```
RuntimeException
└── WorkflowException                    (base class)
    ├── CyclicDependencyException        (thrown at build time)
    └── TaskExecutionException           (wraps task failure)
```

### WorkflowException

`io.github.patsch36.miniflow.WorkflowException`

Base for all MiniFlow runtime exceptions.

```java
new WorkflowException("message")
new WorkflowException("message", cause)
```

### CyclicDependencyException

`io.github.patsch36.miniflow.CyclicDependencyException`

Thrown by `Workflow.build()` when a dependency cycle is detected.

```java
try {
    Workflow.builder()
        .task("a", () -> 1)
        .task("b", () -> 2)
        .dependsOn("a", "b")
        .dependsOn("b", "a")   // cycle!
        .build();
} catch (CyclicDependencyException e) {
    List<String> involved = e.getInvolvedTasks();
    // ["a", "b"]
}
```

| Method | Return type | Description |
|---|---|---|
| `getInvolvedTasks()` | `List<String>` | Unmodifiable list of all task names involved in the cycle. |

### TaskExecutionException

`io.github.patsch36.miniflow.TaskExecutionException`

Wraps the original exception thrown by a task after all retries are exhausted.

```java
try {
    workflow.execute();
} catch (TaskExecutionException e) {
    String failedTask = e.getTaskName();
    Throwable cause = e.getCause();
}
```

| Method | Return type | Description |
|---|---|---|
| `getTaskName()` | `String` | Name of the task that failed. |
| `getCause()` | `Throwable` | The original exception thrown by the task. |

> **Note:** Under `FailureStrategy.CONTINUE` and `FAIL_FAST`, `TaskExecutionException` is not thrown by `execute()` — failures are recorded in `WorkflowResult` and the method returns normally. `TaskExecutionException` is only thrown when you use `RetryPolicy` internally.

---

## 9. Thread Safety

| Component | Thread-safe? | Notes |
|---|---|---|
| `Workflow` | No | Single-use; do not share between threads. |
| `WorkflowBuilder` | No | Used only during construction. |
| `WorkflowResult` | Yes | Immutable record. |
| `TaskContext` | Yes | `ConcurrentHashMap` backing store. |
| `TaskResult` | Yes | Immutable record. |
| `RetryPolicy` / `RetryConfig` | Yes | Immutable; safe to share across workflows. |
| `WorkflowListener` | Implementation-specific | Built-in `LoggingListener` is stateless and safe. |
| `DependencyGraph` | No | Used only during build phase. |

**Thread pool:** Each `Workflow` instance owns its own `ExecutorService`. Threads are named `miniflow-worker`. The pool is shut down automatically when `execute()` returns.

---

## 10. Examples Index

All examples are in `src/main/java/io/github/patsch36/miniflow/examples/` and can be run with:

```bash
mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.<ClassName>"
```

| Class | Features demonstrated |
|---|---|
| `BasicWorkflowExample` | Single task, custom ID, thread pool size, result inspection, `countByStatus` |
| `EtlPipelineExample` | Sequential pipeline, `TaskContext` result passing, `LoggingListener` |
| `ParallelFanOutExample` | Fan-out/fan-in, `TopologicalSort.levels()`, measured parallelism |
| `RetryPolicyExample` | `fixed`, `fixedDelay`, `exponential`, `onException`, exhausted retries |
| `FailureStrategyExample` | `FAIL_FAST` vs `CONTINUE` side-by-side comparison, skip propagation |
| `CustomListenerExample` | Audit log listener, metrics listener, multiple listeners on one workflow |
| `TypeSafeContextExample` | Generic `ctx.result()`, `valueAs()`, `hasResult()`, `snapshot()`, null results |
| `CycleDetectionExample` | `CyclicDependencyException` on direct and transitive cycles, valid DAG |
