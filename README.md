# MiniFlow

[![CI](https://github.com/Patsch36/miniflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Patsch36/miniflow/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.patsch36/miniflow)](https://central.sonatype.com/artifact/io.github.patsch36/miniflow)
[![Javadoc](https://javadoc.io/badge2/io.github.patsch36/miniflow/javadoc.svg)](https://javadoc.io/doc/io.github.patsch36/miniflow)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> A lightweight, embedded Java task-orchestration library — Apache Airflow-style DAG execution, without the server.

---

## The Problem

Modern applications often need to run a series of tasks with dependencies between them: fetch data, then transform it, then load it. You want parallelism where possible, error handling, retries, and observability — but you don't want to deploy a separate orchestration server just for this.

## The Solution

**MiniFlow** is a pure Java library (no server, no Spring, no XML). You define tasks and their dependencies in code; MiniFlow resolves the DAG, runs independent tasks in parallel, and gives you a clean result summary.

```java
WorkflowResult result = Workflow.builder()
    .task("fetch",     ()    -> fetchFromApi())
    .task("transform", ctx   -> transform(ctx.result("fetch")))
    .task("load",      ctx   -> loadToDb(ctx.result("transform")))
    .dependsOn("transform", "fetch")
    .dependsOn("load",      "transform")
    .retryOn("fetch", RetryPolicy.exponential(3, 100))
    .withListener(new LoggingListener())
    .build()
    .execute();

System.out.println(result.status());                    // SUCCESS
System.out.println(result.taskResult("load").status()); // SUCCESS
```

---

## Features

| Feature | Details |
|---|---|
| **DAG resolution** | Topological sort (Kahn's algorithm) with cycle detection |
| **Parallel execution** | Independent tasks run concurrently via `CompletableFuture` |
| **Dependency ordering** | Tasks wait for all their dependencies before starting |
| **Retry logic** | Fixed, fixed-delay, exponential backoff; per-exception type filtering |
| **Failure strategies** | `FAIL_FAST` (abort on first error) or `CONTINUE` (run all possible tasks) |
| **Plugin hooks** | `WorkflowListener` interface — observe start/complete/fail/skip events |
| **Type-safe context** | Generic `TaskContext` passes results between tasks without casting |
| **Zero dependencies** | Only SLF4J API at runtime; you choose the logging backend |

---

## Installation

```xml
<dependency>
    <groupId>io.github.patsch36</groupId>
    <artifactId>miniflow</artifactId>
    <version>0.1.0</version>
</dependency>
```

Add a SLF4J-compatible logger (e.g., Logback) to see structured execution logs:

```xml
<dependency>
    <groupId>ch.qos.logback</groupId>
    <artifactId>logback-classic</artifactId>
    <version>1.5.6</version>
    <scope>runtime</scope>
</dependency>
```

---

## Quick Start

### Run examples
The project includes runnable examples in `src/main/java/.../examples/`. See the [Running the Examples](#running-the-examples) section below for commands.
```bash
mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.BasicWorkflowExample"
mvn compile org.codehaus.mojo:exec-maven-plugin:3.1.0:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.SampleMain"
```

### 1. Minimal single-task workflow

```java
WorkflowResult result = Workflow.builder()
    .task("greet", () -> "Hello, MiniFlow!")
    .build()
    .execute();

String value = result.taskResult("greet").valueAs(String.class).orElse("");
// "Hello, MiniFlow!"
```

### 2. Sequential pipeline with context passing

Each task's return value is stored under its name in `TaskContext`.
Downstream tasks retrieve it with `ctx.result("task-name")`.

```java
Workflow.builder()
    .task("extract",   ()  -> db.query("SELECT * FROM raw"))
    .task("transform", ctx -> normalize(ctx.result("extract")))
    .task("load",      ctx -> warehouse.insert(ctx.result("transform")))
    .dependsOn("transform", "extract")
    .dependsOn("load",      "transform")
    .build()
    .execute();
```

### 3. Parallel fan-out / fan-in

Tasks with no mutual dependencies are executed concurrently.

```java
Workflow.builder()
    .task("validate",  ()  -> validate(data))
    .task("enrich-a",  ()  -> enrichFromServiceA(data))
    .task("enrich-b",  ()  -> enrichFromServiceB(data))
    .task("merge",     ctx -> merge(
            ctx.result("validate"),
            ctx.result("enrich-a"),
            ctx.result("enrich-b")))
    .dependsOn("merge", "validate")
    .dependsOn("merge", "enrich-a")
    .dependsOn("merge", "enrich-b")
    .build()
    .execute();
// validate, enrich-a, enrich-b run in parallel; merge waits for all three
```

### 4. Retry with exponential backoff

```java
Workflow.builder()
    .task("call-api", ctx -> httpClient.get("/data"))
    .retryOn("call-api", RetryPolicy.exponential(3, 100))
    // attempt 1 immediately, then 100 ms, then 200 ms
    .build()
    .execute();
```

### 5. Continue on failure

```java
Workflow.builder()
    .task("step-a", () -> riskyOperation())         // fails
    .task("step-b", () -> independentOperation())   // runs regardless
    .task("step-c", ctx -> followUp(ctx.result("step-a")))  // skipped (dep failed)
    .dependsOn("step-c", "step-a")
    .failureStrategy(FailureStrategy.CONTINUE)
    .build()
    .execute();
```

### 6. Custom listener

```java
public class MetricsListener implements WorkflowListener {
    @Override
    public void onTaskComplete(String taskName, TaskResult result) {
        metrics.record("miniflow.task." + taskName, result.durationMs());
    }
}

Workflow.builder()
    .task("work", () -> doWork())
    .withListener(new MetricsListener())
    .build()
    .execute();
```

---

## Running the Examples

The project ships with runnable examples in `src/main/java/.../examples/`. All require Java 21+ and Maven:

```bash
# Clone and build first
git clone https://github.com/Patsch36/miniflow.git
cd miniflow
mvn compile -DskipTests
```

| Example | What it shows | Command |
|---|---|---|
| `BasicWorkflowExample` | Builder, single tasks, result inspection | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.BasicWorkflowExample"` |
| `EtlPipelineExample` | Sequential pipeline, TaskContext | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.EtlPipelineExample"` |
| `ParallelFanOutExample` | Fan-out/fan-in, TopologicalSort.levels() | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.ParallelFanOutExample"` |
| `RetryPolicyExample` | All retry strategies + exception filtering | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.RetryPolicyExample"` |
| `FailureStrategyExample` | FAIL_FAST vs CONTINUE side by side | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.FailureStrategyExample"` |
| `CustomListenerExample` | Audit log + metrics listener | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.CustomListenerExample"` |
| `TypeSafeContextExample` | Generics, valueAs(), hasResult(), snapshot() | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.TypeSafeContextExample"` |
| `CycleDetectionExample` | CyclicDependencyException at build time | `mvn exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.CycleDetectionExample"` |

---

## Architecture

```
                     ┌─────────────────────────────────────────┐
                     │           Workflow (public API)          │
                     │                                          │
                     │  Workflow.builder()                      │
                     │    .task(name, fn)        ─────────────► WorkflowBuilder
                     │    .dependsOn(a, b)                      │
                     │    .retryOn(name, policy)                │
                     │    .withListener(l)                      │
                     │    .build()  ← validates DAG here        │
                     └──────────────────┬──────────────────────┘
                                        │ execute()
                                        ▼
                           ┌────────────────────────┐
                           │    WorkflowExecutor    │
                           │                        │
                           │  1. TopologicalSort    │ ◄── DependencyGraph
                           │     (Kahn's BFS)       │
                           │  2. Build futures      │
                           │     (topo order)       │
                           │  3. Wire deps via      │
                           │     allOf().then...    │
                           │  4. allOf(all).get()   │
                           └────────┬───────────────┘
                                    │ per task
                          ┌─────────▼──────────┐
                          │   Task execution   │
                          │                    │
                          │  RetryPolicy       │ retries with backoff
                          │  WorkflowListener  │ event hooks
                          │  TaskContext       │ shared result store
                          └────────────────────┘
```

### Key design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Concurrency | `CompletableFuture` + `ExecutorService` | Composable, no blocked threads waiting |
| DAG algorithm | Kahn's BFS topological sort | O(V+E), deterministic order, easy cycle detection |
| Context storage | `ConcurrentHashMap` with null sentinel | Thread-safe, allows null task results |
| Failure propagation | Upstream fail → downstream skip (transitive) | No explicit bookkeeping needed |
| No logging dependency | SLF4J API facade only | Library best practice — consumer chooses backend |

---

## Building and Testing

```bash
mvn test            # run unit tests only (44 tests)
mvn verify          # full build: compile, test, JaCoCo coverage, Javadoc
mvn compile         # compile only (no tests)
```

Requirements: Java 21+, Maven 3.9+

### Running a single test class

```bash
mvn -Dtest=WorkflowExecutorTest test
```

### Running a single test method

```bash
mvn -Dtest=WorkflowExecutorTest#linearChainExecutesInOrder test
```

---

## Documentation

See [DOCUMENTATION.md](DOCUMENTATION.md) for the full API reference.

## Publishing to Maven Central

See [RELEASING.md](RELEASING.md) for the full release process.

---

## License

[MIT](LICENSE)
