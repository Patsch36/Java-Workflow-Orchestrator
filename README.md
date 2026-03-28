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
    .retryOn(IOException.class, RetryPolicy.exponential(3))
    .withListener(new LoggingListener())
    .build()
    .execute();

System.out.println(result.status());          // SUCCESS
System.out.println(result.get("load"));       // TaskResult[status=SUCCESS, ...]
```

---

## Features

| Feature | Details |
|---|---|
| **DAG resolution** | Topological sort (Kahn's algorithm) with cycle detection |
| **Parallel execution** | Independent tasks run concurrently via `CompletableFuture` |
| **Dependency ordering** | Tasks wait for all their dependencies before starting |
| **Retry logic** | Fixed delay, exponential backoff, per-exception filtering |
| **Failure strategies** | `FAIL_FAST` (abort on first error) or `CONTINUE` (run all possible tasks) |
| **Plugin hooks** | `WorkflowListener` interface — observe start/complete/fail events |
| **Zero dependencies** | Only SLF4J API at runtime; you choose the logger |

---

## Installation

```xml
<dependency>
    <groupId>io.github.patsch36</groupId>
    <artifactId>miniflow</artifactId>
    <version>0.1.0</version>
</dependency>
```

Add a SLF4J-compatible logger (e.g., Logback) to see structured execution logs.

---

## Usage

### Minimal example

```java
Workflow wf = Workflow.builder()
    .task("hello", () -> "Hello, World!")
    .build();

WorkflowResult result = wf.execute();
result.get("hello").value(); // "Hello, World!"
```

### ETL pipeline with context passing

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

### Parallel fan-out / fan-in

```java
// validate, enrich-a, enrich-b run in parallel; merge waits for all three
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
```

### Retry with exponential backoff

```java
Workflow.builder()
    .task("call-api", () -> httpClient.get("/data"))
    .retryOn(IOException.class, RetryPolicy.exponential(3))  // 3 attempts: 100ms, 200ms, 400ms
    .build()
    .execute();
```

### CONTINUE on failure

```java
// even if "step-a" fails, "step-b" (independent) still runs; "step-c" (depends on step-a) is SKIPPED
Workflow.builder()
    .task("step-a", () -> riskyOperation())
    .task("step-b", () -> independentOperation())
    .task("step-c", ctx -> followUp(ctx.result("step-a")))
    .dependsOn("step-c", "step-a")
    .failureStrategy(FailureStrategy.CONTINUE)
    .build()
    .execute();
```

### Custom listener

```java
public class MetricsListener implements WorkflowListener {
    @Override
    public void onTaskComplete(String taskName, TaskResult<?> result, Duration elapsed) {
        metrics.record("miniflow.task." + taskName, elapsed.toMillis());
    }
}

Workflow.builder()
    .task("work", () -> doWork())
    .withListener(new MetricsListener())
    .build()
    .execute();
```

---

## Architecture

```
                     ┌─────────────────────────────────────────┐
                     │           Workflow (public API)          │
                     │                                          │
                     │  Workflow.builder()                      │
                     │    .task(name, fn)        ─────────────► WorkflowBuilder
                     │    .dependsOn(a, b)                      │
                     │    .retryOn(ex, policy)                  │
                     │    .withListener(l)                      │
                     │    .build()                              │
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
| Concurrency | `CompletableFuture` + `ExecutorService` | Composable, no blocked threads |
| DAG algorithm | Kahn's BFS topological sort | O(V+E), deterministic, easy cycle detection |
| Context storage | `ConcurrentHashMap` with null sentinel | Thread-safe, allows null task results |
| Failure propagation | Upstream fail → downstream skip | Transitive without explicit bookkeeping |
| No logging dependency | SLF4J API facade only | Library best practice |

---

## Building from source

```bash
git clone https://github.com/Patsch36/miniflow.git
cd miniflow
mvn verify          # compile, test, coverage check, javadoc
```

Requirements: Java 21+, Maven 3.9+

---

## Publishing to Maven Central

See [RELEASING.md](RELEASING.md) for the full release process.

---

## License

[MIT](LICENSE)
