# Changelog

All notable changes to MiniFlow are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).  
MiniFlow uses [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

## [0.1.0] – 2025-07-17

### Added
- `Workflow` / `WorkflowBuilder` — fluent public API for defining and executing task graphs
- DAG resolution via Kahn's BFS topological sort with cycle detection (`CyclicDependencyException`)
- Parallel task execution using `CompletableFuture` + configurable `ExecutorService`
- `TaskContext` — thread-safe shared result store (supports null values via sentinel pattern)
- `RetryPolicy` — fixed delay and exponential backoff; per-exception class filtering
- `FailureStrategy.FAIL_FAST` and `FAIL_FAST.CONTINUE` execution modes
- `WorkflowListener` plugin interface with no-op defaults; built-in `LoggingListener`
- `WorkflowResult` — immutable summary of task statuses and return values
- JUnit 5 test suite with ≥ 80 % line coverage (JaCoCo-enforced)
- GitHub Actions CI pipeline (build + test on every push and pull request)
- Maven Central–ready POM with Javadoc, sources, and GPG signing profile

[Unreleased]: https://github.com/Patsch36/miniflow/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/Patsch36/miniflow/releases/tag/v0.1.0
