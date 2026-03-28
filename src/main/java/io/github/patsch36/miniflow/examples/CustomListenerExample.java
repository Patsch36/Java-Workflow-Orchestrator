package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskResult;
import io.github.patsch36.miniflow.core.TaskStatus;
import io.github.patsch36.miniflow.plugin.WorkflowListener;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Demonstrates custom {@link WorkflowListener} implementations:
 *
 * <ul>
 *   <li>{@code AuditListener} — records every lifecycle event into an audit log</li>
 *   <li>{@code MetricsListener} — collects per-task durations for reporting</li>
 *   <li>Multiple listeners registered on the same workflow</li>
 * </ul>
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.CustomListenerExample"
 * </pre>
 */
public class CustomListenerExample {

    // ------------------------------------------------------------------ //
    //  Listener 1: Audit log — captures every event as a plain string     //
    // ------------------------------------------------------------------ //

    static class AuditListener implements WorkflowListener {

        private final List<String> log = new CopyOnWriteArrayList<>();

        @Override
        public void onWorkflowStart(String workflowId) {
            log.add("WORKFLOW_START  id=" + workflowId);
        }

        @Override
        public void onWorkflowComplete(WorkflowResult result) {
            log.add("WORKFLOW_DONE   status=" + result.status()
                    + " duration=" + result.durationMs() + "ms");
        }

        @Override
        public void onTaskStart(String taskName) {
            log.add("TASK_START      " + taskName);
        }

        @Override
        public void onTaskComplete(String taskName, TaskResult result) {
            log.add("TASK_DONE       " + taskName + "  duration=" + result.durationMs() + "ms");
        }

        @Override
        public void onTaskFailed(String taskName, Throwable error) {
            log.add("TASK_FAILED     " + taskName + "  error=" + error.getMessage());
        }

        @Override
        public void onTaskSkipped(String taskName) {
            log.add("TASK_SKIPPED    " + taskName);
        }

        List<String> getLog() {
            return List.copyOf(log);
        }
    }

    // ------------------------------------------------------------------ //
    //  Listener 2: Metrics collector — aggregates task durations           //
    // ------------------------------------------------------------------ //

    static class MetricsListener implements WorkflowListener {

        record TaskMetric(String name, TaskStatus status, long durationMs) {}

        private final List<TaskMetric> metrics = new ArrayList<>();

        @Override
        public void onTaskComplete(String taskName, TaskResult result) {
            metrics.add(new TaskMetric(taskName, result.status(), result.durationMs()));
        }

        @Override
        public void onTaskFailed(String taskName, Throwable error) {
            metrics.add(new TaskMetric(taskName, TaskStatus.FAILED, 0));
        }

        void printReport() {
            System.out.println("  Metrics report:");
            metrics.forEach(m -> System.out.printf("    %-12s  %s  %d ms%n",
                    m.name(), m.status(), m.durationMs()));
            long totalMs = metrics.stream().mapToLong(TaskMetric::durationMs).sum();
            System.out.println("    Total task time (sequential sum): " + totalMs + " ms");
        }
    }

    // ------------------------------------------------------------------ //
    //  Main                                                                //
    // ------------------------------------------------------------------ //

    public static void main(String[] args) {
        System.out.println("=== Custom Listener Example ===\n");

        AuditListener audit = new AuditListener();
        MetricsListener metrics = new MetricsListener();

        WorkflowResult result = Workflow.builder()
                .id("listener-demo")
                .task("fetch",    ctx -> { Thread.sleep(20); return "raw-data"; })
                .task("validate", ctx -> { Thread.sleep(10); return true; })
                .task("process",  ctx -> { Thread.sleep(30); return "processed"; })
                .task("notify",   () -> { throw new RuntimeException("email server down"); })
                .dependsOn("validate", "fetch")
                .dependsOn("process",  "validate")
                .failureStrategy(io.github.patsch36.miniflow.FailureStrategy.CONTINUE)
                .withListener(audit)
                .withListener(metrics)
                .build()
                .execute();

        System.out.println("-- Audit log (chronological) --");
        audit.getLog().forEach(entry -> System.out.println("  " + entry));
        System.out.println();

        System.out.println("-- Metrics --");
        metrics.printReport();
        System.out.println();

        System.out.println("Overall status: " + result.status());
    }
}
