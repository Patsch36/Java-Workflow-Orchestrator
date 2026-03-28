package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.FailureStrategy;
import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskResult;
import io.github.patsch36.miniflow.core.TaskStatus;

/**
 * Demonstrates the most basic MiniFlow usage patterns:
 * <ul>
 *   <li>Single task — no dependencies</li>
 *   <li>Custom workflow ID</li>
 *   <li>Configuring thread pool size</li>
 *   <li>Reading results from WorkflowResult</li>
 *   <li>Counting tasks by status</li>
 * </ul>
 *
 * Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.BasicWorkflowExample"
 * </pre>
 */
public class BasicWorkflowExample {

    public static void main(String[] args) {
        System.out.println("=== Basic Workflow Example ===\n");

        // --- 1. Minimal single-task workflow ---
        System.out.println("-- Example 1: Single task --");
        WorkflowResult r1 = Workflow.builder()
                .task("greet", () -> "Hello, MiniFlow!")
                .build()
                .execute();

        System.out.println("Status   : " + r1.status());
        System.out.println("Result   : " + r1.taskResult("greet").valueAs(String.class).orElse("n/a"));
        System.out.println("Duration : " + r1.durationMs() + " ms\n");

        // --- 2. Custom workflow ID and thread pool ---
        System.out.println("-- Example 2: Custom ID and thread pool --");
        WorkflowResult r2 = Workflow.builder()
                .id("data-pipeline-v1")
                .threadPoolSize(4)
                .task("step-a", () -> 42)
                .task("step-b", () -> "done")
                .build()
                .execute();

        System.out.println("Workflow ID : " + r2.workflowId());
        System.out.println("step-a value: " + r2.taskResult("step-a").valueAs(Integer.class).orElse(-1));
        System.out.println("step-b value: " + r2.taskResult("step-b").valueAs(String.class).orElse(""));
        System.out.println();

        // --- 3. Inspecting WorkflowResult ---
        System.out.println("-- Example 3: Counting tasks by status --");
        WorkflowResult r3 = Workflow.builder()
                .task("ok-1", () -> "success")
                .task("ok-2", () -> "success")
                .task("fail", () -> { throw new RuntimeException("simulated"); })
                .failureStrategy(FailureStrategy.CONTINUE)
                .build()
                .execute();

        System.out.println("Overall status  : " + r3.status());
        System.out.println("Successful tasks: " + r3.countByStatus(TaskStatus.SUCCESS));
        System.out.println("Failed tasks    : " + r3.countByStatus(TaskStatus.FAILED));
        System.out.println("Skipped tasks   : " + r3.countByStatus(TaskStatus.SKIPPED));
        System.out.println();

        // --- 4. Checking per-task result details ---
        System.out.println("-- Example 4: Per-task result inspection --");
        TaskResult failResult = r3.taskResult("fail");
        System.out.println("Task name  : " + failResult.taskName());
        System.out.println("Task status: " + failResult.status());
        System.out.println("Error msg  : " + failResult.error().getMessage());
        System.out.println("isFailed() : " + failResult.isFailed());
    }
}
