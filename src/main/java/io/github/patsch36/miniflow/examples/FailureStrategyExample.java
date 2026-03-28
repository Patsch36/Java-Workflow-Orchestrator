package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.FailureStrategy;
import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskStatus;

/**
 * Compares {@link FailureStrategy#FAIL_FAST} and {@link FailureStrategy#CONTINUE}
 * side by side using the same workflow structure:
 *
 * <pre>
 *   task-a (fails)    task-b (independent — succeeds)
 *       │
 *       └── task-c (depends on task-a — skipped when task-a fails)
 * </pre>
 *
 * <p><b>FAIL_FAST</b> — aborts all unstarted tasks as soon as any task fails.
 * Independent tasks that haven't started yet are marked SKIPPED.
 *
 * <p><b>CONTINUE</b> — continues running tasks whose dependencies are still met.
 * Only tasks with a failed upstream dependency are marked SKIPPED.
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.FailureStrategyExample"
 * </pre>
 */
public class FailureStrategyExample {

    public static void main(String[] args) {
        System.out.println("=== Failure Strategy Example ===\n");
        System.out.println("Workflow shape:");
        System.out.println("  task-a (FAILS)    task-b (independent, OK)");
        System.out.println("      │");
        System.out.println("      └── task-c (depends on task-a → SKIPPED)");
        System.out.println();

        // --- FAIL_FAST ---
        System.out.println("-- FailureStrategy.FAIL_FAST (default) --");
        WorkflowResult ff = runWorkflow(FailureStrategy.FAIL_FAST);
        printSummary(ff);
        System.out.println();

        // --- CONTINUE ---
        System.out.println("-- FailureStrategy.CONTINUE --");
        WorkflowResult cont = runWorkflow(FailureStrategy.CONTINUE);
        printSummary(cont);
        System.out.println();

        // --- Side-by-side comparison ---
        System.out.println("-- Comparison --");
        System.out.printf("%-20s %-10s %-10s%n", "Task", "FAIL_FAST", "CONTINUE");
        System.out.printf("%-20s %-10s %-10s%n", "----", "---------", "--------");
        for (String name : new String[]{"task-a", "task-b", "task-c"}) {
            System.out.printf("%-20s %-10s %-10s%n",
                    name,
                    ff.taskResult(name).status(),
                    cont.taskResult(name).status());
        }
    }

    private static WorkflowResult runWorkflow(FailureStrategy strategy) {
        return Workflow.builder()
                .id("failure-demo-" + strategy.name().toLowerCase())
                .task("task-a", () -> { throw new RuntimeException("task-a failed"); })
                .task("task-b", () -> { System.out.println("  task-b running..."); return "ok"; })
                .task("task-c", ctx -> ctx.result("task-a") + " + processed")
                .dependsOn("task-c", "task-a")
                .failureStrategy(strategy)
                .build()
                .execute();
    }

    private static void printSummary(WorkflowResult result) {
        System.out.println("  Overall: " + result.status());
        result.taskResults().forEach((name, r) ->
                System.out.printf("  %-8s → %s%s%n",
                        name,
                        r.status(),
                        r.status() == TaskStatus.FAILED ? " (" + r.error().getMessage() + ")" : ""));
    }
}
