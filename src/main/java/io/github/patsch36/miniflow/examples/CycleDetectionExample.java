package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.CyclicDependencyException;
import io.github.patsch36.miniflow.Workflow;

/**
 * Demonstrates that MiniFlow detects cycles at {@code build()} time
 * and throws a {@link CyclicDependencyException} before any task runs.
 *
 * <p>Both a direct cycle (A → B → A) and a transitive cycle
 * (A → B → C → A) are shown.
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.CycleDetectionExample"
 * </pre>
 */
public class CycleDetectionExample {

    public static void main(String[] args) {
        System.out.println("=== Cycle Detection Example ===\n");

        // --- 1. Direct cycle: A depends on B, B depends on A ---
        System.out.println("-- Direct cycle: A → B → A --");
        try {
            Workflow.builder()
                    .task("task-a", () -> "a")
                    .task("task-b", () -> "b")
                    .dependsOn("task-a", "task-b")
                    .dependsOn("task-b", "task-a")  // creates cycle
                    .build();
            System.out.println("ERROR: should never reach here");
        } catch (CyclicDependencyException e) {
            System.out.println("Caught CyclicDependencyException");
            System.out.println("  Message       : " + e.getMessage());
            System.out.println("  Involved tasks: " + e.getInvolvedTasks());
        }
        System.out.println();

        // --- 2. Transitive cycle: A → B → C → A ---
        System.out.println("-- Transitive cycle: A → B → C → A --");
        try {
            Workflow.builder()
                    .task("a", () -> "a")
                    .task("b", () -> "b")
                    .task("c", () -> "c")
                    .dependsOn("b", "a")
                    .dependsOn("c", "b")
                    .dependsOn("a", "c")  // closes the cycle
                    .build();
            System.out.println("ERROR: should never reach here");
        } catch (CyclicDependencyException e) {
            System.out.println("Caught CyclicDependencyException");
            System.out.println("  Involved tasks: " + e.getInvolvedTasks());
        }
        System.out.println();

        // --- 3. Valid DAG with the same tasks (no cycle) ---
        System.out.println("-- Valid DAG: A → B → C (no cycle) --");
        try {
            Workflow wf = Workflow.builder()
                    .task("a", () -> "a")
                    .task("b", ctx -> ctx.result("a") + "b")
                    .task("c", ctx -> ctx.result("b") + "c")
                    .dependsOn("b", "a")
                    .dependsOn("c", "b")
                    .build();
            String result = wf.execute().taskResult("c").valueAs(String.class).orElse("n/a");
            System.out.println("Executed successfully, result of 'c': " + result);
        } catch (CyclicDependencyException e) {
            System.out.println("ERROR: unexpected cycle: " + e.getInvolvedTasks());
        }
    }
}
