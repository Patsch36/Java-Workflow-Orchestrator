package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.dag.DependencyGraph;
import io.github.patsch36.miniflow.dag.TopologicalSort;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates parallel execution: independent tasks run concurrently,
 * while a downstream "merge" task waits for all of them (fan-out / fan-in).
 *
 * <p>Also shows direct use of {@link TopologicalSort#levels(DependencyGraph)}
 * to inspect the parallel execution plan before running.
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.ParallelFanOutExample"
 * </pre>
 */
public class ParallelFanOutExample {

    private static String validateInput() throws InterruptedException {
        TimeUnit.MILLISECONDS.sleep(50);
        System.out.println("  [validate] done  (thread: " + Thread.currentThread().getName() + ")");
        return "VALID";
    }

    private static String enrichFromServiceA() throws InterruptedException {
        TimeUnit.MILLISECONDS.sleep(80);
        System.out.println("  [enrich-a] done  (thread: " + Thread.currentThread().getName() + ")");
        return "ENRICHED_A";
    }

    private static String enrichFromServiceB() throws InterruptedException {
        TimeUnit.MILLISECONDS.sleep(60);
        System.out.println("  [enrich-b] done  (thread: " + Thread.currentThread().getName() + ")");
        return "ENRICHED_B";
    }

    public static void main(String[] args) {
        System.out.println("=== Parallel Fan-Out / Fan-In Example ===\n");

        // --- 1. Inspect the execution levels before running ---
        System.out.println("-- Execution plan (parallel levels) --");
        DependencyGraph graph = new DependencyGraph();
        for (String name : List.of("validate", "enrich-a", "enrich-b", "merge")) {
            graph.addNode(name);
        }
        graph.addEdge("merge", "validate");
        graph.addEdge("merge", "enrich-a");
        graph.addEdge("merge", "enrich-b");

        List<List<String>> levels = TopologicalSort.levels(graph);
        for (int i = 0; i < levels.size(); i++) {
            System.out.println("  Level " + i + ": " + levels.get(i) + (i == 0 ? "  ← parallel" : "  ← waits for level " + (i - 1)));
        }
        System.out.println();

        // --- 2. Run the workflow ---
        System.out.println("-- Executing --");
        long start = System.currentTimeMillis();

        WorkflowResult result = Workflow.builder()
                .id("fan-out-demo")
                .task("validate",  ctx -> validateInput())
                .task("enrich-a",  ctx -> enrichFromServiceA())
                .task("enrich-b",  ctx -> enrichFromServiceB())
                .task("merge", ctx -> {
                    String v = ctx.result("validate");
                    String a = ctx.result("enrich-a");
                    String b = ctx.result("enrich-b");
                    System.out.println("  [merge]    done  (thread: " + Thread.currentThread().getName() + ")");
                    return v + "+" + a + "+" + b;
                })
                .dependsOn("merge", "validate")
                .dependsOn("merge", "enrich-a")
                .dependsOn("merge", "enrich-b")
                .threadPoolSize(3)
                .build()
                .execute();

        long elapsed = System.currentTimeMillis() - start;

        System.out.println();
        System.out.println("Merged value : " + result.taskResult("merge").valueAs(String.class).orElse("n/a"));
        System.out.println("Status       : " + result.status());
        System.out.println("Wall time    : " + elapsed + " ms (sequential would be ~190 ms; parallel completes in ~80 ms)");
    }
}
