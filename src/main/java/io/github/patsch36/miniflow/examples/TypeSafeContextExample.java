package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskContext;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Demonstrates type-safe result passing via {@link TaskContext}:
 *
 * <ul>
 *   <li>{@code ctx.result(name)} — retrieve upstream result with generic cast</li>
 *   <li>{@code ctx.hasResult(name)} — check before reading</li>
 *   <li>{@code ctx.snapshot()} — read all stored results at once</li>
 *   <li>{@code TaskResult.valueAs(Class)} — type-safe Optional access</li>
 *   <li>Passing complex types (lists, records, maps) between tasks</li>
 * </ul>
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.TypeSafeContextExample"
 * </pre>
 */
public class TypeSafeContextExample {

    record UserProfile(String name, int age) {}

    public static void main(String[] args) {
        System.out.println("=== Type-Safe Context Example ===\n");

        // --- 1. Passing a record between tasks ---
        System.out.println("-- Example 1: Passing a record --");
        WorkflowResult r1 = Workflow.builder()
                .task("load-user", () -> new UserProfile("Alice", 30))
                .task("greet-user", ctx -> {
                    UserProfile user = ctx.result("load-user");
                    return "Hello, " + user.name() + "! You are " + user.age() + " years old.";
                })
                .dependsOn("greet-user", "load-user")
                .build()
                .execute();
        System.out.println("Greeting: " + r1.taskResult("greet-user").valueAs(String.class).orElse(""));
        System.out.println();

        // --- 2. Passing a list and using Optional ---
        System.out.println("-- Example 2: Passing a list, reading via valueAs() --");
        WorkflowResult r2 = Workflow.builder()
                .task("get-ids", () -> List.of(1, 2, 3, 4, 5))
                .task("sum-ids", ctx -> {
                    List<Integer> ids = ctx.result("get-ids");
                    return ids.stream().mapToInt(Integer::intValue).sum();
                })
                .dependsOn("sum-ids", "get-ids")
                .build()
                .execute();
        Optional<Integer> sum = r2.taskResult("sum-ids").valueAs(Integer.class);
        System.out.println("Sum: " + sum.orElse(-1));
        System.out.println();

        // --- 3. ctx.hasResult() for optional upstream data ---
        System.out.println("-- Example 3: ctx.hasResult() guard --");
        WorkflowResult r3 = Workflow.builder()
                .task("maybe-enrich", () -> "enriched-data")
                .task("aggregate", ctx -> {
                    // Defensive read — check before accessing
                    String extra = ctx.hasResult("maybe-enrich")
                            ? ctx.result("maybe-enrich")
                            : "default";
                    return "aggregated(" + extra + ")";
                })
                .dependsOn("aggregate", "maybe-enrich")
                .build()
                .execute();
        System.out.println("Aggregate: " + r3.taskResult("aggregate").valueAs(String.class).orElse(""));
        System.out.println();

        // --- 4. ctx.snapshot() — read all task results in bulk ---
        System.out.println("-- Example 4: ctx.snapshot() —  full context dump --");
        WorkflowResult r4 = Workflow.builder()
                .task("step-1", () -> "alpha")
                .task("step-2", () -> 42)
                .task("step-3", () -> List.of("x", "y"))
                .task("dump", ctx -> {
                    Map<String, Object> snap = ctx.snapshot();
                    snap.forEach((k, v) ->
                            System.out.println("  ctx[" + k + "] = " + v + " (" + v.getClass().getSimpleName() + ")"));
                    return snap.size();
                })
                .dependsOn("dump", "step-1")
                .dependsOn("dump", "step-2")
                .dependsOn("dump", "step-3")
                .build()
                .execute();
        System.out.println("Context entries seen by dump: " + r4.taskResult("dump").valueAs(Integer.class).orElse(-1));
        System.out.println();

        // --- 5. Null result value (explicitly returned null) ---
        System.out.println("-- Example 5: Task returning null --");
        WorkflowResult r5 = Workflow.builder()
                .task("returns-null", () -> null)
                .task("reads-null", ctx -> {
                    Object val = ctx.result("returns-null");
                    return val == null ? "got null" : "got " + val;
                })
                .dependsOn("reads-null", "returns-null")
                .build()
                .execute();
        System.out.println("Null result: " + r5.taskResult("reads-null").valueAs(String.class).orElse("n/a"));
    }
}
