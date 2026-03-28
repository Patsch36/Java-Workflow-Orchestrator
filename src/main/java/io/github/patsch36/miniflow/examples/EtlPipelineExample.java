package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.plugin.LoggingListener;

import java.util.List;
import java.util.Locale;

/**
 * Demonstrates a classic ETL pipeline (Extract → Transform → Load)
 * using {@link io.github.patsch36.miniflow.core.TaskContext} for passing
 * results between sequential tasks.
 *
 * <p>TaskContext is the shared blackboard: a task reads upstream results
 * by name, and its own return value is automatically stored under its name
 * for downstream tasks to read.
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.EtlPipelineExample"
 * </pre>
 */
public class EtlPipelineExample {

    // --- Simulated data-layer methods ---

    private static List<String> extractFromSource() {
        System.out.println("  [extract] reading raw records...");
        return List.of("alice", "BOB", "  carol  ", "DAVE");
    }

    @SuppressWarnings("unchecked")
    private static List<String> transformRecords(List<String> raw) {
        System.out.println("  [transform] normalizing " + raw.size() + " records...");
        return raw.stream()
                .map(String::trim)
                .map(s -> s.substring(0, 1).toUpperCase(Locale.ROOT) + s.substring(1).toLowerCase(Locale.ROOT))
                .toList();
    }

    @SuppressWarnings("unchecked")
    private static int loadToWarehouse(List<String> records) {
        System.out.println("  [load] inserting " + records.size() + " records into warehouse...");
        return records.size();
    }

    public static void main(String[] args) {
        System.out.println("=== ETL Pipeline Example ===\n");

        WorkflowResult result = Workflow.builder()
                .id("etl-pipeline")
                .task("extract", () -> extractFromSource())
                .task("transform", ctx -> {
                    List<String> raw = ctx.result("extract");
                    return transformRecords(raw);
                })
                .task("load", ctx -> {
                    List<String> transformed = ctx.result("transform");
                    return loadToWarehouse(transformed);
                })
                .dependsOn("transform", "extract")
                .dependsOn("load", "transform")
                .withListener(new LoggingListener())
                .build()
                .execute();

        System.out.println();
        System.out.println("Pipeline result : " + result.status());
        int rowsLoaded = (int) result.taskResult("load").valueAs(Integer.class).orElse(0);
        System.out.println("Rows loaded     : " + rowsLoaded);
        System.out.println("Total duration  : " + result.durationMs() + " ms");
    }
}
