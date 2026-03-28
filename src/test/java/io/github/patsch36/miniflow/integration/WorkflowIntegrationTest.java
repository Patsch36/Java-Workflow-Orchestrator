package io.github.patsch36.miniflow.integration;

import io.github.patsch36.miniflow.*;
import io.github.patsch36.miniflow.core.TaskStatus;
import io.github.patsch36.miniflow.plugin.WorkflowListener;
import io.github.patsch36.miniflow.core.TaskResult;
import io.github.patsch36.miniflow.retry.RetryPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

/**
 * End-to-end integration tests covering realistic workflow scenarios.
 */
@Timeout(15)
class WorkflowIntegrationTest {

    // -------------------------------------------------------------------------
    // Scenario 1: the canonical fetch → transform → load pipeline
    // -------------------------------------------------------------------------

    @Test
    void fetchTransformLoad_pipeline_succeeds() {
        WorkflowResult result = Workflow.builder()
                .id("etl-pipeline")
                .task("fetch-data",  () -> "raw-data")
                .task("transform",   ctx -> ctx.<String>result("fetch-data").toUpperCase())
                .task("load",        ctx -> "loaded:" + ctx.<String>result("transform"))
                .dependsOn("transform", "fetch-data")
                .dependsOn("load",      "transform")
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.workflowId()).isEqualTo("etl-pipeline");
        assertThat(result.taskResult("fetch-data").value()).isEqualTo("raw-data");
        assertThat(result.taskResult("transform").value()).isEqualTo("RAW-DATA");
        assertThat(result.taskResult("load").value()).isEqualTo("loaded:RAW-DATA");
        assertThat(result.durationMs()).isGreaterThanOrEqualTo(0);
    }

    // -------------------------------------------------------------------------
    // Scenario 2: multi-branch DAG with fan-out and fan-in
    // -------------------------------------------------------------------------

    @Test
    void multiBranchDag_fanOutFanIn_succeeds() {
        // ingest → (enrich-a, enrich-b) → merge
        WorkflowResult result = Workflow.builder()
                .id("multi-branch")
                .task("ingest",   () -> List.of(1, 2, 3))
                .task("enrich-a", ctx -> ctx.<List<Integer>>result("ingest").stream()
                        .map(i -> i * 2).toList())
                .task("enrich-b", ctx -> ctx.<List<Integer>>result("ingest").stream()
                        .map(i -> i * 3).toList())
                .task("merge",    ctx -> {
                    List<Integer> a = ctx.result("enrich-a");
                    List<Integer> b = ctx.result("enrich-b");
                    List<Integer> merged = new ArrayList<>(a);
                    merged.addAll(b);
                    return merged;
                })
                .dependsOn("enrich-a", "ingest")
                .dependsOn("enrich-b", "ingest")
                .dependsOn("merge",    "enrich-a")
                .dependsOn("merge",    "enrich-b")
                .threadPoolSize(3)
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        @SuppressWarnings("unchecked")
        List<Integer> merged = (List<Integer>) result.taskResult("merge").value();
        assertThat(merged).containsExactlyInAnyOrder(2, 4, 6, 3, 6, 9);
    }

    // -------------------------------------------------------------------------
    // Scenario 3: failing task with CONTINUE strategy
    // -------------------------------------------------------------------------

    @Test
    void failingTask_withContinue_independentTasksStillRun() {
        WorkflowResult result = Workflow.builder()
                .id("partial-failure")
                .task("source", () -> "data")
                .task("fail",   ctx -> { throw new RuntimeException("network error"); })
                .task("downstream-of-fail", ctx -> "unreachable")
                .task("independent", () -> "parallel-result")
                .dependsOn("fail",               "source")
                .dependsOn("downstream-of-fail", "fail")
                .failureStrategy(FailureStrategy.CONTINUE)
                .build()
                .execute();

        assertThat(result.isFailed()).isTrue();
        assertThat(result.taskResult("source").isSuccess()).isTrue();
        assertThat(result.taskResult("fail").isFailed()).isTrue();
        assertThat(result.taskResult("downstream-of-fail").isSkipped()).isTrue();
        assertThat(result.taskResult("independent").isSuccess()).isTrue();
        assertThat(result.taskResult("independent").value()).isEqualTo("parallel-result");
    }

    // -------------------------------------------------------------------------
    // Scenario 4: retry policy — transient failures recovered
    // -------------------------------------------------------------------------

    @Test
    void retryPolicy_transientFailure_recovers() throws Exception {
        AtomicInteger attempts = new AtomicInteger(0);

        WorkflowResult result = Workflow.builder()
                .id("retry-wf")
                .task("flaky", (ctx) -> {
                    if (attempts.incrementAndGet() < 3) throw new IOException("timeout");
                    return "recovered";
                })
                .retryOn("flaky", RetryPolicy.fixed(3).onException(IOException.class))
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(attempts.get()).isEqualTo(3);
        assertThat(result.taskResult("flaky").value()).isEqualTo("recovered");
    }

    // -------------------------------------------------------------------------
    // Scenario 5: listener records all lifecycle events
    // -------------------------------------------------------------------------

    @Test
    void workflowListener_receivesAllLifecycleEvents() {
        List<String> events = Collections.synchronizedList(new ArrayList<>());

        WorkflowListener recorder = new WorkflowListener() {
            @Override public void onWorkflowStart(String id) { events.add("wf-start:" + id); }
            @Override public void onWorkflowComplete(WorkflowResult r) { events.add("wf-done:" + r.status()); }
            @Override public void onTaskStart(String n) { events.add("task-start:" + n); }
            @Override public void onTaskComplete(String n, TaskResult r) { events.add("task-done:" + n); }
            @Override public void onTaskFailed(String n, Throwable e) { events.add("task-fail:" + n); }
            @Override public void onTaskSkipped(String n) { events.add("task-skip:" + n); }
        };

        Workflow.builder()
                .id("listener-test")
                .task("step1", () -> "ok")
                .task("step2", ctx -> ctx.<String>result("step1") + "!")
                .dependsOn("step2", "step1")
                .withListener(recorder)
                .build()
                .execute();

        assertThat(events).contains(
                "wf-start:listener-test",
                "task-start:step1",
                "task-done:step1",
                "task-start:step2",
                "task-done:step2",
                "wf-done:SUCCESS"
        );
    }

    // -------------------------------------------------------------------------
    // Scenario 6: cyclic dependency is caught at build time
    // -------------------------------------------------------------------------

    @Test
    void cyclicDependency_throwsAtBuildTime() {
        assertThatThrownBy(() -> Workflow.builder()
                .task("a", () -> "a")
                .task("b", () -> "b")
                .dependsOn("a", "b")
                .dependsOn("b", "a")
                .build())
                .isInstanceOf(CyclicDependencyException.class);
    }

    // -------------------------------------------------------------------------
    // Scenario 7: workflow with no tasks throws at build time
    // -------------------------------------------------------------------------

    @Test
    void emptyWorkflow_throwsAtBuildTime() {
        assertThatThrownBy(() -> Workflow.builder().build())
                .isInstanceOf(WorkflowException.class)
                .hasMessageContaining("at least one task");
    }

    // -------------------------------------------------------------------------
    // Scenario 8: workflow result summary
    // -------------------------------------------------------------------------

    @Test
    void workflowResult_toString_containsKeyInfo() {
        WorkflowResult result = Workflow.builder()
                .id("summary-test")
                .task("t", () -> "v")
                .build()
                .execute();

        assertThat(result.toString()).contains("summary-test", "SUCCESS");
    }
}
