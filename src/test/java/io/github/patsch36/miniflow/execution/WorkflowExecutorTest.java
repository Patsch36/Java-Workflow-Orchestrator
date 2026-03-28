package io.github.patsch36.miniflow.execution;

import io.github.patsch36.miniflow.*;
import io.github.patsch36.miniflow.core.TaskStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

@Timeout(10)
class WorkflowExecutorTest {

    @Test
    void singleTask_succeeds() {
        WorkflowResult result = Workflow.builder()
                .id("single-task-wf")
                .task("only", () -> 42)
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.taskResult("only").isSuccess()).isTrue();
        assertThat(result.taskResult("only").value()).isEqualTo(42);
    }

    @Test
    void linearChain_executesInOrder() {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());

        WorkflowResult result = Workflow.builder()
                .task("a", () -> { executionOrder.add("a"); return "A"; })
                .task("b", ctx -> { executionOrder.add("b"); return ctx.<String>result("a") + "B"; })
                .task("c", ctx -> { executionOrder.add("c"); return ctx.<String>result("b") + "C"; })
                .dependsOn("b", "a")
                .dependsOn("c", "b")
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(executionOrder).containsExactly("a", "b", "c");
        assertThat(result.taskResult("c").value()).isEqualTo("ABC");
    }

    @Test
    void parallelTasks_allComplete() {
        AtomicInteger counter = new AtomicInteger(0);

        WorkflowResult result = Workflow.builder()
                .task("t1", () -> counter.incrementAndGet())
                .task("t2", () -> counter.incrementAndGet())
                .task("t3", () -> counter.incrementAndGet())
                .threadPoolSize(3)
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(counter.get()).isEqualTo(3);
    }

    @Test
    void failFast_skipsRemainingTasks() {
        WorkflowResult result = Workflow.builder()
                .task("step1", () -> { throw new RuntimeException("boom"); })
                .task("step2", () -> "should not run")
                .dependsOn("step2", "step1")
                .failureStrategy(FailureStrategy.FAIL_FAST)
                .build()
                .execute();

        assertThat(result.isFailed()).isTrue();
        assertThat(result.taskResult("step1").isFailed()).isTrue();
        assertThat(result.taskResult("step2").isSkipped()).isTrue();
    }

    @Test
    void continue_strategy_skipsOnlyDependents() {
        WorkflowResult result = Workflow.builder()
                .task("a", () -> { throw new RuntimeException("fail"); })
                .task("b", ctx -> "depends on a")  // should be skipped
                .task("c", () -> "independent")    // should still run
                .dependsOn("b", "a")
                .failureStrategy(FailureStrategy.CONTINUE)
                .build()
                .execute();

        assertThat(result.isFailed()).isTrue();
        assertThat(result.taskResult("a").isFailed()).isTrue();
        assertThat(result.taskResult("b").isSkipped()).isTrue();
        assertThat(result.taskResult("c").isSuccess()).isTrue();
    }

    @Test
    void diamondDependency_allTasksExecuteOnce() {
        AtomicInteger aCount = new AtomicInteger(0);
        AtomicInteger dCount = new AtomicInteger(0);

        // a → b, a → c, b → d, c → d
        WorkflowResult result = Workflow.builder()
                .task("a", () -> { aCount.incrementAndGet(); return "A"; })
                .task("b", ctx -> ctx.<String>result("a") + "B")
                .task("c", ctx -> ctx.<String>result("a") + "C")
                .task("d", ctx -> { dCount.incrementAndGet();
                    return ctx.<String>result("b") + ctx.<String>result("c"); })
                .dependsOn("b", "a")
                .dependsOn("c", "a")
                .dependsOn("d", "b")
                .dependsOn("d", "c")
                .threadPoolSize(4)
                .build()
                .execute();

        assertThat(result.isSuccess()).isTrue();
        assertThat(aCount.get()).isEqualTo(1);
        assertThat(dCount.get()).isEqualTo(1);
    }

    @Test
    void workflowResult_countsStatuses() {
        WorkflowResult result = Workflow.builder()
                .task("ok1",  () -> "good")
                .task("ok2",  () -> "good")
                .task("fail", () -> { throw new RuntimeException(); })
                .failureStrategy(FailureStrategy.CONTINUE)
                .build()
                .execute();

        assertThat(result.countByStatus(TaskStatus.SUCCESS)).isEqualTo(2);
        assertThat(result.countByStatus(TaskStatus.FAILED)).isEqualTo(1);
    }
}
