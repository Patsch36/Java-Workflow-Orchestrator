package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskResult;

public class SampleMain {
    public static void main(String[] args) {
        Workflow wf = Workflow.builder()
            .task("hello", () -> "Hello MiniFlow")
            .build();

        try {
            WorkflowResult result = wf.execute();
            System.out.println("Workflow status: " + result.status());
            TaskResult hello = result.taskResult("hello");
            System.out.println("Task 'hello' status: " + (hello == null ? "<missing>" : hello.status()));
            String value = hello == null ? null : hello.valueAs(String.class).orElse(null);
            System.out.println("Task 'hello' value: " + (value == null ? "<missing>" : value));
        } catch (Exception e) {
            System.err.println("Execution failed: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
