package io.github.patsch36.miniflow.examples;

import io.github.patsch36.miniflow.Workflow;
import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskStatus;
import io.github.patsch36.miniflow.retry.RetryPolicy;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstrates all three built-in retry strategies and exception filtering:
 *
 * <ul>
 *   <li>{@link RetryPolicy#fixed(int)} — immediate retry, no delay</li>
 *   <li>{@link RetryPolicy#fixedDelay(int, long)} — fixed pause between attempts</li>
 *   <li>{@link RetryPolicy#exponential(int, long)} — exponentially growing delay</li>
 *   <li>{@link RetryPolicy#onException(Class)} — only retry on a specific exception type</li>
 * </ul>
 *
 * <p>Run with:
 * <pre>
 *   mvn compile exec:java -Dexec.mainClass="io.github.patsch36.miniflow.examples.RetryPolicyExample"
 * </pre>
 */
public class RetryPolicyExample {

    public static void main(String[] args) {
        System.out.println("=== Retry Policy Example ===\n");

        // --- 1. fixed(maxAttempts) — retry instantly, no sleep ---
        System.out.println("-- 1. RetryPolicy.fixed(3) — succeeds on 3rd attempt --");
        AtomicInteger attempts1 = new AtomicInteger(0);
        WorkflowResult r1 = Workflow.builder()
                .task("flaky", () -> {
                    int attempt = attempts1.incrementAndGet();
                    System.out.println("  attempt " + attempt);
                    if (attempt < 3) throw new RuntimeException("not ready yet");
                    return "success on attempt " + attempt;
                })
                .retryOn("flaky", RetryPolicy.fixed(3))
                .build()
                .execute();
        System.out.println("Status : " + r1.taskResult("flaky").status());
        System.out.println("Value  : " + r1.taskResult("flaky").valueAs(String.class).orElse("n/a"));
        System.out.println();

        // --- 2. fixedDelay(maxAttempts, delayMs) — constant pause ---
        System.out.println("-- 2. RetryPolicy.fixedDelay(3, 50) — 50 ms between each attempt --");
        AtomicInteger attempts2 = new AtomicInteger(0);
        WorkflowResult r2 = Workflow.builder()
                .task("delayed", ctx -> {
                    int attempt = attempts2.incrementAndGet();
                    System.out.println("  attempt " + attempt);
                    if (attempt < 3) throw new IOException("connection refused");
                    return "connected";
                })
                .retryOn("delayed", RetryPolicy.fixedDelay(3, 50))
                .build()
                .execute();
        System.out.println("Status : " + r2.taskResult("delayed").status());
        System.out.println();

        // --- 3. exponential(maxAttempts, initialDelayMs) — delay doubles each time ---
        System.out.println("-- 3. RetryPolicy.exponential(3, 30) — delays: 30 ms, 60 ms --");
        AtomicInteger attempts3 = new AtomicInteger(0);
        WorkflowResult r3 = Workflow.builder()
                .task("backoff", () -> {
                    int attempt = attempts3.incrementAndGet();
                    System.out.println("  attempt " + attempt);
                    if (attempt < 3) throw new RuntimeException("service unavailable");
                    return "ok";
                })
                .retryOn("backoff", RetryPolicy.exponential(3, 30))
                .build()
                .execute();
        System.out.println("Status : " + r3.taskResult("backoff").status());
        System.out.println();

        // --- 4. onException — only retry on a specific exception type ---
        System.out.println("-- 4. RetryPolicy.fixed(3).onException(IOException.class) --");
        System.out.println("   IOException → retried; IllegalStateException → not retried");

        // 4a: IOException is retried
        AtomicInteger attempts4a = new AtomicInteger(0);
        WorkflowResult r4a = Workflow.builder()
                .task("io-retried", ctx -> {
                    int attempt = attempts4a.incrementAndGet();
                    System.out.println("  [io-retried] attempt " + attempt);
                    if (attempt < 2) throw new IOException("I/O error");
                    return "recovered";
                })
                .retryOn("io-retried", RetryPolicy.fixed(3).onException(IOException.class))
                .build()
                .execute();
        System.out.println("  Status: " + r4a.taskResult("io-retried").status());

        // 4b: IllegalStateException is NOT retried (wrong exception type)
        WorkflowResult r4b = Workflow.builder()
                .task("not-retried", () -> {
                    System.out.println("  [not-retried] attempt 1 (only once — wrong exception type)");
                    throw new IllegalStateException("wrong type — not retried");
                })
                .retryOn("not-retried", RetryPolicy.fixed(3).onException(IOException.class))
                .build()
                .execute();
        System.out.println("  Status: " + r4b.taskResult("not-retried").status()
                + "  ← failed immediately, no retries");
        System.out.println();

        // --- 5. All retries exhausted ---
        System.out.println("-- 5. Exhausted retries → FAILED --");
        AtomicInteger attempts5 = new AtomicInteger(0);
        WorkflowResult r5 = Workflow.builder()
                .task("always-fails", () -> {
                    System.out.println("  attempt " + attempts5.incrementAndGet());
                    throw new RuntimeException("permanent failure");
                })
                .retryOn("always-fails", RetryPolicy.fixed(3))
                .build()
                .execute();
        System.out.println("Status  : " + r5.taskResult("always-fails").status());
        System.out.println("Attempts: " + attempts5.get() + "  ← tried exactly 3 times");
        System.out.println("Error   : " + r5.taskResult("always-fails").error().getMessage());
    }
}
