package io.github.patsch36.miniflow.retry;

import io.github.patsch36.miniflow.TaskExecutionException;

import java.util.List;
import java.util.concurrent.Callable;

/**
 * Wraps task execution with configurable retry logic.
 *
 * <p>Usage via factory methods:
 * <pre>{@code
 * // Retry up to 3 times with no delay
 * RetryPolicy fixed = RetryPolicy.fixed(3);
 *
 * // Retry up to 4 times: 200 ms, 400 ms, 800 ms between retries
 * RetryPolicy expo  = RetryPolicy.exponential(4, 200);
 *
 * // Retry only on IOException
 * RetryPolicy io    = RetryPolicy.fixed(3).onException(IOException.class);
 * }</pre>
 */
public final class RetryPolicy {

    private final RetryConfig config;

    private RetryPolicy(RetryConfig config) {
        this.config = config;
    }

    // -------------------------------------------------------------------------
    // Factory methods
    // -------------------------------------------------------------------------

    /**
     * Creates a policy that retries up to {@code maxAttempts} times with no delay.
     *
     * @param maxAttempts total attempts (1 = no retry, 2 = one retry, …)
     * @return a fixed-delay retry policy with zero delay
     */
    public static RetryPolicy fixed(int maxAttempts) {
        return new RetryPolicy(new RetryConfig(maxAttempts, 0L, 1.0, List.of()));
    }

    /**
     * Creates a policy that retries with a fixed delay between attempts.
     *
     * @param maxAttempts  total attempts
     * @param delayMs      fixed delay in milliseconds between attempts
     * @return a fixed-delay retry policy
     */
    public static RetryPolicy fixedDelay(int maxAttempts, long delayMs) {
        return new RetryPolicy(new RetryConfig(maxAttempts, delayMs, 1.0, List.of()));
    }

    /**
     * Creates an exponential back-off policy.
     *
     * <p>Delays: {@code initialDelayMs}, {@code initialDelayMs * 2},
     * {@code initialDelayMs * 4}, …
     *
     * @param maxAttempts   total attempts
     * @param initialDelayMs delay before first retry in milliseconds
     * @return an exponential back-off retry policy
     */
    public static RetryPolicy exponential(int maxAttempts, long initialDelayMs) {
        return new RetryPolicy(new RetryConfig(maxAttempts, initialDelayMs, 2.0, List.of()));
    }

    // -------------------------------------------------------------------------
    // Fluent configuration
    // -------------------------------------------------------------------------

    /**
     * Restricts retries to the given exception types.
     *
     * @param exceptionTypes exception classes that should trigger a retry
     * @return a new {@code RetryPolicy} that only retries on those exceptions
     */
    public RetryPolicy onException(List<Class<? extends Throwable>> exceptionTypes) {
        return new RetryPolicy(new RetryConfig(
                config.maxAttempts(),
                config.initialDelayMs(),
                config.backoffMultiplier(),
                List.copyOf(exceptionTypes)));
    }

    /**
     * Restricts retries to a single exception type.
     *
     * @param exceptionType the exception class that should trigger a retry
     * @return a new {@code RetryPolicy} that only retries on that exception
     */
    public RetryPolicy onException(Class<? extends Throwable> exceptionType) {
        return onException(List.of(exceptionType));
    }

    /**
     * Returns the underlying configuration.
     *
     * @return the {@link RetryConfig}
     */
    public RetryConfig config() {
        return config;
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /**
     * Executes a {@link Callable}, retrying according to the policy on failure.
     *
     * @param taskName the task name (used in exception messages)
     * @param callable the operation to execute
     * @param <T>      return type
     * @return the result on success
     * @throws TaskExecutionException if all attempts are exhausted
     * @throws InterruptedException   if the thread is interrupted during a retry delay
     */
    public <T> T execute(String taskName, Callable<T> callable) throws Exception {
        Throwable lastException = null;

        for (int attempt = 0; attempt < config.maxAttempts(); attempt++) {
            long delay = config.delayForAttempt(attempt);
            if (delay > 0) {
                Thread.sleep(delay);
            }
            try {
                return callable.call();
            } catch (Throwable t) {
                lastException = t;
                if (!config.isRetryable(t)) {
                    throw new TaskExecutionException(taskName, t);
                }
                // will retry unless this was the last attempt
            }
        }

        throw new TaskExecutionException(taskName, lastException);
    }
}
