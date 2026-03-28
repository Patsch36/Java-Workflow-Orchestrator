package io.github.patsch36.miniflow.retry;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Immutable configuration for retry behaviour on a task.
 *
 * <p>Use the factory methods on {@link RetryPolicy} to create instances:
 * <pre>{@code
 * RetryPolicy fixed       = RetryPolicy.fixed(3);
 * RetryPolicy exponential = RetryPolicy.exponential(4, 200);
 * }</pre>
 */
public final class RetryConfig {

    private final int maxAttempts;
    private final long initialDelayMs;
    private final double backoffMultiplier;
    private final List<Class<? extends Throwable>> retryOn;

    RetryConfig(int maxAttempts,
                long initialDelayMs,
                double backoffMultiplier,
                List<Class<? extends Throwable>> retryOn) {
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be >= 1");
        if (initialDelayMs < 0) throw new IllegalArgumentException("initialDelayMs must be >= 0");
        if (backoffMultiplier < 1.0) throw new IllegalArgumentException("backoffMultiplier must be >= 1.0");
        this.maxAttempts = maxAttempts;
        this.initialDelayMs = initialDelayMs;
        this.backoffMultiplier = backoffMultiplier;
        this.retryOn = Collections.unmodifiableList(retryOn);
    }

    /**
     * Maximum number of attempts (including the first try).
     *
     * @return max attempts (>= 1)
     */
    public int maxAttempts() { return maxAttempts; }

    /**
     * Delay in milliseconds before the first retry.
     *
     * @return initial delay in ms
     */
    public long initialDelayMs() { return initialDelayMs; }

    /**
     * Multiplier applied to the delay after each failed attempt.
     * {@code 1.0} means fixed delay; {@code 2.0} means exponential doubling.
     *
     * @return backoff multiplier (>= 1.0)
     */
    public double backoffMultiplier() { return backoffMultiplier; }

    /**
     * Exception types that trigger a retry. An empty list means retry on any exception.
     *
     * @return unmodifiable list of retryable exception types
     */
    public List<Class<? extends Throwable>> retryOn() { return retryOn; }

    /**
     * Computes the delay (in ms) before attempt number {@code attemptIndex} (0-based).
     * Attempt 0 is the original call; attempt 1 is the first retry, etc.
     *
     * @param attemptIndex the 0-based attempt index
     * @return delay in milliseconds
     */
    public long delayForAttempt(int attemptIndex) {
        if (attemptIndex == 0) return 0L;
        return (long) (initialDelayMs * Math.pow(backoffMultiplier, attemptIndex - 1));
    }

    /**
     * Returns {@code true} if the given exception should trigger a retry.
     *
     * @param t the thrown exception
     * @return {@code true} if retryable
     */
    public boolean isRetryable(Throwable t) {
        if (retryOn.isEmpty()) return true;
        return retryOn.stream().anyMatch(c -> c.isInstance(t));
    }
}
