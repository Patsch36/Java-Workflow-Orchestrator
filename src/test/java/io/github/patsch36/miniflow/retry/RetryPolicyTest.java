package io.github.patsch36.miniflow.retry;

import io.github.patsch36.miniflow.TaskExecutionException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class RetryPolicyTest {

    @Test
    void fixed_succeedsOnFirstAttempt() throws Exception {
        RetryPolicy policy = RetryPolicy.fixed(3);
        String result = policy.execute("task", () -> "ok");
        assertThat(result).isEqualTo("ok");
    }

    @Test
    void fixed_retriesAndSucceedsOnSecondAttempt() throws Exception {
        AtomicInteger calls = new AtomicInteger(0);
        RetryPolicy policy = RetryPolicy.fixed(3);

        String result = policy.execute("task", () -> {
            if (calls.incrementAndGet() < 2) throw new RuntimeException("fail");
            return "success";
        });

        assertThat(result).isEqualTo("success");
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void fixed_exhaustedAttempts_throwsTaskExecutionException() {
        RetryPolicy policy = RetryPolicy.fixed(3);
        AtomicInteger calls = new AtomicInteger(0);

        assertThatThrownBy(() -> policy.execute("my-task", () -> {
            calls.incrementAndGet();
            throw new RuntimeException("always fails");
        }))
                .isInstanceOf(TaskExecutionException.class)
                .hasMessageContaining("my-task");

        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void onException_nonRetryableExceptionPropagatesImmediately() {
        RetryPolicy policy = RetryPolicy.fixed(5).onException(IOException.class);
        AtomicInteger calls = new AtomicInteger(0);

        assertThatThrownBy(() -> policy.execute("task", () -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("not retryable");
        }))
                .isInstanceOf(TaskExecutionException.class);

        // Should only be called once — no retries for non-matching exception
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void onException_retryableExceptionCausesRetry() throws Exception {
        AtomicInteger calls = new AtomicInteger(0);
        RetryPolicy policy = RetryPolicy.fixed(3).onException(IOException.class);

        String result = policy.execute("task", () -> {
            if (calls.incrementAndGet() < 3) throw new IOException("transient");
            return "done";
        });

        assertThat(result).isEqualTo("done");
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void exponential_config_hasCorrectMultiplier() {
        RetryPolicy policy = RetryPolicy.exponential(4, 100);
        RetryConfig cfg = policy.config();

        assertThat(cfg.maxAttempts()).isEqualTo(4);
        assertThat(cfg.initialDelayMs()).isEqualTo(100L);
        assertThat(cfg.backoffMultiplier()).isEqualTo(2.0);
    }

    @Test
    void retryConfig_delayForAttempt_isZeroForFirstCall() {
        RetryConfig cfg = new RetryConfig(3, 100L, 2.0, java.util.List.of());
        assertThat(cfg.delayForAttempt(0)).isEqualTo(0L);
    }

    @Test
    void retryConfig_delayForAttempt_growsExponentially() {
        RetryConfig cfg = new RetryConfig(5, 100L, 2.0, java.util.List.of());
        assertThat(cfg.delayForAttempt(1)).isEqualTo(100L);
        assertThat(cfg.delayForAttempt(2)).isEqualTo(200L);
        assertThat(cfg.delayForAttempt(3)).isEqualTo(400L);
    }

    @Test
    void taskExecutionException_hasTaskName() {
        RetryPolicy policy = RetryPolicy.fixed(1);
        assertThatThrownBy(() -> policy.execute("my-failing-task", () -> {
            throw new RuntimeException("boom");
        }))
                .isInstanceOf(TaskExecutionException.class)
                .satisfies(e -> assertThat(((TaskExecutionException) e).getTaskName())
                        .isEqualTo("my-failing-task"));
    }
}
