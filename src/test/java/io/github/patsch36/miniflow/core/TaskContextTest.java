package io.github.patsch36.miniflow.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.RepeatedTest;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class TaskContextTest {

    @Test
    void put_andResult_roundtrip() {
        TaskContext ctx = new TaskContext();
        ctx.put("task1", "hello");
        assertThat(ctx.<String>result("task1")).isEqualTo("hello");
    }

    @Test
    void result_withNullValue_returnsNull() {
        TaskContext ctx = new TaskContext();
        ctx.put("task1", null);
        assertThat(ctx.<String>result("task1")).isNull();
    }

    @Test
    void result_missingKey_throwsIllegalArgumentException() {
        TaskContext ctx = new TaskContext();
        assertThatThrownBy(() -> ctx.result("missing"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void hasResult_returnsTrueAfterPut() {
        TaskContext ctx = new TaskContext();
        assertThat(ctx.hasResult("x")).isFalse();
        ctx.put("x", 42);
        assertThat(ctx.hasResult("x")).isTrue();
    }

    @Test
    void snapshot_isUnmodifiable() {
        TaskContext ctx = new TaskContext();
        ctx.put("a", 1);
        assertThatThrownBy(() -> ctx.snapshot().put("b", 2))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void result_typecast_worksForInteger() {
        TaskContext ctx = new TaskContext();
        ctx.put("count", 99);
        Integer value = ctx.result("count");
        assertThat(value).isEqualTo(99);
    }

    @RepeatedTest(5)
    void concurrentWrites_noDataLoss() throws InterruptedException {
        TaskContext ctx = new TaskContext();
        int threads = 20;
        CountDownLatch latch = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger errors = new AtomicInteger(0);

        for (int i = 0; i < threads; i++) {
            final int idx = i;
            pool.submit(() -> {
                try {
                    latch.await();
                    ctx.put("task-" + idx, idx);
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }

        latch.countDown();
        done.await();
        pool.shutdown();

        assertThat(errors.get()).isZero();
        for (int i = 0; i < threads; i++) {
            assertThat(ctx.<Integer>result("task-" + i)).isEqualTo(i);
        }
    }
}
