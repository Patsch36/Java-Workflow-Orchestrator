package io.github.patsch36.miniflow.core;

/**
 * A single unit of work in a {@link io.github.patsch36.miniflow.Workflow}.
 *
 * <p>Implement this functional interface as a lambda or method reference:
 * <pre>{@code
 * Task<String> fetch = ctx -> callApi();
 * Task<Void>   log   = ctx -> { System.out.println(ctx.result("fetch")); return null; };
 * }</pre>
 *
 * @param <T> the type of value produced by this task
 */
@FunctionalInterface
public interface Task<T> {

    /**
     * Executes this task.
     *
     * @param context provides access to results produced by upstream tasks
     * @return the result of this task; may be {@code null} for side-effect tasks
     * @throws Exception any exception that signals task failure
     */
    T execute(TaskContext context) throws Exception;
}
