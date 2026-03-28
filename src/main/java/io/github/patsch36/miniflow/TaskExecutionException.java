package io.github.patsch36.miniflow;

/**
 * Thrown when a task fails and all retry attempts have been exhausted.
 */
public class TaskExecutionException extends WorkflowException {

    @java.io.Serial
    private static final long serialVersionUID = 1L;

    private final String taskName;

    /**
     * Constructs a {@code TaskExecutionException}.
     *
     * @param taskName the name of the failed task
     * @param cause    the underlying exception thrown by the task
     */
    public TaskExecutionException(String taskName, Throwable cause) {
        super("Task '" + taskName + "' failed: " + cause.getMessage(), cause);
        this.taskName = taskName;
    }

    /**
     * Returns the name of the task that failed.
     *
     * @return the task name
     */
    public String getTaskName() {
        return taskName;
    }
}
