package io.github.patsch36.miniflow;

/**
 * Base exception for all MiniFlow errors.
 */
public class WorkflowException extends RuntimeException {

    @java.io.Serial
    private static final long serialVersionUID = 1L;

    /**
     * Constructs a new {@code WorkflowException} with the given message.
     *
     * @param message the detail message
     */
    public WorkflowException(String message) {
        super(message);
    }

    /**
     * Constructs a new {@code WorkflowException} with the given message and cause.
     *
     * @param message the detail message
     * @param cause   the underlying cause
     */
    public WorkflowException(String message, Throwable cause) {
        super(message, cause);
    }
}
