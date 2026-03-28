package io.github.patsch36.miniflow;

import java.util.List;

/**
 * Thrown when the workflow dependency graph contains a cycle,
 * which would make execution impossible to order.
 */
public class CyclicDependencyException extends WorkflowException {

    @java.io.Serial
    private static final long serialVersionUID = 1L;

    private final transient List<String> involvedTasks;

    /**
     * Constructs a {@code CyclicDependencyException}.
     *
     * @param involvedTasks the task names that form or contribute to the cycle
     */
    public CyclicDependencyException(List<String> involvedTasks) {
        super("Cyclic dependency detected among tasks: " + involvedTasks);
        this.involvedTasks = List.copyOf(involvedTasks);
    }

    /**
     * Returns the task names that are part of the detected cycle.
     *
     * @return an unmodifiable list of task names
     */
    public List<String> getInvolvedTasks() {
        return involvedTasks;
    }
}
