package io.github.patsch36.miniflow.plugin;

import io.github.patsch36.miniflow.WorkflowResult;
import io.github.patsch36.miniflow.core.TaskResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A built-in {@link WorkflowListener} that logs workflow and task lifecycle events
 * using SLF4J.
 *
 * <p>Register it in the builder:
 * <pre>{@code
 * Workflow.builder()
 *     .withListener(new LoggingListener())
 *     ...
 * }</pre>
 *
 * <p>Log levels:
 * <ul>
 *   <li>INFO — workflow start/complete, task start/complete</li>
 *   <li>WARN — task failure, task skipped</li>
 * </ul>
 */
public class LoggingListener implements WorkflowListener {

    private static final Logger log = LoggerFactory.getLogger(LoggingListener.class);

    @Override
    public void onWorkflowStart(String workflowId) {
        log.info("[MiniFlow] Workflow '{}' started", workflowId);
    }

    @Override
    public void onWorkflowComplete(WorkflowResult result) {
        log.info("[MiniFlow] Workflow '{}' completed — status={}, duration={}ms",
                result.workflowId(), result.status(), result.durationMs());
    }

    @Override
    public void onTaskStart(String taskName) {
        log.info("[MiniFlow] Task '{}' starting", taskName);
    }

    @Override
    public void onTaskComplete(String taskName, TaskResult result) {
        log.info("[MiniFlow] Task '{}' completed — duration={}ms", taskName, result.durationMs());
    }

    @Override
    public void onTaskFailed(String taskName, Throwable error) {
        log.warn("[MiniFlow] Task '{}' FAILED — {}", taskName, error.getMessage(), error);
    }

    @Override
    public void onTaskSkipped(String taskName) {
        log.warn("[MiniFlow] Task '{}' SKIPPED (upstream dependency failed)", taskName);
    }
}
