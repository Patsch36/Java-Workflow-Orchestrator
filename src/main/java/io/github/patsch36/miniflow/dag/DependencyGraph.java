package io.github.patsch36.miniflow.dag;

import java.util.*;

/**
 * Directed Acyclic Graph (DAG) representing task dependencies.
 *
 * <p>Each node is a task name. A directed edge from {@code A → B} means
 * task B depends on task A (A must complete before B starts).
 *
 * <p>This class is not thread-safe; build it during workflow construction only.
 */
public final class DependencyGraph {

    /** Adjacency list: for each node, the set of nodes that depend on it. */
    private final Map<String, Set<String>> dependents = new LinkedHashMap<>();

    /** Reverse adjacency list: for each node, the set of its direct dependencies. */
    private final Map<String, Set<String>> dependencies = new LinkedHashMap<>();

    /**
     * Registers a task node. Safe to call multiple times for the same name.
     *
     * @param taskName the task name to register
     */
    public void addNode(String taskName) {
        dependents.computeIfAbsent(taskName, k -> new LinkedHashSet<>());
        dependencies.computeIfAbsent(taskName, k -> new LinkedHashSet<>());
    }

    /**
     * Adds a directed dependency edge: {@code dependent} depends on {@code dependency}.
     *
     * @param dependent  the task that must run after {@code dependency}
     * @param dependency the task that must complete first
     * @throws IllegalArgumentException if either task has not been registered
     */
    public void addEdge(String dependent, String dependency) {
        if (!dependents.containsKey(dependent)) {
            throw new IllegalArgumentException("Unknown task: '" + dependent + "'");
        }
        if (!dependents.containsKey(dependency)) {
            throw new IllegalArgumentException("Unknown task: '" + dependency + "'");
        }
        dependents.get(dependency).add(dependent);
        dependencies.get(dependent).add(dependency);
    }

    /**
     * Returns all registered task names in insertion order.
     *
     * @return unmodifiable set of node names
     */
    public Set<String> getNodes() {
        return Collections.unmodifiableSet(dependents.keySet());
    }

    /**
     * Returns the tasks that directly depend on {@code taskName}
     * (i.e., nodes reachable via outgoing edges).
     *
     * @param taskName the source node
     * @return unmodifiable set of dependent task names
     */
    public Set<String> getDependents(String taskName) {
        return Collections.unmodifiableSet(
                dependents.getOrDefault(taskName, Collections.emptySet()));
    }

    /**
     * Returns the direct dependencies of {@code taskName}
     * (i.e., tasks that must complete before {@code taskName} can run).
     *
     * @param taskName the target node
     * @return unmodifiable set of dependency task names
     */
    public Set<String> getDependencies(String taskName) {
        return Collections.unmodifiableSet(
                dependencies.getOrDefault(taskName, Collections.emptySet()));
    }

    /**
     * Returns the in-degree (number of direct dependencies) for every node.
     *
     * @return a mutable copy of the in-degree map, keyed by task name
     */
    public Map<String, Integer> computeInDegrees() {
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        for (String node : dependents.keySet()) {
            inDegree.put(node, dependencies.get(node).size());
        }
        return inDegree;
    }

    /**
     * Returns the number of registered nodes.
     *
     * @return node count
     */
    public int size() {
        return dependents.size();
    }
}
