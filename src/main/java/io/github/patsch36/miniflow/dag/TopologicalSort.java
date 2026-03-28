package io.github.patsch36.miniflow.dag;

import io.github.patsch36.miniflow.CyclicDependencyException;

import java.util.*;

/**
 * Produces a topological ordering of a {@link DependencyGraph} using
 * <a href="https://en.wikipedia.org/wiki/Topological_sorting#Kahn's_algorithm">Kahn's algorithm</a>.
 *
 * <p>Nodes with no remaining dependencies are placed into a queue and processed
 * level by level, enabling the executor to identify tasks that can run in parallel
 * (same level = no inter-dependencies).
 */
public final class TopologicalSort {

    private TopologicalSort() {}

    /**
     * Computes a topological ordering of all tasks in the graph.
     *
     * <p>Tasks that have no dependencies (in-degree 0) come first. Within each
     * "level" of the DAG the order is deterministic (alphabetical by task name)
     * to make tests predictable.
     *
     * @param graph the dependency graph to sort
     * @return a list of task names in a valid execution order (dependencies before dependents)
     * @throws CyclicDependencyException if the graph contains a cycle
     */
    public static List<String> sort(DependencyGraph graph) {
        Map<String, Integer> inDegree = graph.computeInDegrees();

        // Start empty; only add nodes whose dependencies are all satisfied (in-degree = 0)
        Queue<String> ready = new PriorityQueue<>();

        // Seed with all zero-in-degree nodes
        inDegree.entrySet().stream()
                .filter(e -> e.getValue() == 0)
                .map(Map.Entry::getKey)
                .forEach(ready::add);

        List<String> order = new ArrayList<>(graph.size());

        while (!ready.isEmpty()) {
            String node = ready.poll();
            order.add(node);

            // For each task that depended on this node, reduce its in-degree
            for (String dependent : graph.getDependents(node)) {
                int remaining = inDegree.merge(dependent, -1, Integer::sum);
                if (remaining == 0) {
                    ready.add(dependent);
                }
            }
        }

        if (order.size() != graph.size()) {
            // Some nodes were never added — they are part of a cycle
            Set<String> remaining = new LinkedHashSet<>(graph.getNodes());
            remaining.removeAll(order);
            throw new CyclicDependencyException(new ArrayList<>(remaining));
        }

        return Collections.unmodifiableList(order);
    }

    /**
     * Groups the sorted tasks into parallel execution levels.
     *
     * <p>All tasks within the same level can be executed concurrently. Tasks in
     * level N are guaranteed to depend only on tasks from levels 0…N−1.
     *
     * @param graph the dependency graph
     * @return a list of levels, each containing task names that may run in parallel
     * @throws CyclicDependencyException if the graph contains a cycle
     */
    public static List<List<String>> levels(DependencyGraph graph) {
        Map<String, Integer> inDegree = graph.computeInDegrees();
        Map<String, Integer> levelMap = new LinkedHashMap<>();

        Queue<String> ready = new PriorityQueue<>();
        inDegree.entrySet().stream()
                .filter(e -> e.getValue() == 0)
                .map(Map.Entry::getKey)
                .forEach(n -> {
                    ready.add(n);
                    levelMap.put(n, 0);
                });

        List<String> processed = new ArrayList<>(graph.size());

        while (!ready.isEmpty()) {
            String node = ready.poll();
            processed.add(node);
            int nodeLevel = levelMap.get(node);

            for (String dependent : graph.getDependents(node)) {
                int remaining = inDegree.merge(dependent, -1, Integer::sum);
                int newLevel = Math.max(levelMap.getOrDefault(dependent, 0), nodeLevel + 1);
                levelMap.put(dependent, newLevel);
                if (remaining == 0) {
                    ready.add(dependent);
                }
            }
        }

        if (processed.size() != graph.size()) {
            Set<String> remaining = new LinkedHashSet<>(graph.getNodes());
            remaining.removeAll(processed);
            throw new CyclicDependencyException(new ArrayList<>(remaining));
        }

        // Bucket tasks by level
        int maxLevel = levelMap.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        List<List<String>> levels = new ArrayList<>(maxLevel + 1);
        for (int i = 0; i <= maxLevel; i++) {
            levels.add(new ArrayList<>());
        }
        levelMap.forEach((name, lvl) -> levels.get(lvl).add(name));
        levels.forEach(Collections::sort);

        return Collections.unmodifiableList(levels);
    }
}
