package io.github.patsch36.miniflow.dag;

import io.github.patsch36.miniflow.CyclicDependencyException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.*;

class TopologicalSortTest {

    private DependencyGraph graph;

    @BeforeEach
    void setUp() {
        graph = new DependencyGraph();
    }

    @Test
    void singleNode_returnsSingleElement() {
        graph.addNode("a");
        List<String> order = TopologicalSort.sort(graph);
        assertThat(order).containsExactly("a");
    }

    @Test
    void linearChain_returnsDependencyFirst() {
        graph.addNode("a");
        graph.addNode("b");
        graph.addNode("c");
        graph.addEdge("b", "a");  // b depends on a
        graph.addEdge("c", "b");  // c depends on b

        List<String> order = TopologicalSort.sort(graph);
        assertThat(order.indexOf("a")).isLessThan(order.indexOf("b"));
        assertThat(order.indexOf("b")).isLessThan(order.indexOf("c"));
    }

    @Test
    void diamondDependency_respectsOrdering() {
        // a → b, a → c, b → d, c → d
        graph.addNode("a");
        graph.addNode("b");
        graph.addNode("c");
        graph.addNode("d");
        graph.addEdge("b", "a");
        graph.addEdge("c", "a");
        graph.addEdge("d", "b");
        graph.addEdge("d", "c");

        List<String> order = TopologicalSort.sort(graph);
        assertThat(order.indexOf("a")).isLessThan(order.indexOf("b"));
        assertThat(order.indexOf("a")).isLessThan(order.indexOf("c"));
        assertThat(order.indexOf("b")).isLessThan(order.indexOf("d"));
        assertThat(order.indexOf("c")).isLessThan(order.indexOf("d"));
    }

    @Test
    void parallelBranches_allNodesPresent() {
        graph.addNode("a");
        graph.addNode("b");
        graph.addNode("c");
        // a, b, c are independent
        List<String> order = TopologicalSort.sort(graph);
        assertThat(order).containsExactlyInAnyOrder("a", "b", "c");
    }

    @Test
    void cycleDetection_throwsCyclicDependencyException() {
        graph.addNode("x");
        graph.addNode("y");
        graph.addNode("z");
        graph.addEdge("y", "x");
        graph.addEdge("z", "y");
        graph.addEdge("x", "z");  // cycle: x → z → y → x

        assertThatThrownBy(() -> TopologicalSort.sort(graph))
                .isInstanceOf(CyclicDependencyException.class)
                .hasMessageContaining("Cyclic dependency");
    }

    @Test
    void cyclicDependencyException_containsInvolvedTasks() {
        graph.addNode("p");
        graph.addNode("q");
        graph.addEdge("q", "p");
        graph.addEdge("p", "q");

        assertThatThrownBy(() -> TopologicalSort.sort(graph))
                .isInstanceOf(CyclicDependencyException.class)
                .satisfies(e -> assertThat(((CyclicDependencyException) e).getInvolvedTasks())
                        .containsExactlyInAnyOrder("p", "q"));
    }

    @Test
    void emptyGraph_returnsEmptyList() {
        assertThat(TopologicalSort.sort(graph)).isEmpty();
    }

    @Test
    void levels_independentTasksInSameLevel() {
        graph.addNode("a");
        graph.addNode("b");
        graph.addNode("c");
        graph.addEdge("c", "a");
        graph.addEdge("c", "b");

        List<List<String>> levels = TopologicalSort.levels(graph);
        assertThat(levels).hasSize(2);
        assertThat(levels.get(0)).containsExactlyInAnyOrder("a", "b");
        assertThat(levels.get(1)).containsExactly("c");
    }

    @Test
    void levels_linearChainHasOneLevelPerTask() {
        graph.addNode("a");
        graph.addNode("b");
        graph.addNode("c");
        graph.addEdge("b", "a");
        graph.addEdge("c", "b");

        List<List<String>> levels = TopologicalSort.levels(graph);
        assertThat(levels).hasSize(3);
        assertThat(levels.get(0)).containsExactly("a");
        assertThat(levels.get(1)).containsExactly("b");
        assertThat(levels.get(2)).containsExactly("c");
    }
}
