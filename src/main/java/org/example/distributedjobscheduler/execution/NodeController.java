package org.example.distributedjobscheduler.execution;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class NodeController {

    private final NodeRepository nodes;
    private final WorkerProperties properties;

    NodeController(NodeRepository nodes, WorkerProperties properties) {
        this.nodes = nodes;
        this.properties = properties;
    }

    /** Lists the nodes seen in the last week, most recently started first. */
    @GetMapping("/nodes")
    List<Node> list() {
        return nodes.list(properties.leaseDuration());
    }

}
