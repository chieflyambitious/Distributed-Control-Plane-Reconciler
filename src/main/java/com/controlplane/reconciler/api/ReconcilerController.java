package com.controlplane.reconciler.api;

import com.controlplane.reconciler.engine.StateReconcilerEngine;
import com.controlplane.reconciler.model.NodeState;
import com.controlplane.reconciler.simulator.VirtualFleetSimulator;
import com.controlplane.reconciler.store.VersionedStateStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/reconciler")
public class ReconcilerController {

    private final StateReconcilerEngine engine;
    private final VirtualFleetSimulator simulator;
    private final VersionedStateStore store;

    public ReconcilerController(
            StateReconcilerEngine engine,
            VirtualFleetSimulator simulator,
            VersionedStateStore store) {
        this.engine = engine;
        this.simulator = simulator;
        this.store = store;
    }

    @PostMapping("/storm")
    public Map<String, Object> triggerStorm(
            @RequestParam(defaultValue = "10000") int nodes,
            @RequestParam(defaultValue = "5") int burstsPerNode,
            @RequestParam(defaultValue = "0.15") double dropRate,
            @RequestParam(defaultValue = "0.10") double staleRate) {
        return simulator.triggerSyncStorm(nodes, burstsPerNode, dropRate, staleRate);
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return engine.snapshotStats();
    }

    @GetMapping("/nodes/{nodeId}")
    public ResponseEntity<NodeState> getNode(@PathVariable String nodeId) {
        return store.getActualState(nodeId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
