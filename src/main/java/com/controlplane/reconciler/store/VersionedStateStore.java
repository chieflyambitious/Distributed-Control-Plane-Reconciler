package com.controlplane.reconciler.store;

import com.controlplane.reconciler.model.NodeState;
import com.controlplane.reconciler.model.ReconciliationOutcome;
import com.controlplane.reconciler.model.StateChangeEvent;
import com.controlplane.reconciler.model.SyncMode;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Lock-free per-node state repository enforcing:
 * 1) Stale-cache race prevention via monotonic fencing tokens (epoch + sequence vector).
 * 2) Deterministic fallback from DELTA_SYNC to FULL_SYNC whenever a sequence gap or epoch rollover occurs.
 */
@Component
public class VersionedStateStore {

    private final ConcurrentHashMap<String, NodeState> desiredStates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, NodeState> actualStates = new ConcurrentHashMap<>();

    public void initializeFleet(int fleetSize) {
        for (int i = 0; i < fleetSize; i++) {
            String nodeId = String.format("node-%05d", i);
            NodeState init = NodeState.initial(nodeId);
            desiredStates.putIfAbsent(nodeId, init);
            actualStates.putIfAbsent(nodeId, init);
        }
    }

    public void putDesiredState(NodeState desired) {
        desiredStates.put(desired.nodeId(), desired);
    }

    public Optional<NodeState> getActualState(String nodeId) {
        return Optional.ofNullable(actualStates.get(nodeId));
    }

    public Optional<NodeState> getDesiredState(String nodeId) {
        return Optional.ofNullable(desiredStates.get(nodeId));
    }

    /**
     * Atomically reconciles an inbound event against the current actual state using
     * fencing-token validation and sequence-gap detection.
     */
    public ReconciliationOutcome applyWithFencingGuard(
            StateChangeEvent event,
            Map<String, String> authoritativeFullSnapshot) {
        AtomicReference<ReconciliationOutcome> outcomeRef = new AtomicReference<>();

        actualStates.compute(event.nodeId(), (id, current) -> {
            NodeState baseline = current != null ? current : NodeState.initial(id);

            // 1. Fencing token check: reject stale epochs from delayed/zombie workers
            if (event.epoch() < baseline.epoch()) {
                outcomeRef.set(ReconciliationOutcome.rejectedStaleEpoch(id, event.epoch(), baseline.epoch()));
                return baseline;
            }

            // 2. Sequence vector check within the same epoch
            if (event.epoch() == baseline.epoch() && event.sequenceNumber() <= baseline.sequenceNumber()) {
                outcomeRef.set(ReconciliationOutcome.rejectedStaleSequence(
                        id, event.epoch(), event.sequenceNumber(), baseline.sequenceNumber()));
                return baseline;
            }

            // 3. Deterministic Delta-Sync vs. Full-Sync fallback decision
            boolean isContiguousDelta = (event.epoch() == baseline.epoch())
                    && (event.sequenceNumber() == baseline.sequenceNumber() + 1);

            if (isContiguousDelta) {
                Map<String, String> merged = new HashMap<>(baseline.attributes());
                if (event.deltaAttributes() != null) {
                    merged.putAll(event.deltaAttributes());
                }
                NodeState next = new NodeState(
                        id,
                        event.epoch(),
                        event.sequenceNumber(),
                        event.operationalStatus(),
                        Map.copyOf(merged),
                        Instant.now()
                );
                outcomeRef.set(ReconciliationOutcome.applied(
                        id, SyncMode.DELTA_SYNC, next.epoch(), next.sequenceNumber(), "Contiguous delta applied"));
                return next;
            } else {
                // Sequence gap or new epoch -> deterministic fallback to authoritative FULL_SYNC
                Map<String, String> fullState = authoritativeFullSnapshot != null
                        ? Map.copyOf(authoritativeFullSnapshot)
                        : (event.fullSnapshot() != null ? Map.copyOf(event.fullSnapshot()) : Map.of());
                NodeState next = new NodeState(
                        id,
                        event.epoch(),
                        event.sequenceNumber(),
                        event.operationalStatus(),
                        fullState,
                        Instant.now()
                );
                String reason = event.epoch() > baseline.epoch()
                        ? "Epoch advanced (" + baseline.epoch() + " -> " + event.epoch() + "): full-sync executed"
                        : "Sequence gap (" + baseline.sequenceNumber() + " -> " + event.sequenceNumber() + "): fallback to full-sync";
                outcomeRef.set(ReconciliationOutcome.applied(
                        id, SyncMode.FULL_SYNC, next.epoch(), next.sequenceNumber(), reason));
                return next;
            }
        });

        return outcomeRef.get();
    }

    public int totalNodes() {
        return actualStates.size();
    }

    public long countConvergedNodes() {
        return actualStates.entrySet().stream()
                .filter(e -> {
                    NodeState desired = desiredStates.get(e.getKey());
                    return desired == null || desired.operationalStatus().equals(e.getValue().operationalStatus());
                })
                .count();
    }
}
