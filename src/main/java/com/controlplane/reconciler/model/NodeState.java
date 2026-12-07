package com.controlplane.reconciler.model;

import java.time.Instant;
import java.util.Map;

/**
 * Immutable snapshot of a managed virtual node's state, protected by a
 * monotonic fencing token (epoch) and sequence number.
 */
public record NodeState(
        String nodeId,
        long epoch,
        long sequenceNumber,
        String operationalStatus,
        Map<String, String> attributes,
        Instant updatedAt
) {
    public static NodeState initial(String nodeId) {
        return new NodeState(nodeId, 1L, 0L, "HEALTHY", Map.of(), Instant.now());
    }
}
