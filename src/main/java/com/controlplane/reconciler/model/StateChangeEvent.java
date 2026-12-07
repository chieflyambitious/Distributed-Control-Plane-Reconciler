package com.controlplane.reconciler.model;

import java.time.Instant;
import java.util.Map;

/**
 * Inbound state-change notification emitted by a virtual node.
 */
public record StateChangeEvent(
        String nodeId,
        long epoch,
        long sequenceNumber,
        String operationalStatus,
        Map<String, String> deltaAttributes,
        Map<String, String> fullSnapshot,
        Instant emittedAt
) {
}
