package com.controlplane.reconciler.model;

public record ReconciliationOutcome(
        String nodeId,
        Status status,
        SyncMode syncMode,
        long appliedEpoch,
        long appliedSequence,
        String reason
) {
    public enum Status {
        APPLIED,
        REJECTED_STALE_EPOCH,
        REJECTED_STALE_SEQUENCE,
        NO_OP_CONVERGED
    }

    public static ReconciliationOutcome applied(String nodeId, SyncMode mode, long epoch, long seq, String reason) {
        return new ReconciliationOutcome(nodeId, Status.APPLIED, mode, epoch, seq, reason);
    }

    public static ReconciliationOutcome rejectedStaleEpoch(String nodeId, long incomingEpoch, long currentEpoch) {
        return new ReconciliationOutcome(
                nodeId,
                Status.REJECTED_STALE_EPOCH,
                null,
                currentEpoch,
                -1L,
                "Fencing token rejected: incoming epoch " + incomingEpoch + " < current epoch " + currentEpoch
        );
    }

    public static ReconciliationOutcome rejectedStaleSequence(String nodeId, long epoch, long incomingSeq, long currentSeq) {
        return new ReconciliationOutcome(
                nodeId,
                Status.REJECTED_STALE_SEQUENCE,
                null,
                epoch,
                currentSeq,
                "Stale sequence rejected: incoming seq " + incomingSeq + " <= current seq " + currentSeq
        );
    }
}
