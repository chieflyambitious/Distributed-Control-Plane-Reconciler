package com.controlplane.reconciler;

import com.controlplane.reconciler.coalescing.RequestCoalescer;
import com.controlplane.reconciler.engine.StateReconcilerEngine;
import com.controlplane.reconciler.model.ReconciliationOutcome;
import com.controlplane.reconciler.model.StateChangeEvent;
import com.controlplane.reconciler.model.SyncMode;
import com.controlplane.reconciler.store.VersionedStateStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class StateReconcilerEngineTest {

    private VersionedStateStore store;
    private SimpleMeterRegistry meterRegistry;
    private StateReconcilerEngine engine;

    @BeforeEach
    void setUp() {
        store = new VersionedStateStore();
        meterRegistry = new SimpleMeterRegistry();
        RequestCoalescer coalescer = new RequestCoalescer(meterRegistry, 50L);
        engine = new StateReconcilerEngine(store, coalescer, meterRegistry, 100, 4);
    }

    @Test
    void contiguousSequenceUsesDeltaSyncAndGapTriggersDeterministicFullSync() {
        StateChangeEvent seq1 = new StateChangeEvent(
                "node-00001", 1L, 1L, "HEALTHY",
                Map.of("port1", "UP"), Map.of("port1", "UP", "port2", "UP"), Instant.now());

        ReconciliationOutcome first = engine.reconcileNow(seq1);
        assertEquals(ReconciliationOutcome.Status.APPLIED, first.status());
        assertEquals(SyncMode.DELTA_SYNC, first.syncMode());

        // Skip seq 2 and seq 3 -> seq 4 must deterministically fall back to FULL_SYNC
        StateChangeEvent seq4 = new StateChangeEvent(
                "node-00001", 1L, 4L, "HEALTHY",
                Map.of("port1", "DOWN"), Map.of("port1", "DOWN", "port2", "UP", "bgp", "ESTABLISHED"), Instant.now());

        ReconciliationOutcome gapOutcome = engine.reconcileNow(seq4);
        assertEquals(ReconciliationOutcome.Status.APPLIED, gapOutcome.status());
        assertEquals(SyncMode.FULL_SYNC, gapOutcome.syncMode());
        assertEquals("ESTABLISHED", store.getActualState("node-00001").orElseThrow().attributes().get("bgp"));
    }

    @Test
    void fencingTokenRejectsStaleEpochAndStaleSequenceWrites() {
        // Advance node to epoch 2, seq 1
        engine.reconcileNow(new StateChangeEvent(
                "node-00002", 2L, 1L, "HEALTHY",
                Map.of("state", "ACTIVE"), Map.of("state", "ACTIVE"), Instant.now()));

        // Delayed zombie write from epoch 1 must be rejected
        ReconciliationOutcome staleEpoch = engine.reconcileNow(new StateChangeEvent(
                "node-00002", 1L, 99L, "DEGRADED",
                Map.of("state", "STALE"), Map.of("state", "STALE"), Instant.now()));

        assertEquals(ReconciliationOutcome.Status.REJECTED_STALE_EPOCH, staleEpoch.status());
        assertEquals("HEALTHY", store.getActualState("node-00002").orElseThrow().operationalStatus());

        // Duplicate/older sequence within epoch 2 must be rejected
        ReconciliationOutcome staleSeq = engine.reconcileNow(new StateChangeEvent(
                "node-00002", 2L, 1L, "DEGRADED",
                Map.of("state", "DUP"), Map.of("state", "DUP"), Instant.now()));

        assertEquals(ReconciliationOutcome.Status.REJECTED_STALE_SEQUENCE, staleSeq.status());
    }

    @Test
    void requestCoalescerCollapsesBurstyNetworkFlapsIntoSingleRpc() throws InterruptedException {
        RequestCoalescer coalescer = new RequestCoalescer(new SimpleMeterRegistry(), 80L);
        AtomicInteger dispatchedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        for (int seq = 1; seq <= 25; seq++) {
            coalescer.submit(new StateChangeEvent(
                    "node-00003", 1L, seq, "HEALTHY",
                    Map.of("flap", String.valueOf(seq)), Map.of(), Instant.now()),
                    ev -> {
                        dispatchedCount.incrementAndGet();
                        assertEquals(25L, ev.sequenceNumber());
                        latch.countDown();
                    });
        }

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertEquals(1, dispatchedCount.get());
    }
}
