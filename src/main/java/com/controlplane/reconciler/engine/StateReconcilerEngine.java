package com.controlplane.reconciler.engine;

import com.controlplane.reconciler.coalescing.RequestCoalescer;
import com.controlplane.reconciler.model.ReconciliationOutcome;
import com.controlplane.reconciler.model.StateChangeEvent;
import com.controlplane.reconciler.model.SyncMode;
import com.controlplane.reconciler.store.VersionedStateStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Service
public class StateReconcilerEngine {

    private final VersionedStateStore stateStore;
    private final RequestCoalescer coalescer;
    private final ExecutorService workerPool;

    private final Counter rpcDispatchedCounter;
    private final Counter deltaSyncCounter;
    private final Counter fullSyncFallbackCounter;
    private final Counter staleRejectedCounter;
    private final Timer convergenceLatencyTimer;

    public StateReconcilerEngine(
            VersionedStateStore stateStore,
            RequestCoalescer coalescer,
            MeterRegistry meterRegistry,
            @Value("${reconciler.fleet-size:10000}") int fleetSize,
            @Value("${reconciler.worker-threads:32}") int workerThreads) {
        this.stateStore = stateStore;
        this.coalescer = coalescer;
        this.workerPool = Executors.newFixedThreadPool(workerThreads);
        this.stateStore.initializeFleet(fleetSize);

        this.rpcDispatchedCounter = meterRegistry.counter("reconciler.rpc.dispatched");
        this.deltaSyncCounter = meterRegistry.counter("reconciler.sync.delta");
        this.fullSyncFallbackCounter = meterRegistry.counter("reconciler.sync.fallback.full");
        this.staleRejectedCounter = meterRegistry.counter("reconciler.stale.rejected");
        this.convergenceLatencyTimer = Timer.builder("reconciler.convergence.latency")
                .publishPercentileHistogram()
                .register(meterRegistry);

        Gauge.builder("reconciler.fleet.total.nodes", stateStore, VersionedStateStore::totalNodes)
                .register(meterRegistry);
        Gauge.builder("reconciler.fleet.converged.nodes", stateStore, VersionedStateStore::countConvergedNodes)
                .register(meterRegistry);
    }

    /**
     * Entry point for bursty node events; routes through the per-node request coalescer.
     */
    public void ingestEvent(StateChangeEvent event) {
        coalescer.submit(event, coalesced -> workerPool.submit(() -> reconcileNow(coalesced)));
    }

    /**
     * Synchronous reconciliation path (also directly callable in deterministic unit tests).
     */
    public ReconciliationOutcome reconcileNow(StateChangeEvent event) {
        long startNanos = System.nanoTime();
        rpcDispatchedCounter.increment();

        // Simulate authoritative snapshot fetch if fallback is required
        Map<String, String> snapshot = event.fullSnapshot() != null
                ? event.fullSnapshot()
                : event.deltaAttributes();

        ReconciliationOutcome outcome = stateStore.applyWithFencingGuard(event, snapshot);

        switch (outcome.status()) {
            case APPLIED -> {
                if (outcome.syncMode() == SyncMode.DELTA_SYNC) {
                    deltaSyncCounter.increment();
                } else {
                    fullSyncFallbackCounter.increment();
                }
            }
            case REJECTED_STALE_EPOCH, REJECTED_STALE_SEQUENCE -> staleRejectedCounter.increment();
            case NO_OP_CONVERGED -> { /* no-op */ }
        }

        convergenceLatencyTimer.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        return outcome;
    }

    public Map<String, Object> snapshotStats() {
        return Map.of(
                "totalNodes", stateStore.totalNodes(),
                "convergedNodes", stateStore.countConvergedNodes(),
                "pendingCoalesced", coalescer.pendingCount(),
                "dispatchedRpcs", rpcDispatchedCounter.count(),
                "deltaSyncs", deltaSyncCounter.count(),
                "fullSyncFallbacks", fullSyncFallbackCounter.count(),
                "staleWritesRejected", staleRejectedCounter.count()
        );
    }
}
