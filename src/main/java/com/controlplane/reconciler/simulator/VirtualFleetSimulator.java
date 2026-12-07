package com.controlplane.reconciler.simulator;

import com.controlplane.reconciler.engine.StateReconcilerEngine;
import com.controlplane.reconciler.model.StateChangeEvent;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Simulates a fleet of up to 10,000 virtual nodes emitting bursty state-change
 * events, dropped packets (sequence gaps), and delayed stale-epoch retries.
 */
@Component
public class VirtualFleetSimulator {

    private final StateReconcilerEngine engine;
    private final ConcurrentHashMap<String, AtomicLong> nodeSequences = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> nodeEpochs = new ConcurrentHashMap<>();

    public VirtualFleetSimulator(StateReconcilerEngine engine) {
        this.engine = engine;
    }

    public Map<String, Object> triggerSyncStorm(int nodes, int burstsPerNode, double dropRate, double staleRate) {
        Random rng = new Random(42);
        long emitted = 0;
        long injectedDrops = 0;
        long injectedStale = 0;

        for (int i = 0; i < nodes; i++) {
            String nodeId = String.format("node-%05d", i);
            long epoch = nodeEpochs.computeIfAbsent(nodeId, k -> new AtomicLong(1)).get();
            AtomicLong seqCounter = nodeSequences.computeIfAbsent(nodeId, k -> new AtomicLong(0));

            for (int b = 0; b < burstsPerNode; b++) {
                long nextSeq = seqCounter.incrementAndGet();

                // Simulate packet loss creating a missed sequence number
                if (rng.nextDouble() < dropRate) {
                    injectedDrops++;
                    continue;
                }

                Map<String, String> delta = Map.of("linkState", b % 2 == 0 ? "FLAPPING" : "HEALTHY",
                        "seq", String.valueOf(nextSeq));
                Map<String, String> full = Map.of("linkState", "HEALTHY",
                        "seq", String.valueOf(nextSeq), "firmware", "v4.2");

                engine.ingestEvent(new StateChangeEvent(
                        nodeId, epoch, nextSeq, "HEALTHY", delta, full, Instant.now()
                ));
                emitted++;

                // Inject out-of-order stale-epoch write from a delayed zombie worker
                if (rng.nextDouble() < staleRate) {
                    engine.ingestEvent(new StateChangeEvent(
                            nodeId, Math.max(0L, epoch - 1), nextSeq, "DEGRADED", delta, full, Instant.now()
                    ));
                    injectedStale++;
                }
            }
        }

        return Map.of(
                "simulatedNodes", nodes,
                "burstsPerNode", burstsPerNode,
                "eventsEmitted", emitted,
                "simulatedDrops", injectedDrops,
                "simulatedStaleRetries", injectedStale
        );
    }
}
