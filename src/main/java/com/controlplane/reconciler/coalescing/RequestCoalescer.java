package com.controlplane.reconciler.coalescing;

import com.controlplane.reconciler.model.StateChangeEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Per-node single-flight request coalescer that absorbs bursty network flaps.
 * Multiple events arriving for the same nodeId within the coalescing window
 * collapse into a single RPC dispatch carrying the freshest (epoch, sequence) event.
 */
@Component
public class RequestCoalescer {

    private final long coalescingWindowMs;
    private final ConcurrentHashMap<String, StateChangeEvent> pendingByNode = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private final Counter inboundCounter;
    private final Counter coalescedCounter;

    public RequestCoalescer(
            MeterRegistry meterRegistry,
            @Value("${reconciler.coalescing-window-ms:150}") long coalescingWindowMs) {
        this.coalescingWindowMs = coalescingWindowMs;
        this.inboundCounter = meterRegistry.counter("reconciler.events.inbound");
        this.coalescedCounter = meterRegistry.counter("reconciler.events.coalesced");
    }

    /**
     * Submits an inbound state-change event. If a pending dispatch already exists for this node,
     * the fresher event replaces it in-place without scheduling an extra RPC.
     */
    public void submit(StateChangeEvent event, Consumer<StateChangeEvent> dispatcher) {
        inboundCounter.increment();

        boolean[] shouldSchedule = {false};
        pendingByNode.compute(event.nodeId(), (nodeId, existing) -> {
            if (existing == null) {
                shouldSchedule[0] = true;
                return event;
            }
            coalescedCounter.increment();
            return pickFresher(existing, event);
        });

        if (shouldSchedule[0]) {
            if (coalescingWindowMs <= 0) {
                flushNode(event.nodeId(), dispatcher);
            } else {
                scheduler.schedule(() -> flushNode(event.nodeId(), dispatcher),
                        coalescingWindowMs, TimeUnit.MILLISECONDS);
            }
        }
    }

    private void flushNode(String nodeId, Consumer<StateChangeEvent> dispatcher) {
        StateChangeEvent latest = pendingByNode.remove(nodeId);
        if (latest != null) {
            dispatcher.accept(latest);
        }
    }

    private StateChangeEvent pickFresher(StateChangeEvent a, StateChangeEvent b) {
        if (b.epoch() != a.epoch()) {
            return b.epoch() > a.epoch() ? b : a;
        }
        return b.sequenceNumber() >= a.sequenceNumber() ? b : a;
    }

    public int pendingCount() {
        return pendingByNode.size();
    }
}
