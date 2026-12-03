package com.dsql.coordinator.service;

import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test hook for the lost-acknowledgment scenario: the coordinator COMMITS the result, then fails the
 * HTTP response as if the network dropped it. The worker must retry, and must get the same outcome.
 */
@Service
public class FaultInjector {
    private final AtomicInteger dropAcks = new AtomicInteger();

    public void setDropAcks(int n) { dropAcks.set(Math.max(0, n)); }

    public int dropAcksRemaining() { return dropAcks.get(); }

    public boolean shouldDropAck() {
        return dropAcks.getAndUpdate(v -> v > 0 ? v - 1 : 0) > 0;
    }

    public static class AckDroppedException extends RuntimeException {
        public AckDroppedException() { super("injected fault: commit succeeded but acknowledgment was dropped"); }
    }
}
