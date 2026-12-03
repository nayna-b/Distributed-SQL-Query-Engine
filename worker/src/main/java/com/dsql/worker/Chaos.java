package com.dsql.worker;

import org.springframework.stereotype.Component;

/**
 * Failure injection controlled from the dashboard.
 * FREEZE simulates a stop-the-world pause (GC, VM migration, docker pause): no progress, no heartbeats.
 * PAUSE_BEFORE_COMMIT lets the attempt finish its output, then stalls before reporting it - the
 * classic "two apparently valid results" case.
 */
@Component
public class Chaos {
    private volatile long frozenUntil;
    private volatile int pauseBeforeCommitSeconds;
    /** -1 = use configured demo pacing. */
    private volatile long pacingOverrideMs = -1;

    public synchronized String apply(String action, int seconds) {
        switch (action.toUpperCase()) {
            case "FREEZE" -> frozenUntil = System.currentTimeMillis() + seconds * 1000L;
            case "PAUSE_BEFORE_COMMIT" -> pauseBeforeCommitSeconds = seconds;
            case "CRASH" -> new Thread(() -> {
                try { Thread.sleep(100); } catch (InterruptedException ignored) { }
                Runtime.getRuntime().halt(137);
            }).start();
            case "PACE" -> pacingOverrideMs = seconds * 1000L;
            case "RESUME" -> { frozenUntil = 0; pauseBeforeCommitSeconds = 0; }
            default -> throw new IllegalArgumentException("unknown chaos action " + action);
        }
        return describe();
    }

    public long pacingMs(long configured) {
        return pacingOverrideMs >= 0 ? pacingOverrideMs : configured;
    }

    public boolean frozen() {
        return System.currentTimeMillis() < frozenUntil;
    }

    /** Blocks while frozen. */
    public void awaitThaw() {
        while (frozen()) {
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
    }

    /** Consumes the armed pause, if any: returns seconds to stall before committing. */
    public synchronized int takePauseBeforeCommit() {
        int s = pauseBeforeCommitSeconds;
        pauseBeforeCommitSeconds = 0;
        return s;
    }

    public String describe() {
        if (frozen()) return "FROZEN " + Math.max(0, (frozenUntil - System.currentTimeMillis()) / 1000) + "s";
        if (pauseBeforeCommitSeconds > 0) return "ARMED pause-before-commit " + pauseBeforeCommitSeconds + "s";
        return null;
    }
}
