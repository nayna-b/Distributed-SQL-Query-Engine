package com.dsql.coordinator.service;

import com.dsql.core.exec.TaskMetrics;

/** Worker <-> coordinator wire messages. */
public final class Protocol {
    private Protocol() {}

    public record ClaimRequest(String workerId, String url) {}

    public record Assignment(String taskId, long queryId, int stage, int partition, int attempt, String kind,
                             String specJson, String planJson, String outputRef, long leaseMs) {}

    public record HeartbeatRequest(String workerId, String url, String state, String taskId, Integer attempt,
                                   String chaos) {}

    public record HeartbeatResponse(boolean leaseValid) {}

    public record CompleteRequest(String workerId, String taskId, int attempt, String outputRef, TaskMetrics metrics) {}

    public enum Outcome {
        /** This attempt's output is now the task's single published result. */
        ACCEPTED,
        /** Retry of a completion that was already accepted (e.g. the first ack was lost). Same result. */
        ALREADY_ACCEPTED,
        /** Another attempt owns or already published this task; this output will never be read. */
        REJECTED
    }

    public record CompleteResponse(Outcome outcome, String reason, Integer acceptedAttempt) {}

    public record FailRequest(String workerId, String taskId, int attempt, String error) {}
}
