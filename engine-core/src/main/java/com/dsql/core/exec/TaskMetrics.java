package com.dsql.core.exec;

/** What one attempt did; reported to the coordinator and shown in the execution breakdown. */
public class TaskMetrics {
    public long rowsScanned;
    public long rowsJoined;
    public long rowsAfterFilter;
    public long rowsOutput;
    public long bytesRead;
    public long bytesWritten;
    public long broadcastBytes;
    public long shuffleBytesRead;
    public long peakHeapBytes;
    public long readMs;
    public long computeMs;
    public long writeMs;
    public long elapsedMs;
    /** Human-readable fingerprint of the partial result, e.g. "groups=37 revenue=18400.00". */
    public String summary;

    void sampleHeap() {
        Runtime rt = Runtime.getRuntime();
        peakHeapBytes = Math.max(peakHeapBytes, rt.totalMemory() - rt.freeMemory());
    }
}
