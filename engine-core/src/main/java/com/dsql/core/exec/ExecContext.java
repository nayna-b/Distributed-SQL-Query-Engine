package com.dsql.core.exec;

import com.dsql.core.catalog.Manifest;

import java.nio.file.Path;
import java.util.Map;

/**
 * @param datasetRoot     directory the manifest's file paths are relative to
 * @param workRoot        shared directory for intermediate outputs; output refs are relative to it
 * @param checkpoint      called every few thousand rows; workers use it for heartbeat-loss aborts and chaos pauses
 * @param broadcastCache  per-process cache of broadcast hash tables (one copy per worker, reused across tasks)
 */
public record ExecContext(Manifest manifest,
                          Path datasetRoot,
                          Path workRoot,
                          Runnable checkpoint,
                          Map<String, Object> broadcastCache) {}
