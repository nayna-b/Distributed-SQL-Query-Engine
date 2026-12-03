package com.dsql.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("worker")
public record WorkerProperties(String id, String advertisedUrl, String coordinatorUrl, String manifest,
                               String workRoot, long heartbeatMs, long pollMs, long demoPacingMs) {}
