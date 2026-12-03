package com.dsql.coordinator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("engine")
public record EngineProperties(String manifest,
                               String workRoot,
                               long leaseMs,
                               int maxAttempts,
                               long broadcastThresholdBytes,
                               int shuffleBuckets,
                               EmbeddedPostgres embeddedPostgres) {
    public record EmbeddedPostgres(boolean enabled, int port, String dataDir) {}
}
