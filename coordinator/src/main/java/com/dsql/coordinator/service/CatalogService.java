package com.dsql.coordinator.service;

import com.dsql.coordinator.config.EngineProperties;
import com.dsql.core.catalog.Manifest;
import com.dsql.core.plan.SqlPlanner;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Loads the dataset manifest and registers that exact version (by content hash) in PostgreSQL. */
@Service
public class CatalogService {
    private static final Logger log = LoggerFactory.getLogger(CatalogService.class);

    private final EngineProperties props;
    private final JdbcTemplate jdbc;
    private Manifest manifest;
    private Path datasetRoot;
    private Path workRoot;
    private SqlPlanner planner;
    private String manifestSha;

    public CatalogService(EngineProperties props, JdbcTemplate jdbc) {
        this.props = props;
        this.jdbc = jdbc;
    }

    @PostConstruct
    void load() throws Exception {
        Path mf = Path.of(props.manifest()).toAbsolutePath();
        manifest = Manifest.load(mf);
        datasetRoot = mf.getParent();
        workRoot = Path.of(props.workRoot()).toAbsolutePath();
        Files.createDirectories(workRoot);
        planner = new SqlPlanner(manifest);
        manifestSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(mf)));
        jdbc.update("""
                INSERT INTO datasets(version, description, manifest_sha256) VALUES (?, ?, ?)
                ON CONFLICT (version) DO UPDATE SET description = EXCLUDED.description, manifest_sha256 = EXCLUDED.manifest_sha256
                """, manifest.datasetVersion(), manifest.description(), manifestSha);
        log.info("Registered dataset {} ({} tables) sha256={}", manifest.datasetVersion(), manifest.tables().size(), manifestSha);
    }

    public Manifest manifest() { return manifest; }
    public Path datasetRoot() { return datasetRoot; }
    public Path workRoot() { return workRoot; }
    public SqlPlanner planner() { return planner; }
    public String manifestSha() { return manifestSha; }
}
