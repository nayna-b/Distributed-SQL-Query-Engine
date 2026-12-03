package com.dsql.coordinator.config;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * Local mode without Docker: runs a real PostgreSQL 16 server binary as a child process.
 * Hosts both the coordinator metadata (database "postgres") and the reference database "reference".
 */
@Configuration
@ConditionalOnProperty(name = "engine.embedded-postgres.enabled", havingValue = "true")
public class EmbeddedPostgresConfig {
    private static final Logger log = LoggerFactory.getLogger(EmbeddedPostgresConfig.class);

    @Bean(destroyMethod = "close")
    public EmbeddedPostgres embeddedPostgres(EngineProperties props) throws Exception {
        File dir = new File(props.embeddedPostgres().dataDir()).getAbsoluteFile();
        dir.mkdirs();
        EmbeddedPostgres pg = EmbeddedPostgres.builder()
                .setPort(props.embeddedPostgres().port())
                .setDataDirectory(dir)
                .setCleanDataDirectory(false)
                .start();
        try (Connection c = pg.getPostgresDatabase().getConnection(); Statement s = c.createStatement()) {
            ResultSet rs = s.executeQuery("SELECT 1 FROM pg_database WHERE datname = 'reference'");
            if (!rs.next()) s.execute("CREATE DATABASE reference");
        }
        log.info("Embedded PostgreSQL on port {} (metadata db 'postgres', reference db 'reference', user 'postgres')",
                props.embeddedPostgres().port());
        return pg;
    }

    @Bean
    public DataSource dataSource(EmbeddedPostgres pg) {
        return pg.getPostgresDatabase();
    }
}
