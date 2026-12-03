package com.dsql.core.catalog;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/**
 * A registered, versioned dataset: exactly which files and row groups make up each table.
 * Every worker and every benchmark run reads the same manifest, so results are reproducible.
 */
public record Manifest(String datasetVersion, String description, List<TableDef> tables) {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    public static Manifest load(Path manifestFile) throws IOException {
        return MAPPER.readValue(manifestFile.toFile(), Manifest.class);
    }

    @JsonIgnore
    public Optional<TableDef> table(String name) {
        return tables.stream().filter(t -> t.name().equalsIgnoreCase(name)).findFirst();
    }
}
