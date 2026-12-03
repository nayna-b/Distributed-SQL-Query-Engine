package com.dsql.core.catalog;

import java.util.List;

/** One immutable Parquet file. {@code path} is relative to the manifest's directory. */
public record FileDef(String path, long sizeBytes, String sha256, List<RowGroupDef> rowGroups) {}
