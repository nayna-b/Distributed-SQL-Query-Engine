package com.dsql.core.plan;

import java.util.List;

/**
 * Which input one task processes. For JOIN tasks the coordinator lists only the *accepted* outputs of
 * the shuffle stage, so a late or duplicate shuffle attempt can never leak into the join.
 */
public record TaskSpec(TaskKind kind,
                       String table,
                       String side,
                       String file,
                       Integer rowGroup,
                       Integer bucket,
                       List<String> leftInputs,
                       List<String> rightInputs) {

    public static TaskSpec scan(String table, String file, int rowGroup) {
        return new TaskSpec(TaskKind.SCAN, table, null, file, rowGroup, null, null, null);
    }

    public static TaskSpec shuffle(String table, String side, String file, int rowGroup) {
        return new TaskSpec(TaskKind.SHUFFLE, table, side, file, rowGroup, null, null, null);
    }

    public static TaskSpec join(int bucket, List<String> leftInputs, List<String> rightInputs) {
        return new TaskSpec(TaskKind.JOIN, null, null, null, null, bucket, leftInputs, rightInputs);
    }

    public String describe() {
        return switch (kind) {
            case SCAN -> "scan " + table + " " + file + "#rg" + rowGroup;
            case SHUFFLE -> "shuffle " + side + " " + table + " " + file + "#rg" + rowGroup;
            case JOIN -> "join bucket " + bucket + " (" + leftInputs.size() + "+" + rightInputs.size() + " inputs)";
        };
    }
}
