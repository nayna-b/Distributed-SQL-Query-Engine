package com.dsql.core.exec;

import com.dsql.core.catalog.FileDef;
import com.dsql.core.catalog.Manifest;
import com.dsql.core.catalog.RowGroupDef;
import com.dsql.core.catalog.TableDef;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.TaskSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits a plan into tasks. The unit of parallelism is the Parquet row group: every row group of the
 * scanned table becomes one task, so a faster worker naturally takes more of them.
 *
 * <pre>
 *  no join / broadcast join : stage 1 = SCAN  x (row groups of probe table)        -> final partials
 *  partitioned join         : stage 1 = SHUFFLE x (row groups of both tables)       -> bucket files
 *                             stage 2 = JOIN  x buckets (inputs = ACCEPTED stage-1 outputs only)
 * </pre>
 */
public final class StagePlanner {
    private StagePlanner() {}

    public static int stageCount(QueryPlan plan) {
        return plan.usesPartitionedJoin() ? 2 : 1;
    }

    public static List<TaskSpec> firstStage(QueryPlan plan, Manifest manifest) {
        List<TaskSpec> tasks = new ArrayList<>();
        if (plan.usesPartitionedJoin()) {
            addRowGroups(tasks, manifest, plan.leftTable(), "LEFT");
            addRowGroups(tasks, manifest, plan.rightTable(), "RIGHT");
        } else {
            addRowGroups(tasks, manifest, plan.probeTable(), null);
        }
        return tasks;
    }

    /** @param acceptedShuffle accepted output ref of every stage-1 task, aligned with {@code stage1Specs} */
    public static List<TaskSpec> joinStage(QueryPlan plan, List<TaskSpec> stage1Specs, List<String> acceptedShuffle) {
        List<String> left = new ArrayList<>(), right = new ArrayList<>();
        for (int i = 0; i < stage1Specs.size(); i++) {
            ("LEFT".equals(stage1Specs.get(i).side()) ? left : right).add(acceptedShuffle.get(i));
        }
        List<TaskSpec> tasks = new ArrayList<>();
        for (int b = 0; b < plan.join().buckets(); b++) tasks.add(TaskSpec.join(b, left, right));
        return tasks;
    }

    private static void addRowGroups(List<TaskSpec> tasks, Manifest manifest, String tableName, String side) {
        TableDef t = manifest.table(tableName).orElseThrow();
        for (FileDef f : t.files()) {
            for (RowGroupDef rg : f.rowGroups()) {
                tasks.add(side == null ? TaskSpec.scan(t.name(), f.path(), rg.index())
                        : TaskSpec.shuffle(t.name(), side, f.path(), rg.index()));
            }
        }
    }
}
