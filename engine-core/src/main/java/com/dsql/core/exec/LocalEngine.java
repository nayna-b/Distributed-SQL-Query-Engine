package com.dsql.core.exec;

import com.dsql.core.catalog.Manifest;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.SqlPlanner;
import com.dsql.core.plan.TaskSpec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Milestone 1: the whole engine in one process, running the same tasks sequentially with the same
 * executor and merger the distributed system uses. Useful for tests and as a correctness baseline.
 */
public final class LocalEngine {
    private final Manifest manifest;
    private final Path datasetRoot;
    private final Path workRoot;
    private final SqlPlanner planner;

    public LocalEngine(Manifest manifest, Path datasetRoot, Path workRoot) {
        this.manifest = manifest;
        this.datasetRoot = datasetRoot;
        this.workRoot = workRoot;
        this.planner = new SqlPlanner(manifest);
    }

    public QueryResult query(String sql) throws IOException {
        return query(sql, SqlPlanner.Options.defaults());
    }

    public QueryResult query(String sql, SqlPlanner.Options options) throws IOException {
        QueryPlan plan = planner.plan(sql, options);
        String qid = "local-" + UUID.randomUUID();
        Files.createDirectories(workRoot.resolve(qid));
        PartitionExecutor exec = new PartitionExecutor(
                new ExecContext(manifest, datasetRoot, workRoot, null, new ConcurrentHashMap<>()));
        try {
            List<TaskSpec> stage = StagePlanner.firstStage(plan, manifest);
            List<String> outputs = run(exec, plan, stage, qid, 1);
            if (plan.usesPartitionedJoin()) {
                List<TaskSpec> join = StagePlanner.joinStage(plan, stage, outputs);
                outputs = run(exec, plan, join, qid, 2);
            }
            List<Path> parts = outputs.stream().map(o -> workRoot.resolve(o).resolve(PartitionExecutor.PART_FILE)).toList();
            return ResultMerger.merge(plan, parts).result();
        } finally {
            PartitionExecutor.deleteQuietly(workRoot.resolve(qid));
        }
    }

    private List<String> run(PartitionExecutor exec, QueryPlan plan, List<TaskSpec> tasks, String qid, int stage)
            throws IOException {
        List<String> outputs = new ArrayList<>();
        for (int p = 0; p < tasks.size(); p++) {
            String ref = qid + "/s" + stage + "/p" + p + "/a1";
            Files.createDirectories(workRoot.resolve(ref).getParent());
            exec.execute(plan, tasks.get(p), ref);
            outputs.add(ref);
        }
        return outputs;
    }
}
