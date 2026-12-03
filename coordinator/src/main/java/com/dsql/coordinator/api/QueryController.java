package com.dsql.coordinator.api;

import com.dsql.coordinator.service.CatalogService;
import com.dsql.coordinator.service.EventBus;
import com.dsql.coordinator.service.QueryService;
import com.dsql.core.catalog.ColumnDef;
import com.dsql.core.catalog.TableDef;
import com.dsql.core.exec.StagePlanner;
import com.dsql.core.plan.PlanningException;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.TaskSpec;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class QueryController {
    private final QueryService queries;
    private final CatalogService catalog;
    private final EventBus events;

    public QueryController(QueryService queries, CatalogService catalog, EventBus events) {
        this.queries = queries;
        this.catalog = catalog;
        this.events = events;
    }

    @PostMapping("/queries")
    public ResponseEntity<?> submit(@RequestBody QueryService.SubmitRequest req) {
        long id = queries.submit(req);
        return ResponseEntity.accepted().body(Map.of("queryId", id));
    }

    @GetMapping("/queries")
    public List<Map<String, Object>> list(@RequestParam(defaultValue = "30") int limit) {
        return queries.list(limit);
    }

    @GetMapping("/queries/{id}")
    public ResponseEntity<?> get(@PathVariable long id, @RequestParam(defaultValue = "true") boolean events) {
        return queries.snapshot(id, events).<ResponseEntity<?>>map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/explain")
    public Map<String, Object> explain(@RequestBody QueryService.SubmitRequest req) {
        QueryPlan plan = catalog.planner().plan(req.sql(), queries.options(req));
        List<TaskSpec> tasks = StagePlanner.firstStage(plan, catalog.manifest());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("logicalPlan", plan.logicalPlan());
        out.put("strategy", plan.join() == null ? "SCAN" : plan.join().strategy());
        out.put("strategyReason", plan.join() == null ? null : plan.join().reason());
        out.put("stages", StagePlanner.stageCount(plan));
        out.put("stage1Tasks", tasks.stream().map(TaskSpec::describe).toList());
        out.put("workerPipeline", Map.of(
                "filter", String.valueOf(plan.filter()),
                "partialAggregate", plan.aggregate() != null,
                "localTopN", plan.localLimit() == null ? "none" : String.valueOf(plan.localLimit())));
        out.put("coordinatorPostOps", plan.postOps());
        out.put("plan", plan);
        return out;
    }

    @GetMapping("/catalog")
    public Map<String, Object> catalog() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("datasetVersion", catalog.manifest().datasetVersion());
        out.put("description", catalog.manifest().description());
        out.put("manifestSha256", catalog.manifestSha());
        out.put("tables", catalog.manifest().tables().stream().map(t -> Map.of(
                "name", t.name(),
                "rows", t.totalRows(),
                "bytes", t.totalBytes(),
                "files", t.files().size(),
                "rowGroups", t.rowGroupCount(),
                "columns", t.columns().stream().map(c -> Map.of("name", c.name(), "type", c.type().toString())).toList()
        )).toList());
        return out;
    }

    @GetMapping(path = "/stream", produces = "text/event-stream")
    public SseEmitter stream() {
        return events.subscribe();
    }

    @ExceptionHandler(PlanningException.class)
    public ResponseEntity<Map<String, String>> planning(PlanningException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }
}
