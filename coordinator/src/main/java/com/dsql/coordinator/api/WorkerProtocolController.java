package com.dsql.coordinator.api;

import com.dsql.coordinator.service.FaultInjector;
import com.dsql.coordinator.service.Protocol.*;
import com.dsql.coordinator.service.TaskService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/** Endpoints called by worker processes. */
@RestController
@RequestMapping("/api/worker")
public class WorkerProtocolController {
    private final TaskService tasks;

    public WorkerProtocolController(TaskService tasks) {
        this.tasks = tasks;
    }

    @PostMapping("/claim")
    public ResponseEntity<Assignment> claim(@RequestBody ClaimRequest req) {
        return tasks.claim(req).map(ResponseEntity::ok).orElse(ResponseEntity.noContent().build());
    }

    @PostMapping("/heartbeat")
    public HeartbeatResponse heartbeat(@RequestBody HeartbeatRequest req) {
        return tasks.heartbeat(req);
    }

    @PostMapping("/complete")
    public CompleteResponse complete(@RequestBody CompleteRequest req) {
        return tasks.complete(req);
    }

    @PostMapping("/fail")
    public ResponseEntity<Void> fail(@RequestBody FailRequest req) {
        tasks.fail(req);
        return ResponseEntity.ok().build();
    }

    @ExceptionHandler(FaultInjector.AckDroppedException.class)
    public ResponseEntity<Map<String, String>> dropped(FaultInjector.AckDroppedException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("error", e.getMessage()));
    }
}
