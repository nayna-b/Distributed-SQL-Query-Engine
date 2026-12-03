package com.dsql.coordinator.api;

import com.dsql.coordinator.service.FaultInjector;
import com.dsql.coordinator.service.WorkerRegistry;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class AdminController {
    private final WorkerRegistry workers;
    private final FaultInjector faults;

    public AdminController(WorkerRegistry workers, FaultInjector faults) {
        this.workers = workers;
        this.faults = faults;
    }

    @GetMapping("/workers")
    public List<Map<String, Object>> workers() {
        return workers.list();
    }

    /**
     * action: PAUSE_BEFORE_COMMIT (finish the work, then stall before reporting - the late-worker demo),
     *         FREEZE (stall immediately, stop heartbeating), CRASH (exit the process), RESUME.
     */
    @PostMapping("/workers/{id}/chaos")
    public ResponseEntity<?> chaos(@PathVariable String id, @RequestParam String action,
                                   @RequestParam(defaultValue = "15") int seconds) {
        try {
            return ResponseEntity.ok(Map.of("result", workers.chaos(id, action, seconds)));
        } catch (Exception e) {
            return ResponseEntity.status(502).body(Map.of("error", "could not reach worker " + id + ": " + e.getMessage()));
        }
    }

    @GetMapping("/admin/faults")
    public Map<String, Object> faults() {
        return Map.of("dropAcks", faults.dropAcksRemaining());
    }

    @PostMapping("/admin/faults")
    public Map<String, Object> setFaults(@RequestParam(defaultValue = "0") int dropAcks) {
        faults.setDropAcks(dropAcks);
        return Map.of("dropAcks", faults.dropAcksRemaining());
    }
}
