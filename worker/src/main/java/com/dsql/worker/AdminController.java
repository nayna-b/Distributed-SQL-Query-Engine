package com.dsql.worker;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/admin")
public class AdminController {
    private final Chaos chaos;
    private final WorkerLoop loop;

    public AdminController(Chaos chaos, WorkerLoop loop) {
        this.chaos = chaos;
        this.loop = loop;
    }

    @PostMapping("/chaos")
    public ResponseEntity<?> chaos(@RequestParam String action, @RequestParam(defaultValue = "15") int seconds) {
        try {
            String d = chaos.apply(action, seconds);
            return ResponseEntity.ok(d == null ? "ok" : d);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        }
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return loop.status();
    }
}
