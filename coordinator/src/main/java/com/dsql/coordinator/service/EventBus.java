package com.dsql.coordinator.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Query timeline events. Persisted in the same transaction as the state change they describe,
 * and pushed to dashboards over server-sent events only after that transaction commits.
 */
@Service
public class EventBus {
    private final JdbcTemplate jdbc;
    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    public EventBus(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void publish(Long queryId, String type, String taskId, Integer attempt, String workerId, String message) {
        jdbc.update("INSERT INTO query_events(query_id, type, task_id, attempt, worker_id, message) VALUES (?,?,?,?,?,?)",
                queryId, type, taskId, attempt, workerId, message);
        Map<String, Object> ev = new LinkedHashMap<>();
        ev.put("queryId", queryId);
        ev.put("type", type);
        if (taskId != null) ev.put("taskId", taskId);
        if (attempt != null) ev.put("attempt", attempt);
        if (workerId != null) ev.put("workerId", workerId);
        if (message != null) ev.put("message", message);
        ev.put("ts", System.currentTimeMillis());
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { push(ev); }
            });
        } else {
            push(ev);
        }
    }

    public SseEmitter subscribe() {
        SseEmitter e = new SseEmitter(0L);
        emitters.add(e);
        e.onCompletion(() -> emitters.remove(e));
        e.onTimeout(() -> emitters.remove(e));
        e.onError(t -> emitters.remove(e));
        try {
            e.send(SseEmitter.event().name("hello").data(Map.of("ts", System.currentTimeMillis())));
        } catch (IOException ex) {
            emitters.remove(e);
        }
        return e;
    }

    /** Lets idle dashboards notice worker liveness changes. */
    public void pushTick(Object payload) {
        for (SseEmitter e : emitters) {
            try {
                e.send(SseEmitter.event().name("tick").data(payload));
            } catch (Exception ex) {
                emitters.remove(e);
            }
        }
    }

    private void push(Map<String, Object> ev) {
        for (SseEmitter e : emitters) {
            try {
                e.send(SseEmitter.event().name("event").data(ev));
            } catch (Exception ex) {
                emitters.remove(e);
            }
        }
    }
}
