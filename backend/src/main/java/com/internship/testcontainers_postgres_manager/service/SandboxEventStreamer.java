package com.internship.testcontainers_postgres_manager.service;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.internship.testcontainers_postgres_manager.dto.MetricsEvent;
import com.internship.testcontainers_postgres_manager.dto.MetricsResponse;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningItem;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorItem;

/**
 * Live updates (Server-Sent Events). Every client that opens GET /sandboxes/{id}/events
 * gets a "metrics" event every interval, a "sql-error" event for every new SQL error,
 * and a "parser-warning" event for every new CDC parser warning.
 */
@Component
public class SandboxEventStreamer implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(SandboxEventStreamer.class);

    // A stream is closed after 30 minutes; a browser's EventSource reconnects by itself
    private static final long STREAM_TIMEOUT_MS = 30 * 60 * 1000L;

    // sandboxId -> the clients that are listening to it
    private final Map<String, Set<Subscription>> subscriptions = new ConcurrentHashMap<>();

    // ONE sending thread for all clients, so two sends never run at the same time.
    // Daemon thread: it never keeps the application alive on shutdown.
    private final ScheduledExecutorService sender = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "sandbox-events");
        thread.setDaemon(true);
        return thread;
    });

    public SandboxEventStreamer() {
        this(1000L);
    }

    @Autowired
    public SandboxEventStreamer(@Value("${sandbox.events.interval-ms:1000}") long intervalMs) {
        long delayMs = intervalMs > 0 ? intervalMs : 1000L;
        sender.scheduleWithFixedDelay(this::pushMetricsToAll, delayMs, delayMs, TimeUnit.MILLISECONDS);
    }

    /**
     * One connected client. Holds the telemetry listeners for SQL errors and parser warnings.
     */
    private final class Subscription {

        private final SandboxRecord record;
        private final SseEmitter emitter = new SseEmitter(STREAM_TIMEOUT_MS);
        private final Consumer<SqlErrorItem> errorListener;
        private final Consumer<ParserWarningItem> warningListener;
        private volatile boolean closed;

        private Subscription(SandboxRecord record) {
            this.record = record;
            // Runs on the REPLAY thread: only hand the event over, never send from here,
            // because a slow client must not slow the replay down.
            this.errorListener = error -> dispatch(() -> send(this, "sql-error", error));
            this.warningListener = warning -> dispatch(() -> send(this, "parser-warning", warning));
        }
    }

    /** Opens a stream for one sandbox and returns it to the controller. */
    public SseEmitter subscribe(SandboxRecord record) {
        Subscription subscription = new Subscription(record);
        SseEmitter emitter = subscription.emitter;

        subscriptions.computeIfAbsent(record.getSandboxId(), id -> ConcurrentHashMap.newKeySet())
                .add(subscription);
        record.getTelemetry().addErrorListener(subscription.errorListener);
        record.getTelemetry().addWarningListener(subscription.warningListener);

        // However the stream ends (client left, timeout, error), clean up
        emitter.onCompletion(() -> unsubscribe(subscription));
        emitter.onTimeout(() -> {
            subscription.closed = true;
            completeQuietly(emitter);
        });
        emitter.onError(error -> unsubscribe(subscription));

        // First metrics event at once, so the client sees data without waiting a second
        dispatch(() -> sendMetrics(subscription));
        return emitter;
    }

    /** Ends every stream of a sandbox. Called when the sandbox is deleted. */
    public void closeAll(String sandboxId) {
        Set<Subscription> clients = subscriptions.remove(sandboxId);
        if (clients == null) {
            return;
        }
        for (Subscription subscription : clients) {
            subscription.closed = true;
            subscription.record.getTelemetry().removeErrorListener(subscription.errorListener);
            subscription.record.getTelemetry().removeWarningListener(subscription.warningListener);
            dispatch(() -> completeQuietly(subscription.emitter));
        }
    }

    private void unsubscribe(Subscription subscription) {
        subscription.closed = true;
        subscriptions.computeIfPresent(subscription.record.getSandboxId(), (id, clients) -> {
            clients.remove(subscription);
            return clients.isEmpty() ? null : clients;
        });
        subscription.record.getTelemetry().removeErrorListener(subscription.errorListener);
        subscription.record.getTelemetry().removeWarningListener(subscription.warningListener);
    }

    private void dispatch(Runnable task) {
        if (sender.isShutdown()) {
            return;
        }
        try {
            sender.execute(task);
        } catch (RejectedExecutionException ignored) {
            // Streamer is shutting down
        }
    }

    private void pushMetricsToAll() {
        // An exception that escapes a scheduled task would silently stop all later rounds
        try {
            for (Set<Subscription> clients : subscriptions.values()) {
                for (Subscription subscription : clients) {
                    if (!subscription.closed) {
                        sendMetrics(subscription);
                    }
                }
            }
        } catch (RuntimeException e) {
            log.warn("Pushing metrics failed: {}", e.getMessage());
        }
    }

    private void sendMetrics(Subscription subscription) {
        if (subscription.closed) {
            return;
        }
        String sandboxId = subscription.record.getSandboxId();
        MetricsResponse metrics = subscription.record.getTelemetry().toMetrics(sandboxId);
        MetricsEvent event = new MetricsEvent(sandboxId, metrics.queriesReplayed(),
                metrics.errorCount(), metrics.errorRatePercent(), metrics.lagMs());
        send(subscription, "metrics", event);
    }

    private void send(Subscription subscription, String eventName, Object data) {
        if (subscription.closed) {
            return;
        }
        try {
            subscription.emitter.send(SseEmitter.event()
                    .name(eventName)
                    .data(data, MediaType.APPLICATION_JSON));
        } catch (IOException | RuntimeException e) {
            // The client is gone (or the stream already ended)
            unsubscribe(subscription);
            completeQuietly(subscription.emitter);
        }
    }

    private static void completeQuietly(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (RuntimeException ignored) {
            // Already completed or disconnected
        }
    }

    /** Called by Spring when the application shuts down. */
    @Override
    public void destroy() {
        for (String sandboxId : Set.copyOf(subscriptions.keySet())) {
            closeAll(sandboxId);
        }
        sender.shutdownNow();
    }
}
