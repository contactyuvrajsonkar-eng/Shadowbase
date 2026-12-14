package com.internship.testcontainers_postgres_manager.service;

import com.shadowbase.cdc.replay.AppliedEvent;
import com.shadowbase.cdc.replay.BatchResult;
import com.shadowbase.cdc.replay.ParserWarning;
import com.shadowbase.cdc.replay.ReplayFailure;
import com.shadowbase.cdc.replay.ReplayListener;

/**
 * Connects the replay to the sandbox: every applied event counts as a replayed query, every failure
 * becomes an entry in the sandbox's SQL errors, and every parser warning is recorded for /warnings
 * and /stats. That is what /metrics, /errors, /warnings, /stats and /events show.
 */
public final class TelemetryReplayListener implements ReplayListener {

    private final SandboxTelemetry telemetry;

    public TelemetryReplayListener(SandboxTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    @Override
    public void applied(AppliedEvent event) {
        telemetry.recordSuccess(event.lagMs());
    }

    @Override
    public void failed(ReplayFailure failure) {
        String sqlState = failure.sqlState() == null ? "unknown" : failure.sqlState();
        telemetry.recordError(operationName(failure.operation()), failure.table(), describe(failure), sqlState, 0);
    }

    @Override
    public void warned(ParserWarning warning) {
        telemetry.recordWarning(warning);
    }

    @Override
    public void batchCompleted(BatchResult result) {
        telemetry.recordBatchProgress(result.ignored(), result.waiting());
    }

    /** Debezium op code to the operation names of the API contract. */
    static String operationName(String op) {
        if (op == null) {
            return "UNKNOWN";
        }
        return switch (op) {
            case "c", "r" -> "INSERT";
            case "u" -> "UPDATE";
            case "d" -> "DELETE";
            default -> "UNKNOWN";
        };
    }

    private static String describe(ReplayFailure failure) {
        return switch (failure.reason()) {
            case DECODE -> "Unreadable event: " + failure.message();
            case FK_RETRIES_EXHAUSTED ->
                    "Foreign key still failing after " + failure.attempts() + " tries: " + failure.message();
            case ROW_NOT_FOUND -> "UPDATE changed no row: " + failure.message();
            default -> failure.message();
        };
    }
}
