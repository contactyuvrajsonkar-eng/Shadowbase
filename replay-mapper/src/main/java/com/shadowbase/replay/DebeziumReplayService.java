package com.shadowbase.replay;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

public final class DebeziumReplayService {

    private final DebeziumSqlMapper mapper;
    private final SqlPlanExecutor executor;

    public DebeziumReplayService() {
        this(new DebeziumSqlMapper(), new SqlPlanExecutor());
    }

    public DebeziumReplayService(
            DebeziumSqlMapper mapper,
            SqlPlanExecutor executor) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /**
     * Maps and executes one event on a caller-managed transaction.
     */
    public OptionalInt replay(
            Connection sandboxConnection,
            Map<String, Object> keyRecord,
            Map<String, Object> valueRecord) throws SQLException {

        var plan = mapper.mapDebeziumRecord(keyRecord, valueRecord);

        if (plan.isEmpty()) {
            return OptionalInt.empty();
        }

        int affectedRows = executor.execute(sandboxConnection, plan.get());
        return OptionalInt.of(affectedRows);
    }

    /**
     * Executes one event and commits the database transaction on success.
     * The caller must commit the Kafka offset only after this method returns.
     *
     * A tombstone has no SQL plan, so this returns empty without committing
     * the database transaction.
     */
    public OptionalInt replayAndCommitDatabase(
            Connection sandboxConnection,
            Map<String, Object> keyRecord,
            Map<String, Object> valueRecord) throws SQLException {

        Objects.requireNonNull(sandboxConnection, "sandboxConnection");

        if (sandboxConnection.getAutoCommit()) {
            throw new SQLException(
                    "Sandbox connection must have auto-commit disabled before replay.");
        }

        try {
            OptionalInt result =
                    replay(sandboxConnection, keyRecord, valueRecord);

            if (result.isPresent()) {
                sandboxConnection.commit();
            }

            return result;
        } catch (SQLException | RuntimeException failure) {
            try {
                sandboxConnection.rollback();
            } catch (SQLException rollbackFailure) {
                failure.addSuppressed(rollbackFailure);
            }

            throw failure;
        }
    }
}