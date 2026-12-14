package com.shadowbase.cdc.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/** Unit tests of the replay rules. No Docker, Kafka or database: the executor follows a script. */
class StreamReplayerTest {

    private static final String ORDERS = "shadowbase.public.orders";
    private static final String CUSTOMERS = "shadowbase.public.customers";
    private static final PartitionKey ORDERS_P0 = new PartitionKey(ORDERS, 0);
    private static final PartitionKey CUSTOMERS_P0 = new PartitionKey(CUSTOMERS, 0);

    /** What the fake database does with a plan: return the number of changed rows, or throw. */
    @FunctionalInterface
    private interface Script {
        int run(String label) throws SQLException;
    }

    /** Remembers every plan it is asked to run, then lets the script decide the result. */
    private static final class FakeExecutor implements PlanExecutor {
        final List<String> log = new ArrayList<>();
        Script script = label -> 1;

        @Override
        public int execute(Connection connection, SqlPlan plan) throws SQLException {
            String label = label(plan);
            log.add(label);
            return script.run(label);
        }
    }

    private final FakeExecutor executor = new FakeExecutor();

    private StreamReplayer replayer(int maxFkAttempts) {
        return new StreamReplayer(jsonReader(), executor, () -> null, ReplayListener.NONE, maxFkAttempts);
    }

    private static JsonReader jsonReader() {
        return new JacksonJsonReader();
    }

    // ------------------------------------------------------------------ ordering

    @Test
    void eventsOfTwoTopics_areAppliedInLsnOrder() throws SQLException {
        BatchResult result = replayer(3).process(List.of(
                record(ORDERS, 0, 10, "c", 200, order(10, 3)),
                record(CUSTOMERS, 0, 3, "c", 100, customer(3))));

        assertEquals(List.of("INSERT customers 3", "INSERT orders 10"), executor.log);
        assertEquals(2, result.applied().size());
        assertTrue(result.failures().isEmpty());
        assertEquals(1L, result.nextOffsets().get(ORDERS_P0));
        assertEquals(1L, result.nextOffsets().get(CUSTOMERS_P0));
    }

    @Test
    void sameLsn_customerFirstForInserts_andLastForDeletes() throws SQLException {
        StreamReplayer replayer = replayer(3);
        replayer.process(List.of(
                record(ORDERS, 0, 10, "c", 100, order(10, 3)),
                record(CUSTOMERS, 0, 3, "c", 100, customer(3))));
        replayer.process(List.of(
                record(CUSTOMERS, 1, 3, "d", 300, "null"),
                record(ORDERS, 1, 10, "d", 300, "null")));

        assertEquals(List.of("INSERT customers 3", "INSERT orders 10",
                "DELETE orders 10", "DELETE customers 3"), executor.log);
    }

    @Test
    void eachPartitionKeepsItsOwnOrder_evenWhenLsnGoesBackwards() throws SQLException {
        replayer(3).process(List.of(
                record(ORDERS, 5, 10, "c", 300, order(10, 3)),
                record(ORDERS, 6, 10, "u", 100, order(10, 3)),
                record(CUSTOMERS, 0, 3, "c", 200, customer(3))));

        assertEquals(List.of("INSERT customers 3", "INSERT orders 10", "UPDATE orders 10"), executor.log);
    }

    @Test
    void tombstone_isIgnored_andItsOffsetAdvances() throws SQLException {
        BatchResult result = replayer(3).process(List.of(
                record(ORDERS, 0, 10, "d", 100, "null"),
                new CdcRecord(ORDERS, 0, 1, "{\"id\":10}", null)));

        assertEquals(1, result.applied().size());
        assertEquals(1, result.ignored());
        assertEquals(2L, result.nextOffsets().get(ORDERS_P0));
    }

    // ------------------------------------------------------------------ foreign keys

    @Test
    void foreignKeyFailure_parksTheEvent_andHoldsBackTheLaterEventsOfThatPartition() throws SQLException {
        int[] failuresLeft = {2};
        executor.script = label -> {
            if (label.equals("INSERT orders 10") && failuresLeft[0]-- > 0) {
                throw new SQLException("violates foreign key constraint", "23503");
            }
            return 1;
        };
        StreamReplayer replayer = replayer(10);

        BatchResult first = replayer.process(List.of(
                record(ORDERS, 0, 10, "c", 100, order(10, 3)),
                record(ORDERS, 1, 10, "u", 110, order(10, 3))));
        assertTrue(first.applied().isEmpty());
        assertEquals(2, first.waiting());
        assertEquals(0L, first.nextOffsets().get(ORDERS_P0));       // nothing is committed past the parked event
        assertEquals(List.of("INSERT orders 10"), executor.log);    // the UPDATE behind it did not run

        BatchResult second = replayer.process(List.of());           // retry, fails again
        assertEquals(2, second.waiting());
        assertEquals(List.of("INSERT orders 10", "INSERT orders 10"), executor.log);

        BatchResult third = replayer.process(List.of());            // retry, works
        assertEquals(2, third.applied().size());
        assertEquals(0, third.waiting());
        assertEquals(2L, third.nextOffsets().get(ORDERS_P0));
        assertEquals(List.of("INSERT orders 10", "INSERT orders 10", "INSERT orders 10", "UPDATE orders 10"),
                executor.log);
    }

    @Test
    void retriesExhausted_recordsTheFailure_unblocksThePartition_andOffsetsMoveOn() throws SQLException {
        executor.script = label -> {
            if (label.equals("INSERT orders 10")) {
                throw new SQLException("violates foreign key constraint", "23503");
            }
            return 1;
        };
        StreamReplayer replayer = replayer(3);

        replayer.process(List.of(
                record(ORDERS, 0, 10, "c", 100, order(10, 99)),
                record(ORDERS, 1, 11, "c", 110, order(11, 1))));
        replayer.process(List.of());
        BatchResult last = replayer.process(List.of());              // third try: give up

        assertEquals(1, last.failures().size());
        ReplayFailure failure = last.failures().get(0);
        assertEquals(ReplayFailure.Reason.FK_RETRIES_EXHAUSTED, failure.reason());
        assertEquals("23503", failure.sqlState());
        assertEquals(3, failure.attempts());
        assertEquals(0L, failure.record().offset());
        assertEquals(1, last.applied().size());                       // the event behind it ran after all
        assertEquals(0, last.waiting());
        assertEquals(2L, last.nextOffsets().get(ORDERS_P0));          // offsets moved past the skipped event
    }

    // ------------------------------------------------------------------ other failures

    @Test
    void updateThatChangesNoRow_isReported() throws SQLException {
        executor.script = label -> label.startsWith("UPDATE") ? 0 : 1;

        BatchResult result = replayer(3).process(List.of(record(ORDERS, 0, 10, "u", 100, order(10, 3))));

        assertEquals(ReplayFailure.Reason.ROW_NOT_FOUND, result.failures().get(0).reason());
        assertEquals("02000", result.failures().get(0).sqlState());
        assertEquals(1L, result.nextOffsets().get(ORDERS_P0));
    }

    @Test
    void deleteThatChangesNoRow_isNotAnError() throws SQLException {
        executor.script = label -> label.startsWith("DELETE") ? 0 : 1;

        BatchResult result = replayer(3).process(List.of(record(ORDERS, 0, 10, "d", 100, "null")));

        assertEquals(1, result.applied().size());
        assertTrue(result.failures().isEmpty());
    }

    @Test
    void otherSqlError_isReportedWithoutRetry_andLaterEventsStillRun() throws SQLException {
        executor.script = label -> {
            if (label.startsWith("UPDATE orders")) {
                throw new SQLException("column \"status\" of relation \"orders\" does not exist", "42703");
            }
            return 1;
        };

        BatchResult result = replayer(3).process(List.of(
                record(ORDERS, 0, 10, "u", 100, order(10, 3)),
                record(CUSTOMERS, 0, 3, "c", 200, customer(3))));

        assertEquals(ReplayFailure.Reason.SQL_ERROR, result.failures().get(0).reason());
        assertEquals("42703", result.failures().get(0).sqlState());
        assertEquals(1, result.failures().get(0).attempts());
        assertEquals(List.of("UPDATE orders 10", "INSERT customers 3"), executor.log); // no second UPDATE
        assertEquals(1, result.applied().size());
    }

    @Test
    void unreadableMessage_isReportedAsDecodeFailure() throws SQLException {
        BatchResult result = replayer(3).process(List.of(new CdcRecord(ORDERS, 0, 0, "{\"id\":1}", "not json")));

        assertEquals(ReplayFailure.Reason.DECODE, result.failures().get(0).reason());
        assertEquals(1L, result.nextOffsets().get(ORDERS_P0));
    }

    @Test
    void decodeAndMappingErrors_emitParserWarningsAndTrackStats_withoutBreakingDecodeFailures() throws SQLException {
        List<ParserWarning> listenedWarnings = new ArrayList<>();
        List<BatchResult> completedBatches = new ArrayList<>();
        ReplayListener listener = new ReplayListener() {
            @Override
            public void warned(ParserWarning warning) {
                listenedWarnings.add(warning);
            }

            @Override
            public void batchCompleted(BatchResult result) {
                completedBatches.add(result);
            }
        };

        long[] now = {1764151200250L};
        StreamReplayer replayer = new StreamReplayer(jsonReader(), executor, () -> null,
                listener, 3, 0, () -> now[0]);

        CdcRecord badJson = new CdcRecord(ORDERS, 0, 0, "{\"id\":1}", "not json");
        CdcRecord unsupportedOp = record(ORDERS, 1, 10, "t", 100, order(10, 3));
        CdcRecord unsupportedTable = new CdcRecord("shadowbase.public.payments", 0, 0, "{\"id\":1}",
                "{\"before\":null,\"after\":{\"id\":1},\"source\":{\"db\":\"shadowbase_prod\",\"schema\":\"public\",\"table\":\"payments\",\"lsn\":101,\"ts_ms\":1764151200000},\"op\":\"c\"}");
        CdcRecord keyMismatch = new CdcRecord(ORDERS, 0, 2, "{\"id\":99}",
                "{\"before\":null,\"after\":" + order(10, 3)
                        + ",\"source\":{\"db\":\"shadowbase_prod\",\"schema\":\"public\",\"table\":\"orders\",\"lsn\":102,\"ts_ms\":1764151200000},\"op\":\"c\"}");
        CdcRecord validInsert = record(CUSTOMERS, 0, 3, "c", 103, customer(3));
        CdcRecord tombstone = new CdcRecord(CUSTOMERS, 1, 1, "{\"id\":3}", null);

        BatchResult result = replayer.process(List.of(
                badJson, unsupportedOp, unsupportedTable, keyMismatch, validInsert, tombstone));

        assertEquals(1, result.applied().size());
        assertEquals(250L, result.applied().get(0).lagMs());
        assertEquals(4, result.failures().size());
        assertTrue(result.failures().stream().allMatch(f -> f.reason() == ReplayFailure.Reason.DECODE));
        assertEquals(4, result.warnings().size());
        assertEquals(List.of(
                ParserWarning.Code.UNREADABLE_EVENT,
                ParserWarning.Code.UNSUPPORTED_OPERATION,
                ParserWarning.Code.UNSUPPORTED_TABLE,
                ParserWarning.Code.KEY_ID_MISMATCH),
                result.warnings().stream().map(ParserWarning::code).toList());
        assertEquals(result.warnings(), listenedWarnings);
        assertEquals(1, completedBatches.size());

        ReplayStats.Snapshot stats = replayer.stats().snapshot();
        assertEquals(ReplayStats.Status.RUNNING, stats.status());
        assertEquals(1L, stats.appliedCount());
        assertEquals(4L, stats.failedCount());
        assertEquals(4L, stats.warnedCount());
        assertEquals(1L, stats.ignoredCount());
        assertEquals(0, stats.waitingCount());
        assertEquals(6L, stats.totalProcessed());
    }

    @Test
    void nullBatchOrNullTopic_isHandledGracefully() throws SQLException {
        StreamReplayer replayer = replayer(3);
        BatchResult empty = replayer.process(null);
        assertTrue(empty.applied().isEmpty());
        assertTrue(empty.failures().isEmpty());
        assertTrue(empty.warnings().isEmpty());

        BatchResult nullTopic = replayer.process(List.of(new CdcRecord(null, 0, 0, "{}", "bad")));
        assertEquals("unknown", nullTopic.warnings().get(0).table());
        assertEquals(ParserWarning.Code.UNREADABLE_EVENT, nullTopic.warnings().get(0).code());
    }

    // ------------------------------------------------------------------ database down

    @Test
    void databaseDown_keepsTheEvents_andTheyRunExactlyOnceWhenItIsBack() throws SQLException {
        boolean[] down = {true};
        executor.script = label -> {
            if (down[0]) {
                throw new SQLException("connection lost", "08006");
            }
            return 1;
        };
        StreamReplayer replayer = replayer(3);

        assertThrows(SQLException.class,
                () -> replayer.process(List.of(record(ORDERS, 0, 10, "c", 100, order(10, 3)))));

        down[0] = false;
        BatchResult result = replayer.process(List.of());

        assertEquals(1, result.applied().size());
        assertEquals(List.of("INSERT orders 10", "INSERT orders 10"), executor.log); // one failed try, one good
        assertEquals(1L, result.nextOffsets().get(ORDERS_P0));
    }

    @Test
    void databaseDown_reportsBatchCompletedProgress_withIgnoredAndWaitingCounts() throws SQLException {
        boolean[] down = {true};
        executor.script = label -> {
            if (down[0]) {
                throw new SQLException("connection lost", "08006");
            }
            return 1;
        };
        List<BatchResult> completed = new ArrayList<>();
        ReplayListener listener = new ReplayListener() {
            @Override
            public void batchCompleted(BatchResult result) {
                completed.add(result);
            }
        };
        StreamReplayer replayer = new StreamReplayer(jsonReader(), executor, () -> null, listener, 3);

        assertThrows(SQLException.class, () -> replayer.process(List.of(
                new CdcRecord(ORDERS, 0, 0, "{\"id\":10}", null),
                record(ORDERS, 1, 10, "c", 100, order(10, 3)))));

        assertEquals(1, completed.size());
        assertEquals(1, completed.get(0).ignored());
        assertEquals(1, completed.get(0).waiting());
        assertEquals(1L, replayer.stats().ignoredCount());
        assertEquals(1, replayer.stats().waitingCount());

        down[0] = false;
        replayer.process(List.of());

        assertEquals(2, completed.size());
        assertEquals(0, completed.get(1).ignored());
        assertEquals(0, completed.get(1).waiting());
        assertEquals(1, completed.get(1).applied().size());
        assertEquals(1L, replayer.stats().ignoredCount());
        assertEquals(1L, replayer.stats().appliedCount());
        assertEquals(0, replayer.stats().waitingCount());
    }

    // ------------------------------------------------------------------ retry delay and attempt limit

    private StreamReplayer replayerWithDelay(int maxFkAttempts, long delayMs, long[] now) {
        return new StreamReplayer(jsonReader(), executor, () -> null, ReplayListener.NONE,
                maxFkAttempts, delayMs, () -> now[0]);
    }

    private long count(String label) {
        return executor.log.stream().filter(label::equals).count();
    }

    private void failForeignKeyOnOrder10() {
        executor.script = label -> {
            if (label.equals("INSERT orders 10")) {
                throw new SQLException("violates foreign key constraint", "23503");
            }
            return 1;
        };
    }

    @Test
    void parkedEvent_isNotRetriedBeforeTheDelay_evenWhenProcessIsCalledOften() throws SQLException {
        failForeignKeyOnOrder10();
        long[] now = {0};
        StreamReplayer replayer = replayerWithDelay(5, 1000, now);

        replayer.process(List.of(record(ORDERS, 0, 10, "c", 100, order(10, 3))));   // t = 0: first try
        assertEquals(1L, count("INSERT orders 10"));

        for (int i = 1; i <= 9; i++) {                                              // t = 100 ... 900
            now[0] = i * 100L;
            assertEquals(1, replayer.process(List.of()).waiting());
        }
        assertEquals(1L, count("INSERT orders 10"));                                // no retry before 1000 ms

        now[0] = 1000;
        replayer.process(List.of());
        assertEquals(2L, count("INSERT orders 10"));                                // second try after the delay
    }

    @Test
    void busyTrafficOnAnotherTopic_doesNotUseUpTheRetries() throws SQLException {
        failForeignKeyOnOrder10();
        long[] now = {0};
        StreamReplayer replayer = replayerWithDelay(3, 1000, now);

        replayer.process(List.of(record(ORDERS, 0, 10, "c", 100, order(10, 3))));   // parked at t = 0
        for (int i = 1; i <= 18; i++) {                                              // a new message every 50 ms
            now[0] = i * 50L;
            replayer.process(List.of(record(CUSTOMERS, i, 100 + i, "c", 200 + i, customer(100 + i))));
        }

        assertEquals(1L, count("INSERT orders 10"));                                // still only the first try
        assertEquals(18L, executor.log.stream().filter(l -> l.startsWith("INSERT customers")).count());
    }

    @Test
    void theLimitMeansTotalTries_theFirstTryPlusTheRetries() throws SQLException {
        failForeignKeyOnOrder10();
        long[] now = {0};
        StreamReplayer replayer = replayerWithDelay(3, 1000, now);

        replayer.process(List.of(record(ORDERS, 0, 10, "c", 100, order(10, 3))));   // try 1 at t = 0
        now[0] = 1000;
        replayer.process(List.of());                                                // try 2 (first retry)
        now[0] = 1999;
        BatchResult early = replayer.process(List.of());                            // not due yet
        assertTrue(early.failures().isEmpty());
        assertEquals(1, early.waiting());

        now[0] = 2000;
        BatchResult last = replayer.process(List.of());                             // try 3 (second retry): give up
        assertEquals(1, last.failures().size());
        assertEquals(ReplayFailure.Reason.FK_RETRIES_EXHAUSTED, last.failures().get(0).reason());
        assertEquals(3, last.failures().get(0).attempts());
        assertEquals(3L, count("INSERT orders 10"));                                // 3 tries in total, not 4
        assertEquals(0, last.waiting());
    }

    // ---------------------------------------------------------------- helpers

    private static String label(SqlPlan plan) {
        String sql = plan.sql().replaceAll("\\s+", " ").trim();
        String verb = sql.substring(0, sql.indexOf(' '));
        String table = sql.contains("public.customers") ? "customers" : "orders";
        List<Object> p = plan.parameters();
        Object id = verb.equals("UPDATE") ? p.get(p.size() - 1) : p.get(0);
        return verb + " " + table + " " + id;
    }

    // A flat (schema-less) Debezium event, like the replayer's adapter expects for old messages
    private static CdcRecord record(String topic, long offset, long id, String op, long lsn, String after) {
        String table = topic.substring(topic.lastIndexOf('.') + 1);
        String value = "{\"before\":null,\"after\":" + after
                + ",\"source\":{\"db\":\"shadowbase_prod\",\"schema\":\"public\",\"table\":\"" + table
                + "\",\"lsn\":" + lsn + ",\"ts_ms\":1764151200000},\"op\":\"" + op + "\",\"ts_ms\":1764151200000}";
        return new CdcRecord(topic, 0, offset, "{\"id\":" + id + "}", value);
    }

    private static String order(long id, long customerId) {
        return "{\"id\":" + id + ",\"customer_id\":" + customerId
                + ",\"status\":\"NEW\",\"total_amount\":\"BNI=\",\"created_at\":\"2026-11-26T10:00:00.123456Z\"}";
    }

    private static String customer(long id) {
        return "{\"id\":" + id + ",\"full_name\":\"Test\",\"email\":\"t" + id
                + "@example.com\",\"created_at\":\"2026-11-26T10:00:00.123456Z\"}";
    }
}
