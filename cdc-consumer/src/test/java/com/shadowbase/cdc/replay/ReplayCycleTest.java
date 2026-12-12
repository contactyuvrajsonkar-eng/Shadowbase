package com.shadowbase.cdc.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/**
 * Proves the order: the database commit happens first, the Kafka offsets are committed afterwards,
 * and never when applying failed. Both sides write into one list, so the order of events is visible.
 */
class ReplayCycleTest {

    private static final String ORDERS = "shadowbase.public.orders";

    /** Everything that happens, in the order it happens: database commits and Kafka commits. */
    private final List<String> events = new ArrayList<>();

    private ReplayCycle cycle(PlanExecutor executor) {
        StreamReplayer replayer = new StreamReplayer(new WarningService(),new JacksonJsonReader(), executor, () -> null,
                ReplayListener.NONE, 10);
        return new ReplayCycle(replayer, offsets -> events.add("Kafka commit " + format(offsets)));
    }

    @Test
    void offsetsAreCommittedOnlyAfterTheDatabaseCommit() throws SQLException {
        ReplayCycle cycle = cycle((connection, plan) -> {
            events.add("DB commit " + label(plan));
            return 1;
        });

        cycle.step(List.of(record(0, 10, "c")));

        assertEquals(List.of("DB commit INSERT orders 10", "Kafka commit orders-0=1"), events);
    }

    @Test
    void nothingIsCommitted_whenTheDatabaseIsDown() throws SQLException {
        boolean[] down = {true};
        ReplayCycle cycle = cycle((connection, plan) -> {
            if (down[0]) {
                events.add("DB failed");
                throw new SQLException("connection lost", "08006");
            }
            events.add("DB commit " + label(plan));
            return 1;
        });

        assertThrows(SQLException.class, () -> cycle.step(List.of(record(0, 10, "c"))));
        assertEquals(List.of("DB failed"), events);                  // no Kafka commit while the database is down

        down[0] = false;
        cycle.step(List.of());
        assertEquals(List.of("DB failed", "DB commit INSERT orders 10", "Kafka commit orders-0=1"), events);
    }

    @Test
    void parkedEvent_holdsTheOffsetBack_untilItIsApplied() throws SQLException {
        int[] foreignKeyFailuresLeft = {2};
        ReplayCycle cycle = cycle((connection, plan) -> {
            String label = label(plan);
            if (label.equals("INSERT orders 10") && foreignKeyFailuresLeft[0]-- > 0) {
                events.add("DB failed (fk)");
                throw new SQLException("violates foreign key constraint", "23503");
            }
            events.add("DB commit " + label);
            return 1;
        });

        cycle.step(List.of(record(0, 10, "c"), record(1, 10, "u")));
        cycle.step(List.of());
        cycle.step(List.of());

        // While the INSERT is parked, the offset stays at 0 (not past the parked event) and is not repeated.
        // After both events are applied, the offset moves to 2.
        assertEquals(List.of("DB failed (fk)", "Kafka commit orders-0=0", "DB failed (fk)",
                "DB commit INSERT orders 10", "DB commit UPDATE orders 10", "Kafka commit orders-0=2"), events);
    }

    @Test
    void theSameOffsetIsNotCommittedTwice() throws SQLException {
        ReplayCycle cycle = cycle((connection, plan) -> 1);

        cycle.step(List.of(record(0, 10, "c")));
        cycle.step(List.of());
        cycle.step(List.of());

        assertEquals(List.of("Kafka commit orders-0=1"), events);
    }
    
    @Test
    void partitionFailureDoesNotAdvanceOffset() throws SQLException{
    	ReplayCycle cycle=cycle((connection,plan)->1);
    	cycle.step(List.of(record(0, 10, "fail")));
    	cycle.step(List.of(record(1, 10, "pass")));
    	BatchResult result=cycle.step(List.of(record(1,10,"pass")));
    	assertEquals(Map.of(PartitionKey.of(record(2, 10, "pass")), 2L), result.nextOffsets());
    }
    
    @Test
    public void testPrecheckFailureAndRecovery() throws Exception {
    	ReplayCycle replacer=cycle((connection,plan)->1);
    	CdcRecord record = record(1,10, "PASS");
    	BatchResult result =replacer.step(List.of(record));
    	assertTrue(result.applied().isEmpty());
    	assertEquals(1, result.failures().size()); 
    }
    
    
    // ---------------------------------------------------------------- helpers

    private static String format(Map<PartitionKey, Long> offsets) {
        return offsets.entrySet().stream()
                .map(e -> e.getKey().topic().substring(e.getKey().topic().lastIndexOf('.') + 1)
                        + "-" + e.getKey().partition() + "=" + e.getValue())
                .sorted()
                .collect(Collectors.joining(","));
    }

    private static String label(SqlPlan plan) {
        String sql = plan.sql().replaceAll("\\s+", " ").trim();
        String verb = sql.substring(0, sql.indexOf(' '));
        String table = sql.contains("public.customers") ? "customers" : "orders";
        List<Object> p = plan.parameters();
        Object id = verb.equals("UPDATE") ? p.get(p.size() - 1) : p.get(0);
        return verb + " " + table + " " + id;
    }

    // A flat (schema-less) order event: "BNI=" is 12.34
    private static CdcRecord record(long offset, long id, String op) {
        String after = "{\"id\":" + id + ",\"customer_id\":3,\"status\":\"NEW\",\"total_amount\":\"BNI=\","
                + "\"created_at\":\"2026-11-26T10:00:00.123456Z\"}";
        String value = "{\"before\":null,\"after\":" + after
                + ",\"source\":{\"db\":\"shadowbase_prod\",\"schema\":\"public\",\"table\":\"orders\","
                + "\"lsn\":" + (100 + offset) + ",\"ts_ms\":1764151200000},\"op\":\"" + op + "\"}";
        return new CdcRecord(ORDERS, 0, offset, "{\"id\":" + id + "}", value);
    }
}
