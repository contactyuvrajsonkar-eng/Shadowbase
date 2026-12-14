package com.shadowbase.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.shadowbase.replay.DebeziumSqlMapper;
import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/**
 * Flat Debezium events, shaped like docker-compose.yml produces them (no schema, NUMERIC as
 * base64 text), go through DebeziumEventAdapter.normalizeValue() and then DebeziumSqlMapper.
 * We check the generated SQL plan and the exact values, including the Decimal.
 *
 * How the amounts are encoded: "BNI=" is the bytes 04 D2 = 1234, with scale 2 that is 12.34.
 * "AkmM" is 149900 = 1499.00 and "AThO" is 79950 = 799.50 (the two seeded orders).
 */
class DebeziumAdapterMapperTest {

    private static final String CREATED_AT = "2026-11-26T10:00:00.123456Z";

    private final DebeziumSqlMapper mapper = new DebeziumSqlMapper();

    @Test
    void flatOrderInsert_becomesAnUpsertPlanWithTheDecodedDecimal() {
        SqlPlan plan = plan("c", "orders", 4, order(4, 3, "CDC_TEST", "BNI="));

        assertTrue(oneLine(plan).startsWith(
                "INSERT INTO public.orders (id, customer_id, status, total_amount, created_at) "
                        + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET"));
        assertEquals(
                List.of(4L, 3L, "CDC_TEST", new BigDecimal("12.34"), OffsetDateTime.parse(CREATED_AT)),
                plan.parameters());
    }

    @Test
    void flatOrderUpdate_becomesAnUpdatePlanWithTheIdLast() {
        SqlPlan plan = plan("u", "orders", 4, order(4, 3, "CDC_UPDATED", "BNI="));

        assertEquals(
                "UPDATE public.orders SET customer_id = ?, status = ?, total_amount = ?, "
                        + "created_at = ? WHERE id = ?",
                oneLine(plan));
        assertEquals(
                List.of(3L, "CDC_UPDATED", new BigDecimal("12.34"), OffsetDateTime.parse(CREATED_AT), 4L),
                plan.parameters());
    }

    @Test
    void snapshotRead_ofTheTwoSeededOrders_keepsTheExactAmounts() {
        SqlPlan first = plan("r", "orders", 1, order(1, 1, "PROCESSING", "AkmM"));
        SqlPlan second = plan("r", "orders", 2, order(2, 2, "SHIPPED", "AThO"));

        assertTrue(oneLine(first).contains("ON CONFLICT (id) DO UPDATE SET"));
        assertEquals(new BigDecimal("1499.00"), first.parameters().get(3));
        assertEquals(new BigDecimal("799.50"), second.parameters().get(3));
    }

    @Test
    void flatOrderDelete_usesTheKafkaKeyOnly() {
        SqlPlan plan = plan("d", "orders", 4, null);

        assertEquals("DELETE FROM public.orders WHERE id = ?", oneLine(plan));
        assertEquals(List.of(4L), plan.parameters());
    }

    @Test
    void flatCustomerInsert_isNotAffectedByTheAdapter() {
        Map<String, Object> customer = new LinkedHashMap<>();
        customer.put("id", 3);
        customer.put("full_name", "CDC Test Customer");
        customer.put("email", "cdc-test-1@example.com");
        customer.put("created_at", CREATED_AT);

        SqlPlan plan = plan("c", "customers", 3, customer);

        assertTrue(oneLine(plan).startsWith(
                "INSERT INTO public.customers (id, full_name, email, created_at) VALUES (?, ?, ?, ?)"));
        assertEquals(
                List.of(3L, "CDC Test Customer", "cdc-test-1@example.com", OffsetDateTime.parse(CREATED_AT)),
                plan.parameters());
    }

    @Test
    void tombstone_isIgnored() {
        assertTrue(mapper.mapDebeziumRecord(key(4), DebeziumEventAdapter.normalizeValue(null)).isEmpty());
    }

    @Test
    void brokenAmount_isRejectedWithAClearMessage() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> plan("c", "orders", 4, order(4, 3, "CDC_TEST", "!!!")));

        assertTrue(error.getMessage().contains("total_amount"));
    }

    @Test
    void keyIdDifferentFromTheRowId_isRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> plan("c", "orders", 5, order(4, 3, "CDC_TEST", "BNI=")));
    }

    @Test
    void tableOutsideTheAllowlist_isRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> plan("c", "payments", 4, order(4, 3, "CDC_TEST", "BNI=")));
    }

    // ---------------------------------------------------------------- helpers

    private SqlPlan plan(String op, String table, int keyId, Map<String, Object> after) {
        return mapper.mapDebeziumRecord(
                        key(keyId),
                        DebeziumEventAdapter.normalizeValue(flatEvent(op, table, after)))
                .orElseThrow();
    }

    // A flat key like {"id":4}. Jackson would parse the number as an Integer.
    private static Map<String, Object> key(int id) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("id", id);
        return key;
    }

    private static Map<String, Object> flatEvent(String op, String table, Map<String, Object> after) {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("db", "shadowbase_prod");
        source.put("schema", "public");
        source.put("table", table);

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("before", null);
        event.put("after", after);
        event.put("source", source);
        event.put("op", op);
        event.put("ts_ms", 1764151200000L);
        return event;
    }

    private static Map<String, Object> order(int id, int customerId, String status, String amountBase64) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("customer_id", customerId);
        row.put("status", status);
        row.put("total_amount", amountBase64);
        row.put("created_at", CREATED_AT);
        return row;
    }

    private static String oneLine(SqlPlan plan) {
        return plan.sql().replaceAll("\\s+", " ").trim();
    }
}
