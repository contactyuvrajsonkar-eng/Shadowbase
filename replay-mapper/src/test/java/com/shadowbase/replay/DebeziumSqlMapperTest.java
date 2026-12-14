package com.shadowbase.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class DebeziumSqlMapperTest {

    private final DebeziumSqlMapper mapper = new DebeziumSqlMapper();

    @Test
    void insertEventCreatesUpsertPlan() {
        var plan = mapper.mapDebeziumRecord(
                keyRecord(),
                event("c", row("TRAFFIC_NEW", "CDQ=")))
                .orElseThrow();

        assertTrue(plan.sql().contains("INSERT INTO public.orders"));
        assertTrue(plan.sql().contains("ON CONFLICT (id) DO UPDATE"));
        assertEquals(11L, ((Number) plan.parameters().get(0)).longValue());
        assertEquals("TRAFFIC_NEW", plan.parameters().get(2));
        assertEquals(new BigDecimal("21.00"), plan.parameters().get(3));
    }

    @Test
    void snapshotEventCreatesUpsertPlan() {
        var plan = mapper.mapDebeziumRecord(
                keyRecord(),
                event("r", row("SNAPSHOT_ROW", "CDQ=")))
                .orElseThrow();

        assertTrue(plan.sql().contains("INSERT INTO public.orders"));
        assertTrue(plan.sql().contains("ON CONFLICT (id) DO UPDATE"));
    }

    @Test
    void updateEventCreatesUpdatePlan() {
        var plan = mapper.mapDebeziumRecord(
                keyRecord(),
                event("u", row("TRAFFIC_UPDATED", "CJg=")))
                .orElseThrow();

        String sql = plan.sql().replaceAll("\\s+", " ").trim();

        assertTrue(sql.contains("UPDATE public.orders SET"));
        assertTrue(sql.contains("WHERE id = ?"));
        assertEquals(1L, ((Number) plan.parameters().get(0)).longValue());
        assertEquals("TRAFFIC_UPDATED", plan.parameters().get(1));
        assertEquals(new BigDecimal("22.00"), plan.parameters().get(2));
        assertEquals(11L, ((Number) plan.parameters()
                .get(plan.parameters().size() - 1)).longValue());
    }

    @Test
    void deleteEventUsesKafkaKey() {
        var plan = mapper.mapDebeziumRecord(
                keyRecord(),
                event("d", null))
                .orElseThrow();

        assertTrue(plan.sql().contains("DELETE FROM public.orders"));
        assertEquals(11L, ((Number) plan.parameters().get(0)).longValue());
    }

    @Test
    void nullKafkaValueIsIgnoredAsTombstone() {
        assertTrue(mapper.mapDebeziumRecord(keyRecord(), null).isEmpty());
    }

    @Test
    void unexpectedDatabaseIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.mapDebeziumRecord(
                        keyRecord(),
                        event("c", row("TEST", "CDQ="),
                                "other_db", "public", "orders")));
    }

    @Test
    void unsupportedSchemaIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.mapDebeziumRecord(
                        keyRecord(),
                        event("c", row("TEST", "CDQ="),
                                "shadowbase_prod", "private", "orders")));
    }

    @Test
    void unsupportedTableIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.mapDebeziumRecord(
                        keyRecord(),
                        event("c", row("TEST", "CDQ="),
                                "shadowbase_prod", "public", "payments")));
    }

    @Test
    void unsupportedOperationIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.mapDebeziumRecord(
                        keyRecord(),
                        event("x", row("TEST", "CDQ="))));
    }
    @Test
void customerInsertCreatesUpsertPlan() {
    var plan = mapper.mapDebeziumRecord(
            keyRecord(),
            event("c", customerRow("Aman Sharma", "aman@example.com"),
                    "shadowbase_prod", "public", "customers"))
            .orElseThrow();

    assertTrue(plan.sql().contains("INSERT INTO public.customers"));
    assertTrue(plan.sql().contains("ON CONFLICT (id) DO UPDATE"));
    assertEquals("Aman Sharma", plan.parameters().get(1));
    assertEquals("aman@example.com", plan.parameters().get(2));
}

@Test
void customerUpdateCreatesUpdatePlan() {
    var plan = mapper.mapDebeziumRecord(
            keyRecord(),
            event("u", customerRow("Aman Sharma", "aman@example.com"),
                    "shadowbase_prod", "public", "customers"))
            .orElseThrow();

    String sql = plan.sql().replaceAll("\\s+", " ").trim();

    assertTrue(sql.contains("UPDATE public.customers SET"));
    assertTrue(sql.contains("WHERE id = ?"));
    assertEquals("Aman Sharma", plan.parameters().get(0));
    assertEquals("aman@example.com", plan.parameters().get(1));
    assertEquals(11L, ((Number) plan.parameters().get(3)).longValue());
}
@Test
void customerDeleteUsesKafkaKey() {
    var plan = mapper.mapDebeziumRecord(
            keyRecord(),
            event("d", null, "shadowbase_prod", "public", "customers"))
            .orElseThrow();

    assertTrue(plan.sql().contains("DELETE FROM public.customers"));
    assertEquals(11L, ((Number) plan.parameters().get(0)).longValue());
}
    private static Map<String, Object> keyRecord() {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("schema", Map.of("type", "struct"));
        key.put("payload", Map.of("id", 11L));
        return key;
    }

    private static Map<String, Object> row(String status, String amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 11L);
        row.put("customer_id", 1L);
        row.put("status", status);
        row.put("total_amount", amount);
        row.put("created_at", "2026-11-25T18:58:42.700908Z");
        return row;
    }
    private static Map<String, Object> customerRow(String fullName, String email) {
    Map<String, Object> row = new LinkedHashMap<>();
    row.put("id", 11L);
    row.put("full_name", fullName);
    row.put("email", email);
    row.put("created_at", "2026-11-25T18:58:42.700908Z");
    return row;
}

    private static Map<String, Object> event(
            String operation,
            Map<String, Object> after) {
        return event(operation, after, "shadowbase_prod", "public", "orders");
    }

    private static Map<String, Object> event(
            String operation,
            Map<String, Object> after,
            String database,
            String schema,
            String table) {

        Map<String, Object> decimalSchema = new LinkedHashMap<>();
        decimalSchema.put("type", "bytes");
        decimalSchema.put("name", "org.apache.kafka.connect.data.Decimal");
        decimalSchema.put("parameters", Map.of("scale", "2"));
        decimalSchema.put("field", "total_amount");

        Map<String, Object> afterSchema = new LinkedHashMap<>();
        afterSchema.put("field", "after");
        afterSchema.put("fields", List.of(decimalSchema));

        Map<String, Object> valueSchema = new LinkedHashMap<>();
        valueSchema.put("fields", List.of(afterSchema));

        Map<String, Object> source = Map.of(
                "db", database,
                "schema", schema,
                "table", table);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("before", null);
        payload.put("after", after);
        payload.put("source", source);
        payload.put("op", operation);

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("schema", valueSchema);
        event.put("payload", payload);
        return event;
    }
}