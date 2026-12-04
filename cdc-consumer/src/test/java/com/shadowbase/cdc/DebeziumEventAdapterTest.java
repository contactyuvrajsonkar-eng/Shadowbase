package com.shadowbase.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** Plain unit tests: no Kafka, Docker or mapper needed. */
@SuppressWarnings("unchecked")
class DebeziumEventAdapterTest {

    @Test
    void tombstone_staysNull() {
        assertNull(DebeziumEventAdapter.normalizeValue(null));
    }

    @Test
    void eventThatAlreadyHasSchemaAndPayload_isReturnedUnchanged() {
        Map<String, Object> wrapped = new LinkedHashMap<>();
        wrapped.put("schema", Map.of("type", "struct"));
        wrapped.put("payload", Map.of("op", "d"));

        assertSame(wrapped, DebeziumEventAdapter.normalizeValue(wrapped));
    }

    @Test
    void flatEvent_isWrappedWithTheOriginalAsPayload() {
        Map<String, Object> flat = new LinkedHashMap<>();
        flat.put("before", null);
        flat.put("op", "c");

        Map<String, Object> result = DebeziumEventAdapter.normalizeValue(flat);

        assertSame(flat, result.get("payload"));
        assertTrue(result.containsKey("schema"));
    }

    @Test
    void schema_describesTotalAmountAsDecimalWithScaleTwo() {
        Map<String, Object> result = DebeziumEventAdapter.normalizeValue(Map.of("op", "c"));

        Map<String, Object> schema = (Map<String, Object>) result.get("schema");
        List<Map<String, Object>> fields = (List<Map<String, Object>>) schema.get("fields");
        Map<String, Object> after = fields.get(0);
        assertEquals("after", after.get("field"));

        List<Map<String, Object>> afterFields = (List<Map<String, Object>>) after.get("fields");
        Map<String, Object> amount = afterFields.get(0);
        assertEquals("total_amount", amount.get("field"));
        assertEquals("bytes", amount.get("type"));
        assertEquals("org.apache.kafka.connect.data.Decimal", amount.get("name"));
        assertEquals(Map.of("scale", "2"), amount.get("parameters"));
    }
}
