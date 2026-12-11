package com.shadowbase.cdc;

import java.util.List;
import java.util.Map;

/**
 * Makes a Debezium message that was sent WITHOUT a schema look like one WITH a schema,
 * so the replay-mapper can decode the NUMERIC column total_amount.
 *
 * Why: docker-compose.yml sets VALUE_CONVERTER_SCHEMAS_ENABLE to false, so events arrive
 * flat and total_amount is base64 text without its scale. The mapper decodes it only when
 * it finds a Decimal schema, so we describe that column ourselves.
 * Assumption: total_amount is NUMERIC(10,2), so its scale is 2.
 */
public final class DebeziumEventAdapter {

    private static final String DECIMAL_TYPE = "org.apache.kafka.connect.data.Decimal";
    private static final String TOTAL_AMOUNT_SCALE = "2";

    private DebeziumEventAdapter() {
    }

    /**
     * @param value the parsed JSON value of a Kafka message, or null for a tombstone
     * @return the value in the shape DebeziumSqlMapper expects: {schema, payload}
     */
    public static Map<String, Object> normalizeValue(Map<String, Object> value) {
        if (value == null) {
            return null; // tombstone: the mapper ignores it
        }
        if (value.containsKey("schema") && value.containsKey("payload")) {
            return value; // already self-describing, leave it alone
        }
        return Map.of("schema", totalAmountSchema(), "payload", value);
    }

    // schema.fields -> the "after" field -> its fields -> total_amount as a Decimal with scale 2
    private static Map<String, Object> totalAmountSchema() {
        Map<String, Object> amount = Map.of(
                "field", "total_amount",
                "type", "bytes",
                "name", DECIMAL_TYPE,
                "parameters", Map.of("scale", TOTAL_AMOUNT_SCALE));
        Map<String, Object> after = Map.of("field", "after", "fields", List.of(amount));
        return Map.of("fields", List.of(after));
    }
}
