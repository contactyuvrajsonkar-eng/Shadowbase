package com.shadowbase.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shadowbase.replay.DebeziumSqlMapper;
import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/**
 * Uses REAL messages copied from our Kafka topic (src/test/resources/orders-events-sample.txt):
 * two snapshot reads (orders 1 and 2) and a create, update, delete and tombstone for order 3.
 * Every line is the Kafka key, a tab, and the Kafka value ("null" for the tombstone).
 */
class RealEventsTest {

    private static final String TOPIC = "shadowbase.public.orders";

    private final ObjectMapper json = new ObjectMapper();

    /** One Kafka message as text. The value is null for a tombstone, like in a real KafkaConsumer. */
    private record Message(String key, String value) {
    }

    @Test
    void realEvents_throughTheAdapterAndTheMapper_giveTheExpectedPlans() throws IOException {
        DebeziumSqlMapper mapper = new DebeziumSqlMapper();
        List<Optional<SqlPlan>> plans = new ArrayList<>();

        for (Message message : load()) {
            Map<String, Object> key = parse(message.key());
            Map<String, Object> value = message.value() == null ? null : parse(message.value());
            plans.add(mapper.mapDebeziumRecord(key, DebeziumEventAdapter.normalizeValue(value)));
        }

        assertEquals(6, plans.size());
        assertTrue(plans.get(0).orElseThrow().sql().contains("ON CONFLICT (id) DO UPDATE"));
        assertEquals(new BigDecimal("1499.00"), plans.get(0).orElseThrow().parameters().get(3));
        assertEquals(new BigDecimal("799.50"), plans.get(1).orElseThrow().parameters().get(3));

        List<Object> insert = plans.get(2).orElseThrow().parameters();
        assertEquals(3L, insert.get(0));
        assertEquals("CDC_TEST", insert.get(2));
        assertEquals(new BigDecimal("12.34"), insert.get(3));

        List<Object> update = plans.get(3).orElseThrow().parameters();
        assertEquals("CDC_UPDATED", update.get(1));
        assertEquals(3L, update.get(update.size() - 1)); // the id comes last in the UPDATE

        assertEquals(List.of(3L), plans.get(4).orElseThrow().parameters()); // DELETE uses the key
        assertTrue(plans.get(5).isEmpty());                                 // tombstone is ignored
    }

    @Test
    void realEvents_throughTheParser_giveTypedChangeEvents() throws IOException {
        DebeziumParser parser = new DebeziumParser();
        List<ChangeEvent> events = new ArrayList<>();

        for (Message message : load()) {
            events.add(parser.parse(TOPIC, message.key(), message.value()));
        }

        assertEquals(
                List.of(Operation.SNAPSHOT_READ, Operation.SNAPSHOT_READ, Operation.CREATE,
                        Operation.UPDATE, Operation.DELETE, Operation.TOMBSTONE),
                events.stream().map(ChangeEvent::op).toList());
        assertEquals(new BigDecimal("1499.00"), events.get(0).after().get("total_amount"));
        assertEquals(new BigDecimal("12.34"), events.get(2).after().get("total_amount"));
        assertEquals("CDC_UPDATED", events.get(3).after().get("status"));
        assertEquals(Long.valueOf(3), events.get(4).id());
    }

    // ---------------------------------------------------------------- helpers

    private Map<String, Object> parse(String text) throws IOException {
        return json.readValue(text, new TypeReference<Map<String, Object>>() {
        });
    }

    private List<Message> load() throws IOException {
        List<Message> messages = new ArrayList<>();
        try (InputStream in = getClass().getResourceAsStream("/orders-events-sample.txt")) {
            assertTrue(in != null, "fixture orders-events-sample.txt is missing from src/test/resources");
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            while ((line = reader.readLine()) != null) {
                int tab = line.indexOf('\t');
                if (tab < 0) {
                    continue; // skips blank lines
                }
                String value = line.substring(tab + 1).trim();
                messages.add(new Message(line.substring(0, tab), value.equals("null") ? null : value));
            }
        }
        return messages;
    }
}