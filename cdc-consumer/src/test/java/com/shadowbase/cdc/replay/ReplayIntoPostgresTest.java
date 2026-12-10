package com.shadowbase.cdc.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Replays events into a REAL PostgreSQL (the shadow database) and checks the rows and the captured failures.
 * Needs Docker. The real events come from src/test/resources/orders-events-sample.txt.
 */
@Testcontainers
class ReplayIntoPostgresTest {

    private static final String ORDERS = "shadowbase.public.orders";

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

    // Empty shadow database with the production tables, plus the customers the sample orders refer to
    @BeforeEach
    void freshShadowDatabase() throws SQLException {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS public.orders, public.customers CASCADE");
            st.execute("CREATE TABLE public.customers (id BIGSERIAL PRIMARY KEY, full_name VARCHAR(100) NOT NULL, "
                    + "email VARCHAR(150) UNIQUE NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())");
            st.execute("CREATE TABLE public.orders (id BIGSERIAL PRIMARY KEY, "
                    + "customer_id BIGINT NOT NULL REFERENCES public.customers(id), status VARCHAR(30) NOT NULL, "
                    + "total_amount NUMERIC(10, 2) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())");
            st.execute("INSERT INTO public.customers (id, full_name, email) VALUES "
                    + "(1, 'A', 'a@example.com'), (2, 'B', 'b@example.com'), (3, 'C', 'c@example.com')");
        }
    }

    private StreamReplayer replayer(int maxFkAttempts) {
        return new StreamReplayer(new WarningService(),new JacksonJsonReader(), new JdbcPlanExecutor(), this::connect,
                ReplayListener.NONE, maxFkAttempts);
    }

    @Test
    void realEvents_areReplayed_andTheShadowDatabaseEndsLikeProduction() throws Exception {
        BatchResult result = replayer(3).process(loadRealEvents());

        // 2 snapshot reads, a create, an update and a delete are applied, the tombstone is ignored
        assertTrue(result.failures().isEmpty());
        assertEquals(5, result.applied().size());
        assertEquals(1, result.ignored());
        assertEquals(0, result.waiting());
        assertEquals(6L, result.nextOffsets().get(new PartitionKey(ORDERS, 0)));

        // Order 3 was created, updated and deleted again. Orders 1 and 2 are what is left.
        assertEquals(List.of("1:PROCESSING:1499.00", "2:SHIPPED:799.50"), orderRows());
    }

    @Test
    void foreignKeyFailure_isCaptured_andOtherPartitionsKeepRunning() throws Exception {
        StreamReplayer replayer = replayer(2);

        BatchResult first = replayer.process(List.of(
                created(0, 50, 99),   // customer 99 does not exist: foreign key failure
                created(1, 51, 1)));  // another partition, fine
        assertEquals(1, first.applied().size());
        assertEquals(1, first.waiting());
        assertTrue(first.failures().isEmpty());

        BatchResult second = replayer.process(List.of());   // second and last try
        assertEquals(1, second.failures().size());
        assertEquals(ReplayFailure.Reason.FK_RETRIES_EXHAUSTED, second.failures().get(0).reason());
        assertEquals("23503", second.failures().get(0).sqlState());
        assertEquals(0, second.waiting());

        assertEquals(List.of("51:NEW:12.34"), orderRows());
    }

    @Test
    void updateOfAMissingRow_isCaptured() throws Exception {
        BatchResult result = replayer(2).process(List.of(event(0, 0, 999, "u", 1)));

        assertEquals(ReplayFailure.Reason.ROW_NOT_FOUND, result.failures().get(0).reason());
        assertEquals("02000", result.failures().get(0).sqlState());
        assertTrue(orderRows().isEmpty());
    }

    @Test
    void kafkaOffsetsAreCommittedOnlyAfterTheRowIsVisibleInTheDatabase() throws Exception {
        List<List<String>> visibleAtKafkaCommit = new ArrayList<>();
        ReplayCycle cycle = new ReplayCycle(replayer(3), offsets -> {
            try {
                visibleAtKafkaCommit.add(orderRows()); // ask the database at the moment of the Kafka commit
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });

        cycle.step(List.of(event(0, 0, 60, "c", 1)));

        assertEquals(List.of(List.of("60:NEW:12.34")), visibleAtKafkaCommit);
    }

    // ---------------------------------------------------------------- helpers

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private List<String> orderRows() throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Connection c = connect(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, status, total_amount FROM public.orders ORDER BY id")) {
            while (rs.next()) {
                rows.add(rs.getLong("id") + ":" + rs.getString("status") + ":"
                        + rs.getBigDecimal("total_amount").toPlainString());
            }
        }
        return rows;
    }

    private static CdcRecord created(int partition, long offset, long customerId) {
        return event(partition, offset, partition == 0 ? 50 : 51, "c", customerId);
    }

    // A flat (schema-less) event: "BNI=" is 12.34
    private static CdcRecord event(int partition, long offset, long id, String op, long customerId) {
        String after = "{\"id\":" + id + ",\"customer_id\":" + customerId
                + ",\"status\":\"NEW\",\"total_amount\":\"BNI=\",\"created_at\":\"2026-11-26T10:00:00.123456Z\"}";
        String value = "{\"before\":null,\"after\":" + after
                + ",\"source\":{\"db\":\"shadowbase_prod\",\"schema\":\"public\",\"table\":\"orders\","
                + "\"lsn\":" + (1000 + offset) + ",\"ts_ms\":1764151200000},\"op\":\"" + op + "\"}";
        return new CdcRecord(ORDERS, partition, offset, "{\"id\":" + id + "}", value);
    }

    // The six real messages: key, a tab, then the value ("null" for the tombstone)
    private List<CdcRecord> loadRealEvents() throws IOException {
        List<CdcRecord> records = new ArrayList<>();
        try (InputStream in = getClass().getResourceAsStream("/orders-events-sample.txt")) {
            assertTrue(in != null, "orders-events-sample.txt is missing from src/test/resources");
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            long offset = 0;
            while ((line = reader.readLine()) != null) {
                int tab = line.indexOf('\t');
                if (tab < 0) {
                    continue;
                }
                String value = line.substring(tab + 1).trim();
                records.add(new CdcRecord(ORDERS, 0, offset++, line.substring(0, tab),
                        value.equals("null") ? null : value));
            }
        }
        return records;
    }
}
