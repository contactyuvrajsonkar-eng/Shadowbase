package com.shadowbase.cdc.replay;

import java.sql.DriverManager;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Replays the Debezium events from Kafka into a SHADOW database and prints every result.
 *
 * Settings (environment variables):
 *   SHADOW_DB_PASSWORD     required
 *   SHADOW_DB_URL          default jdbc:postgresql://localhost:5433/shadow
 *   SHADOW_DB_USER         default shadow
 *   KAFKA_BOOTSTRAP_SERVERS default localhost:9092
 *   REPLAY_GROUP_ID        default replay-demo-(random): a new group starts at the first event
 *
 * Run: mvnw compile exec:java -Dexec.mainClass=com.shadowbase.cdc.replay.ReplayDemo
 * Add -Dexec.args="--follow" to keep waiting for new events.
 */
public final class ReplayDemo {

    private static final List<String> TOPICS = List.of("shadowbase.public.customers", "shadowbase.public.orders");

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");

        boolean follow = List.of(args).contains("--follow");
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String url = env("SHADOW_DB_URL", "jdbc:postgresql://localhost:5433/shadow");
        String user = env("SHADOW_DB_USER", "shadow");
        String password = System.getenv("SHADOW_DB_PASSWORD");
        String group = env("REPLAY_GROUP_ID", "replay-demo-" + UUID.randomUUID().toString().substring(0, 8));

        if (password == null || password.isBlank()) {
            throw new IllegalStateException("Set the SHADOW_DB_PASSWORD environment variable first.");
        }
        // The source database is read-only for the replay. Never write into it.
        if (url.contains("shadowbase_prod")) {
            throw new IllegalStateException("Refusing to replay into the production database.");
        }

        AtomicInteger appliedCount = new AtomicInteger();
        AtomicInteger failedCount = new AtomicInteger();
        ReplayListener printer = new ReplayListener() {
            @Override
            public void applied(AppliedEvent e) {
                appliedCount.incrementAndGet();
                System.out.printf("APPLIED %-9s op=%s offset=%d lag=%dms%n",
                        e.table(), e.operation(), e.record().offset(), e.lagMs());
            }

            @Override
            public void failed(ReplayFailure f) {
                failedCount.incrementAndGet();
                System.out.printf("FAILED  %-9s op=%s offset=%d reason=%s sqlState=%s attempts=%d: %s%n",
                        f.table(), f.operation(), f.record().offset(), f.reason(), f.sqlState(),
                        f.attempts(), f.message());
            }
        };

        StreamReplayer replayer = new StreamReplayer(new WarningService(),new JacksonJsonReader(), new JdbcPlanExecutor(),
                () -> DriverManager.getConnection(url, user, password), printer,
                10, 1000, System::currentTimeMillis); // 10 tries in total, at least 1 s apart
        KafkaReplayLoop loop = new KafkaReplayLoop(bootstrap, group, TOPICS, replayer, follow ? 0 : 20_000);
        Runtime.getRuntime().addShutdownHook(new Thread(loop::stop));

        System.out.println("Replaying " + TOPICS + " into " + url + " with group " + group);
        loop.run();
        System.out.println("Done. Applied " + appliedCount + ", failed " + failedCount + ".");
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
