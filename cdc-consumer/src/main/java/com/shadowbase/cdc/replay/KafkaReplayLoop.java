package com.shadowbase.cdc.replay;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * The Kafka consumer of one shadow database: polls the topics, hands every batch to the
 * StreamReplayer, and commits the offsets only AFTER the replayer has committed to the database.
 *
 * <p>The group id must be unique per sandbox (for example sandbox-sbx-001-ab12cd34). A new group
 * starts at the earliest offset. Starting the same group again continues where it stopped.
 */
public final class KafkaReplayLoop {

    private static final Duration POLL = Duration.ofSeconds(1);

    private final String bootstrapServers;
    private final String groupId;
    private final List<String> topics;
    private final StreamReplayer replayer;
    private final long idleExitMs;

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, String> consumer;

    /** @param idleExitMs stop after this long without news (0 = run until stop() is called) */
    public KafkaReplayLoop(String bootstrapServers, String groupId, List<String> topics,
                           StreamReplayer replayer, long idleExitMs) {
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.topics = topics;
        this.replayer = replayer;
        this.idleExitMs = idleExitMs;
    }

    /** Runs until stop() is called or the idle time is over. */
    public void run() throws InterruptedException {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // a new group starts at the beginning
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // we commit ourselves, after the database

        replayer.stats().markRunning();
        boolean stoppedNormally = false;
        try (KafkaConsumer<String, String> kafka = new KafkaConsumer<>(props)) {
            consumer = kafka;
            kafka.subscribe(topics);

            ReplayCycle cycle = new ReplayCycle(replayer, offsets -> commitToKafka(kafka, offsets));
            long lastActivity = System.currentTimeMillis();

            while (running) {
                ConsumerRecords<String, String> polled = kafka.poll(POLL);

                List<CdcRecord> batch = StreamSupport.stream(polled.spliterator(), false)
                        .map(r -> new CdcRecord(r.topic(), r.partition(), r.offset(), r.key(), r.value()))
                        .toList();

                BatchResult result;
                try {
                    // applies the events (each one is committed to the database) and only then commits the offsets
                    result = cycle.step(batch);
                } catch (SQLException e) {
                    System.err.println("Shadow database not reachable, trying again: " + e.getMessage());
                    if (!running) {
                        break;
                    }
                    Thread.sleep(1000);
                    continue; // no commit: the events stay in the replayer
                }


                long now = System.currentTimeMillis();
                boolean busy = !batch.isEmpty() || result.waiting() > 0 || kafka.assignment().isEmpty();
                if (busy) {
                    lastActivity = now;
                } else if (idleExitMs > 0 && now - lastActivity > idleExitMs) {
                    break;
                }
            }
            stoppedNormally = true;
        } catch (WakeupException e) {
            if (running) {
                replayer.stats().markFailed();
                throw e;
            }
            stoppedNormally = true;
        } catch (InterruptedException e) {
            if (running) {
                replayer.stats().markFailed();
            } else {
                stoppedNormally = true;
            }
            throw e;
        } catch (RuntimeException e) {
            replayer.stats().markFailed();
            throw e;
        } finally {
            consumer = null;
            if (stoppedNormally) {
                replayer.stats().markStopped();
            }
        }
    }

    /** Can be called from another thread, for example a shutdown hook. */
    public void stop() {
        running = false;
        KafkaConsumer<String, String> current = consumer;
        if (current != null) {
            current.wakeup();
        }
    }

    private static void commitToKafka(KafkaConsumer<String, String> kafka, Map<PartitionKey, Long> offsets) {
        Map<TopicPartition, OffsetAndMetadata> toCommit = offsets.entrySet().stream()
                .collect(Collectors.toMap(
                        e -> new TopicPartition(e.getKey().topic(), e.getKey().partition()),
                        e -> new OffsetAndMetadata(e.getValue())));
        kafka.commitSync(toCommit);
    }
}
