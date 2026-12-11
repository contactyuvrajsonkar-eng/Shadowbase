package com.shadowbase.cdc.replay;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * One step of the replay: apply the events to the database, and ONLY THEN commit the offsets.
 *
 * <p>If applying fails (for example the database is down), the exception comes out of step() before any
 * offset is committed, so Kafka delivers those events again. Keeping this rule in one small class
 * makes it testable without Kafka. KafkaReplayLoop only supplies the real Kafka commit.
 */
public final class ReplayCycle {

    /** Commits offsets to Kafka: per partition the offset of the next message to read. */
    @FunctionalInterface
    public interface OffsetCommitter {
        void commit(Map<PartitionKey, Long> offsets);
    }

    private final StreamReplayer replayer;
    private final OffsetCommitter committer;
    private final Map<PartitionKey, Long> lastCommitted = new HashMap<>();

    public ReplayCycle(StreamReplayer replayer, OffsetCommitter committer) {
        this.replayer = replayer;
        this.committer = committer;
    }

    public BatchResult step(List<CdcRecord> batch) throws SQLException {
        // 1) The replayer commits every event to the database inside process()
        BatchResult result = replayer.process(batch);

        // 2) Only now the Kafka offsets, and only the ones that changed
        Map<PartitionKey, Long> changed = result.nextOffsets().entrySet().stream()
                .filter(e -> !e.getValue().equals(lastCommitted.get(e.getKey())))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        if (!changed.isEmpty()) {
            committer.commit(changed);
            lastCommitted.putAll(changed); // remembered only after the commit worked
        }
        return result;
    }
}
