package com.shadowbase.cdc.replay;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import com.shadowbase.cdc.replay.ReplayFailure.Reason;
import com.shadowbase.cdc.replay.WarningService;
import com.shadowbase.cdc.DebeziumEventAdapter;
import com.shadowbase.replay.DebeziumSqlMapper;
import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/**
 * Applies Debezium events to the shadow database and captures every failure.
 *
 * <p>The pure steps are Java streams: decode each message, sort the events, work out the offsets.
 * The steps with side effects (running SQL, telling the listener) are plain loops, because a stream
 * pipeline should not have side effects.
 *
 * <p>Rules (see docs/cdc-replay-ordering.md):
 * <ul>
 *   <li>The order of one Kafka partition is always kept.</li>
 *   <li>Across the two topics the order is best effort: events are sorted by source.lsn.</li>
 *   <li>Every event runs in its own transaction.</li>
 *   <li>A foreign key failure (23503) parks the event. It is tried again only after retryDelayMs
 *       have passed since its last try (measured with a clock, not by counting calls, so busy Kafka
 *       traffic cannot use up the retries early). maxFkAttempts is the TOTAL number of tries
 *       including the first one: 10 means the first try plus 9 retries. The events behind it in
 *       the same partition wait. After the last try the event is skipped and reported, and the
 *       partition goes on.</li>
 *   <li>Any other failure is reported and the event is skipped, without a retry.</li>
 *   <li>An UPDATE that changes no row is reported. A DELETE that changes no row is not an error.</li>
 * </ul>
 *
 * <p>Not thread safe: use it from one thread (the Kafka loop).
 */
public final class StreamReplayer {

    public static final String FK_VIOLATION = "23503";
    public static final String NO_ROW = "02000";

    private enum Outcome { APPLIED, PARKED, SKIPPED }

    /** A message after decoding. plan is null for a tombstone. error is set for an unreadable message. */
    private record Decoded(CdcRecord record, String table, String op, long lsn, long sourceTsMs,
                           SqlPlan plan, String error) {

        boolean runnable() {
            return plan != null;
        }

        // Same lsn: parents first for r, c and u (customers before orders), children first for d
        int tieBreak() {
            boolean customers = "customers".equals(table);
            return "d".equals(op) ? (customers ? 1 : 0) : (customers ? 0 : 1);
        }
    }

    /** An event that waits to be applied. sortLsn never goes down inside one partition. */
    private static final class Item {
        final Decoded decoded;
        int attempts;      // tries so far, the first one included
        long notBefore;    // a parked event is not tried again before this time (ms)
        long sortLsn;

        Item(Decoded decoded) {
            this.decoded = decoded;
        }

        PartitionKey partition() {
            return PartitionKey.of(decoded.record());
        }
    }
    private final WarningService warningservice;
    private final ReplayStats stats;
    private final JsonReader json;
    private final PlanExecutor executor;
    private final ConnectionProvider connections;
    private final ReplayListener listener;
    private final int maxFkAttempts;
    private final long retryDelayMs;
    private final LongSupplier clock;
    private final DebeziumSqlMapper mapper = new DebeziumSqlMapper();

    // Events that are not applied yet, in the order they were polled
    private List<Item> pending = new ArrayList<>();
    // Per partition: the offset after the last message seen
    private final Map<PartitionKey, Long> seen = new HashMap<>();

    /** Without a delay: a parked event is tried on every call. Meant for tests. */
    public StreamReplayer(WarningService warningservice ,JsonReader json, PlanExecutor executor, ConnectionProvider connections,
                          ReplayListener listener, int maxFkAttempts) {
        this(warningservice,json, executor, connections, listener, maxFkAttempts, 0, System::currentTimeMillis);
    }

    /**
     * @param maxFkAttempts total tries of one event that fails on a foreign key (first try included)
     * @param retryDelayMs  minimum time between two tries of the same parked event
     * @param clock         current time in milliseconds (a parameter, so tests can control time)
     */
    public StreamReplayer(WarningService warningservice,JsonReader json, PlanExecutor executor, ConnectionProvider connections,
                          ReplayListener listener, int maxFkAttempts, long retryDelayMs, LongSupplier clock) {
        if (maxFkAttempts < 1) {
            throw new IllegalArgumentException("maxFkAttempts must be at least 1");
        }
        if (retryDelayMs < 0) {
            throw new IllegalArgumentException("retryDelayMs must not be negative");
        }
        this.json = json;
        this.stats =new ReplayStats();
        this.warningservice=warningservice;
        this.executor = executor;
        this.connections = connections;
        this.listener = listener;
        this.maxFkAttempts = maxFkAttempts;
        this.retryDelayMs = retryDelayMs;
        this.clock = clock;
    }

    /**
     * Handles one batch of polled messages (it can be empty: parked events are retried then).
     * Call it once per poll. Commit the offsets in the result AFTER it returns.
     *
     * @throws SQLException if the database cannot be reached. Nothing is lost: the events stay
     *                      in memory and are tried again by the next call.
     */
    public BatchResult process(List<CdcRecord> records) throws SQLException {
        // 1) Decode every message. A pure step, so it is a stream.
        List<Decoded> decoded = records.stream().map(this::decode).toList();

        // 2) Unreadable messages are reported at once, tombstones need nothing, the rest must run
        List<ReplayFailure> failures = new ArrayList<>();
        decoded.stream()
                .filter(d -> d.error() != null)
                .map(StreamReplayer::decodeFailure)
                .forEach(failures::add);
        failures.forEach(listener::failed);
        int ignored = (int) decoded.stream().filter(d -> d.error() == null && !d.runnable()).count();
        decoded.stream().filter(Decoded::runnable).map(Item::new).forEach(pending::add);

        // 3) Remember how far we have read in every partition
        records.stream()
                .collect(Collectors.toMap(PartitionKey::of, r -> r.offset() + 1, Long::max))
                .forEach((partition, offset) -> seen.merge(partition, offset, Long::max));

        // 4) Apply what can be applied
        List<AppliedEvent> applied = new ArrayList<>();
        if (!pending.isEmpty()) {
            applyPending(applied, failures);
        }

        // 5) Offsets: the first event that still waits, else the offset after the last one seen
        Map<PartitionKey, Long> firstWaiting = pending.stream()
                .collect(Collectors.toMap(Item::partition, i -> i.decoded.record().offset(), Long::min));
        firstWaiting.forEach((partition,offset)->stats.setOffset(partition.toString(),offset));
        Map<PartitionKey, Long> nextOffsets = seen.keySet().stream()
                .collect(Collectors.toMap(p -> p, p -> firstWaiting.getOrDefault(p, seen.get(p))));
        
        return new BatchResult(List.copyOf(applied), List.copyOf(failures), ignored,
                pending.size(), Map.copyOf(nextOffsets));
    }

    private void applyPending(List<AppliedEvent> applied, List<ReplayFailure> failures) throws SQLException {
        // The sort key never goes down inside a partition, so a stable sort cannot reorder a partition
        Map<PartitionKey, Long> highest = new HashMap<>();
        for (Item item : pending) {
        	if(failed(item))
        	{
        		Decoded d=item.decoded;
        		failures.add(new ReplayFailure(d.record(), d.table,d.op(), Reason.PRECHECK_FAILED, null, null, 0));
        		continue;
        	}
            long sortLsn = Math.max(item.decoded.lsn(), highest.getOrDefault(item.partition(), Long.MIN_VALUE));
            highest.put(item.partition(), sortLsn);
            item.sortLsn = sortLsn;
        }

        // Best effort order across the topics: by lsn, parents and children on a tie
        List<Item> ordered = pending.stream()
                .sorted(Comparator.comparingLong((Item i) -> i.sortLsn).thenComparingInt(i -> i.decoded.tieBreak()))
                .toList();

        long now = clock.getAsLong();
        Set<PartitionKey> blocked = new HashSet<>();
        List<Item> waiting = new ArrayList<>();
        int next = 0;
        try (Connection connection = connections.open()) {
            for (; next < ordered.size(); next++) {
                Item item = ordered.get(next);
                if (blocked.contains(item.partition())) {
                    waiting.add(item); // an earlier event of this partition is parked: keep the order
                    continue;
                }
                if (item.attempts > 0 && now < item.notBefore) {
                    blocked.add(item.partition()); // parked, and its next try is not due yet
                    waiting.add(item);
                    continue;
                }
                if (apply(connection, item, applied, failures) == Outcome.PARKED) {
                    blocked.add(item.partition());
                    waiting.add(item);
                    Decoded d=item.decoded;
                    if(failures.contains(item))
                    {
                    failures.add(new ReplayFailure(d.record,d.table,d.op,Reason.RECOVERED,null,null,item.attempts));	
                    }
                }
                
            }
           
        } finally {
            // Also when the database is unreachable: nothing that is not applied is lost
            List<Item> rest = new ArrayList<>(waiting);
            rest.addAll(ordered.subList(next, ordered.size()));
            pending = rest;
        }
        
    }
    private boolean failed(Item item)
    {
    	return false;
    }
    private Outcome apply(Connection connection, Item item, List<AppliedEvent> applied,
                          List<ReplayFailure> failures) throws SQLException {
        Decoded d = item.decoded;
        long startedAt = System.nanoTime();
        try {
            int rows = executor.execute(connection, d.plan());
            if (rows == 0 && "u".equals(d.op())) {
                throw new SQLException("The UPDATE changed no row in the shadow database", NO_ROW);
            }
            AppliedEvent event = new AppliedEvent(d.record(), d.table(), d.op(),
                    (System.nanoTime() - startedAt) / 1_000_000, lagMs(d));
            applied.add(event);
            stats.incrementAppliedCount(event.record().topic());
            listener.applied(event);
            return Outcome.APPLIED;
        } catch (SQLException e) {
            if (isConnectionProblem(e)) {
                throw e; // not the event's fault: keep it and try again later
            }
            stats.incrementFailedCount(d.record().topic());
            item.attempts++;
            boolean foreignKey = FK_VIOLATION.equals(e.getSQLState());
            if (foreignKey && item.attempts < maxFkAttempts) {
                item.notBefore = clock.getAsLong() + retryDelayMs; // earliest time of the next try
                return Outcome.PARKED;
            }
            ReplayFailure.Reason reason = foreignKey ? ReplayFailure.Reason.FK_RETRIES_EXHAUSTED
                    : NO_ROW.equals(e.getSQLState()) ? ReplayFailure.Reason.ROW_NOT_FOUND
                    : ReplayFailure.Reason.SQL_ERROR;
            report(failures, new ReplayFailure(d.record(), d.table(), d.op(), reason,
                    e.getSQLState(), firstLine(e.getMessage()), item.attempts));
            return Outcome.SKIPPED;
        } catch (RuntimeException e) {
            report(failures, new ReplayFailure(d.record(), d.table(), d.op(),
                    ReplayFailure.Reason.UNEXPECTED, null, firstLine(e.getMessage()), item.attempts + 1));
            return Outcome.SKIPPED;
        }
    }

    private void report(List<ReplayFailure> failures, ReplayFailure failure) {
        failures.add(failure);
        listener.failed(failure);
    }

    // ------------------------------------------------------------------ decoding

    private Decoded decode(CdcRecord record) {
        try {
            Map<String, Object> key = record.key() == null ? null : json.read(record.key());
            Map<String, Object> value = record.value() == null ? null : json.read(record.value());

            Optional<SqlPlan> plan = mapper.mapDebeziumRecord(key, DebeziumEventAdapter.normalizeValue(value));
            if (plan.isEmpty()) {
                return new Decoded(record, tableOf(record), null, Long.MIN_VALUE, 0, null, null); // tombstone
            }
            Map<String, Object> payload = payloadOf(value);
            Map<String, Object> source = asMap(payload.get("source"));
            return new Decoded(record,
                    text(source.get("table"), tableOf(record)),
                    text(payload.get("op"), "?"),
                    longOf(source.get("lsn"), Long.MIN_VALUE),
                    longOf(source.get("ts_ms"), 0),
                    plan.get(), null);
        } catch (RuntimeException e) {
            return new Decoded(record, tableOf(record), null, Long.MIN_VALUE, 0, null,
                    firstLine(String.valueOf(e.getMessage())));
        }
    }

    private static ReplayFailure decodeFailure(Decoded d) {
        return new ReplayFailure(d.record(), d.table(), "?", ReplayFailure.Reason.DECODE, null, d.error(), 0);
    }

    // The data of an event sits under "payload" when the message carries a schema, else it is flat
    private static Map<String, Object> payloadOf(Map<String, Object> value) {
        Map<String, Object> payload = asMap(value.get("payload"));
        return payload.isEmpty() ? value : payload;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return value instanceof Map<?, ?> map ? (Map<String, Object>) map : Map.of();
    }

    private static String text(Object value, String fallback) {
        return value instanceof String s ? s : fallback;
    }

    private static long longOf(Object value, long fallback) {
        return value instanceof Number n ? n.longValue() : fallback;
    }

    private static String tableOf(CdcRecord record) {
        String topic = record.topic();
        return topic.substring(topic.lastIndexOf('.') + 1);
    }

    private static long lagMs(Decoded d) {
        return d.sourceTsMs() > 0 ? Math.max(0, System.currentTimeMillis() - d.sourceTsMs()) : 0;
    }

    private static boolean isConnectionProblem(SQLException e) {
        String state = e.getSQLState();
        return (state != null && state.startsWith("08"))
                || e instanceof SQLTransientConnectionException
                || e instanceof SQLNonTransientConnectionException;
    }

    // PostgreSQL error texts can span several lines: keep only the first one
    private static String firstLine(String text) {
        if (text == null) {
            return "unknown error";
        }
        int newline = text.indexOf('\n');
        return (newline >= 0 ? text.substring(0, newline) : text).trim();
    }
}
