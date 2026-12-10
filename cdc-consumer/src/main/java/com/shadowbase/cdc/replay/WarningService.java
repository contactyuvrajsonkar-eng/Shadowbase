package com.shadowbase.cdc.replay;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class WarningService {

    public static class WarningEntry {
        private final String table;
        private final String reason;
        private final String sqlState;
        private final String occurredAt;

        public WarningEntry(String table, String reason, String sqlState) {
            this.table = table;
            this.reason = reason;
            this.sqlState = sqlState;
            this.occurredAt = Instant.now().toString();
            
        }

        public String getTable() { return table; }
        public String getReason() { return reason; }
        public String getSqlState() { return sqlState; }
        public String getOccurredAt() { return occurredAt; }
    }

    private final List<WarningEntry> warnings = Collections.synchronizedList(new ArrayList<>());

    public void record(String table, String reason, String sqlState) {
        warnings.add(new WarningEntry(table, reason, sqlState));
    }

    public List<WarningEntry> getWarnings() {
        return new ArrayList<>(warnings);
    }
}