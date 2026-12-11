package com.shadowbase.cdc.replay;

/**
 * An event that could not be applied. The failure is reported, the replay goes on.
 *
 * @param operation the Debezium op code (r, c, u, d), or ? if the message could not be read
 * @param sqlState  PostgreSQL error code, for example 23503 (foreign key) or 42703 (missing column)
 * @param attempts  how often applying it was tried
 */
public record ReplayFailure(CdcRecord record, String table, String operation, Reason reason,
                            String sqlState, String message, int attempts) {

    public enum Reason {
        /** The message is not valid JSON or not a Debezium event the mapper accepts. */
        DECODE,
        /** PostgreSQL rejected the statement, for example a column no longer exists. */
        SQL_ERROR,
        /** An UPDATE changed no row in the shadow database. */
        ROW_NOT_FOUND,
        /** A foreign key failed on every try, so the event was skipped. */
        FK_RETRIES_EXHAUSTED,
        /** Something unexpected happened while applying the event. */
        UNEXPECTED,
        PRECHECK_FAILED,
        RECOVERED;
    }
}
