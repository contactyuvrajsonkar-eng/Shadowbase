package com.shadowbase.cdc.replay;

/**
 * An event that was applied to the shadow database.
 *
 * @param durationMs how long the SQL took
 * @param lagMs      how long ago the change happened in production (0 if unknown)
 */
public record AppliedEvent(CdcRecord record, String table, String operation, long durationMs, long lagMs) {
}
