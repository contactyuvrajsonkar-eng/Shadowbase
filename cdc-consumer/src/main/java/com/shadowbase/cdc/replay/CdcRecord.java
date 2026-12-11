package com.shadowbase.cdc.replay;

/**
 * One Kafka message as plain values (no Kafka classes), so the replayer can be tested without Kafka.
 * The value is null for a tombstone.
 */
public record CdcRecord(String topic, int partition, long offset, String key, String value) {
}
