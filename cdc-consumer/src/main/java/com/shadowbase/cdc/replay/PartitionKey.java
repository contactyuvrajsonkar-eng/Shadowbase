package com.shadowbase.cdc.replay;

/** Identifies one Kafka topic partition. Kafka keeps the order of events only inside one partition. */
public record PartitionKey(String topic, int partition) {

    public static PartitionKey of(CdcRecord record) {
        return new PartitionKey(record.topic(), record.partition());
    }
}
