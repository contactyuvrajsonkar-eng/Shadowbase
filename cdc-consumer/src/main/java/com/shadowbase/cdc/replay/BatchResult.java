package com.shadowbase.cdc.replay;

import java.util.List;
import java.util.Map;

/**
 * What one call of StreamReplayer.process() did.
 *
 * @param warnings    parser/mapping problems found while reading events before SQL execution
 * @param ignored     tombstones: nothing to run
 * @param waiting     events that wait for a retry or sit behind one
 * @param nextOffsets per partition the offset to commit: the first event that still waits,
 *                    otherwise the offset after the last event seen
 */
public record BatchResult(List<AppliedEvent> applied, List<ReplayFailure> failures,
                          List<ParserWarning> warnings, int ignored,
                          int waiting, Map<PartitionKey, Long> nextOffsets) {

    public BatchResult(List<AppliedEvent> applied, List<ReplayFailure> failures, int ignored,
                       int waiting, Map<PartitionKey, Long> nextOffsets) {
        this(applied, failures, List.of(), ignored, waiting, nextOffsets);
    }
}
