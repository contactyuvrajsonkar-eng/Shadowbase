package com.shadowbase.cdc.replay;

/** Gets told about every result. The backend can connect this to its metrics, warnings, and error list. */
public interface ReplayListener {

    ReplayListener NONE = new ReplayListener() {
    };

    default void applied(AppliedEvent event) {
    }

    default void failed(ReplayFailure failure) {
    }

    default void warned(ParserWarning warning) {
    }

    default void batchCompleted(BatchResult result) {
    }
}
