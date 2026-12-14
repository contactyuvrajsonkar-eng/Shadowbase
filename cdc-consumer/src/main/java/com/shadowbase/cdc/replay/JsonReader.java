package com.shadowbase.cdc.replay;

import java.util.Map;

/** Turns JSON text into a Map. An interface, so the replayer does not depend on one JSON library. */
@FunctionalInterface
public interface JsonReader {

    /** @throws IllegalArgumentException if the text is not a JSON object */
    Map<String, Object> read(String json);
}
