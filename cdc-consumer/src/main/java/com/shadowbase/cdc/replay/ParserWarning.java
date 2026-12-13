package com.shadowbase.cdc.replay;

/**
 * A problem found while reading an event, before any SQL ran. The event is skipped and the replay goes on.
 * The names of the codes are the warning codes of the API contract (GET /sandboxes/{id}/warnings).
 */
public record ParserWarning(CdcRecord record, String table, Code code, String message) {

    public enum Code {
        UNSUPPORTED_OPERATION,
        UNSUPPORTED_TABLE,
        UNREADABLE_EVENT,
        KEY_ID_MISMATCH,
        INVALID_EVENT_DATA
    }

    /** Builds a warning from the text of the exception that the mapper or the JSON reader threw. */
    public static ParserWarning from(CdcRecord record, String table, String errorMessage) {
        String text = errorMessage == null ? "" : errorMessage;
        Code code = classify(text);
        return new ParserWarning(record, table, code, friendlyMessage(code, text));
    }

    static Code classify(String text) {
        if (text.startsWith("Unsupported Debezium operation")) {
            return Code.UNSUPPORTED_OPERATION;
        }
        if (text.startsWith("Unsupported table") || text.startsWith("Unsupported schema")
                || text.startsWith("Unexpected source database")) {
            return Code.UNSUPPORTED_TABLE;
        }
        if (text.startsWith("Kafka key id does not match")) {
            return Code.KEY_ID_MISMATCH;
        }
        if (text.startsWith("Not valid JSON")) {
            return Code.UNREADABLE_EVENT;
        }
        return Code.INVALID_EVENT_DATA;
    }

    private static String friendlyMessage(Code code, String text) {
        if (code == Code.UNSUPPORTED_OPERATION) {
            // "Unsupported Debezium operation: t" becomes "Unsupported CDC operation TRUNCATE"
            int colon = text.lastIndexOf(':');
            String op = (colon >= 0 ? text.substring(colon + 1) : text).trim();
            String name = switch (op.toLowerCase()) {
                case "t" -> "TRUNCATE";
                case "m" -> "MESSAGE";
                default -> op.toUpperCase();
            };
            return "Unsupported CDC operation " + name;
        }
        if (code == Code.INVALID_EVENT_DATA) {
            return "Missing or invalid event data: " + text;
        }
        return text;
    }
}