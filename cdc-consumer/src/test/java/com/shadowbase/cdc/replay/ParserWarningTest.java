package com.shadowbase.cdc.replay;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ParserWarningTest {

    @Test
    void from_unsupportedOperationTruncate_mapsToTruncate() {
        ParserWarning warning = ParserWarning.from(
                null,
                "public.orders",
                "Unsupported Debezium operation: t"
        );

        assertNull(warning.record());
        assertEquals("public.orders", warning.table());
        assertEquals(ParserWarning.Code.UNSUPPORTED_OPERATION, warning.code());
        assertEquals("Unsupported CDC operation TRUNCATE", warning.message());
    }

    @Test
    void from_unsupportedOperationMessage_mapsToMessage() {
        ParserWarning warning = ParserWarning.from(
                null,
                "public.events",
                "Unsupported Debezium operation: m"
        );

        assertEquals(ParserWarning.Code.UNSUPPORTED_OPERATION, warning.code());
        assertEquals("Unsupported CDC operation MESSAGE", warning.message());
    }

    @Test
    void from_unsupportedOperationCustomCode_uppercasesOperation() {
        ParserWarning warning = ParserWarning.from(
                null,
                "public.users",
                "Unsupported Debezium operation: x"
        );

        assertEquals(ParserWarning.Code.UNSUPPORTED_OPERATION, warning.code());
        assertEquals("Unsupported CDC operation X", warning.message());
    }

    @Test
    void from_unsupportedTableVariants_classifiesAsUnsupportedTable() {
        ParserWarning byTable = ParserWarning.from(null, "audit.log", "Unsupported table: audit.log");
        ParserWarning bySchema = ParserWarning.from(null, "legacy.items", "Unsupported schema: legacy");
        ParserWarning byDb = ParserWarning.from(null, "analytics.clicks", "Unexpected source database: analytics");

        assertEquals(ParserWarning.Code.UNSUPPORTED_TABLE, byTable.code());
        assertEquals("Unsupported table: audit.log", byTable.message());

        assertEquals(ParserWarning.Code.UNSUPPORTED_TABLE, bySchema.code());
        assertEquals("Unsupported schema: legacy", bySchema.message());

        assertEquals(ParserWarning.Code.UNSUPPORTED_TABLE, byDb.code());
        assertEquals("Unexpected source database: analytics", byDb.message());
    }

    @Test
    void from_keyIdMismatch_classifiesAsKeyIdMismatch() {
        ParserWarning warning = ParserWarning.from(
                null,
                "public.accounts",
                "Kafka key id does not match expected schema id"
        );

        assertEquals(ParserWarning.Code.KEY_ID_MISMATCH, warning.code());
        assertEquals("Kafka key id does not match expected schema id", warning.message());
    }

    @Test
    void from_notValidJson_classifiesAsUnreadableEvent() {
        ParserWarning warning = ParserWarning.from(
                null,
                "public.payments",
                "Not valid JSON payload"
        );

        assertEquals(ParserWarning.Code.UNREADABLE_EVENT, warning.code());
        assertEquals("Not valid JSON payload", warning.message());
    }

    @Test
    void from_unknownOrNullErrorMessage_classifiesAsInvalidEventData() {
        ParserWarning unknown = ParserWarning.from(null, "public.shipments", "Missing payload field");
        ParserWarning nullMsg = ParserWarning.from(null, "public.shipments", null);

        assertEquals(ParserWarning.Code.INVALID_EVENT_DATA, unknown.code());
        assertEquals("Missing or invalid event data: Missing payload field", unknown.message());

        assertEquals(ParserWarning.Code.INVALID_EVENT_DATA, nullMsg.code());
        assertEquals("Missing or invalid event data: ", nullMsg.message());
    }
}