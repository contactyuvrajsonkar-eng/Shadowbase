package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

/** Plain unit test: how SandboxService chooses the replay engine from sandbox.replay.mode. */
class SandboxServiceReplayModeTest {

    private static final class FakeEngine implements ReplayEngine {
        @Override
        public boolean isRunning(String sandboxId) {
            return false;
        }

        @Override
        public void start(SandboxRecord record) {
        }

        @Override
        public void stop(String sandboxId) {
        }
    }

    private final FakeEngine simulator = new FakeEngine();
    private final FakeEngine cdc = new FakeEngine();
    private int cdcAsked;

    private ReplayEngine choose(String mode) {
        return SandboxService.chooseReplayEngine(mode, simulator, () -> {
            cdcAsked++;
            return cdc;
        });
    }

    @Test
    void simulatorIsTheDefault_andTheCdcReplayerIsNotEvenAskedFor() {
        assertSame(simulator, choose(null));
        assertSame(simulator, choose("simulator"));
        assertSame(simulator, choose("SIMULATOR"));
        assertSame(simulator, choose("  "));
        assertEquals(0, cdcAsked);
    }

    @Test
    void cdcModeUsesTheCdcReplayer() {
        assertSame(cdc, choose("cdc"));
        assertSame(cdc, choose(" CDC "));
    }

    @Test
    void debeziumIsAnotherNameForCdc() {
        assertSame(cdc, choose("debezium"));
        assertSame(cdc, choose("DEBEZIUM"));
    }

    @Test
    void unknownModeIsRejectedWithAClearMessage() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> choose("kafka"));

        assertEquals("Unknown replay mode: kafka", error.getMessage());
    }
}