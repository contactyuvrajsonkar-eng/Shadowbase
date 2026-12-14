package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

/** Plain unit test of the sandbox.replay.mode setting. */
class SandboxReplayerModeTest {

    @Test
    void simulatorIsTheDefaultAndNeedsNoCdcReplayer() {
        SandboxReplayer replayer = new SandboxReplayer(1000);

        assertEquals(false, replayer.isRunning("sbx-001"));
        replayer.destroy();
    }

    @Test
    void unknownModeIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new SandboxReplayer(1000, "kafka", null));
    }

    @Test
    void cdcModeWithoutACdcReplayerIsRejected() {
        assertThrows(IllegalStateException.class, () -> new SandboxReplayer(1000, "cdc", null));
    }
}
