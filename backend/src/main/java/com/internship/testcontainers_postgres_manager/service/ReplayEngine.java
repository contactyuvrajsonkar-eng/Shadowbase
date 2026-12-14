package com.internship.testcontainers_postgres_manager.service;

/**
 * Starts and stops the replay of a sandbox. There are two implementations: the simulator
 * (SandboxReplayer) and the real CDC replay (SandboxCdcReplayer). SandboxService chooses one
 * from the setting sandbox.replay.mode.
 */
public interface ReplayEngine {

    boolean isRunning(String sandboxId);

    void start(SandboxRecord record);

    void stop(String sandboxId);

    /** Best-effort cleanup of engine-specific resources when a sandbox is deleted. */
    default void cleanup(SandboxRecord record) {
    }
}
