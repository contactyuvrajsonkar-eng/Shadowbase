package com.internship.testcontainers_postgres_manager.service;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import com.internship.testcontainers_postgres_manager.dto.ReplayAction;
import com.internship.testcontainers_postgres_manager.dto.ReplayRequest;
import com.internship.testcontainers_postgres_manager.dto.ReplayResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatus;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;

/**
 * Proves that the SERVICE really uses the engine chosen by sandbox.replay.mode: in cdc mode the CDC
 * replayer is started and stopped and the simulator is never touched, in simulator mode it is the other way
 * round. No Docker and no Kafka: both engines only record what they are asked to do.
 */
class SandboxServiceReplayEngineTest {

    /** The simulator, but it only records its calls. */
    
    private static final class RecordingSimulator extends SandboxReplayer {
        final List<String> started = new ArrayList<>();
        final List<String> stopped = new ArrayList<>();

        RecordingSimulator() {
            super(1000);
        }

        @Override
        public void start(SandboxRecord record) {
            started.add(record.getSandboxId());
        }

        @Override
        public void stop(String sandboxId) {
            stopped.add(sandboxId);
        }
    }
        @Test
        void serviceUsesCdcEngineInCdcMode() {
        SandboxService service = service("cdc");
        sandbox(SandboxStatus.SEEDED);
        service.controlReplay("sbx-001",new ReplayRequest(ReplayAction.START));
        assertThat(service.getReplayer()).isEqualTo(cdc); // Check exact getter name in SandboxService
        assertEquals(List.of("sbx-001"),cdc.started);
        assertTrue(simulator.started.isEmpty());
    }
    /** The CDC replayer, but it only records its calls (it never talks to Kafka). */
    private static final class RecordingCdcReplayer extends SandboxCdcReplayer {
        final List<String> started = new ArrayList<>();
        final List<String> stopped = new ArrayList<>();

        RecordingCdcReplayer() {
            super("localhost:9092", 10, 1000);
        }

        @Override
        public void start(SandboxRecord record) {
            started.add(record.getSandboxId());
        }

        @Override
        public void stop(String sandboxId) {
            stopped.add(sandboxId);
        }
    }

    private final SandboxRegistry registry = new SandboxRegistry();
    private final RecordingSimulator simulator = new RecordingSimulator();
    private final RecordingCdcReplayer cdc = new RecordingCdcReplayer();
    private final SandboxEventStreamer events = new SandboxEventStreamer();

    @AfterEach
    void cleanUp() {
        simulator.destroy();
        events.destroy();
    }

    private SandboxService service(String mode) {
    return new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(), simulator, cdc, events,
                mode, "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);
    }

    // A container object that claims to run. It never talks to Docker.
    private static PostgreSQLContainer runningContainer() {
        return new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine")) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public void stop() {
            }
        };
    }

    private SandboxRecord sandbox(SandboxStatus status) {
        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(), runningContainer(), status);
        registry.add(record);
        return record;
    }

    @Test
    void cdcMode_startsAndStopsTheCdcReplayer_andNeverTouchesTheSimulator() {
        SandboxService service = service("cdc");
        SandboxRecord record = sandbox(SandboxStatus.SEEDED);

        ReplayResponse started = service.controlReplay("sbx-001", new ReplayRequest(ReplayAction.START));

        assertEquals(ReplayStatus.RUNNING, started.replayStatus());
        assertEquals(SandboxStatus.REPLAYING, record.getStatus());
        assertEquals(List.of("sbx-001"), cdc.started);
        assertTrue(simulator.started.isEmpty());

        ReplayResponse stopped = service.controlReplay("sbx-001", new ReplayRequest(ReplayAction.STOP));

        assertEquals(ReplayStatus.STOPPED, stopped.replayStatus());
        assertEquals(List.of("sbx-001"), cdc.stopped);
        assertTrue(simulator.stopped.isEmpty());
    }

    @Test
    void simulatorMode_isTheDefault_andNeverTouchesTheCdcReplayer() {
        for (String mode : new String[] {"simulator", "", null}) {
            registry.remove("sbx-001");
            simulator.started.clear();
            SandboxService service = service(mode);
            sandbox(SandboxStatus.SEEDED);

            service.controlReplay("sbx-001", new ReplayRequest(ReplayAction.START));

            assertEquals(List.of("sbx-001"), simulator.started);
            assertTrue(cdc.started.isEmpty());
        }
    }

    @Test
    void cdcMode_deletingAReplayingSandboxStopsTheCdcReplayer() {
        SandboxService service = service("cdc");
        sandbox(SandboxStatus.REPLAYING);

        service.deleteSandbox("sbx-001");

        assertEquals(List.of("sbx-001"), cdc.stopped);
        assertTrue(simulator.stopped.isEmpty());
        assertTrue(registry.find("sbx-001").isEmpty());
    }

    @Test
    void unknownMode_failsWhenTheServiceIsCreated() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> service("invalid mode"));

        assertEquals("Unknown replay mode: invalid mode", error.getMessage());
    }
}
