package com.internship.testcontainers_postgres_manager.controller;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.internship.testcontainers_postgres_manager.config.DockerStartupCheck;
import com.internship.testcontainers_postgres_manager.dto.HealthResponse;
import com.internship.testcontainers_postgres_manager.service.SandboxService;

/**
 * Lightweight backend readiness and diagnostics endpoint.
 */
@RestController
@RequestMapping("/api/v1/health")
public class HealthController {

    private final SandboxService sandboxService;
    private final DockerStartupCheck dockerStartupCheck;

    public HealthController(SandboxService sandboxService, DockerStartupCheck dockerStartupCheck) {
        this.sandboxService = sandboxService;
        this.dockerStartupCheck = dockerStartupCheck;
    }

    @GetMapping
    public HealthResponse health(@RequestParam(name = "refreshDocker", defaultValue = "false") boolean refreshDocker) {
        boolean dockerUp = refreshDocker
                ? dockerStartupCheck.refresh()
                : dockerStartupCheck.isDockerAvailable();
        return new HealthResponse(
                "UP",
                dockerUp,
                sandboxService.getReplayMode(),
                sandboxService.getActiveSandboxCount(),
                sandboxService.getMaxSandboxes(),
                Instant.now().truncatedTo(ChronoUnit.SECONDS));
    }
}
