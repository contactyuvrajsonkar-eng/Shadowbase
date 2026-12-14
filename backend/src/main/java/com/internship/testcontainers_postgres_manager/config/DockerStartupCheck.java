package com.internship.testcontainers_postgres_manager.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.testcontainers.DockerClientFactory;

/** Checks and logs whether Testcontainers can reach Docker at startup. */
@Component
public class DockerStartupCheck {

    private static final Logger log = LoggerFactory.getLogger(DockerStartupCheck.class);

    private volatile boolean dockerAvailable;

    @EventListener(ApplicationReadyEvent.class)
    public void checkDocker() {
        refresh();
        if (dockerAvailable) {
            log.info("Docker is reachable for Testcontainers.");
        } else {
            log.warn("Docker is NOT reachable for Testcontainers. Creating a sandbox will fail with 500.");
        }
    }

    public boolean isDockerAvailable() {
        return dockerAvailable;
    }

    public boolean refresh() {
        try {
            dockerAvailable = DockerClientFactory.instance().isDockerAvailable();
        } catch (RuntimeException e) {
            dockerAvailable = false;
            log.warn("Docker check failed: {}", e.getMessage());
        }
        return dockerAvailable;
    }
}
