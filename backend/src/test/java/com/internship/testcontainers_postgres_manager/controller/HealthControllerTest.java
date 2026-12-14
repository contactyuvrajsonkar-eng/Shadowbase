package com.internship.testcontainers_postgres_manager.controller;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.internship.testcontainers_postgres_manager.config.DockerStartupCheck;
import com.internship.testcontainers_postgres_manager.exception.GlobalExceptionHandler;
import com.internship.testcontainers_postgres_manager.service.SandboxService;

@WebMvcTest(HealthController.class)
@Import(GlobalExceptionHandler.class)
class HealthControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private SandboxService sandboxService;

    @MockitoBean
    private DockerStartupCheck dockerStartupCheck;

    @Test
    void health_returnsCachedDockerStatusAndServiceCapacity() throws Exception {
        when(dockerStartupCheck.isDockerAvailable()).thenReturn(true);
        when(sandboxService.getReplayMode()).thenReturn("simulator");
        when(sandboxService.getActiveSandboxCount()).thenReturn(1);
        when(sandboxService.getMaxSandboxes()).thenReturn(3);

        mockMvc.perform(get("/api/v1/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.dockerAvailable").value(true))
                .andExpect(jsonPath("$.replayMode").value("simulator"))
                .andExpect(jsonPath("$.activeSandboxes").value(1))
                .andExpect(jsonPath("$.maxSandboxes").value(3))
                .andExpect(jsonPath("$.timestamp").isNotEmpty());
    }

    @Test
    void health_withRefreshDockerTrue_queriesLiveDockerCheck() throws Exception {
        when(dockerStartupCheck.refresh()).thenReturn(false);
        when(sandboxService.getReplayMode()).thenReturn("cdc");
        when(sandboxService.getActiveSandboxCount()).thenReturn(0);
        when(sandboxService.getMaxSandboxes()).thenReturn(3);

        mockMvc.perform(get("/api/v1/health?refreshDocker=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.dockerAvailable").value(false))
                .andExpect(jsonPath("$.replayMode").value("cdc"));

        verify(dockerStartupCheck).refresh();
    }
}
