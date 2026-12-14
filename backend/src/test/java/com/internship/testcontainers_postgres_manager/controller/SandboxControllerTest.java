package com.internship.testcontainers_postgres_manager.controller;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.internship.testcontainers_postgres_manager.dto.MetricsResponse;
import com.internship.testcontainers_postgres_manager.dto.MigrationResponse;
import com.internship.testcontainers_postgres_manager.dto.MigrationWarning;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningItem;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningsResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayAction;
import com.internship.testcontainers_postgres_manager.dto.ReplayRequest;
import com.internship.testcontainers_postgres_manager.dto.ReplayResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatsResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatus;
import com.internship.testcontainers_postgres_manager.dto.SandboxResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.dto.SeedResponse;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorItem;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorsResponse;
import com.internship.testcontainers_postgres_manager.exception.ApiException;
import com.internship.testcontainers_postgres_manager.exception.GlobalExceptionHandler;
import com.internship.testcontainers_postgres_manager.service.SandboxService;

@WebMvcTest(SandboxController.class)
@Import(GlobalExceptionHandler.class)
class SandboxControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private SandboxService sandboxService;

    @Test
    void createSandbox_returns201() throws Exception {
        Instant createdAt = Instant.parse("2026-12-01T10:00:00Z");
        when(sandboxService.createSandbox(any()))
                .thenReturn(new SandboxResponse("sbx-001", "orders-check", SandboxStatus.CREATED, createdAt));

        mockMvc.perform(post("/api/v1/sandboxes")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders-check\",\"sourceDatabase\":\"shadowbase_prod\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.sandboxId").value("sbx-001"))
                .andExpect(jsonPath("$.name").value("orders-check"))
                .andExpect(jsonPath("$.status").value("CREATED"))
                .andExpect(jsonPath("$.createdAt").value("2026-12-01T10:00:00Z"));
    }

    @Test
    void createSandbox_blankName_returns400ValidationError() throws Exception {
        mockMvc.perform(post("/api/v1/sandboxes")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\" \",\"sourceDatabase\":\"shadowbase_prod\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value(containsString("name must not be blank")))
                .andExpect(jsonPath("$.path").value("/api/v1/sandboxes"));
    }

    @Test
    void createSandbox_limitReached_returns409() throws Exception {
        when(sandboxService.createSandbox(any()))
                .thenThrow(new ApiException(HttpStatus.CONFLICT, "SANDBOX_LIMIT_REACHED",
                        "Maximum of 3 sandboxes already running"));

        mockMvc.perform(post("/api/v1/sandboxes")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders-check\",\"sourceDatabase\":\"shadowbase_prod\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("SANDBOX_LIMIT_REACHED"));
    }

    @Test
    void getSandbox_notFound_returns404() throws Exception {
        when(sandboxService.getSandbox("sbx-999"))
                .thenThrow(new ApiException(HttpStatus.NOT_FOUND, "SANDBOX_NOT_FOUND", "Sandbox not found"));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.code").value("SANDBOX_NOT_FOUND"))
                .andExpect(jsonPath("$.path").value("/api/v1/sandboxes/sbx-999"));
    }

    @Test
    void seedSandbox_returns200AndRejectsInvalidMode() throws Exception {
        when(sandboxService.seedSandbox(eq("sbx-001"), any()))
                .thenReturn(new SeedResponse("sbx-001", SandboxStatus.SEEDED, Map.of("customers", 2, "orders", 2)));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/seed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"snapshot\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SEEDED"))
                .andExpect(jsonPath("$.rowCounts.customers").value(2));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/seed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"full\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }

    @Test
    void applyMigration_returns200AndMaps422OnSqlFailure() throws Exception {
        Instant appliedAt = Instant.parse("2026-12-01T10:05:00Z");
        when(sandboxService.applyMigration(eq("sbx-001"), any()))
                .thenReturn(new MigrationResponse("mig-001", "sbx-001", "APPLIED", appliedAt,
                        List.of(new MigrationWarning("HEAVILY_QUERIED_COLUMN_DROPPED", "orders",
                                "status", 12, 5, "Column 'status' heavily used"))));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/migrations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"script\":\"ALTER TABLE public.orders DROP COLUMN status;\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.migrationId").value("mig-001"))
                .andExpect(jsonPath("$.warnings[0].code").value("HEAVILY_QUERIED_COLUMN_DROPPED"));

        when(sandboxService.applyMigration(eq("sbx-001"), any()))
                .thenThrow(new ApiException(HttpStatus.valueOf(422), "MIGRATION_FAILED",
                        "Migration failed: syntax error"));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/migrations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"script\":\"BAD SQL\"}"))
                .andExpect(status().is(422))
                .andExpect(jsonPath("$.code").value("MIGRATION_FAILED"));
    }

    @Test
    void controlReplay_validatesActionEnumAndHandlesReplayStates() throws Exception {
        when(sandboxService.controlReplay("sbx-001", new ReplayRequest(ReplayAction.START)))
                .thenReturn(new ReplayResponse("sbx-001", ReplayStatus.RUNNING));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"START\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.replayStatus").value("RUNNING"));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"PAUSE\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value(containsString("START, STOP")));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value(containsString("action must be START or STOP")));

        mockMvc.perform(post("/api/v1/sandboxes/sbx-001/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{invalid-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }

    @Test
    void getMetricsAndErrors_returnTelemetryJsonAndValidateLimitType() throws Exception {
        Instant ts = Instant.parse("2026-12-01T10:10:00Z");
        when(sandboxService.getMetrics("sbx-001"))
                .thenReturn(new MetricsResponse("sbx-001", 24, 2, 8.33, 140, ts));
        when(sandboxService.getErrors("sbx-001", 50))
                .thenReturn(new SqlErrorsResponse("sbx-001", List.of(
                        new SqlErrorItem("evt-001", "UPDATE", "orders", "Column missing", "42703", ts))));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.queriesReplayed").value(24))
                .andExpect(jsonPath("$.errorRatePercent").value(8.33));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/errors"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].eventId").value("evt-001"));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/errors?limit=abc"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid value for parameter 'limit'"));
    }

    @Test
    void getWarnings_returnsItemsAndValidatesLimit() throws Exception {
        Instant ts = Instant.parse("2026-12-01T10:10:00Z");
        when(sandboxService.getWarnings("sbx-001", 50))
                .thenReturn(new ParserWarningsResponse("sbx-001", List.of(
                        new ParserWarningItem("wrn-001", "UNSUPPORTED_OPERATION", "orders",
                                "shadowbase.public.orders", 0, 12L,
                                "Unsupported CDC operation TRUNCATE", ts))));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/warnings"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sandboxId").value("sbx-001"))
                .andExpect(jsonPath("$.items[0].warningId").value("wrn-001"))
                .andExpect(jsonPath("$.items[0].code").value("UNSUPPORTED_OPERATION"))
                .andExpect(jsonPath("$.items[0].offset").value(12));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/warnings?limit=notanint"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));

        when(sandboxService.getWarnings("sbx-001", 0))
                .thenThrow(new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR",
                        "limit must be between 1 and 500"));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/warnings?limit=0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("limit must be between 1 and 500"));
    }

    @Test
    void getStats_returnsReplayStatsJson() throws Exception {
        Instant startedAt = Instant.parse("2026-12-01T10:01:00Z");
        Instant updatedAt = Instant.parse("2026-12-01T10:10:00Z");
        when(sandboxService.getStats("sbx-001"))
                .thenReturn(new ReplayStatsResponse("sbx-001", SandboxStatus.REPLAYING,
                        25, 22, 2, 1, 1, 0, 8.33, 140, startedAt, updatedAt));

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sandboxId").value("sbx-001"))
                .andExpect(jsonPath("$.status").value("REPLAYING"))
                .andExpect(jsonPath("$.totalProcessed").value(25))
                .andExpect(jsonPath("$.appliedCount").value(22))
                .andExpect(jsonPath("$.failedCount").value(2))
                .andExpect(jsonPath("$.warnedCount").value(1))
                .andExpect(jsonPath("$.ignoredCount").value(1))
                .andExpect(jsonPath("$.waitingCount").value(0));
    }

    @Test
    void streamEvents_andDeleteSandbox_andUnexpectedError() throws Exception {
        SseEmitter emitter = new SseEmitter(1000L);
        when(sandboxService.openEventStream("sbx-001")).thenReturn(emitter);

        mockMvc.perform(get("/api/v1/sandboxes/sbx-001/events")
                        .accept(MediaType.TEXT_EVENT_STREAM))
                .andExpect(request().asyncStarted());
        emitter.complete();

        doNothing().when(sandboxService).deleteSandbox("sbx-001");
        mockMvc.perform(delete("/api/v1/sandboxes/sbx-001"))
                .andExpect(status().isNoContent());
        verify(sandboxService).deleteSandbox("sbx-001");

        when(sandboxService.getStats("sbx-boom")).thenThrow(new RuntimeException("secret internal stack"));
        mockMvc.perform(get("/api/v1/sandboxes/sbx-boom/stats"))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.message").value("An unexpected error occurred"));
    }
}
