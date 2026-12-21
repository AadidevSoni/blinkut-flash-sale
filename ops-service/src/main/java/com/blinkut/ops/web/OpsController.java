package com.blinkut.ops.web;

import com.blinkut.ops.api.OpsDtos;
import com.blinkut.ops.service.AiOpsService;
import com.blinkut.ops.service.OpsQueryService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/ops")
public class OpsController {

    private final OpsQueryService opsQueryService;
    private final AiOpsService aiOpsService;

    public OpsController(OpsQueryService opsQueryService, AiOpsService aiOpsService) {
        this.opsQueryService = opsQueryService;
        this.aiOpsService = aiOpsService;
    }

    @GetMapping("/health-summary")
    public ResponseEntity<OpsDtos.HealthSummaryResponse> healthSummary() {
        return ResponseEntity.ok(opsQueryService.healthSummary());
    }

    @GetMapping("/metrics")
    public ResponseEntity<OpsDtos.MetricsSnapshotResponse> metrics(
            @RequestParam(value = "minutes", defaultValue = "5") int minutes
    ) {
        return ResponseEntity.ok(opsQueryService.metricsSnapshot(minutes));
    }

    @GetMapping("/logs")
    public ResponseEntity<OpsDtos.LogsResponse> logs(
            @RequestParam(value = "service", required = false) String service,
            @RequestParam(value = "minutes", defaultValue = "15") int minutes,
            @RequestParam(value = "limit", defaultValue = "50") int limit
    ) {
        return ResponseEntity.ok(opsQueryService.logsSummary(service, minutes, limit));
    }

    @GetMapping("/flash-sale-status")
    public ResponseEntity<Map<String, Object>> flashSaleStatus(
            @RequestParam(value = "minutes", defaultValue = "5") int minutes
    ) {
        return ResponseEntity.ok(opsQueryService.flashSaleStatus(minutes));
    }

    @PostMapping("/ask")
    public ResponseEntity<OpsDtos.AskResponse> ask(@Valid @RequestBody OpsDtos.AskRequest request) {
        return ResponseEntity.ok(aiOpsService.ask(request.question(), request.minutes()));
    }
}
