package com.blinkut.catalog.web;

import com.blinkut.catalog.api.ReplayResultResponse;
import com.blinkut.catalog.projection.CatalogReplayService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/catalog")
public class InternalCatalogReplayController {

    private final CatalogReplayService replayService;

    public InternalCatalogReplayController(CatalogReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping("/replay")
    public ResponseEntity<ReplayResultResponse> replay() {
        return ResponseEntity.ok(replayService.replayFromBroker());
    }
}
