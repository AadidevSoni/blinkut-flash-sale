package com.blinkut.inventory.eval;

import com.blinkut.inventory.api.EvalSetupRequest;
import com.blinkut.inventory.api.EvalSetupResponse;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * Evaluator setup endpoint. Enabled ONLY when EVAL_SETUP_ENABLED=true.
 */
@RestController
@ConditionalOnProperty(name = "blinkut.eval.setup-enabled", havingValue = "true")
public class EvalSetupController {

    private final EvalSetupService evalSetupService;

    public EvalSetupController(EvalSetupService evalSetupService) {
        this.evalSetupService = evalSetupService;
    }

    @PostMapping("/api/eval/setup")
    public ResponseEntity<EvalSetupResponse> setup(@Valid @RequestBody EvalSetupRequest request) {
        return ResponseEntity.ok(evalSetupService.setup(request));
    }
}
