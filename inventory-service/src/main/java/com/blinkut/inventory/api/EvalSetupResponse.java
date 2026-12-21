package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

public record EvalSetupResponse(
        @JsonProperty("users") List<EvalUserCredential> users
) {
    public record EvalUserCredential(
            @JsonProperty("id") String id,
            @JsonProperty("token") String token
    ) {
    }
}
