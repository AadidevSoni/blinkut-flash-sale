package com.blinkut.catalog.api;

import com.fasterxml.jackson.annotation.JsonProperty;

public record ReplayResultResponse(
        @JsonProperty("previous_generation") long previousGeneration,
        @JsonProperty("new_generation") long newGeneration,
        @JsonProperty("consumer_group") String consumerGroup,
        @JsonProperty("events_processed") long eventsProcessed
) {
}
