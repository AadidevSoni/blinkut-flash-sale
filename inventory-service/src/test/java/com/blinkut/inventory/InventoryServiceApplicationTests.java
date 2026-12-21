package com.blinkut.inventory;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "blinkut.inventory.expiry-poll-ms=600000",
        "blinkut.inventory.outbox-poll-ms=600000",
        "blinkut.eval.setup-enabled=false"
})
@AutoConfigureMockMvc
class InventoryServiceApplicationTests extends AbstractPostgresIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void actuatorHealthIsUp() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void evalSetupEndpointIsNotExposedWhenDisabled() throws Exception {
        mockMvc.perform(post("/api/eval/setup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"store_id":"s1","product_id":"p1","stock":10,"users":2}
                                """))
                .andExpect(status().isNotFound());
    }

    @Test
    void internalEndpointRejectsMissingServiceAuth() throws Exception {
        mockMvc.perform(get("/internal/inventory/s1/p1"))
                .andExpect(status().isUnauthorized());
    }
}
