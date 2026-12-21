package com.blinkut.inventory;

import com.blinkut.contracts.correlation.CorrelationConstants;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "blinkut.inventory.expiry-poll-ms=600000",
        "blinkut.inventory.outbox-poll-ms=600000",
        "blinkut.eval.setup-enabled=true",
        "blinkut.auth.service-token=test-service-secret"
})
@AutoConfigureMockMvc
class EvalSetupIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void evalSetupSeedsDeterministicallyAndIssuesTokens() throws Exception {
        mockMvc.perform(post("/api/eval/setup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"store_id":"store-eval","product_id":"sku-1","stock":50,"users":3}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.users.length()").value(3))
                .andExpect(jsonPath("$.users[0].id").value("eval-user-1"))
                .andExpect(jsonPath("$.users[0].token").isNotEmpty());

        // Verify authoritative stock via internal endpoint with valid service auth
        mockMvc.perform(get("/internal/inventory/store-eval/sku-1")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "test-service-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_stock").value(50))
                .andExpect(jsonPath("$.available").value(50))
                .andExpect(jsonPath("$.reserved").value(0))
                .andExpect(jsonPath("$.sold").value(0));

        // Reserve 10 via public contract
        mockMvc.perform(post("/api/cart/reserve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"store_id":"store-eval","product_id":"sku-1","qty":10}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reservation_id").isNotEmpty());

        // Repeat eval setup deterministically resets stock back to 25
        mockMvc.perform(post("/api/eval/setup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"store_id":"store-eval","product_id":"sku-1","stock":25,"users":2}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.users.length()").value(2));

        mockMvc.perform(get("/internal/inventory/store-eval/sku-1")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "test-service-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_stock").value(25))
                .andExpect(jsonPath("$.available").value(25))
                .andExpect(jsonPath("$.reserved").value(0));
        // Verify InventorySeeded event was recorded in transactional outbox
        Integer seededCount = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM inventory.outbox_events WHERE aggregate_id = 'store-eval:sku-1' AND event_type = 'InventorySeeded'",
                Integer.class);
        assertEquals(2, seededCount, "Both initial and repeated eval/setup calls must emit InventorySeeded with monotonic versions");
    }
}
