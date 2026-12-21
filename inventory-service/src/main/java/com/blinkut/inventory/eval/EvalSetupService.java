package com.blinkut.inventory.eval;

import com.blinkut.contracts.events.EventTypes;
import com.blinkut.inventory.api.EvalSetupRequest;
import com.blinkut.inventory.api.EvalSetupResponse;
import com.blinkut.inventory.api.InventorySnapshot;
import com.blinkut.inventory.outbox.OutboxWriter;
import com.blinkut.inventory.repository.InventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class EvalSetupService {

    private static final Logger log = LoggerFactory.getLogger(EvalSetupService.class);

    private final InventoryRepository repository;
    private final OutboxWriter outboxWriter;
    private final JwtTokenIssuer jwtTokenIssuer;

    public EvalSetupService(
            InventoryRepository repository,
            OutboxWriter outboxWriter,
            JwtTokenIssuer jwtTokenIssuer
    ) {
        this.repository = repository;
        this.outboxWriter = outboxWriter;
        this.jwtTokenIssuer = jwtTokenIssuer;
    }

    @Transactional
    public EvalSetupResponse setup(EvalSetupRequest request) {
        InventorySnapshot snapshot = repository.resetAndSeedInventory(
                request.storeId(), request.productId(), request.stock());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("store_id", snapshot.storeId());
        payload.put("product_id", snapshot.productId());
        payload.put("available", snapshot.available());
        payload.put("reserved", snapshot.reserved());
        payload.put("sold", snapshot.sold());
        payload.put("total_stock", snapshot.totalStock());

        outboxWriter.recordInventoryEvent(
                EventTypes.INVENTORY_SEEDED,
                snapshot.storeId(),
                snapshot.productId(),
                snapshot.version(),
                payload
        );

        List<EvalSetupResponse.EvalUserCredential> users = new ArrayList<>(request.users());
        for (int i = 1; i <= request.users(); i++) {
            String userId = "eval-user-" + i;
            String token = jwtTokenIssuer.issueToken(userId);
            repository.upsertEvalUser(userId, JwtTokenIssuer.sha256Hex(token));
            users.add(new EvalSetupResponse.EvalUserCredential(userId, token));
        }

        log.info("Eval setup seeded store={} product={} stock={} version={} users={}",
                snapshot.storeId(), snapshot.productId(), snapshot.totalStock(), snapshot.version(), users.size());
        return new EvalSetupResponse(users);
    }
}
