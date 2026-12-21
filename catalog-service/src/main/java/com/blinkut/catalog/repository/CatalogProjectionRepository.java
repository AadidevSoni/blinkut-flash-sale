package com.blinkut.catalog.repository;

import com.blinkut.catalog.api.StoreProductsResponse;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class CatalogProjectionRepository {

    private static final RowMapper<StoreProductsResponse.ProductView> PRODUCT_MAPPER = (rs, rowNum) ->
            new StoreProductsResponse.ProductView(
                    rs.getString("store_id"),
                    rs.getString("product_id"),
                    rs.getInt("available_estimate"),
                    rs.getInt("reserved_estimate"),
                    rs.getInt("sold_estimate"),
                    rs.getInt("total_stock"),
                    rs.getLong("last_event_version"),
                    rs.getTimestamp("stock_updated_at").toInstant()
            );

    private final JdbcTemplate jdbc;

    public CatalogProjectionRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public long getActiveGeneration() {
        Long gen = jdbc.queryForObject(
                "SELECT active_generation FROM catalog.projection_state WHERE id = 1",
                Long.class
        );
        return gen == null ? 1L : gen;
    }

    public void setActiveGeneration(long generation) {
        jdbc.update(
                "UPDATE catalog.projection_state SET active_generation = ?, updated_at = now() WHERE id = 1",
                generation
        );
    }

    public boolean tryRecordInbox(String consumerGroup, UUID eventId) {
        int inserted = jdbc.update(
                """
                INSERT INTO catalog.consumer_inbox (consumer_group, event_id)
                VALUES (?, ?)
                ON CONFLICT (consumer_group, event_id) DO NOTHING
                """,
                consumerGroup, eventId
        );
        return inserted == 1;
    }

    /**
     * Upserts the product catalog projection only if the incoming aggregate_version
     * is strictly newer than last_event_version, preventing stale/out-of-order overwrites.
     */
    public boolean upsertIfNewer(
            long generation,
            String storeId,
            String productId,
            int available,
            int reserved,
            int sold,
            int totalStock,
            long aggregateVersion,
            String eventType,
            Instant occurredAt
    ) {
        int affected = jdbc.update(
                """
                INSERT INTO catalog.product_catalog_view
                    (generation, store_id, product_id, available_estimate, reserved_estimate,
                     sold_estimate, total_stock, last_event_version, last_event_type, stock_updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (generation, store_id, product_id) DO UPDATE
                SET available_estimate = EXCLUDED.available_estimate,
                    reserved_estimate  = EXCLUDED.reserved_estimate,
                    sold_estimate      = EXCLUDED.sold_estimate,
                    total_stock        = EXCLUDED.total_stock,
                    last_event_version = EXCLUDED.last_event_version,
                    last_event_type    = EXCLUDED.last_event_type,
                    stock_updated_at   = EXCLUDED.stock_updated_at
                WHERE catalog.product_catalog_view.last_event_version < EXCLUDED.last_event_version
                """,
                generation, storeId, productId, available, reserved, sold, totalStock,
                aggregateVersion, eventType, Timestamp.from(occurredAt)
        );
        return affected > 0;
    }

    public List<StoreProductsResponse.ProductView> findStoreProducts(
            String storeId,
            String productIdFilter,
            boolean inStockOnly,
            int page,
            int size
    ) {
        long gen = getActiveGeneration();
        int offset = page * size;
        String filter = productIdFilter == null ? "" : productIdFilter.trim();

        return jdbc.query(
                """
                SELECT store_id, product_id, available_estimate, reserved_estimate,
                       sold_estimate, total_stock, last_event_version, stock_updated_at
                FROM catalog.product_catalog_view
                WHERE generation = ?
                  AND store_id = ?
                  AND (? = '' OR product_id ILIKE '%' || ? || '%')
                  AND (? = false OR available_estimate > 0)
                ORDER BY product_id ASC
                LIMIT ? OFFSET ?
                """,
                PRODUCT_MAPPER,
                gen, storeId, filter, filter, inStockOnly, size, offset
        );
    }

    public long countStoreProducts(String storeId, String productIdFilter, boolean inStockOnly) {
        long gen = getActiveGeneration();
        String filter = productIdFilter == null ? "" : productIdFilter.trim();
        Long count = jdbc.queryForObject(
                """
                SELECT count(*)
                FROM catalog.product_catalog_view
                WHERE generation = ?
                  AND store_id = ?
                  AND (? = '' OR product_id ILIKE '%' || ? || '%')
                  AND (? = false OR available_estimate > 0)
                """,
                Long.class,
                gen, storeId, filter, filter, inStockOnly
        );
        return count == null ? 0L : count;
    }

    public void deleteGeneration(long generation) {
        jdbc.update("DELETE FROM catalog.product_catalog_view WHERE generation = ?", generation);
    }

    public void recordPoisonEvent(
            String topic,
            String partitionKey,
            String rawPayload,
            String errorMessage,
            String correlationId
    ) {
        jdbc.update(
                """
                INSERT INTO catalog.poison_events (topic, partition_key, raw_payload, error_message, correlation_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                topic, partitionKey, rawPayload, errorMessage, correlationId
        );
    }
}
