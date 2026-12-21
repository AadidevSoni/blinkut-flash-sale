package com.blinkut.inventory.repository;

import com.blinkut.inventory.api.InventorySnapshot;
import com.blinkut.inventory.api.ReservationStatusResponse;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Authoritative PostgreSQL JDBC repository for inventory and reservations.
 * All stock mutations use single-statement atomic conditional UPDATEs.
 */
@Repository
public class InventoryRepository {

    private final JdbcTemplate jdbc;

    public InventoryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<InventorySnapshot> findInventory(String storeId, String productId) {
        List<InventorySnapshot> rows = jdbc.query(
                """
                SELECT store_id, product_id, total_stock, available, reserved, sold, version
                FROM inventory.inventory
                WHERE store_id = ? AND product_id = ?
                """,
                (rs, rowNum) -> new InventorySnapshot(
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("total_stock"),
                        rs.getInt("available"),
                        rs.getInt("reserved"),
                        rs.getInt("sold"),
                        rs.getLong("version")
                ),
                storeId, productId
        );
        return rows.stream().findFirst();
    }

    /**
     * Atomically decrements available and increments reserved if available >= qty.
     * Returns empty if insufficient stock or SKU does not exist.
     */
    public Optional<InventorySnapshot> tryReserveStock(String storeId, String productId, int qty) {
        List<InventorySnapshot> rows = jdbc.query(
                """
                UPDATE inventory.inventory
                SET available = available - ?,
                    reserved  = reserved + ?,
                    version   = version + 1,
                    updated_at = now()
                WHERE store_id = ?
                  AND product_id = ?
                  AND available >= ?
                RETURNING store_id, product_id, total_stock, available, reserved, sold, version
                """,
                (rs, rowNum) -> new InventorySnapshot(
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("total_stock"),
                        rs.getInt("available"),
                        rs.getInt("reserved"),
                        rs.getInt("sold"),
                        rs.getLong("version")
                ),
                qty, qty, storeId, productId, qty
        );
        return rows.stream().findFirst();
    }

    public void insertReservation(
            UUID reservationId,
            String storeId,
            String productId,
            String userId,
            int qty,
            Instant expiresAt
    ) {
        jdbc.update(
                """
                INSERT INTO inventory.reservations
                    (reservation_id, store_id, product_id, user_id, qty, status, expires_at)
                VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?)
                """,
                reservationId, storeId, productId, userId, qty, Timestamp.from(expiresAt)
        );
    }

    public Optional<ReservationStatusResponse> findReservation(UUID reservationId) {
        List<ReservationStatusResponse> rows = jdbc.query(
                """
                SELECT reservation_id, store_id, product_id, qty, status, expires_at
                FROM inventory.reservations
                WHERE reservation_id = ?
                """,
                (rs, rowNum) -> new ReservationStatusResponse(
                        UUID.fromString(rs.getString("reservation_id")),
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("qty"),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant()
                ),
                reservationId
        );
        return rows.stream().findFirst();
    }

    /**
     * Mutually exclusive confirmation transition: only succeeds if status = 'ACTIVE' and not expired.
     */
    public Optional<ReservationStatusResponse> tryTransitionToConfirmed(UUID reservationId) {
        List<ReservationStatusResponse> rows = jdbc.query(
                """
                UPDATE inventory.reservations
                SET status = 'CONFIRMED',
                    updated_at = now()
                WHERE reservation_id = ?
                  AND status = 'ACTIVE'
                  AND expires_at > now()
                RETURNING reservation_id, store_id, product_id, qty, status, expires_at
                """,
                (rs, rowNum) -> new ReservationStatusResponse(
                        UUID.fromString(rs.getString("reservation_id")),
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("qty"),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant()
                ),
                reservationId
        );
        return rows.stream().findFirst();
    }

    /**
     * Moves reserved stock to sold atomically upon reservation confirmation.
     */
    public InventorySnapshot confirmStock(String storeId, String productId, int qty) {
        List<InventorySnapshot> rows = jdbc.query(
                """
                UPDATE inventory.inventory
                SET reserved = reserved - ?,
                    sold     = sold + ?,
                    version  = version + 1,
                    updated_at = now()
                WHERE store_id = ?
                  AND product_id = ?
                  AND reserved >= ?
                RETURNING store_id, product_id, total_stock, available, reserved, sold, version
                """,
                (rs, rowNum) -> new InventorySnapshot(
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("total_stock"),
                        rs.getInt("available"),
                        rs.getInt("reserved"),
                        rs.getInt("sold"),
                        rs.getLong("version")
                ),
                qty, qty, storeId, productId, qty
        );
        if (rows.isEmpty()) {
            throw new IllegalStateException("Invariant violation: reserved stock missing for " + storeId + ":" + productId);
        }
        return rows.getFirst();
    }

    /**
     * Conditional release transition: only succeeds if status = 'ACTIVE'.
     */
    public Optional<ReservationStatusResponse> tryTransitionToReleased(UUID reservationId) {
        List<ReservationStatusResponse> rows = jdbc.query(
                """
                UPDATE inventory.reservations
                SET status = 'RELEASED',
                    updated_at = now()
                WHERE reservation_id = ?
                  AND status = 'ACTIVE'
                RETURNING reservation_id, store_id, product_id, qty, status, expires_at
                """,
                (rs, rowNum) -> new ReservationStatusResponse(
                        UUID.fromString(rs.getString("reservation_id")),
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("qty"),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant()
                ),
                reservationId
        );
        return rows.stream().findFirst();
    }

    /**
     * Mutually exclusive expiry transition: only succeeds if status = 'ACTIVE' and expires_at <= now().
     */
    public Optional<ReservationStatusResponse> tryTransitionToExpired(UUID reservationId) {
        List<ReservationStatusResponse> rows = jdbc.query(
                """
                UPDATE inventory.reservations
                SET status = 'EXPIRED',
                    updated_at = now()
                WHERE reservation_id = ?
                  AND status = 'ACTIVE'
                  AND expires_at <= now()
                RETURNING reservation_id, store_id, product_id, qty, status, expires_at
                """,
                (rs, rowNum) -> new ReservationStatusResponse(
                        UUID.fromString(rs.getString("reservation_id")),
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("qty"),
                        rs.getString("status"),
                        rs.getTimestamp("expires_at").toInstant()
                ),
                reservationId
        );
        return rows.stream().findFirst();
    }

    /**
     * Restores reserved stock back to available on release or expiry.
     */
    public InventorySnapshot releaseStock(String storeId, String productId, int qty) {
        List<InventorySnapshot> rows = jdbc.query(
                """
                UPDATE inventory.inventory
                SET reserved  = reserved - ?,
                    available = available + ?,
                    version   = version + 1,
                    updated_at = now()
                WHERE store_id = ?
                  AND product_id = ?
                  AND reserved >= ?
                RETURNING store_id, product_id, total_stock, available, reserved, sold, version
                """,
                (rs, rowNum) -> new InventorySnapshot(
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("total_stock"),
                        rs.getInt("available"),
                        rs.getInt("reserved"),
                        rs.getInt("sold"),
                        rs.getLong("version")
                ),
                qty, qty, storeId, productId, qty
        );
        if (rows.isEmpty()) {
            throw new IllegalStateException("Invariant violation: reserved stock missing for " + storeId + ":" + productId);
        }
        return rows.getFirst();
    }

    public List<UUID> findDueReservationIds(int limit) {
        return jdbc.query(
                """
                SELECT reservation_id
                FROM inventory.reservations
                WHERE status = 'ACTIVE'
                  AND expires_at <= now()
                ORDER BY expires_at ASC
                LIMIT ?
                """,
                (rs, rowNum) -> UUID.fromString(rs.getString("reservation_id")),
                limit
        );
    }

    /**
     * Deterministic reset/seed for evaluation setup. Clears existing reservations for the SKU
     * and upserts inventory while advancing version monotonically to preserve outbox uniqueness.
     */
    public InventorySnapshot resetAndSeedInventory(String storeId, String productId, int stock) {
        jdbc.update(
                "DELETE FROM inventory.reservations WHERE store_id = ? AND product_id = ?",
                storeId, productId
        );
        List<InventorySnapshot> rows = jdbc.query(
                """
                INSERT INTO inventory.inventory
                    (store_id, product_id, total_stock, available, reserved, sold, version, updated_at)
                VALUES (?, ?, ?, ?, 0, 0, 1, now())
                ON CONFLICT (store_id, product_id) DO UPDATE
                SET total_stock = EXCLUDED.total_stock,
                    available   = EXCLUDED.available,
                    reserved    = 0,
                    sold        = 0,
                    version     = inventory.inventory.version + 1,
                    updated_at  = now()
                RETURNING store_id, product_id, total_stock, available, reserved, sold, version
                """,
                (rs, rowNum) -> new InventorySnapshot(
                        rs.getString("store_id"),
                        rs.getString("product_id"),
                        rs.getInt("total_stock"),
                        rs.getInt("available"),
                        rs.getInt("reserved"),
                        rs.getInt("sold"),
                        rs.getLong("version")
                ),
                storeId, productId, stock, stock
        );
        return rows.getFirst();
    }

    public void upsertEvalUser(String userId, String tokenHash) {
        jdbc.update(
                """
                INSERT INTO inventory.eval_test_users (user_id, token_hash, created_at)
                VALUES (?, ?, now())
                ON CONFLICT (user_id) DO UPDATE
                SET token_hash = EXCLUDED.token_hash,
                    created_at = now()
                """,
                userId, tokenHash
        );
    }
}
