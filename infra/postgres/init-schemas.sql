-- Blinkut PostgreSQL Schema & Role Isolation Initialization
-- Safe to run on a fresh database. Flyway owns all business tables per schema.

CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS checkout;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS notification;
CREATE SCHEMA IF NOT EXISTS ops;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blinkut_inventory') THEN
        CREATE ROLE blinkut_inventory LOGIN PASSWORD 'blinkut_inventory_dev';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blinkut_checkout') THEN
        CREATE ROLE blinkut_checkout LOGIN PASSWORD 'blinkut_checkout_dev';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blinkut_catalog') THEN
        CREATE ROLE blinkut_catalog LOGIN PASSWORD 'blinkut_catalog_dev';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blinkut_notification') THEN
        CREATE ROLE blinkut_notification LOGIN PASSWORD 'blinkut_notification_dev';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'blinkut_ops') THEN
        CREATE ROLE blinkut_ops LOGIN PASSWORD 'blinkut_ops_dev';
    END IF;
END
$$;

-- Restrict default public schema creation and grant least-privilege per-schema ownership
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

REVOKE ALL ON SCHEMA inventory FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA inventory TO blinkut_inventory;
ALTER ROLE blinkut_inventory SET search_path TO inventory;

REVOKE ALL ON SCHEMA checkout FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA checkout TO blinkut_checkout;
ALTER ROLE blinkut_checkout SET search_path TO checkout;

REVOKE ALL ON SCHEMA catalog FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA catalog TO blinkut_catalog;
ALTER ROLE blinkut_catalog SET search_path TO catalog;

REVOKE ALL ON SCHEMA notification FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA notification TO blinkut_notification;
ALTER ROLE blinkut_notification SET search_path TO notification;

REVOKE ALL ON SCHEMA ops FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA ops TO blinkut_ops;
ALTER ROLE blinkut_ops SET search_path TO ops;
