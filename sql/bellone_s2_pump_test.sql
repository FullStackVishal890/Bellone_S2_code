-- ============================================================================
-- Bellone Screen 3 - MySQL Workbench Verification Table
-- Table name: bellone_s2_pump_test
-- ============================================================================
-- Run this script inside MySQL Workbench against your Bellone database
-- (default database name in config.example.json is `bellona_db`).
--
-- Columns match the exact INSERT used by database.py::sync_pump_rows():
--   (pump_id, pump_name, run_status, trip_status, dt, DP_status, actual_status)
--
-- Extra helper columns for easy verification in MySQL Workbench:
--   - id        : auto-increment primary key
--   - synced_at : exact server timestamp when the row arrived in MySQL
--   - UNIQUE KEY uq_pump_dt (pump_id, dt) prevents duplicates at DB level
-- ============================================================================

-- Replace `bellona_db` below if your database name is different:
USE bellona_db;

CREATE TABLE IF NOT EXISTS bellone_s2_pump_test (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    pump_id VARCHAR(100) NOT NULL,
    pump_name VARCHAR(150) NOT NULL,
    run_status TINYINT(1) NOT NULL DEFAULT 0,
    trip_status TINYINT(1) NOT NULL DEFAULT 0,
    dt DATETIME NOT NULL,
    DP_status TINYINT(1) NOT NULL DEFAULT 0,
    actual_status TINYINT(1) NOT NULL DEFAULT 0,
    synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_pump_dt (pump_id, dt),
    KEY idx_dt (dt),
    KEY idx_synced_at (synced_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ----------------------------------------------------------------------------
-- 1. Confirm table structure
-- ----------------------------------------------------------------------------
DESCRIBE bellone_s2_pump_test;

-- ----------------------------------------------------------------------------
-- 2. Check if data is arriving (latest 50 rows)
-- ----------------------------------------------------------------------------
SELECT
    id,
    pump_id,
    pump_name,
    run_status,
    trip_status,
    DP_status,
    actual_status,
    dt AS recorded_at_edge,
    synced_at AS arrived_in_mysql_at,
    TIMESTAMPDIFF(SECOND, dt, synced_at) AS sync_delay_seconds
FROM bellone_s2_pump_test
ORDER BY id DESC
LIMIT 50;

-- ----------------------------------------------------------------------------
-- 3. Quick health summary (total rows & newest timestamp)
-- ----------------------------------------------------------------------------
SELECT
    COUNT(*) AS total_rows,
    MIN(dt) AS first_record_at,
    MAX(dt) AS latest_record_at,
    MAX(synced_at) AS last_arrival_at
FROM bellone_s2_pump_test;

-- ----------------------------------------------------------------------------
-- 4. Duplicate check (should return 0 rows)
-- ----------------------------------------------------------------------------
SELECT pump_id, dt, COUNT(*) AS dup_count
FROM bellone_s2_pump_test
GROUP BY pump_id, dt
HAVING COUNT(*) > 1;

-- ----------------------------------------------------------------------------
-- 5. Optional: inspect existing production Bellone tables
-- ----------------------------------------------------------------------------
-- SHOW TABLES LIKE 'bellona_%';
-- SELECT COUNT(*) AS water_pumps_rows FROM bellona_water_pumps;
-- SELECT COUNT(*) AS diesel_rows FROM bellona_DieselPump_storage;
-- SELECT COUNT(*) AS alert_rows FROM bellona_alerts;

-- ----------------------------------------------------------------------------
-- 6. Optional: clean test rows after verification (DO NOT run on production!)
-- ----------------------------------------------------------------------------
-- DELETE FROM bellone_s2_pump_test WHERE pump_id = 'testPumpVerify';
