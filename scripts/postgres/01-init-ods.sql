-- Dijalankan otomatis oleh container postgres SAAT PERTAMA KALI dibuat
-- (di-mount ke /docker-entrypoint-initdb.d). Postgres lokal = pengganti AlloyDB
-- karena AlloyDB kompatibel dengan PostgreSQL.

-- Dipakai oleh scripts/dummy-table/new-table.sql dan Step 2
CREATE TABLE IF NOT EXISTS hasil_transaksi (
    user_id        VARCHAR(16) PRIMARY KEY,
    total_nominal  BIGINT
);

-- ODS rekening, diisi oleh Step 3 (versi SQL di dalam Java)
CREATE TABLE IF NOT EXISTS ods_account (
    account_no     VARCHAR(32) PRIMARY KEY,
    cif_no         VARCHAR(32),
    product_code   VARCHAR(16),
    balance        NUMERIC(18,2),      -- uang: SELALU NUMERIC/DECIMAL, jangan FLOAT/DOUBLE
    currency       VARCHAR(3),
    status         VARCHAR(16),
    last_txn_ts    TIMESTAMP,
    is_deleted     BOOLEAN NOT NULL DEFAULT FALSE,  -- soft delete
    cdc_op         VARCHAR(16),
    cdc_seq        BIGINT          -- source.lsn dari Debezium (makin besar = makin baru)
);

-- ODS rekening, diisi oleh Step 4 (versi DataStream API).
-- Tabel terpisah supaya hasil Step 3 dan Step 4 bisa dibandingkan.
CREATE TABLE IF NOT EXISTS ods_account_ds (
    account_no     VARCHAR(32) PRIMARY KEY,
    cif_no         VARCHAR(32),
    product_code   VARCHAR(16),
    balance        NUMERIC(18,2),
    currency       VARCHAR(3),
    status         VARCHAR(16),
    last_txn_ts    TIMESTAMP,
    is_deleted     BOOLEAN NOT NULL DEFAULT FALSE,
    cdc_op         VARCHAR(16),
    cdc_seq        BIGINT,         -- source.lsn dari Debezium (makin besar = makin baru)
    ods_updated_at TIMESTAMP NOT NULL DEFAULT now()
);
