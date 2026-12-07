-- Database SUMBER tiruan: berperan sebagai core banking (SIBS).
-- Dijalankan otomatis saat container sibs-db pertama kali dibuat.

CREATE TABLE accounts (
    account_no    VARCHAR(32) PRIMARY KEY,
    cif_no        VARCHAR(32)   NOT NULL,
    product_code  VARCHAR(16)   NOT NULL,
    balance       NUMERIC(18,2) NOT NULL,
    currency      VARCHAR(3)    NOT NULL DEFAULT 'IDR',
    status        VARCHAR(16)   NOT NULL DEFAULT 'ACTIVE',
    last_txn_ts   TIMESTAMP(3)  NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL: saat UPDATE/DELETE, Postgres mencatat SELURUH isi baris lama
-- (bukan cuma primary key). Debezium jadi bisa mengirim "before" yang lengkap.
ALTER TABLE accounts REPLICA IDENTITY FULL;

-- Data awal. Akan dikirim Debezium sebagai "snapshot" (op = 'r') saat connector pertama kali jalan.
INSERT INTO accounts (account_no, cif_no, product_code, balance, last_txn_ts) VALUES
    ('1001', 'C0001', 'SAV',  1500000.00, '2026-11-28 09:00:00'),
    ('1002', 'C0002', 'SAV',   250000.00, '2026-11-28 09:01:00'),
    ('1003', 'C0003', 'CUR', 10000000.00, '2026-11-28 09:02:00');

-- Simulator transaksi: setor/tarik acak pada rekening acak, 1 transaksi per COMMIT.
-- Cara pakai (dari PowerShell):
--   docker exec sibs-db psql -U sibs -d sibs -c "CALL simulate_transactions(30, 1);"
--   artinya 30 transaksi, jeda 1 detik.
CREATE PROCEDURE simulate_transactions(jumlah INT, jeda_detik NUMERIC DEFAULT 1)
LANGUAGE plpgsql AS $$
DECLARE
    i INT;
BEGIN
    FOR i IN 1..jumlah LOOP
        UPDATE accounts
           SET balance     = GREATEST(0, balance + (round((random() * 200000 - 100000)::numeric, -3))),
               last_txn_ts = now()
         WHERE account_no = (SELECT account_no FROM accounts
                              WHERE status = 'ACTIVE' ORDER BY random() LIMIT 1);
        COMMIT;                       -- setiap transaksi langsung terlihat oleh Debezium
        PERFORM pg_sleep(jeda_detik);
    END LOOP;
END;
$$;
