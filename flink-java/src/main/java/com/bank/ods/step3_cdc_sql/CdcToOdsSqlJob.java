package com.bank.ods.step3_cdc_sql;

import com.bank.ods.common.JobConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
// Mesin utama di Flink untuk membaca, memproses, dan mengatur aliran data (streaming) secara real-time.
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
//   berfungsi biar query bisa langsung jalan direct / compile sql ke java buat dirun sama flink.

import java.time.ZoneId;

/**
 * STEP 3 - Pipeline ODS sungguhan, gaya SQL:
 *
 *   sibs-db (tabel accounts) -> Debezium -> Kafka topic "sibs.public.accounts"
 *       -> [JOB INI] -> Postgres/AlloyDB tabel ods_account
 *
 * Bentuk pesan Debezium (lihat juga LEARNING_PATH.md):
 *   { "before": {...baris SEBELUM berubah...},     null untuk insert
 *     "after":  {...baris SESUDAH berubah...},     null untuk delete
 *     "source": { "lsn": 26786760, ... },          nomor urut perubahan di database sumber
 *     "op": "r" | "c" | "u" | "d" }                snapshot / create / update / delete
 *
 * Di production, sumbernya Qlik Replicate dengan format pesan yang BERBEDA.
 * Konsepnya sama: hanya bagian CREATE TABLE sumber dan VIEW yang perlu disesuaikan.
 *
 * Strategi ODS:
 *   - UPSERT per primary key (account_no).
 *   - DELETE -> soft delete (is_deleted = TRUE), bukan hapus fisik.
 */
public class CdcToOdsSqlJob {

    public static void main(String[] args) {
        JobConfig cfg = JobConfig.fromArgs(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);   // "save game" tiap 10 detik

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        // Debezium mengirim waktu sebagai angka epoch (UTC). Tetapkan zona waktu supaya konversinya pasti.
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));

        // ---------- SOURCE: Kafka, pesan JSON dari Debezium ----------
        // ROW<...> = kolom bertipe "struct" untuk JSON bersarang. Akses pakai titik: `after`.balance
        // balance dikirim Debezium sebagai STRING ("1500000.00") lalu di-CAST ke DECIMAL.
        // last_txn_ts dikirim sebagai BIGINT (milidetik sejak 1970).
        tEnv.executeSql("""
                CREATE TABLE sibs_accounts_cdc (
                    `before` ROW<
                        account_no STRING, cif_no STRING, product_code STRING,
                        balance STRING, currency STRING, status STRING, last_txn_ts BIGINT, branch_cd STRING 
                    >,
                    `after` ROW<
                        account_no STRING, cif_no STRING, product_code STRING,
                        balance STRING, currency STRING, status STRING, last_txn_ts BIGINT, branch_cd STRING
                    >,
                    `source` ROW<lsn BIGINT>,
                    `op` STRING
                ) WITH (
                    'connector' = 'kafka',
                    'topic' = '%s',
                    'properties.bootstrap.servers' = '%s',
                    'properties.group.id' = 'ods-account-sql',
                    'scan.startup.mode' = 'earliest-offset',
                    'format' = 'json',
                    'json.ignore-parse-errors' = 'true',
                    'json.fail-on-missing-field' = 'false'
                )
                """.formatted(cfg.kafkaTopic, cfg.kafkaBootstrap));

        // ---------- SINK: tabel ODS di Postgres/AlloyDB ----------
        // Karena ada PRIMARY KEY, connector JDBC otomatis melakukan UPSERT:
        //   INSERT ... ON CONFLICT (account_no) DO UPDATE SET ...
        // buffer-flush.max rows (n) = nampung data sebelum dikirim sampai n
        // buffer-flush interval (y) = kalau belum sampe n selama y maka langsung dikirim datanya
        tEnv.executeSql("""
                CREATE TABLE ods_account (
                    account_no   STRING,
                    cif_no       STRING,
                    product_code STRING,
                    balance      DECIMAL(18, 2),
                    currency     STRING,
                    status       STRING,
                    last_txn_ts  TIMESTAMP(3),
                    is_deleted   BOOLEAN,
                    cdc_op       STRING,
                    cdc_seq      BIGINT,
                    branch_cd    STRING,
                    PRIMARY KEY (account_no) NOT ENFORCED
                ) WITH (
                    'connector' = 'jdbc',
                    'url' = '%s',
                    'table-name' = 'ods_account',
                    'username' = '%s',
                    'password' = '%s',
                    'sink.buffer-flush.max-rows' = '500',
                    'sink.buffer-flush.interval' = '1s'
                )
                """.formatted(cfg.jdbcUrl, cfg.jdbcUser, cfg.jdbcPassword));

        // ---------- TRANSFORMASI: SQL biasa ----------
        // COALESCE(`after`.x, `before`.x): untuk DELETE, `after` kosong (null),
        // jadi nilai diambil dari `before` (isi baris terakhir sebelum dihapus).
        tEnv.executeSql("""
                CREATE TEMPORARY VIEW sibs_account_changes AS
                SELECT
                    COALESCE(`after`.account_no,   `before`.account_no)   AS account_no,
                    COALESCE(`after`.cif_no,       `before`.cif_no)       AS cif_no,
                    COALESCE(`after`.product_code, `before`.product_code) AS product_code,
                    CAST(COALESCE(`after`.balance, `before`.balance) AS DECIMAL(18, 2)) AS balance,
                    COALESCE(`after`.currency,     `before`.currency)     AS currency,
                    COALESCE(`after`.status,       `before`.status)       AS status,
                    CAST(TO_TIMESTAMP_LTZ(COALESCE(`after`.last_txn_ts, `before`.last_txn_ts), 3)
                         AS TIMESTAMP(3))                                 AS last_txn_ts,
                    CASE `op`
                        WHEN 'r' THEN 'SNAPSHOT'
                        WHEN 'c' THEN 'INSERT'
                        WHEN 'u' THEN 'UPDATE'
                        WHEN 'd' THEN 'DELETE'
                    END                                                   AS cdc_op,
                    `source`.lsn                                          AS cdc_seq,
                    COALESCE(`after`.branch_cd,    `before`.branch_cd)       AS branch_cd         
                FROM sibs_accounts_cdc
                WHERE COALESCE(`after`.account_no, `before`.account_no) IS NOT NULL
                """);

        tEnv.executeSql(""" 
        CREATE TEMPORARY VIEW sibs_account_latest AS
        SELECT      account_no, cif_no, product_code, balance, currency, status, last_txn_ts,
                    cdc_op = 'DELETE' AS is_deleted,
                    cdc_op,
                    cdc_seq,
                    branch_cd,
                    ROW_NUMBER() OVER (PARTITION BY account_no ORDER BY cdc_seq DESC) as rn
        FROM sibs_account_changes 
        """);

        tEnv.executeSql("""
                INSERT INTO ods_account
                SELECT
                    account_no, cif_no, product_code, balance, currency, status, last_txn_ts,
                    cdc_op = 'DELETE' AS is_deleted,
                    cdc_op,
                    cdc_seq, branch_cd
                FROM sibs_account_latest
                where rn = 1 
                """);
    }
}

