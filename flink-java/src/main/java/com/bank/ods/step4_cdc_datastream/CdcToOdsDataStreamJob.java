package com.bank.ods.step4_cdc_datastream;

import com.bank.ods.common.JobConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.sql.Types;

/**
 * STEP 4 - Pipeline yang SAMA dengan Step 3, tapi memakai DataStream API (Java "murni").
 *
 * Bandingkan dengan Step 3. Kenapa repot pakai DataStream?
 *   - Kontrol penuh: parsing custom, validasi rumit, routing pesan rusak, logika stateful khusus.
 *   - Bisa menulis SQL tujuan sendiri, misalnya "upsert HANYA jika data lebih baru" (lihat UPSERT_SQL).
 * Aturan praktis: mulai dari SQL (Step 3). Turun ke DataStream hanya kalau SQL tidak cukup.
 *
 * Alur:
 *   Kafka (JSON Debezium) -> parse (AccountChange) -> keyBy(account_no) -> JDBC upsert ke ods_account_ds
 */
public class CdcToOdsDataStreamJob {

    /**
     * Upsert idempoten + anti data-basi:
     *   - ON CONFLICT ... DO UPDATE  : kalau account_no sudah ada -> update, kalau belum -> insert
     *   - WHERE cdc_seq lebih besar  : update hanya jika perubahan ini LEBIH BARU dari yang tersimpan.
     *     Jadi kalau pesan yang sama diproses 2x (misal setelah job restart dari checkpoint),
     *     hasil akhirnya tetap benar. Inilah "idempotent": dijalankan 1x atau 10x hasilnya sama.
     *   - COALESCE: pada DELETE, kolom yang kosong tidak menimpa nilai lama.
     */
    private static final String UPSERT_SQL = """
            INSERT INTO ods_account_ds
                (account_no, cif_no, product_code, balance, currency, status,
                 last_txn_ts, is_deleted, cdc_op, cdc_seq, ods_updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now())
            ON CONFLICT (account_no) DO UPDATE SET
                cif_no         = COALESCE(EXCLUDED.cif_no,       ods_account_ds.cif_no),
                product_code   = COALESCE(EXCLUDED.product_code, ods_account_ds.product_code),
                balance        = COALESCE(EXCLUDED.balance,      ods_account_ds.balance),
                currency       = COALESCE(EXCLUDED.currency,     ods_account_ds.currency),
                status         = COALESCE(EXCLUDED.status,       ods_account_ds.status),
                last_txn_ts    = COALESCE(EXCLUDED.last_txn_ts,  ods_account_ds.last_txn_ts),
                is_deleted     = EXCLUDED.is_deleted,
                cdc_op         = EXCLUDED.cdc_op,
                cdc_seq        = EXCLUDED.cdc_seq,
                ods_updated_at = now()
            WHERE ods_account_ds.cdc_seq IS NULL
               OR ods_account_ds.cdc_seq < EXCLUDED.cdc_seq
            """; // Kenapa pakai ? dan bukan menyambung teks SQL langsung? Karena aman dan cepat. 
                 // Nilai dikirim terpisah dari SQL, jadi tidak bisa terjadi SQL injection, dan Postgres cukup membaca SQL-nya sekali.
                 // Diparsing langsung menjadi value dalam columnnya.

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.fromArgs(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);   // "save game" tiap 10 detik

        // ---------- SOURCE ----------
        KafkaSource<String> source = KafkaSource.<String>builder() // sourcenya menghasilkan string. 
                .setBootstrapServers(cfg.kafkaBootstrap)
                .setTopics(cfg.kafkaTopic)
                .setGroupId("ods-account-datastream")
                .setStartingOffsets(OffsetsInitializer.earliest())
                // Bukan SimpleStringSchema biasa: pesan kosong (tombstone) dilewati, bukan bikin crash
                .setValueOnlyDeserializer(new TombstoneSafeStringSchema()) // bytes VALUE pesan Kafka → String (UTF-8). Key diabaikan.
                .build();

        // noWatermarks: kita belum memakai event-time/window di job ini (dibahas minggu 6)
        DataStream<String> rawJson =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-sibs-accounts"); //connect source ke kafka (fromsource(source, strategy, nama tampilan di flink))

        // ---------- TRANSFORMASI ----------
        DataStream<AccountChange> changes = rawJson
                .flatMap(new DebeziumJsonParser())
                .name("parse-debezium-json");

        // keyBy = seperti GROUP BY / PARTITION BY: semua perubahan untuk rekening yang sama
        // selalu diproses oleh worker yang sama, BERURUTAN. Penting supaya UPDATE tidak
        // mendahului INSERT untuk rekening yang sama.
        DataStream<AccountChange> keyed = changes.keyBy(c -> c.accountNo);

        // ---------- SINK ----------
        keyed.addSink(JdbcSink.sink( // -> harus tau cara kerja ini.
                UPSERT_SQL,
                // Mengisi tanda ? di UPSERT_SQL secara berurutan (1, 2, 3, ...)
                (ps, c) -> {
                    ps.setString(1, c.accountNo);
                    ps.setString(2, c.cifNo);
                    ps.setString(3, c.productCode);
                    ps.setBigDecimal(4, c.balance);
                    ps.setString(5, c.currency);
                    ps.setString(6, c.status);
                    if (c.lastTxnTsMillis == null) {
                        ps.setNull(7, Types.TIMESTAMP);
                    } else {
                        // milidetik epoch (UTC) -> tanggal-jam biasa
                        ps.setObject(7, LocalDateTime.ofInstant(Instant.ofEpochMilli(c.lastTxnTsMillis), ZoneOffset.UTC)); 
                    }
                    ps.setBoolean(8, c.isDelete());
                    ps.setString(9, c.cdcOp);
                    ps.setLong(10, c.cdcSeq == null ? 0L : c.cdcSeq);
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(500)          // kirim per 500 baris...
                        .withBatchIntervalMs(1000)   // ...atau tiap 1 detik, mana yang duluan
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(cfg.jdbcUrl)
                        .withDriverName("org.postgresql.Driver")
                        .withUsername(cfg.jdbcUser)
                        .withPassword(cfg.jdbcPassword)
                        .build()
        )).name("jdbc-upsert-ods_account_ds");

        env.execute("Step 4 - CDC sibs accounts -> ODS (DataStream)");
    }
}
