package com.bank.ods.step1_hello;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * STEP 1 - "Hello World" Flink.
 *
 * Tujuan: kenalan dengan bentuk dasar SEMUA job Flink:
 *   1. Ambil environment   (seperti membuka koneksi)
 *   2. Source              (FROM)
 *   3. Transformasi        (SELECT ... WHERE ...)
 *   4. Sink                (INSERT INTO)
 *   5. env.execute()       (tekan tombol "Run")
 *
 * Padanan SQL-nya kira-kira:
 *   SELECT 'Transaksi #' || n || ' nominal ' || (n * 10000)
 *   FROM   generate_series(1, 20) AS n
 *   WHERE  n * 10000 >= 50000;
 *
 * Hasil print() muncul di log TaskManager:
 *   docker logs flink-taskmanager
 *   atau Flink UI (localhost:8081) > Task Managers > Stdout
 */
public class HelloStream {

    public static void main(String[] args) throws Exception {
        // 1. Environment: "mesin" Flink tempat job berjalan
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. SOURCE: angka 1 sampai 20  (FROM generate_series(1,20))
        DataStream<Long> angka = env.fromSequence(1, 20);

        // 3. TRANSFORMASI
        //    filter = WHERE ; map = kolom di SELECT
        //    "n -> ..." disebut lambda: fungsi kecil tanpa nama. Baca: "untuk setiap n, hasilkan ..."
        DataStream<String> hasil = angka
                .filter(n -> n * 10000 >= 50000)                                  // WHERE
                .map(n -> "Transaksi #" + n + " nominal Rp" + (n * 10000));       // SELECT

        // 4. SINK: cetak ke stdout
        hasil.print();

        // 5. Jalankan! Tanpa baris ini, tidak terjadi apa-apa (semua di atas hanya "rencana").
        env.execute("Step 1 - Hello Stream");
    }
}
