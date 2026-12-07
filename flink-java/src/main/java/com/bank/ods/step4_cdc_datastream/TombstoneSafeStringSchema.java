package com.bank.ods.step4_cdc_datastream;

import org.apache.flink.api.common.serialization.SimpleStringSchema;

/**
 * Sama seperti SimpleStringSchema (bytes -> String), tapi aman untuk pesan yang VALUE-nya kosong (null).
 *
 * Pesan dengan value null disebut "tombstone". Contohnya:
 *   - Debezium mengirimnya setelah DELETE kalau tombstones.on.delete = true (nilai default-nya),
 *   - atau seseorang mengirim pesan kosong lewat Kafka UI / VS Code.
 *
 * SimpleStringSchema biasa akan crash (NullPointerException) saat bertemu tombstone, lalu job
 * restart, bertemu pesan yang sama lagi, crash lagi... selamanya. Pesan seperti ini disebut
 * "poison pill" (pil racun).
 *
 * Kalau deserialize() mengembalikan null, Flink otomatis MELEWATI pesan itu.
 */
public class TombstoneSafeStringSchema extends SimpleStringSchema {

    @Override
    public String deserialize(byte[] message) {
        if (message == null) {
            return null;                    // tombstone -> dilewati
        }
        return super.deserialize(message);  // pesan biasa -> diubah ke String seperti biasa
    }
}
