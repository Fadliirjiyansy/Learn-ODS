package com.bank.ods.step4_cdc_datastream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;

/**
 * Mengubah 1 pesan JSON Debezium (String) menjadi 1 AccountChange.
 *
 * Bentuk pesan:
 *   { "before": {...}, "after": {...}, "source": {"lsn": 123, ...}, "op": "r|c|u|d" }
 *
 * Kenapa flatMap, bukan map?
 *   map     : 1 masuk -> TEPAT 1 keluar
 *   flatMap : 1 masuk -> 0, 1, atau banyak keluar
 * Pesan rusak/tidak dikenal -> kita keluarkan 0 baris (dibuang + dicatat di log).
 * Di production, pesan rusak sebaiknya dikirim ke "dead letter queue" (topic Kafka khusus)
 * memakai side output - lihat Learning Path minggu 7.
 * 
 *  ObjectMapper │ Alat dari library Jackson untuk membaca JSON
 */
public class DebeziumJsonParser extends RichFlatMapFunction<String, AccountChange> {

    private static final Logger LOG = LoggerFactory.getLogger(DebeziumJsonParser.class);

    // transient = jangan ikut dikirim lewat jaringan; dibuat ulang di open() pada tiap worker.
    private transient ObjectMapper mapper; // Konverter dari raw text (JSON) menjadi objek Java (JsonNode) melalui method readTree(), ataupun sebaliknya.
    @Override
    public void open(OpenContext openContext) {
        // open() dipanggil SEKALI per worker sebelum data pertama masuk (mirip "setup"). //preparation doang buat si readtreenya nanti baca
        mapper = new ObjectMapper();
    }

    @Override
    public void flatMap(String json, Collector<AccountChange> out) {
        try {
            JsonNode msg = mapper.readTree(json);

            // Untuk DELETE, "after" bernilai null -> pakai "before" (isi terakhir sebelum dihapus)
            JsonNode row = msg.path("after");
            if (row.isMissingNode() || row.isNull()) {
                row = msg.path("before");
            }

            AccountChange c = new AccountChange();
            c.accountNo   = text(row, "account_no");
            c.cifNo       = text(row, "cif_no");
            c.productCode = text(row, "product_code");
            String bal    = text(row, "balance");
            c.balance     = bal == null ? null : new BigDecimal(bal);
            c.currency    = text(row, "currency");
            c.status      = text(row, "status");
            JsonNode ts   = row.path("last_txn_ts");
            c.lastTxnTsMillis = ts.isNumber() ? ts.asLong() : null;
            c.cdcOp       = toOperation(text(msg, "op"));
            JsonNode lsn  = msg.path("source").path("lsn");
            c.cdcSeq      = lsn.isNumber() ? lsn.asLong() : null;

            if (c.accountNo == null || c.cdcOp == null) {
                LOG.warn("Pesan dilewati, account_no/op kosong: {}", json);
                return;                         // 0 baris keluar
            }
            out.collect(c);                     // 1 baris keluar
        } catch (Exception e) {
            LOG.warn("Pesan JSON tidak valid, dilewati: {}", json, e);
        }
    }

    /** Kode operasi Debezium -> nama yang mudah dibaca. */
    private static String toOperation(String op) {
        if (op == null) {
            return null;
        }
        switch (op) {
            case "r": return "SNAPSHOT";   // r = read: baris yang sudah ada saat connector pertama jalan
            case "c": return "INSERT";     // c = create
            case "u": return "UPDATE";
            case "d": return "DELETE";
            default:  return null;         // operasi lain (mis. truncate) dilewati
        }
    }

    /** Ambil field sebagai teks; null kalau tidak ada. */
    private static String text(JsonNode node, String field) {
        JsonNode v = node.path(field);
        return (v.isMissingNode() || v.isNull()) ? null : v.asText(); 
    }
}
