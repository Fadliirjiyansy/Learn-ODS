package com.bank.ods.step4_cdc_datastream;

import java.math.BigDecimal;

/**
 * POJO = "Plain Old Java Object" = satu BARIS data.
 * Anggap saja ini seperti definisi tabel:
 *
 *   CREATE TABLE account_change (account_no STRING, cif_no STRING, ... );
 *
 * Aturan agar Flink bisa memprosesnya dengan efisien:
 *   - class public
 *   - punya constructor kosong public
 *   - field public (atau private + getter/setter)
 *
 * Uang memakai BigDecimal (= DECIMAL di SQL). JANGAN pakai double untuk uang:
 *   0.1 + 0.2 dengan double = 0.30000000000000004
 */
public class AccountChange {

    public String accountNo;
    public String cifNo;
    public String productCode;
    public BigDecimal balance;
    public String currency;
    public String status;
    public Long lastTxnTsMillis;  // waktu transaksi, milidetik sejak 1970 (UTC)
    public String cdcOp;          // SNAPSHOT / INSERT / UPDATE / DELETE
    public Long cdcSeq;           // source.lsn dari Debezium (makin besar = makin baru)

    public AccountChange() {
    }

    public boolean isDelete() {
        return "DELETE".equals(cdcOp);
    }

    @Override
    public String toString() {
        return cdcOp + " " + accountNo + " balance=" + balance + " seq=" + cdcSeq;
    }
}
