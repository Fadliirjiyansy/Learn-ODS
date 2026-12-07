package com.bank.ods.step2_sql_in_java;

import com.bank.ods.common.JobConfig;
/* 
dua import ini berfungsi untuk memanggil environmentsetting dan table env. 
digunakan untuk memanggil class batch dan streaming mode
*/
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

/**
 * STEP 2 - SQL kamu, dibungkus Java.
 *
 * Ini PERSIS isi scripts/dummy-table/new-table.sql, tapi dijalankan dari Java.
 * Pesan pentingnya: "Flink Java" TIDAK berarti semua logika harus ditulis dalam Java murni.
 * Kamu bisa menulis job Java yang isinya mayoritas SQL (Table API).
 * Manager dapat Java (bisa di-build, di-test, di-versioning, di-deploy sebagai jar),
 * kamu tetap pakai kekuatan utamamu: SQL.
 *
 * Teks di antara """ ... """ disebut "text block" (Java 15+): string multi-baris.
 */
public class SqlInJava {

    public static void main(String[] args) {
        JobConfig cfg = JobConfig.fromArgs(args);

        // TableEnvironment = "SQL client" versi Java --> library untuk streaming mode
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

        tEnv.executeSql("""
                CREATE TABLE sumber_transaksi (
                    user_id STRING,
                    nominal INT
                ) WITH (
                    'connector' = 'datagen',
                    'rows-per-second' = '2',
                    'fields.user_id.kind' = 'random',
                    'fields.user_id.length' = '4',
                    'fields.nominal.min' = '10000',
                    'fields.nominal.max' = '100000'
                )
                """);

        // String.formatted(...) mengganti %s dengan nilai dari config (seperti parameter)
        tEnv.executeSql("""
                CREATE TABLE sink_postgres (
                    user_id STRING,
                    total_nominal BIGINT,
                    PRIMARY KEY (user_id) NOT ENFORCED
                ) WITH (
                    'connector' = 'jdbc',
                    'url' = '%s',
                    'table-name' = 'hasil_transaksi',
                    'username' = '%s',
                    'password' = '%s'
                )
                """.formatted(cfg.jdbcUrl, cfg.jdbcUser, cfg.jdbcPassword));

        // INSERT INTO ... SELECT ... = men-submit job streaming yang berjalan terus.
        tEnv.executeSql("""
                INSERT INTO sink_postgres
                SELECT user_id, SUM(CAST(nominal AS BIGINT)) AS total_nominal
                FROM sumber_transaksi
                GROUP BY user_id
                """);
    }
}
