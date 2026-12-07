package com.bank.ods.common;

/**
 * Pengaturan koneksi. Nilai default = alamat di dalam docker-compose.
 * Bisa ditimpa saat submit job, contoh:
 *   flink run -c ... job.jar --kafka.bootstrap kafka:29092 --jdbc.url jdbc:postgresql://...
 *
 * Di production (GKE + AlloyDB), password JANGAN di-hardcode:
 * ambil dari Kubernetes Secret / Secret Manager lewat environment variable.
 */
public final class JobConfig {

    public final String kafkaBootstrap;
    public final String kafkaTopic;
    public final String jdbcUrl;
    public final String jdbcUser;
    public final String jdbcPassword;

    private JobConfig(String[] args) {
        this.kafkaBootstrap = get(args, "kafka.bootstrap", "kafka:29092");
        this.kafkaTopic     = get(args, "kafka.topic", "sibs.public.accounts");
        this.jdbcUrl        = get(args, "jdbc.url", "jdbc:postgresql://postgres:5432/flink_db");
        this.jdbcUser       = get(args, "jdbc.user", "admin");
        this.jdbcPassword   = get(args, "jdbc.password", "password123");
    }

    public static JobConfig fromArgs(String[] args) {
        return new JobConfig(args);
    }

    /** Cari "--nama nilai" di args; kalau tidak ada, pakai default. */
    private static String get(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals("--" + name)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }
}
