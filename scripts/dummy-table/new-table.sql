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
);

CREATE TABLE sink_postgres (
    user_id STRING,
    total_nominal BIGINT,
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/flink_db',
    'table-name' = 'hasil_transaksi',
    'username' = 'admin',
    'password' = 'password123'
);


INSERT INTO sink_postgres
SELECT 
    user_id, 
    SUM(CAST(nominal AS BIGINT)) AS total_nominal
FROM sumber_transaksi
GROUP BY user_id;
