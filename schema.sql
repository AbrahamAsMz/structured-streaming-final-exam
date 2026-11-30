CREATE TABLE IF NOT EXISTS sensor_summary (
    reading_date date NOT NULL,
    location text NOT NULL,
    reading_count bigint NOT NULL,
    avg_temperature_c double precision NOT NULL,
    max_temperature_c double precision NOT NULL,
    avg_humidity_pct double precision NOT NULL,
    PRIMARY KEY (reading_date, location)
);

CREATE TABLE IF NOT EXISTS sensor_summary_flink (
    LIKE sensor_summary INCLUDING ALL
);
