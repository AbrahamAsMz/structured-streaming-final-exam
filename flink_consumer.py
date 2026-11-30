import os

from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    table_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = table_env.get_config()
    config.set("parallelism.default", "1")
    config.set("execution.checkpointing.interval", "10 s")
    config.set(
        "execution.checkpointing.dir",
        "file:///opt/flink/work-dir/checkpoints/sensor_summary",
    )

    table_env.execute_sql("""
        CREATE TABLE sensor_readings_src (
            sensor_id STRING,
            location STRING,
            temperature_c DOUBLE,
            humidity_pct DOUBLE,
            `timestamp` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sensor-readings',
            'properties.bootstrap.servers' = 'kafka:9093',
            'properties.group.id' = 'flink-sensor-readings',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """)

    password = os.environ["POSTGRES_PASSWORD"].replace("'", "''")
    table_env.execute_sql(f"""
        CREATE TABLE sensor_summary_flink_sink (
            reading_date DATE,
            location STRING,
            reading_count BIGINT,
            avg_temperature_c DOUBLE,
            max_temperature_c DOUBLE,
            avg_humidity_pct DOUBLE,
            PRIMARY KEY (reading_date, location) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres-iteso:5432/dbiteso',
            'table-name' = 'sensor_summary_flink',
            'driver' = 'org.postgresql.Driver',
            'username' = 'postgres',
            'password' = '{password}',
            'sink.buffer-flush.interval' = '5 s'
        )
    """)

    result = table_env.execute_sql("""
        INSERT INTO sensor_summary_flink_sink
        SELECT
            reading_date,
            location,
            COUNT(*) AS reading_count,
            ROUND(AVG(temperature_c), 2) AS avg_temperature_c,
            MAX(temperature_c) AS max_temperature_c,
            ROUND(AVG(humidity_pct), 2) AS avg_humidity_pct
        FROM (
            SELECT
                CAST(TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd HH:mm:ss') AS DATE)
                    AS reading_date,
                location,
                temperature_c,
                humidity_pct
            FROM sensor_readings_src
        )
        GROUP BY reading_date, location
    """)
    print(f"Flink job submitted: {result.get_job_client().get_job_id()}", flush=True)


if __name__ == "__main__":
    main()
