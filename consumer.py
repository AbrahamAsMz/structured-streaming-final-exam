import os

from pyspark.sql import SparkSession, functions as F, types as T


JDBC_URL = "jdbc:postgresql://postgres-iteso:5432/dbiteso"
DB_USER = "postgres"
DB_DRIVER = "org.postgresql.Driver"
STAGING_TABLE = "sensor_summary_batch"

UPSERT = """
INSERT INTO sensor_summary (
    reading_date, location, reading_count, avg_temperature_c,
    max_temperature_c, avg_humidity_pct
)
SELECT reading_date, location, reading_count, avg_temperature_c,
       max_temperature_c, avg_humidity_pct
FROM sensor_summary_batch
ON CONFLICT (reading_date, location) DO UPDATE SET
    reading_count = EXCLUDED.reading_count,
    avg_temperature_c = EXCLUDED.avg_temperature_c,
    max_temperature_c = EXCLUDED.max_temperature_c,
    avg_humidity_pct = EXCLUDED.avg_humidity_pct
"""


def write_batch(batch_df, batch_id):
    password = os.environ["POSTGRES_PASSWORD"]

    (batch_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", STAGING_TABLE)
        .option("user", DB_USER)
        .option("password", password)
        .option("driver", DB_DRIVER)
        .mode("overwrite")
        .save())

    jvm = batch_df.sparkSession.sparkContext._jvm
    driver = jvm.org.postgresql.Driver()
    properties = jvm.java.util.Properties()
    properties.setProperty("user", DB_USER)
    properties.setProperty("password", password)
    connection = driver.connect(JDBC_URL, properties)
    try:
        statement = connection.createStatement()
        try:
            rows = statement.executeUpdate(UPSERT)
            print(f"Micro-batch {batch_id}: {rows} summary rows written", flush=True)
        finally:
            statement.close()
    finally:
        connection.close()


def main():
    spark = (SparkSession.builder
        .appName("Sensor Readings")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    schema = T.StructType([
        T.StructField("sensor_id", T.StringType()),
        T.StructField("location", T.StringType()),
        T.StructField("temperature_c", T.DoubleType()),
        T.StructField("humidity_pct", T.DoubleType()),
        T.StructField("timestamp", T.StringType()),
    ])

    kafka_df = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9093")
        .option("subscribe", "sensor-readings")
        .option("startingOffsets", "earliest")
        .load())

    readings = (kafka_df.selectExpr("CAST(value AS STRING) AS value")
        .select(F.from_json(F.col("value"), schema).alias("reading"))
        .select("reading.*")
        .withColumn("event_time", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("reading_date", F.to_date("event_time")))

    summary = readings.groupBy("reading_date", "location").agg(
        F.count("*").alias("reading_count"),
        F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
        F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
    )

    query = (summary.writeStream
        .trigger(processingTime="5 seconds")
        .outputMode("update")
        .option("checkpointLocation", "/opt/spark/work-dir/checkpoints/sensor_summary")
        .foreachBatch(write_batch)
        .start())

    query.awaitTermination()


if __name__ == "__main__":
    main()
