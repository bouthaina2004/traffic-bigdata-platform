import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    BooleanType,
)

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_PATH = str(BASE_DIR / "lakehouse" / "bronze" / "tomtom_flow")
SILVER_PATH = str(BASE_DIR / "lakehouse" / "silver" / "tomtom_flow")


def build_spark() -> SparkSession:
    java17_opens = (
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED"
    )
    return (
        SparkSession.builder.appName("CasablancaTrafficSilver")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.extraJavaOptions", java17_opens)
        .config("spark.executor.extraJavaOptions", java17_opens)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_4.2_2.13:4.4.0",
        )
        .getOrCreate()
    )


def get_raw_schema() -> StructType:
    coords_schema = StructType(
        [
            StructField("lat", DoubleType(), True),
            StructField("lon", DoubleType(), True),
        ]
    )
    raw_flow_schema = StructType(
        [
            StructField("frc", StringType(), True),
            StructField("currentSpeed", DoubleType(), True),
            StructField("freeFlowSpeed", DoubleType(), True),
            StructField("currentTravelTime", IntegerType(), True),
            StructField("freeFlowTravelTime", IntegerType(), True),
            StructField("confidence", DoubleType(), True),
            StructField("roadClosure", BooleanType(), True),
        ]
    )
    return StructType(
        [
            StructField("ingested_at", StringType(), True),
            StructField("source", StringType(), True),
            StructField("location_name", StringType(), True),
            StructField("coordinates", coords_schema, True),
            StructField("raw_flow", raw_flow_schema, True),
        ]
    )


def run_silver_once(spark: SparkSession) -> int:
    bronze_df = spark.read.format("delta").load(BRONZE_PATH)
    if bronze_df.limit(1).count() == 0:
        print("[SILVER] Bronze est vide, rien à traiter.")
        return 0

    raw_schema = get_raw_schema()
    parsed = bronze_df.withColumn("data", F.from_json(F.col("raw_json"), raw_schema))

    axis_col = F.coalesce(
        F.col("data.location_name"),
        F.col("kafka_key"),
        F.lit("unknown_axis"),
    )

    event_ts = F.coalesce(
        F.to_timestamp(F.col("data.ingested_at")),
        F.col("kafka_timestamp"),
        F.col("bronze_ingested_at"),
    )

    silver_df = (
        parsed.select(
            F.trim(axis_col).alias("axis_id"),
            F.col("data.source").alias("source"),
            event_ts.alias("event_timestamp"),
            F.col("data.coordinates.lat").alias("lat"),
            F.col("data.coordinates.lon").alias("lon"),
            F.col("data.raw_flow.frc").alias("functional_road_class"),
            F.col("data.raw_flow.currentSpeed").cast("double").alias("current_speed_kmh"),
            F.col("data.raw_flow.freeFlowSpeed").cast("double").alias("free_flow_speed_kmh"),
            F.col("data.raw_flow.currentTravelTime").cast("int").alias("current_travel_time_sec"),
            F.col("data.raw_flow.freeFlowTravelTime").cast("int").alias("free_flow_travel_time_sec"),
            F.col("data.raw_flow.confidence").cast("double").alias("confidence"),
            F.coalesce(F.col("data.raw_flow.roadClosure"), F.lit(False)).alias("road_closure"),
            F.col("kafka_offset"),
        )
        .withColumn(
            "speed_ratio",
            F.when(
                F.col("free_flow_speed_kmh") > 0,
                F.round(F.col("current_speed_kmh") / F.col("free_flow_speed_kmh"), 4),
            ),
        )
        .withColumn(
            "congestion_index",
            F.when(
                F.col("speed_ratio").isNotNull(),
                F.round(
                    F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.lit(1.0) - F.col("speed_ratio"))),
                    4,
                ),
            ),
        )
        .withColumn(
            "delay_seconds",
            F.when(
                F.col("current_travel_time_sec").isNotNull()
                & F.col("free_flow_travel_time_sec").isNotNull(),
                F.greatest(
                    F.lit(0),
                    F.col("current_travel_time_sec") - F.col("free_flow_travel_time_sec"),
                ),
            ),
        )
        .withColumn(
            "traffic_state",
            F.when(F.col("road_closure"), F.lit("CLOSED"))
            .when(F.col("speed_ratio") >= 0.75, F.lit("FLUID"))
            .when(F.col("speed_ratio") >= 0.45, F.lit("MODERATE"))
            .when(F.col("speed_ratio").isNotNull(), F.lit("CONGESTED"))
            .otherwise(F.lit("UNKNOWN")),
        )
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
        .dropDuplicates(["axis_id", "event_timestamp"])
    )

    count = silver_df.count()
    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("event_date")
        .save(SILVER_PATH)
    )
    print(f"[SILVER] Écriture réussie dans {SILVER_PATH} ({count} lignes).")
    silver_df.select(
        "axis_id",
        "current_speed_kmh",
        "free_flow_speed_kmh",
        "speed_ratio",
        "congestion_index",
        "delay_seconds",
        "traffic_state",
    ).show(20, truncate=False)
    return count


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--loop", action="store_true", help="Exécuter en boucle")
    parser.add_argument("--interval", type=int, default=300, help="Intervalle en secondes")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.loop:
            while True:
                run_silver_once(spark)
                time.sleep(args.interval)
        else:
            run_silver_once(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()