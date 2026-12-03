from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_PATH = str(BASE_DIR / "lakehouse" / "bronze" / "tomtom_flow")
SILVER_PATH = str(BASE_DIR / "lakehouse" / "silver" / "tomtom_flow")
GOLD_PATH = str(BASE_DIR / "lakehouse" / "gold" / "traffic_kpis_by_axis")


def build_spark() -> SparkSession:
    java17_opens = (
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED"
    )
    return (
        SparkSession.builder.appName("CasablancaTrafficGold")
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


def verify_layers(spark: SparkSession, bronze_df, silver_df, gold_df) -> None:
    print("\n=== Vérification qualité des couches Bronze / Silver / Gold ===")
    b_count = bronze_df.count()
    s_count = silver_df.count()
    g_count = gold_df.count()
    axes = [r["axis_id"] for r in silver_df.select("axis_id").distinct().collect()]

    print(f"Bronze lignes : {b_count}")
    print(f"Silver lignes : {s_count}")
    print(f"Gold lignes   : {g_count}")
    print(f"Axes présents ({len(axes)}) : {axes}")

    if b_count == 0 or s_count == 0 or g_count == 0:
        raise AssertionError("Une des couches Delta (Bronze, Silver ou Gold) est vide.")

    invalid_congestion = silver_df.filter(
        F.col("congestion_index").isNotNull()
        & ((F.col("congestion_index") < 0.0) | (F.col("congestion_index") > 1.0))
    ).count()
    if invalid_congestion > 0:
        raise AssertionError(f"{invalid_congestion} lignes Silver ont un congestion_index hors [0, 1].")

    invalid_speed = silver_df.filter(
        F.col("free_flow_speed_kmh").isNotNull() & (F.col("free_flow_speed_kmh") <= 0)
    ).count()
    if invalid_speed > 0:
        raise AssertionError(f"{invalid_speed} lignes Silver ont une free_flow_speed_kmh <= 0.")

    print("[OK] Toutes les vérifications qualité sont passées avec succès.")


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        bronze_df = spark.read.format("delta").load(BRONZE_PATH)
        silver_df = spark.read.format("delta").load(SILVER_PATH)
        if silver_df.limit(1).count() == 0:
            print("[GOLD] Silver est vide, aucune agrégation produite.")
            return

        agg_df = (
            silver_df.groupBy("axis_id", "event_date")
            .agg(
                F.count("*").alias("observations_count"),
                F.round(F.avg("current_speed_kmh"), 2).alias("avg_current_speed_kmh"),
                F.round(F.avg("free_flow_speed_kmh"), 2).alias("avg_free_flow_speed_kmh"),
                F.round(F.avg("speed_ratio"), 4).alias("avg_speed_ratio"),
                F.round(F.avg("congestion_index"), 4).alias("avg_congestion_index"),
                F.round(F.max("congestion_index"), 4).alias("max_congestion_index"),
                F.round(F.avg("delay_seconds"), 1).alias("avg_delay_seconds"),
                F.sum("delay_seconds").alias("total_delay_seconds"),
                F.sum(F.when(F.col("traffic_state") == "FLUID", 1).otherwise(0)).alias("fluid_count"),
                F.sum(F.when(F.col("traffic_state") == "MODERATE", 1).otherwise(0)).alias("moderate_count"),
                F.sum(F.when(F.col("traffic_state") == "CONGESTED", 1).otherwise(0)).alias("congested_count"),
                F.sum(F.when(F.col("traffic_state") == "CLOSED", 1).otherwise(0)).alias("closed_count"),
                F.max("event_timestamp").alias("latest_event_timestamp"),
            )
        )

        latest_state_win = Window.partitionBy("axis_id", "event_date").orderBy(
            F.col("event_timestamp").desc()
        )
        latest_state_df = (
            silver_df.withColumn("rn", F.row_number().over(latest_state_win))
            .filter(F.col("rn") == 1)
            .select(
                "axis_id",
                "event_date",
                F.col("traffic_state").alias("latest_traffic_state"),
                F.col("current_speed_kmh").alias("latest_speed_kmh"),
            )
        )

        gold_df = (
            agg_df.join(latest_state_df, on=["axis_id", "event_date"], how="left")
            .withColumn(
                "gold_updated_at",
                F.current_timestamp(),
            )
            .orderBy(F.desc("avg_congestion_index"), F.asc("axis_id"))
        )

        (
            gold_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(GOLD_PATH)
        )

        print(f"[GOLD] Écriture réussie dans {GOLD_PATH}")
        gold_df.select(
            "axis_id",
            "observations_count",
            "avg_current_speed_kmh",
            "avg_free_flow_speed_kmh",
            "avg_congestion_index",
            "avg_delay_seconds",
            "latest_traffic_state",
        ).show(20, truncate=False)

        gold_saved_df = spark.read.format("delta").load(GOLD_PATH)
        verify_layers(spark, bronze_df, silver_df, gold_saved_df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()