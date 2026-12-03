from pathlib import Path
from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parent.parent
GOLD_PATH = str(BASE_DIR / "lakehouse" / "gold" / "traffic_kpis_by_axis")
CUBE_OUT_PATH = str(BASE_DIR / "lakehouse" / "gold" / "analytics_cube_sql")


def build_spark() -> SparkSession:
    java17_opens = (
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED"
    )
    return (
        SparkSession.builder.appName("CasablancaTrafficAnalyticsSQL")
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


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        gold_df = spark.read.format("delta").load(GOLD_PATH)
        gold_df.createOrReplaceTempView("gold_traffic_kpis")

        print("\n=== Classement des axes par congestion et retard (Spark SQL) ===")
        spark.sql(
            """
            SELECT
                axis_id,
                event_date,
                latest_traffic_state,
                observations_count,
                avg_current_speed_kmh,
                avg_free_flow_speed_kmh,
                avg_congestion_index,
                avg_delay_seconds,
                total_delay_seconds
            FROM gold_traffic_kpis
            ORDER BY avg_congestion_index DESC, avg_delay_seconds DESC
            """
        ).show(30, truncate=False)

        cube_df = spark.sql(
            """
            SELECT
                COALESCE(axis_id, 'ALL_AXES') AS axis_scope,
                COALESCE(CAST(event_date AS STRING), 'ALL_DATES') AS date_scope,
                COALESCE(latest_traffic_state, 'ALL_STATES') AS state_scope,
                SUM(observations_count) AS total_observations,
                ROUND(AVG(avg_current_speed_kmh), 2) AS weighted_avg_speed_kmh,
                ROUND(AVG(avg_congestion_index), 4) AS mean_congestion_index,
                ROUND(MAX(max_congestion_index), 4) AS peak_congestion_index,
                SUM(total_delay_seconds) AS cum_delay_seconds
            FROM gold_traffic_kpis
            GROUP BY GROUPING SETS (
                (axis_id, event_date, latest_traffic_state),
                (axis_id),
                (event_date),
                ()
            )
            ORDER BY axis_scope, date_scope, state_scope
            """
        )

        print("\n=== Cube analytique multidimensionnel (GROUPING SETS) ===")
        cube_df.show(50, truncate=False)

        (
            cube_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(CUBE_OUT_PATH)
        )
        print(f"[SQL CUBE] Table Delta enregistrée dans {CUBE_OUT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()