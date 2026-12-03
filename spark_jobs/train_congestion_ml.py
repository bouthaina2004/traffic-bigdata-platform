import os
from pathlib import Path
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_PATH = str(BASE_DIR / "lakehouse" / "silver" / "tomtom_flow")
MODEL_OUT_PATH = str(BASE_DIR / "lakehouse" / "gold" / "rf_congestion_model")


def build_spark() -> SparkSession:
    java17_opens = (
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED"
    )
    return (
        SparkSession.builder.appName("CasablancaTrafficMLlib")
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
        df = (
            spark.read.format("delta")
            .load(SILVER_PATH)
            .filter(
                F.col("congestion_index").isNotNull()
                & F.col("speed_ratio").isNotNull()
                & F.col("delay_seconds").isNotNull()
                & F.col("free_flow_speed_kmh").isNotNull()
            )
            .withColumn(
                "speed_delta_kmh",
                F.col("free_flow_speed_kmh") - F.col("current_speed_kmh"),
            )
            .withColumn(
                "travel_time_ratio",
                F.when(
                    F.col("free_flow_travel_time_sec") > 0,
                    F.col("current_travel_time_sec") / F.col("free_flow_travel_time_sec"),
                ).otherwise(F.lit(1.0)),
            )
            .withColumn("confidence_clean", F.coalesce(F.col("confidence"), F.lit(0.8)))
        )

        row_count = df.count()
        if row_count < 5:
            print(f"[ML] Volume actuel ({row_count} lignes) faible : entraînement sur l'ensemble pour validation.")
            train_df, test_df = df, df
        else:
            train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

        feature_cols = [
            "speed_ratio",
            "speed_delta_kmh",
            "travel_time_ratio",
            "delay_seconds",
            "free_flow_speed_kmh",
            "confidence_clean",
        ]
        assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
        rf = RandomForestRegressor(
            featuresCol="features",
            labelCol="congestion_index",
            numTrees=25,
            maxDepth=5,
            seed=42,
        )
        pipeline = Pipeline(stages=[assembler, rf])
        model = pipeline.fit(train_df)
        preds = model.transform(test_df)

        rmse = RegressionEvaluator(
            labelCol="congestion_index", predictionCol="prediction", metricName="rmse"
        ).evaluate(preds)
        mae = RegressionEvaluator(
            labelCol="congestion_index", predictionCol="prediction", metricName="mae"
        ).evaluate(preds)
        r2 = RegressionEvaluator(
            labelCol="congestion_index", predictionCol="prediction", metricName="r2"
        ).evaluate(preds)

        print(f"[ML] Évaluation RandomForest -> RMSE={rmse:.4f}, MAE={mae:.4f}, R2={r2:.4f}")
        preds.select("axis_id", "congestion_index", "prediction", "traffic_state").show(20, truncate=False)

        model.write().overwrite().save(MODEL_OUT_PATH)
        print(f"[ML] Pipeline Spark MLlib sauvegardé dans {MODEL_OUT_PATH}")

        # Logging MLflow si disponible
        try:
            import mlflow  # type: ignore

            db_path = (BASE_DIR / "mlflow.db").as_posix()
            tracking_uri = os.getenv("MLFLOW_TRACKING_URI", f"sqlite:///{db_path}")
            mlflow.set_tracking_uri(tracking_uri)
            mlflow.set_experiment("casablanca_traffic_congestion")
            with mlflow.start_run(run_name="rf_congestion_v1"):
                mlflow.log_params({"num_trees": 25, "max_depth": 5, "features": ",".join(feature_cols)})
                mlflow.log_metrics({"rmse": float(rmse), "mae": float(mae), "r2": float(r2)})
            print(f"[MLFLOW] Run enregistré sur {tracking_uri}")
        except ImportError:
            print("[MLFLOW] Package mlflow non installé dans .venv (métriques affichées ci-dessus).")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
    