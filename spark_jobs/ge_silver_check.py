from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_silver_dataframe(df) -> None:
    """Valide les règles qualité à l'entrée de Silver via Great Expectations (avec garde-fou)."""
    total = df.count()
    if total == 0:
        raise ValueError("[GE] Aucune ligne à valider pour la couche Silver.")

    try:
        import great_expectations as gx  # type: ignore

        context = gx.get_context(mode="ephemeral")
        pdf = df.select(
            "axis_id",
            "current_speed_kmh",
            "free_flow_speed_kmh",
            "congestion_index",
            "delay_seconds",
            "traffic_state",
        ).toPandas()

        batch_def = (
            context.data_sources.add_pandas("silver_candidate_ds")
            .add_dataframe_asset("silver_candidate_asset")
            .add_batch_definition_whole_dataframe("silver_batch")
        )
        batch = batch_def.get_batch(batch_parameters={"dataframe": pdf})

        suite = context.suites.add(gx.ExpectationSuite(name="casablanca_silver_suite"))
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column="axis_id")
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="congestion_index", min_value=0.0, max_value=1.0, mostly=1.0
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeGreaterThan(
                column="free_flow_speed_kmh", value=0.0, strictly=True, mostly=1.0
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="traffic_state",
                value_set=["FLUID", "MODERATE", "CONGESTED", "CLOSED", "UNKNOWN"],
            )
        )

        result = batch.validate(expect=suite)
        if not result.success:
            failed = [
                r.expectation_config.type
                for r in result.results
                if not r.success
            ]
            raise AssertionError(f"[GE] Échec des contrôles qualité Silver : {failed}")
        print(f"[GE] Validation Great Expectations réussie sur {total} lignes.")

    except ImportError:
        # Contrôle équivalent si great_expectations n'est pas installé dans .venv
        null_axes = df.filter(F.col("axis_id").isNull() | (F.trim(F.col("axis_id")) == "")).count()
        bad_cong = df.filter(
            F.col("congestion_index").isNotNull()
            & ((F.col("congestion_index") < 0.0) | (F.col("congestion_index") > 1.0))
        ).count()
        bad_ff = df.filter(
            F.col("free_flow_speed_kmh").isNotNull() & (F.col("free_flow_speed_kmh") <= 0.0)
        ).count()
        if null_axes > 0 or bad_cong > 0 or bad_ff > 0:
            raise AssertionError(
                f"[GE-FALLBACK] Anomalies détectées : null_axes={null_axes}, bad_cong={bad_cong}, bad_ff={bad_ff}"
            )
        print(f"[GE-FALLBACK] Contrôles qualité validés sur {total} lignes (installez great_expectations pour le rapport GX).")