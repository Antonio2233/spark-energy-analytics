import json
from datetime import datetime

import pytest
from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer

from spain_electricity import streaming, views

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mode, expected", [("live", 200.0), ("replay", 100.0)])
def test_stream_uses_selected_model_and_preserves_other_version(spark, paths, monkeypatch, mode, expected):
    folder = paths.models / "demand"
    for subfolder, value in [(folder, 100), (folder / "update", 200)]:
        pipeline = Pipeline(
            stages=[
                SQLTransformer(statement=f"SELECT *, CAST({value} AS DOUBLE) AS prediction FROM __THIS__")
            ]
        )
        pipeline.fit(spark.range(1)).write().save(str(subfolder / "pipeline"))
    (folder / "metrics.json").write_text(
        json.dumps({"alert_threshold_mw": 40, "update": {"train_until": "2026-10-31"}})
    )
    selected = paths.with_stream(mode)
    landing = selected.landing / "ree_generation"
    landing.mkdir(parents=True)
    payload = {
        "valoresHorariosGeneracion": [
            {
                "ts": f"2026-11-29 10:{minute:02d}",
                "dem": 150.0,
                "eol": 10.0,
                "solFot": 10.0,
                "solTer": 0.0,
                "hid": 10.0,
            }
            for minute in range(0, 60, 5)
        ]
    }
    (landing / "capture.jsonp").write_text("cb(" + json.dumps(payload) + ");")
    monkeypatch.setattr(
        streaming,
        "monitoring_weather",
        lambda *_: spark.createDataFrame(
            [(datetime(2026, 11, 29, 9), 10.0)], "hour_utc timestamp, temperature_c double"
        ),
    )
    queries = streaming.start_stream(spark, selected, available_now=True)
    try:
        for query in queries:
            query.awaitTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
    predictions = views.live_predictions(spark, selected)
    assert len(predictions) == 1
    assert predictions.expected_demand_mw.iloc[0] == expected
    assert predictions.model_version.iloc[0] == ("update" if mode == "live" else "main")
    assert bool(predictions.demand_alert.iloc[0]) is True
    assert int(predictions.n_readings.iloc[0]) == 12
    checkpoint = "hourly_demand_update" if mode == "live" else "hourly_demand"
    assert (selected.checkpoints / checkpoint).exists()
    assert not (selected.stream_output / ("hourly" if mode == "live" else "hourly_update")).exists()
