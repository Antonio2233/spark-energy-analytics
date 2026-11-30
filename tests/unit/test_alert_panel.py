from datetime import datetime, timedelta

import pandas as pd
from streamlit.testing.v1 import AppTest

from spain_electricity.alert_ui import prepare_monitoring
from spain_electricity.charts import LIGHT, residual_monitor_chart


def monitoring_rows():
    rows = []
    for index, (status, error, alerted) in enumerate(
        [
            ("complete", 10.0, False),
            ("complete", -90.0, True),
            ("provisional", 100.0, True),
            ("missing_weather", None, True),
            ("complete", None, True),
        ]
    ):
        rows.append(
            {
                "hour_utc": datetime(2026, 11, 29, 8) + timedelta(hours=index),
                "avg_demand_mw": 30000.0,
                "expected_demand_mw": None if error is None else 30000.0 - error,
                "demand_error_mw": error,
                "alert_threshold_mw": 50.0,
                "prediction_status": status,
                "demand_alert": alerted,
                "n_readings": 8 if status == "provisional" else 12,
            }
        )
    return pd.DataFrame(rows)


def test_panel_does_not_count_incomplete_or_missing_hours_as_alerts():
    data = prepare_monitoring(monitoring_rows())
    assert data.flagged.tolist() == [False, True, False, False, False]
    assert data.eligible.tolist() == [True, True, False, False, False]
    assert data.state.iloc[-1] == "No estimate"
    spec = residual_monitor_chart(data, LIGHT).to_dict()
    assert "negative_threshold" in str(spec) and "demand_error_mw" in str(spec)


def render_panel(rows):
    """AppTest script: imports live inside, because the script runs outside this module."""
    from spain_electricity.alert_ui import render_monitoring
    from spain_electricity.charts import LIGHT

    render_monitoring(rows, LIGHT)


def test_panel_renders_missing_latest_hour_and_collapsed_audit():
    # Rows are passed in, not imported from tests/: tests is not a package, so that import
    # only worked when the repository root happened to be on sys.path.
    app = AppTest.from_function(render_panel, args=(monitoring_rows(),)).run()
    assert not app.exception
    values = {metric.label: metric.value for metric in app.metric}
    assert values["Flagged hours"] == "1"
    assert values["Evaluable hours"] == "2/5"
    assert any("not an all-clear" in message.value for message in app.info)
    assert any(expander.label == "Hourly audit trail" for expander in app.expander)
