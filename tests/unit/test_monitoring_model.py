import json

from spain_electricity.models import monitoring_config


def test_updated_model_is_live_only_and_has_separate_sink(paths):
    folder = paths.models / "demand"
    (folder / "update" / "pipeline" / "metadata").mkdir(parents=True)
    (folder / "update" / "pipeline" / "metadata" / "_SUCCESS").touch()
    (folder / "metrics.json").write_text(
        json.dumps({"alert_threshold_mw": 50, "update": {"train_until": "2026-10-31"}})
    )
    live = monitoring_config(paths, live=True)
    replay = monitoring_config(paths, live=False)
    assert live["version"] == "update" and live["train_until"] == "2026-10-31"
    assert live["pipeline"] == folder / "update" / "pipeline"
    assert live["output"] != replay["output"]
    assert replay["version"] == "main" and replay["output"] == "hourly"
    assert replay["train_until"] == "2025-12-31"
    assert live["threshold"] == replay["threshold"] == 50
    (folder / "update" / "pipeline" / "metadata" / "_SUCCESS").unlink()
    assert monitoring_config(paths, live=True)["version"] == "main"


def test_no_model_report_keeps_monitoring_unavailable(paths):
    assert monitoring_config(paths, live=True) is None
