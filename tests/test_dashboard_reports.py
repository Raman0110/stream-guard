import json

from dashboard.reports import build_anomaly_report, report_to_csv


def test_anomaly_report_contains_source_and_time_window() -> None:
    report = build_anomaly_report(
        sensor_id="sensor-1",
        timestamp="2026-12-14T10:00:00+00:00",
        temperature=85.0,
        humidity=50.0,
        vibration=4.2,
        anomaly_score=0.93,
        is_anomaly=True,
        model_version="model-v1",
        anomaly_threshold=0.8,
        selected_time_range_hours=6.0,
        report_generated_at="2026-12-14T10:01:00+00:00",
        api_url="http://api:8000",
    )

    assert report["data_source"] == {
        "api_url": "http://api:8000",
        "endpoint": "/readings/recent",
    }
    assert report["selected_time_range_hours"] == 6.0
    assert json.loads(json.dumps(report))["report_type"] == "anomaly_investigation"


def test_anomaly_report_csv_is_flat_and_has_one_data_row() -> None:
    report = build_anomaly_report(
        sensor_id="sensor-2",
        timestamp="2026-12-14T10:00:00+00:00",
        temperature=25.0,
        humidity=50.0,
        vibration=0.4,
        anomaly_score=0.9,
        is_anomaly=True,
        model_version="model-v2",
        anomaly_threshold=0.75,
        selected_time_range_hours=0.25,
        report_generated_at="2026-12-14T10:01:00+00:00",
        api_url="http://localhost:8000",
    )

    csv_report = report_to_csv(report)
    assert "data_source_api_url" in csv_report
    assert "selected_time_range_hours" in csv_report
    assert csv_report.count("\n") == 2
