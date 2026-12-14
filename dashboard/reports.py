"""Exportable investigation report builders for the dashboard."""

import csv
import io
from typing import TypedDict


class ReportSource(TypedDict):
    api_url: str
    endpoint: str


class AnomalyReport(TypedDict):
    report_type: str
    sensor_id: str
    timestamp: str
    temperature: float
    humidity: float
    vibration: float
    anomaly_score: float
    is_anomaly: bool
    model_version: str
    anomaly_threshold: float
    selected_time_range_hours: float
    report_generated_at: str
    data_source: ReportSource


def build_anomaly_report(
    *,
    sensor_id: str,
    timestamp: str,
    temperature: float,
    humidity: float,
    vibration: float,
    anomaly_score: float,
    is_anomaly: bool,
    model_version: str,
    anomaly_threshold: float,
    selected_time_range_hours: float,
    report_generated_at: str,
    api_url: str,
) -> AnomalyReport:
    """Build the stable JSON contract used by JSON and CSV downloads."""
    return {
        "report_type": "anomaly_investigation",
        "sensor_id": sensor_id,
        "timestamp": timestamp,
        "temperature": temperature,
        "humidity": humidity,
        "vibration": vibration,
        "anomaly_score": anomaly_score,
        "is_anomaly": is_anomaly,
        "model_version": model_version,
        "anomaly_threshold": anomaly_threshold,
        "selected_time_range_hours": selected_time_range_hours,
        "report_generated_at": report_generated_at,
        "data_source": {"api_url": api_url, "endpoint": "/readings/recent"},
    }


def report_to_csv(report: AnomalyReport) -> str:
    """Flatten one report into a portable one-row CSV document."""
    source = report["data_source"]
    row = {key: value for key, value in report.items() if key != "data_source"}
    row["data_source_api_url"] = source["api_url"]
    row["data_source_endpoint"] = source["endpoint"]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(row))
    writer.writeheader()
    writer.writerow(row)
    return output.getvalue()
