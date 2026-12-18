"""Streamlit composition root for the live StreamGuard dashboard."""

import json
import os
from datetime import UTC, datetime, timedelta
from html import escape
from pathlib import Path
from typing import cast

import pandas as pd
import requests
import streamlit as st

from dashboard.alert_history import render_alert_history
from dashboard.client import StreamGuardAPI
from dashboard.presentation import (
    format_latency,
    readings_frame,
    render_drift,
    sensor_comparison_figure,
    telemetry_figure,
)
from dashboard.reports import build_anomaly_report, report_to_csv
from dashboard.sidebar import render_sidebar
from dashboard.theme import configure_page

API_URL = os.getenv("API_URL", "http://localhost:8000")
OPERATOR_NAME = os.getenv("OPERATOR_NAME", "dashboard-operator").strip() or "dashboard-operator"


def load_api_key() -> str:
    direct = os.getenv("API_KEY", "").strip()
    key_file = os.getenv("API_KEY_FILE", "").strip()
    if key_file:
        return Path(key_file).read_text(encoding="utf-8").strip()
    return direct


configure_page()
api = StreamGuardAPI(API_URL, api_key=load_api_key(), operator_name=OPERATOR_NAME)

st.markdown(
    """
    <div class="sg-page-head">
        <div class="sg-kicker">Live condition monitoring</div>
        <h1>Sensor operations</h1>
        <p>Telemetry, anomaly review and model health in one working view.</p>
    </div>
    """,
    unsafe_allow_html=True,
)
selected_sensor, history_size, time_range_hours = render_sidebar(api)


def live_dashboard() -> None:
    try:
        health = api.health()
        metrics = api.metrics()
        frame = readings_frame(api.readings(history_size))
        drift = api.drift()
        sensor_status = api.sensor_status()
        sensor_summary = (
            None if selected_sensor == "All sensors" else api.sensor_summary(selected_sensor)
        )
        alerts = api.alerts()
        model_performance = api.model_performance()
        data_quality = api.data_quality(hours=24)
    except requests.RequestException as exc:
        st.error(f"The StreamGuard API is unavailable at {API_URL}: {exc}")
        return

    refreshed_at = datetime.now(UTC)
    st.session_state["last_refreshed_at"] = refreshed_at
    updated_at = refreshed_at.strftime("%H:%M:%S UTC")
    trained_at = pd.to_datetime(health["model_trained_at"], utc=True).strftime("%Y-%m-%d")
    if st.session_state.pop("refresh_notice", False):
        st.success(f"Data refreshed at {updated_at}.")
    st.markdown(
        f"""
        <div class="sg-runtime">
            <div class="sg-runtime-left">
                <span class="sg-dot"></span>
                <span class="sg-runtime-label">Pipeline operational</span>
            </div>
            <div class="sg-runtime-meta">Last refreshed {updated_at}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if model_performance:
        with st.container(border=True):
            st.markdown(
                """
                <div class="sg-panel-head">
                    <div>
                        <div class="sg-panel-title">Model performance history</div>
                        <div class="sg-panel-note">Offline evaluation and operator feedback</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            performance_frame = pd.DataFrame(model_performance)
            performance_frame["evaluated_at"] = pd.to_datetime(
                performance_frame["evaluated_at"], utc=True
            ).dt.strftime("%Y-%m-%d %H:%M UTC")
            st.dataframe(
                performance_frame[
                    [
                        "model_version",
                        "evaluated_at",
                        "precision",
                        "recall",
                        "f1",
                        "promoted",
                        "false_positive_rate",
                    ]
                ],
                hide_index=True,
                use_container_width=True,
                column_config={
                    "model_version": st.column_config.TextColumn("Model"),
                    "evaluated_at": st.column_config.TextColumn("Evaluated"),
                    "precision": st.column_config.NumberColumn("Precision", format="%.3f"),
                    "recall": st.column_config.NumberColumn("Recall", format="%.3f"),
                    "f1": st.column_config.NumberColumn("F1", format="%.3f"),
                    "promoted": st.column_config.CheckboxColumn("Active candidate"),
                    "false_positive_rate": st.column_config.NumberColumn(
                        "False-positive feedback", format="%.1f%%"
                    ),
                },
            )

    if alerts:
        alert_text = "  ·  ".join(alert["message"] for alert in alerts)
        st.warning(f"Attention needed: {alert_text}")
        for alert in alerts:
            if alert["id"] is None:
                continue
            alert_columns = st.columns([5, 1, 1])
            alert_columns[0].caption(alert["message"])
            if alert_columns[1].button("Acknowledge", key=f"ack-{alert['id']}"):
                try:
                    api.acknowledge_alert(alert["id"])
                except requests.RequestException as exc:
                    st.error(f"Could not acknowledge alert: {exc}")
                else:
                    st.success("Alert acknowledged.")
                    st.rerun()
            if alert_columns[2].button("Resolve", key=f"resolve-{alert['id']}"):
                try:
                    api.resolve_alert(alert["id"])
                except requests.RequestException as exc:
                    st.error(f"Could not resolve alert: {exc}")
                else:
                    st.success("Alert resolved.")
                    st.rerun()

    with st.container(border=True):
        st.markdown(
            """
            <div class="sg-panel-head">
                <div>
                    <div class="sg-panel-title">Data quality</div>
                    <div class="sg-panel-note">
                        Invalid-message categories over the last 24 hours
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if not data_quality["buckets"]:
            st.success("No invalid messages in the selected window.")
        else:
            quality_frame = pd.DataFrame(data_quality["buckets"])
            quality_frame["bucket"] = pd.to_datetime(quality_frame["bucket"], utc=True)
            quality_frame["series"] = quality_frame.apply(
                lambda row: f"{row['sensor_id'] or 'unknown'} · {row['category']}", axis=1
            )
            chart = quality_frame.pivot(index="bucket", columns="series", values="count").fillna(0)
            st.bar_chart(chart, use_container_width=True)
            st.caption(f"{data_quality['total_invalid']:,} invalid message(s) categorized")

    with st.container(border=True):
        st.markdown(
            """
            <div class="sg-panel-head">
                <div>
                    <div class="sg-panel-title">Sensor health</div>
                    <div class="sg-panel-note">
                        Freshness and cumulative anomaly activity by sensor
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if not sensor_status:
            st.info("Waiting for sensor activity.")
        else:
            status_frame = pd.DataFrame(sensor_status)
            status_frame["last_seen"] = pd.to_datetime(status_frame["last_seen"], utc=True)
            status_frame["freshness"] = status_frame["freshness_seconds"].map(
                lambda seconds: f"{seconds:.0f}s ago"
            )
            status_frame["state"] = status_frame.apply(
                lambda row: (
                    "Stale"
                    if row["state"] == "stale"
                    else "Anomaly"
                    if row["latest_is_anomaly"]
                    else "Normal"
                ),
                axis=1,
            )
            status_frame["last_seen"] = status_frame["last_seen"].dt.strftime("%H:%M:%S UTC")
            st.dataframe(
                status_frame[
                    [
                        "sensor_id",
                        "last_seen",
                        "freshness",
                        "reading_count",
                        "anomaly_count",
                        "latest_anomaly_score",
                        "state",
                    ]
                ],
                hide_index=True,
                use_container_width=True,
                column_config={
                    "sensor_id": st.column_config.TextColumn("Sensor"),
                    "last_seen": st.column_config.TextColumn("Last reading"),
                    "freshness": st.column_config.TextColumn("Freshness"),
                    "reading_count": st.column_config.NumberColumn("Readings"),
                    "anomaly_count": st.column_config.NumberColumn("Anomalies"),
                    "latest_anomaly_score": st.column_config.NumberColumn(
                        "Latest score", format="%.3f"
                    ),
                    "state": st.column_config.TextColumn("Latest state"),
                },
            )

    if sensor_summary is not None:
        with st.container(border=True):
            st.markdown(
                f"""
                <div class="sg-panel-head">
                    <div>
                        <div class="sg-panel-title">{escape(selected_sensor)} summary</div>
                        <div class="sg-panel-note">Aggregate readings and anomaly behaviour</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            summary_columns = st.columns(5)
            summary_columns[0].metric("Readings", f"{sensor_summary['reading_count']:,}")
            summary_columns[1].metric("Anomaly rate", f"{sensor_summary['anomaly_rate']:.1%}")
            summary_columns[2].metric("Avg temp", f"{sensor_summary['average_temperature']:.1f} °C")
            summary_columns[3].metric("Avg humidity", f"{sensor_summary['average_humidity']:.1f}%")
            summary_columns[4].metric("Peak score", f"{sensor_summary['peak_anomaly_score']:.3f}")

    columns = st.columns(4)
    columns[0].metric("Throughput", f"{metrics['throughput_per_sec']:.1f}/s")
    columns[1].metric("P95 end-to-end", format_latency(metrics["latency_p95_s"]))
    columns[2].metric("Anomalies · 60s", f"{metrics['anomalies_in_window']:,}")
    columns[3].metric("Dead letters", f"{metrics['dlq_total']:,}")

    st.markdown(
        f"""
        <div class="sg-context-line">
            <strong>{metrics['readings_total']:,}</strong> readings processed &nbsp;·&nbsp;
            median latency <strong>{format_latency(metrics['latency_p50_s'])}</strong> &nbsp;·&nbsp;
            model <strong>{escape(health['model_version'])}</strong> &nbsp;·&nbsp;
            threshold <strong>{health['anomaly_threshold']:.3f}</strong> &nbsp;·&nbsp;
            trained <strong>{trained_at}</strong> &nbsp;·&nbsp;
            {time_range_hours:g}-hour telemetry window
        </div>
        """,
        unsafe_allow_html=True,
    )

    window_end = datetime.now(UTC)
    cutoff = window_end - timedelta(hours=time_range_hours)
    window_frame = frame
    if not frame.empty:
        window_frame = cast(pd.DataFrame, frame.loc[frame["ts"] >= cutoff])

    chart_column, alert_column = st.columns([2.2, 1])
    with chart_column:
        with st.container(border=True):
            scope_label = "All sensors" if selected_sensor == "All sensors" else selected_sensor
            st.markdown(
                f"""
                <div class="sg-panel-head">
                    <div>
                        <div class="sg-panel-title">Telemetry</div>
                        <div class="sg-panel-note">{scope_label} · latest available readings</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            chart_frame = window_frame
            if selected_sensor != "All sensors" and not frame.empty:
                chart_frame = cast(
                    pd.DataFrame,
                    chart_frame.loc[chart_frame["sensor_id"] == selected_sensor],
                )
            if chart_frame.empty:
                st.info("Waiting for sensor readings.")
            else:
                st.plotly_chart(
                    telemetry_figure(chart_frame),
                    use_container_width=True,
                    config={"displayModeBar": False, "scrollZoom": False},
                )
                export_name = (
                    "streamguard-readings.csv"
                    if selected_sensor == "All sensors"
                    else f"streamguard-{selected_sensor}.csv"
                )
                st.download_button(
                    "Download readings CSV",
                    data=chart_frame.to_csv(index=False).encode("utf-8"),
                    file_name=export_name,
                    mime="text/csv",
                    use_container_width=True,
                )
                try:
                    historical_csv = api.export_readings_csv(
                        sensor_id=None if selected_sensor == "All sensors" else selected_sensor,
                        since=cutoff.isoformat(),
                        until=window_end.isoformat(),
                    )
                except requests.RequestException as exc:
                    st.caption(f"Historical export unavailable: {exc}")
                else:
                    historical_export_name = (
                        "streamguard-historical-readings.csv"
                        if selected_sensor == "All sensors"
                        else f"streamguard-{selected_sensor}-historical.csv"
                    )
                    st.download_button(
                        "Download historical CSV",
                        data=historical_csv,
                        file_name=historical_export_name,
                        mime="text/csv",
                        use_container_width=True,
                    )

    if selected_sensor == "All sensors" and not frame.empty:
        with st.container(border=True):
            st.markdown(
                """
                <div class="sg-panel-head">
                    <div>
                        <div class="sg-panel-title">Sensor comparison</div>
                        <div class="sg-panel-note">
                            Anomaly score trends across sensors in the selected window
                        </div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            comparison_frame = window_frame
            if comparison_frame.empty:
                st.info("No readings in the selected time range.")
            else:
                st.plotly_chart(
                    sensor_comparison_figure(comparison_frame),
                    use_container_width=True,
                    config={"displayModeBar": False, "scrollZoom": False},
                )

    with alert_column:
        with st.container(border=True):
            st.markdown(
                """
                <div class="sg-panel-head">
                    <div>
                        <div class="sg-panel-title">Anomaly review</div>
                        <div class="sg-panel-note">Most recent flagged readings in this view</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            alert_frame = cast(
                pd.DataFrame, window_frame.loc[window_frame["is_anomaly"]]
            ).sort_values(by="ts", ascending=False)
            if alert_frame.empty:
                st.markdown(
                    """
                    <div class="sg-empty">
                        <div class="sg-empty-title">No anomalies in the current window</div>
                        <div class="sg-empty-copy">
                            New model flags will appear here automatically.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
            else:
                display = (
                    cast(
                        pd.DataFrame,
                        alert_frame.loc[
                            :,
                            [
                                "ts",
                                "sensor_id",
                                "anomaly_score",
                                "temperature",
                                "humidity",
                                "vibration",
                            ],
                        ],
                    )
                    .head(20)
                    .copy()
                )
                timestamp_series = cast(pd.Series, display["ts"])
                display["ts"] = timestamp_series.dt.strftime("%H:%M:%S")
                st.dataframe(
                    display,
                    hide_index=True,
                    use_container_width=True,
                    height=510,
                    column_config={
                        "ts": st.column_config.TextColumn("Time", width="small"),
                        "sensor_id": st.column_config.TextColumn("Sensor", width="small"),
                        "anomaly_score": st.column_config.NumberColumn("Score", format="%.3f"),
                        "temperature": st.column_config.NumberColumn("Temp", format="%.1f °C"),
                        "humidity": st.column_config.NumberColumn("Humidity", format="%.1f%%"),
                        "vibration": st.column_config.NumberColumn("Vibration", format="%.2f"),
                    },
                )
                with st.expander("Inspect anomaly details"):
                    options = list(range(len(display)))
                    selected_index = st.selectbox(
                        "Anomaly event",
                        options,
                        format_func=lambda index: (
                            f"{display.iloc[index]['ts']} · "
                            f"{display.iloc[index]['sensor_id']} · "
                            f"score {display.iloc[index]['anomaly_score']:.3f}"
                        ),
                    )
                    selected = alert_frame.iloc[selected_index]
                    detail = build_anomaly_report(
                        sensor_id=str(selected["sensor_id"]),
                        timestamp=selected["ts"].isoformat(),
                        temperature=float(selected["temperature"]),
                        humidity=float(selected["humidity"]),
                        vibration=float(selected["vibration"]),
                        anomaly_score=float(selected["anomaly_score"]),
                        is_anomaly=bool(selected["is_anomaly"]),
                        model_version=str(selected["model_version"]),
                        anomaly_threshold=health["anomaly_threshold"],
                        selected_time_range_hours=time_range_hours,
                        report_generated_at=datetime.now(UTC).isoformat(),
                        api_url=API_URL,
                    )
                    st.json(detail)
                    report_columns = st.columns(2)
                    report_columns[0].download_button(
                        "Download JSON report",
                        data=json.dumps(detail, indent=2),
                        file_name=f"streamguard-anomaly-{detail['sensor_id']}.json",
                        mime="application/json",
                        use_container_width=True,
                    )
                    report_columns[1].download_button(
                        "Download CSV report",
                        data=report_to_csv(detail),
                        file_name=f"streamguard-anomaly-{detail['sensor_id']}.csv",
                        mime="text/csv",
                        use_container_width=True,
                    )

    with st.container(border=True):
        st.markdown(
            """
            <div class="sg-panel-head">
                <div>
                    <div class="sg-panel-title">Dead-letter recovery</div>
                    <div class="sg-panel-note">
                        Review rejected payloads and replay them after resolving the cause
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        try:
            dlq_events = api.dlq_events(limit=20)
        except requests.RequestException as exc:
            st.warning(f"Could not load dead-letter events: {exc}")
        else:
            if not dlq_events:
                st.success("No pending dead-letter events.")
            else:
                for event in dlq_events:
                    event_key = f"dlq-{event['id']}"
                    with st.expander(
                        f"#{event['id']} · {event['error']} · {event['replay_attempts']} attempts"
                    ):
                        st.caption(event["received_at"])
                        replacement = st.text_area(
                            "Payload (edit to repair before replay)",
                            value=event["raw_payload"],
                            key=f"payload-{event['id']}",
                            height=130,
                        )
                        if event["replay_last_error"]:
                            st.warning(f"Last replay failed: {event['replay_last_error']}")
                        validate_col, replay_col = st.columns(2)
                        if validate_col.button("Validate", key=f"validate-{event['id']}"):
                            try:
                                payload = json.loads(replacement)
                                if not isinstance(payload, dict):
                                    raise ValueError("payload must be a JSON object")
                                result = api.validate_dlq(event["id"], payload)
                            except ValueError as exc:
                                st.error(f"Invalid replacement JSON: {exc}")
                            except requests.RequestException as exc:
                                st.error(f"Validation failed: {exc}")
                            else:
                                if result["valid"]:
                                    st.success("Payload matches the sensor reading contract.")
                                else:
                                    errors = result["errors"]
                                    st.error(f"Payload is invalid: {errors}")
                        if replay_col.button("Replay payload", key=event_key):
                            try:
                                payload = json.loads(replacement)
                                if not isinstance(payload, dict):
                                    raise ValueError("payload must be a JSON object")
                                api.replay_dlq(event["id"], payload)
                            except ValueError as exc:
                                st.error(f"Invalid replacement JSON: {exc}")
                            except requests.RequestException as exc:
                                st.error(f"Replay failed: {exc}")
                            else:
                                st.success("Message delivered back to the sensor topic.")
                                st.rerun()

    st.markdown("<br>", unsafe_allow_html=True)
    with st.container(border=True):
        st.markdown(
            """
            <div class="sg-panel-head">
                <div>
                    <div class="sg-panel-title">Model drift</div>
                    <div class="sg-panel-note">
                        Live feature distributions compared with training
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        render_drift(drift)


live_tab, history_tab = st.tabs(["Live operations", "Alert history"])
with live_tab:
    live_dashboard()
with history_tab:
    render_alert_history(api)
