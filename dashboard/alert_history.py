"""Alert history controls for the dashboard."""

from datetime import UTC, date, datetime, timedelta

import pandas as pd
import requests
import streamlit as st

from dashboard.client import StreamGuardAPI


def render_alert_history(api: StreamGuardAPI) -> None:
    st.subheader("Alert history")
    st.caption("Review active, acknowledged, and resolved operational alerts.")
    filter_columns = st.columns([1, 1, 1])
    severity = filter_columns[0].selectbox("Severity", ["All", "warning", "critical"])
    sensor_id = filter_columns[1].text_input("Sensor", placeholder="All sensors")
    start_date = filter_columns[2].date_input("From date", value=date.today() - timedelta(days=7))
    try:
        records = api.alert_history(
            limit=500,
            severity=None if severity == "All" else severity,
            sensor_id=sensor_id.strip() or None,
            since=datetime.combine(start_date, datetime.min.time(), tzinfo=UTC).isoformat(),
        )
    except requests.RequestException as exc:
        st.error(f"Could not load alert history: {exc}")
        return
    if not records:
        st.info("No alerts match the selected filters.")
        return
    frame = pd.DataFrame(records)
    frame["status"] = frame.apply(
        lambda row: "Resolved"
        if row["resolved_at"]
        else "Acknowledged"
        if row["acknowledged_at"]
        else "Active",
        axis=1,
    )
    frame["last_seen"] = pd.to_datetime(frame["last_seen"], utc=True).dt.strftime(
        "%Y-%m-%d %H:%M UTC"
    )
    frame["actor"] = frame["resolved_by"].fillna(frame["acknowledged_by"])
    frame["feedback"] = frame["feedback_label"].fillna("—")
    st.dataframe(
        frame[["last_seen", "severity", "sensor_id", "message", "status", "actor", "feedback"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "last_seen": st.column_config.TextColumn("Last seen"),
            "severity": st.column_config.TextColumn("Severity"),
            "sensor_id": st.column_config.TextColumn("Sensor"),
            "message": st.column_config.TextColumn("Message"),
            "status": st.column_config.TextColumn("Status"),
            "actor": st.column_config.TextColumn("Handled by"),
            "feedback": st.column_config.TextColumn("Model feedback"),
        },
    )
    model_alerts = [record for record in records if record["code"] == "anomaly_detected"]
    if model_alerts:
        st.caption("Label reviewed anomaly alerts to improve model performance tracking.")
        for record in model_alerts:
            if record["id"] is None or record["feedback_label"]:
                continue
            feedback_columns = st.columns([5, 1, 1])
            feedback_columns[0].caption(f"{record['sensor_id'] or 'sensor'} · {record['message']}")
            if feedback_columns[1].button("False positive", key=f"fp-{record['id']}"):
                try:
                    api.alert_feedback(record["id"], "false_positive")
                except requests.RequestException as exc:
                    st.error(f"Could not save feedback: {exc}")
                else:
                    st.success("False-positive feedback saved.")
                    st.rerun()
            if feedback_columns[2].button("Confirmed", key=f"confirmed-{record['id']}"):
                try:
                    api.alert_feedback(record["id"], "confirmed_anomaly")
                except requests.RequestException as exc:
                    st.error(f"Could not save feedback: {exc}")
                else:
                    st.success("Confirmed-anomaly feedback saved.")
                    st.rerun()
    st.download_button(
        "Download alert report",
        data=frame.to_csv(index=False).encode("utf-8"),
        file_name="streamguard-alert-history.csv",
        mime="text/csv",
        use_container_width=True,
    )
