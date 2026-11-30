"""A control panel for bounded hourly residuals, coverage and transparent screening alerts."""

import math

import pandas as pd
import streamlit as st

from spain_electricity import charts

STATUS_NAMES = {
    "provisional": "Provisional hour",
    "missing_weather": "Missing weather",
    "unavailable": "No estimate",
}


def prepare_monitoring(frame: pd.DataFrame) -> pd.DataFrame:
    """Classify small, already aggregated UI results without treating missing inputs as normal."""
    data = frame.copy().sort_values("hour_utc")
    data["hour_utc"] = pd.to_datetime(data.hour_utc, utc=True).dt.tz_localize(None).astype("datetime64[ns]")
    numeric = ["avg_demand_mw", "expected_demand_mw", "demand_error_mw", "alert_threshold_mw"]
    finite = data[numeric].notna().all(axis=1) & data[numeric].abs().lt(float("inf")).all(axis=1)
    data["eligible"] = (
        (data.prediction_status == "complete")
        & finite
        & (data.alert_threshold_mw > 0)
        & (data.n_readings >= 12)
    )
    data["flagged"] = data.eligible & data.demand_alert.fillna(False).astype(bool)
    data["state"] = data.prediction_status.map(STATUS_NAMES).fillna("No estimate")
    data.loc[data.prediction_status == "complete", "state"] = "No estimate"
    data.loc[data.eligible, "state"] = "Within threshold"
    data.loc[data.flagged, "state"] = "Deviation alert"
    data["negative_threshold"] = -data.alert_threshold_mw
    return data


def _format(value, suffix=" MW") -> str:
    return "Unavailable" if pd.isna(value) or not math.isfinite(value) else f"{value:+,.0f}{suffix}"


def render_monitoring(frame: pd.DataFrame, theme: charts.ChartTheme, *, historical: bool = False) -> None:
    """Show screening state, coverage, a residual timeline and an optional audit trail."""
    st.subheader("Anomaly control")
    st.caption(
        "Demand deviations and observation readiness. A screening alert does not confirm a grid incident."
    )
    if frame.empty:
        st.info(
            "Waiting for hourly estimates. Monitoring will start when matching observations are available."
        )
        return
    data = prepare_monitoring(frame)
    latest = data.iloc[-1]
    eligible = data[data.eligible]
    flagged = data[data.flagged].sort_values("hour_utc", ascending=False)
    if latest.state == "Deviation alert":
        st.warning(
            "Latest complete hour exceeds the deviation threshold. Inspect the residual and data quality."
        )
    elif latest.state == "Within threshold":
        st.success("Latest complete hour is within the screening threshold.")
    elif latest.state == "Provisional hour":
        st.info("The newest hour is still collecting observations. No alert is issued until it is complete.")
    elif latest.state == "Missing weather":
        st.warning("Weather is missing for the newest hour. Its estimate and alert are withheld.")
    else:
        st.info("No valid estimate for the newest hour. This is not an all-clear signal.")
    st.caption(f"Latest observation hour: {latest.hour_utc:%d %b %Y, %H:%M} UTC")
    columns = st.columns(4)
    columns[0].metric(
        "Flagged hours", str(len(flagged)), help="Complete hours that exceeded the threshold in this window."
    )
    columns[1].metric(
        "Evaluable hours",
        f"{len(eligible)}/{len(data)}",
        help="Hours with a complete observation, estimate and valid threshold.",
    )
    columns[2].metric("Latest residual", _format(latest.demand_error_mw))
    columns[3].metric(
        "Screening threshold",
        "Unavailable" if pd.isna(latest.alert_threshold_mw) else f"{latest.alert_threshold_mw:,.0f} MW",
    )
    readings = int(latest.n_readings) if pd.notna(latest.n_readings) else 0
    st.progress(
        min(1.0, max(0.0, readings / 12)),
        text=f"Newest hour: {readings}/12 five-minute readings. Weather readiness is checked separately.",
    )
    if historical:
        st.caption(
            "Historical evaluation estimates; the live model selection does not change these saved results."
        )
    elif "model_train_until" in data and pd.notna(latest.model_train_until):
        label = "Updated demand model" if latest.model_version == "update" else "Main demand model"
        st.caption(
            f"{label} trained through {latest.model_train_until}. "
            "Earlier-model monitoring results are kept separate."
        )
    st.altair_chart(charts.residual_monitor_chart(data, theme), width="stretch")
    st.markdown("**Flagged hours in this window**")
    if flagged.empty:
        if eligible.empty:
            st.info("No complete, evaluable hours yet. No conclusion about anomalies can be drawn.")
        else:
            st.caption("No threshold exceedances among the complete, evaluable hours.")
    for row in flagged.head(3).itertuples():
        with st.container(border=True):
            st.markdown(f"**{row.hour_utc:%d %b, %H:%M} UTC** - deviation alert")
            cells = st.columns(3)
            cells[0].metric("Observed", f"{row.avg_demand_mw:,.0f} MW")
            cells[1].metric("Estimated", f"{row.expected_demand_mw:,.0f} MW")
            cells[2].metric("Residual", _format(row.demand_error_mw))
            direction = "above" if row.demand_error_mw > 0 else "below"
            st.caption(
                f"Observed demand is {direction} the estimate. Absolute deviation: "
                f"{abs(row.demand_error_mw) / row.alert_threshold_mw:.2f} times the threshold."
            )
    if len(flagged) > 3:
        st.caption(
            f"Showing the latest 3 of {len(flagged)} flagged hours; all are listed in the audit trail."
        )
    with st.expander("Hourly audit trail", expanded=False):
        st.dataframe(
            data.sort_values("hour_utc", ascending=False)[
                [
                    "hour_utc",
                    "state",
                    "avg_demand_mw",
                    "expected_demand_mw",
                    "demand_error_mw",
                    "alert_threshold_mw",
                    "n_readings",
                    "flagged",
                ]
            ],
            hide_index=True,
            width="stretch",
        )
    st.caption(
        "The threshold is the 99th percentile of the main model's 2025 validation errors; the live update "
        "reuses it. "
        "It is a screening rule, not a confidence interval. Model bias can also trigger alerts; "
        "missing weather and incomplete hours never do."
    )
