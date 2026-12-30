"""A live view of the gold tables. Run: streamlit run app/dashboard.py"""

import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from stockcdc.config import Settings
from stockcdc.evaluate import freshness

settings = Settings()


def load(layer: str, name: str) -> pd.DataFrame:
    return DeltaTable(settings.table(layer, name)).to_pandas()


st.set_page_config(page_title="Live stock", layout="wide")
st.title("Live stock")


@st.fragment(run_every="5s")
def live() -> None:
    try:
        position, alerts = load("gold", "stock_position"), load("gold", "stockout_alerts")
        demand, batches = load("gold", "demand_hourly"), load("ops", "batches")
        quarantined = len(load("ops", "quarantine"))
    except TableNotFoundError:
        st.info("Waiting for the first batch. Start the pipeline with `stockcdc pipeline`.")
        return
    if position.empty:
        st.info("The tables are there, but no stock has arrived yet.")
        return

    st.caption(f"Shop time {position['as_of'].max():%d %b %Y, %H:%M} UTC")
    delay = freshness(settings)
    out, risk = (position["status"] == "out").sum(), (position["status"] == "at_risk").sum()
    for column, (label, value) in zip(st.columns(5), [
        ("Items tracked", f"{len(position):,}"),
        ("Out of stock", f"{out:,}"),
        ("Will run out before the next delivery", f"{risk:,}"),
        ("Median delay, shop to here", f"{delay['p50_s']:.1f} s"),
        ("Events in quarantine", f"{quarantined:,}"),
    ], strict=True):
        column.metric(label, value)

    st.subheader("Open alerts, least cover first")
    still_open = alerts[alerts["closed_at"].isna()][["sku", "location_id", "opened_at"]]
    now = position[["sku", "location_id", "available", "demand_per_hour", "hours_of_cover", "hours_to_delivery"]]
    table = still_open.merge(now, on=["sku", "location_id"]).sort_values("hours_of_cover", na_position="first")
    st.dataframe(table.round(1), hide_index=True, width="stretch")

    left, right = st.columns(2)
    left.subheader("Units ordered per hour")
    left.line_chart(demand.groupby("hour")["units"].sum())
    right.subheader("Events per batch")
    right.line_chart(batches.sort_values("batch_id").set_index("batch_id")["events"])


live()
