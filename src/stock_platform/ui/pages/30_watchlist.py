"""Local research shortlist."""

import streamlit as st

from stock_platform.analytics.scanner import (
    enrich_watchlist_with_latest_scores,
    fetch_watchlist_items,
    update_watchlist_reviews,
    watchlist_to_frame,
)
from stock_platform.ui.components.common import desk_link, open_research
from stock_platform.ui.components.layout import render_page_shell
from stock_platform.ui.components.valuation_cases import watch_prices

render_page_shell(
    "Watchlist", "Keep your research notes together and decide which stock to review next."
)
if message := st.session_state.pop("watchlist_saved", None):
    st.success(message)
show_inactive = st.checkbox("Include inactive stocks")
frame = watchlist_to_frame(fetch_watchlist_items(active_only=not show_inactive))
if frame.empty:
    st.info(
        "Your shortlist is empty. Open Stock Research and choose Add to Watchlist to save a stock here."
    )
    desk_link("10_stock_research", "Find a stock", "search")
    st.stop()

frame = enrich_watchlist_with_latest_scores(frame)
statuses = ["watch", "deep_dive", "avoid", "done"]
left, right = st.columns([2, 1])
search = left.text_input("Find a saved stock", placeholder="Search by ticker, tag or note")
status = right.selectbox(
    "Review status", ["All", *statuses], format_func=lambda s: s.replace("_", " ").title()
)
if status != "All":
    frame = frame[frame.review_status == status]
if search.strip():
    matches = (
        frame[["symbol", "tags", "notes", "reason"]]
        .fillna("")
        .astype(str)
        .apply(lambda col: col.str.contains(search.strip(), case=False, regex=False))
    )
    frame = frame[matches.any(axis=1)]
if frame.empty:
    st.info("No stocks match. Clear the search or select All review statuses.")
    st.stop()

st.subheader(f"Review list · {len(frame)}")
watch_prices(frame.symbol.tolist())
st.caption(
    "Write your thesis and what would change it. Save before filtering or opening research. Clear Active to archive a stock."
)
display = frame[
    [
        "symbol",
        "review_status",
        "notes",
        "tags",
        "active",
        "reason",
        "source_universe",
        "latest_run_id",
        "updated_at",
    ]
].reset_index(drop=True)
edited = st.data_editor(
    display,
    width="stretch",
    hide_index=True,
    column_order=["symbol", "review_status", "reason", "notes", "tags", "active"],
    column_config={
        "symbol": st.column_config.TextColumn("Stock", pinned=True),
        "review_status": st.column_config.SelectboxColumn(
            "Review status", options=statuses, required=True
        ),
        "active": st.column_config.CheckboxColumn("Active"),
        "notes": st.column_config.TextColumn(
            "Risks & review notes",
            width="medium",
            help="Which result or observation would invalidate the thesis? Include a date to check.",
        ),
        "tags": "Tags",
        "reason": st.column_config.TextColumn(
            "Thesis / reason", help="What must be true for this company to meet your expectations?"
        ),
        "source_universe": "Added from",
        "updated_at": "Last edit",
        "latest_run_id": "Last scan",
    },
    disabled=["symbol", "source_universe", "latest_run_id", "updated_at"],
)
fields = ["review_status", "notes", "tags", "active", "reason"]
changed = (
    edited[fields]
    .astype("string")
    .fillna("")
    .ne(display[fields].astype("string").fillna(""))
    .any(axis=1)
)
save, export = st.columns(2)
if save.button(
    "Save review edits", type="primary", icon=":material/save:", disabled=not changed.any()
):
    count = update_watchlist_reviews(edited.loc[changed].to_dict(orient="records"))
    st.session_state["watchlist_saved"] = (
        f"Saved changes to {count} stock{'s' if count != 1 else ''}."
    )
    st.rerun()
if changed.any():
    st.caption(f"{int(changed.sum())} unsaved edits. Save before opening research.")
export.download_button(
    "Download filtered CSV",
    data=edited.to_csv(index=False),
    file_name="research_watchlist.csv",
    mime="text/csv",
    icon=":material/download:",
)
pick, go = st.columns([2, 1], vertical_alignment="bottom")
selected = pick.selectbox("Open stock research", display.symbol.tolist())
if go.button("Open research", disabled=bool(changed.any()), icon=":material/query_stats:"):
    open_research(selected)
