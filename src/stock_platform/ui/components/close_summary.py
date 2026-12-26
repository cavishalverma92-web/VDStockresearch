"""Presentation of the reviewed sample. Job status never establishes a close."""

from html import escape


def close_board(breadth, coverage, stale_count, events):
    saved = coverage.newest_trade_date if coverage else None
    compared = breadth.compared_symbols
    expected = breadth.expected
    saved_label = saved.strftime("%d %b %Y") if saved else "No saved prices"
    if breadth.latest_trade_date and breadth.previous_date and expected is not None:
        title = f"{breadth.previous_date:%d %b %Y} → {breadth.latest_trade_date:%d %b %Y}"
        note = f"{compared} of {expected} stocks compared · {breadth.excluded} excluded"
    else:
        title = "No reviewed pair yet"
        note = "Confirm two trading dates, source and corporate actions before comparing prices."
    band = ""
    if compared:
        pieces = [
            ("Up", breadth.advances, "#61d9bb"),
            ("Flat", breadth.unchanged, "#cbd9df"),
            ("Down", breadth.declines, "#ff9989"),
        ]
        strips = "".join(
            f'<span style="flex:{n};background:{color}"></span>' for _, n, color in pieces if n
        )
        labels = "".join(
            f'<span><i style="background:{color}"></i>{n} {name.lower()}</span>'
            for name, n, color in pieces
        )
        band = f'<div class="desk-band" aria-hidden="true">{strips}</div><div class="desk-key">{labels}</div>'
    elif expected is not None:
        band = "<small>No stocks have two comparable closes.</small>"
    stock_count = coverage.distinct_symbols if coverage else 0
    return f"""
    <div class="desk-board">
        <section><div class="desk-label">Close comparison · IST</div>
        <strong>{escape(title)}</strong><small>{escape(note)}</small>{band}</section>
        <section><div class="desk-label">Latest saved price</div>
        <strong>{saved_label}</strong><small>Newest date across all saved stocks</small>
        <div class="desk-summary">
        <span><b>{stock_count:,}</b>Stocks saved</span>
        <span><b>{stale_count:,}</b>Stale stocks</span>
        <span><b>{events:,}</b>Event rows</span>
        </div></section>
    </div>"""
