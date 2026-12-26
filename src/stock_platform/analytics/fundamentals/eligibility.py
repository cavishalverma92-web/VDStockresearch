"""Admission for explicitly reviewed, validated account inputs only."""


def approved_accounts(row) -> bool:
    if row is None or row.get("approved") is not True or str(row.get("status")) != "ok":
        return False
    if not isinstance(row.get("source"), str):
        return False
    source = row.get("source").strip().lower()
    return bool(source) and not any(
        tag in source for tag in ("sample", "test", "demo", "synthetic", "unknown")
    )
