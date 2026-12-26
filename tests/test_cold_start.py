"""Each import and page must work without relying on earlier imports."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PAGES = sorted((ROOT / "src/stock_platform/ui/pages").glob("*.py"))
PROBE = """
import os, sys, runpy, pathlib
root = pathlib.Path.cwd()
sys.path[:0] = [str(root/'src'), sys.argv[1]]
violations=[]
def restrict(event, args):
    if event == 'socket.connect':
        violations.append("network")
        raise AssertionError("Network disabled")
    if event == 'open' and isinstance(args[0], str) and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT):
        if args[0] != os.devnull and not pathlib.Path(args[0]).resolve().is_relative_to(root):
            violations.append("outside scratch")
            raise AssertionError("Write outside scratch")
sys.addaudithook(restrict)
target = sys.argv[2]
if target.endswith(".py"):
    import pandas as pd
    import yfinance
    yfinance.download = lambda *args, **kwargs: pd.DataFrame()
    from streamlit.testing.v1 import AppTest
    app = AppTest.from_file(str(root/'src/stock_platform/ui'/target),default_timeout=45).run()
    assert not app.exception, [e.message for e in app.exception]
    assert "kiteconnect" not in sys.modules
    assert app.metric or app.button or app.info or app.error
    assert all("No price data" in err.value for err in app.error)
elif target == 'cli':
    sys.argv = ['refresh_eod_candles', '--help']
    runpy.run_module('stock_platform.jobs.refresh_eod_candles',run_name='__main__')
else:
    __import__('stock_platform.'+target)
assert not violations,violations
"""


@pytest.mark.parametrize(
    "target",
    [
        "scoring",
        "data.providers",
        "data.validators",
        "alerts.rules",
        "analytics.fundamentals.importer",
        "cli",
        "streamlit_app.py",
        *("pages/" + p.name for p in PAGES),
    ],
)
def test_clean_process(tmp_path, target):
    import pandas

    for name in ("src/stock_platform", "alembic", "config"):
        shutil.copytree(
            ROOT / name, tmp_path / name, ignore=shutil.ignore_patterns("__pycache__", "*.pyc")
        )
    shutil.copy(ROOT / "alembic.ini", tmp_path)
    (tmp_path / "data/sample").mkdir(parents=True)
    shutil.copy(ROOT / "data/sample/fundamentals_annual_sample.csv", tmp_path / "data/sample")
    env = {
        k: v
        for k, v in os.environ.items()
        if k.upper() in {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT"}
    }
    env.update(
        dict.fromkeys(
            ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TMP", "TEMP", "TMPDIR"),
            str(tmp_path),
        )
    )
    env.update(
        DATABASE_URL="sqlite:///" + (tmp_path / "data/probe.db").as_posix(),
        STREAMLIT_BROWSER_GATHER_USAGE_STATS="false",
    )
    proc = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-S",
            "-c",
            PROBE,
            str(Path(pandas.__file__).resolve().parents[1]),
            target,
        ],
        cwd=tmp_path,
        env=env,
        timeout=100,
        capture_output=True,
        text=True,
        errors="replace",
    )
    assert proc.returncode == 0, proc.stderr[-1800:]
    if target == "cli":
        assert "--dry-run" in proc.stdout
