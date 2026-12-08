#!/usr/bin/env python3
"""
run_offline_5days.py — Standalone Offline Latest-Schema NEPSE Replay & Dual-Tunnel Runner (NO TMS).

What it does:
  1. Extracts `app_v3.pkg` into /kaggle/working/nepse_kaggle_app.
  2. Lists available `day_<date>.sqlite` files in `gdrive:Nepse_truth/analysis` (newest first).
  3. Downloads & validates each date against the LATEST schema contract:
       - Analysis: `an_database_identity` has `contract_version='STANDALONE_V3_READABLE_NEUTRAL'` & `schema_version=3`
       - Floorsheet: `fs_db_meta` has `schema='floorsheet_truth_v4'`
       - Index: `idx_meta` has `schema_name='index_truth_v6'` (or `schema_version='6'`)
       - WS: has `ws_ticks`, `ws_quote_state`, `ws_book_state`, `ws_symbol_last`
     Any date with an older or mismatched schema is automatically ignored/deleted.
     Collects up to `--days` (default: 5) valid latest-schema trading days.
  4. Consolidates only the valid latest-schema days into `truth_backup/` via `transfer_database.transfer`.
  5. Starts Market Depth Memory V2 (:8160) + Main Web UI (:7860, `--ws-today-authority YEARLY --no-relay`)
     and opens Cloudflare tunnels for both with ZERO TMS login or WebSockets.
"""

from __future__ import annotations

import argparse
import gzip
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import zipfile
from pathlib import Path

GDRIVE_REMOTE = os.environ.get("NEPSE_GDRIVE_REMOTE", "gdrive:Nepse_truth").strip()
WORK_ROOT = Path(os.environ.get("NEPSE_WORK_ROOT", "/kaggle/working")).resolve()
APP_DIR = WORK_ROOT / "nepse_kaggle_app"
INPUT_DIR = Path(os.environ.get("NEPSE_INPUT_DIR", "/kaggle/input/nepse-new-runner")).resolve()


def _log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [OFFLINE_5D] {msg}", flush=True)


def _find_file(root: Path, names: tuple[str, ...]) -> Path | None:
    if not root.exists():
        return None
    for name in names:
        matches = sorted(root.rglob(name))
        if matches:
            return matches[0]
    return None


def _ensure_cloudflared() -> str:
    existing = shutil.which("cloudflared")
    if existing:
        return existing
    target = Path("/usr/local/bin/cloudflared")
    if target.is_file():
        return str(target)
    _log("Installing cloudflared...")
    url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64"
    subprocess.run(["curl", "-fsSL", url, "-o", str(target)], check=True)
    target.chmod(0o755)
    return str(target)


def _start_tunnel(cloudflared_bin: str, local_url: str, label: str, retries: int = 3) -> tuple[subprocess.Popen, str]:
    log_path = WORK_ROOT / f"cloudflared_{label}.log"
    pattern = re.compile(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com")
    last_tail = ""
    for attempt in range(1, retries + 1):
        log_file = open(log_path, "w", encoding="utf-8")
        proc = subprocess.Popen(
            [cloudflared_bin, "tunnel", "--no-autoupdate", "--url", local_url],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            text=True,
        )
        deadline = time.monotonic() + 90.0
        url = ""
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                text = log_path.read_text(encoding="utf-8", errors="ignore")
                m = pattern.search(text)
                if m:
                    url = m.group(0)
                    break
            except Exception:
                pass
            time.sleep(0.5)
        if url:
            return proc, url
        try:
            last_tail = log_path.read_text(encoding="utf-8", errors="ignore")[-400:]
        except Exception:
            last_tail = ""
        if proc.poll() is None:
            proc.terminate()
        _log(f"Cloudflare tunnel ({label}) attempt {attempt}/{retries} timed out; retrying in 3s...")
        time.sleep(3.0)
    raise RuntimeError(f"Timed out waiting for Cloudflare tunnel ({label}) on {local_url}: {last_tail}")


def _rclone_cmd(rclone_conf: Path) -> list[str]:
    return ["rclone", "--config", str(rclone_conf)]


def _list_available_dates(rclone_conf: Path) -> list[str]:
    cmd = [*_rclone_cmd(rclone_conf), "lsf", "-R", "--files-only", f"{GDRIVE_REMOTE}/analysis"]
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"rclone lsf failed: {res.stderr.strip()}")
    dates = sorted(
        set(re.findall(r"day_(\d{4}-\d{2}-\d{2})\.sqlite$", res.stdout, flags=re.MULTILINE)),
        reverse=True,
    )
    if not dates:
        raise RuntimeError(f"No daily analysis databases found in {GDRIVE_REMOTE}/analysis")
    return dates


def _check_analysis_schema(db_path: Path, bdate: str) -> tuple[bool, str]:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False, "missing_or_empty"
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            required = {"an_database_identity", "an_buckets", "an_bucket_trades", "an_symbol_day_state", "an_day_stream"}
            if not required.issubset(tables):
                return False, f"missing_tables:{sorted(required - tables)}"
            ident = conn.execute(
                "SELECT contract_version, schema_version FROM an_database_identity LIMIT 1"
            ).fetchone()
            if not ident or ident[0] != "STANDALONE_V3_READABLE_NEUTRAL" or int(ident[1]) != 3:
                return False, f"old_contract:{ident}"
            has_rows = conn.execute(
                "SELECT 1 FROM an_symbol_day_state WHERE business_date = ? LIMIT 1", (bdate,)
            ).fetchone()
            if not has_rows:
                return False, "no_rows_for_date"
            return True, "ok"
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return False, f"sqlite_err:{exc}"


def _check_floorsheet_schema(db_path: Path) -> tuple[bool, str]:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False, "missing_or_empty"
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT v FROM fs_db_meta WHERE k='schema'").fetchone()
            if not row or row[0] != "floorsheet_truth_v4":
                return False, f"old_fs_schema:{row}"
            return True, "ok"
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return False, f"sqlite_err:{exc}"


def _check_index_schema(db_path: Path) -> tuple[bool, str]:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False, "missing_or_empty"
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT value FROM idx_meta WHERE key='schema_name'").fetchone()
            if not row or row[0] != "index_truth_v6":
                return False, f"old_idx_schema:{row}"
            return True, "ok"
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return False, f"sqlite_err:{exc}"


def _check_ws_schema(db_path: Path) -> tuple[bool, str]:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False, "missing_or_empty"
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            req = {"ws_ticks", "ws_quote_state", "ws_book_state", "ws_symbol_last"}
            if not req.issubset(tables):
                return False, f"old_ws_schema:missing={sorted(req - tables)}"
            return True, "ok"
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return False, f"sqlite_err:{exc}"


def _download_valid_days(rclone_conf: Path, target_days: int, max_scan: int = 15) -> list[str]:
    truth_root = APP_DIR / "truth"
    candidates = _list_available_dates(rclone_conf)[:max_scan]
    valid_dates: list[str] = []

    for bdate in candidates:
        if len(valid_dates) >= target_days:
            break
        yyyy, ym = bdate[:4], bdate[:7]
        paths = {
            cat: truth_root / cat / f"day_{bdate}.sqlite"
            for cat in ("analysis", "floorsheet", "ws", "index_analysis")
        }
        for p in paths.values():
            p.parent.mkdir(parents=True, exist_ok=True)

        # Download analysis first to fail fast on old schema before pulling large WS DB
        for cat in ("analysis", "floorsheet", "index_analysis", "ws"):
            remote_file = f"{GDRIVE_REMOTE}/{cat}/{yyyy}/{ym}/day_{bdate}.sqlite"
            local_file = paths[cat]
            if not (local_file.is_file() and local_file.stat().st_size > 0):
                _log(f"Downloading {remote_file}...")
                subprocess.run(
                    [*_rclone_cmd(rclone_conf), "copyto", remote_file, str(local_file)],
                    capture_output=True,
                    text=True,
                    check=False,
                )
            if cat == "analysis":
                ok, reason = _check_analysis_schema(local_file, bdate)
                if not ok:
                    _log(f"[SKIP_OLD_SCHEMA] {bdate} analysis ({reason}); ignoring date.")
                    local_file.unlink(missing_ok=True)
                    break
            elif cat == "floorsheet":
                ok, reason = _check_floorsheet_schema(local_file)
                if not ok:
                    _log(f"[SKIP_OLD_SCHEMA] {bdate} floorsheet ({reason}); ignoring date.")
                    for p in paths.values():
                        p.unlink(missing_ok=True)
                    break
            elif cat == "index_analysis":
                ok, reason = _check_index_schema(local_file)
                if not ok:
                    _log(f"[SKIP_OLD_SCHEMA] {bdate} index ({reason}); ignoring date.")
                    for p in paths.values():
                        p.unlink(missing_ok=True)
                    break
            elif cat == "ws":
                ok, reason = _check_ws_schema(local_file)
                if not ok:
                    _log(f"[SKIP_OLD_SCHEMA] {bdate} ws ({reason}); ignoring date.")
                    for p in paths.values():
                        p.unlink(missing_ok=True)
                    break
        else:
            _log(f"[SCHEMA_OK] {bdate} passed latest schema checks (analysis V3.4 + fs_v4 + idx_v6 + ws_v5)")
            valid_dates.append(bdate)

    if not valid_dates:
        raise RuntimeError("No trading days on Google Drive matched the latest schema!")
    return sorted(valid_dates)


def _download_mdm_context(rclone_conf: Path) -> None:
    mdm_ctx_dir = WORK_ROOT / "mdm_daily_context"
    mdm_data_dir = WORK_ROOT / "market_depth_live" / "data"
    mdm_ctx_dir.mkdir(parents=True, exist_ok=True)
    mdm_data_dir.mkdir(parents=True, exist_ok=True)

    for fname in ("mdm_state.sqlite.gz", "prior_context.json"):
        remote = f"{GDRIVE_REMOTE}/mdm_daily_context/{fname}"
        dest = mdm_ctx_dir / fname
        res = subprocess.run(
            [*_rclone_cmd(rclone_conf), "copyto", remote, str(dest)],
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode == 0:
            _log(f"Downloaded {fname} ({dest.stat().st_size:,} bytes)")

    gz_path = mdm_ctx_dir / "mdm_state.sqlite.gz"
    sqlite_path = mdm_data_dir / "mdm_state.sqlite"
    if gz_path.is_file() and not sqlite_path.is_file():
        with gzip.open(gz_path, "rb") as fin, open(sqlite_path, "wb") as fout:
            shutil.copyfileobj(fin, fout)
        _log(f"Decompressed mdm_state.sqlite ({sqlite_path.stat().st_size:,} bytes)")

    prior_src = mdm_ctx_dir / "prior_context.json"
    if prior_src.is_file():
        shutil.copy2(prior_src, mdm_data_dir / "prior_context.json")


def _consolidate_dates(dates: list[str]) -> None:
    truth_runner = APP_DIR / "truth_runner"
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{truth_runner}{os.pathsep}{APP_DIR / 'analysis_v3'}{os.pathsep}{APP_DIR}"
    for bdate in dates:
        _log(f"Consolidating {bdate} into truth_backup/...")
        subprocess.run(
            [sys.executable, "-m", "transfer_database.transfer", "--date", bdate],
            cwd=str(truth_runner),
            env=env,
            check=False,
        )


def _install_ui_deps() -> None:
    _log("Installing UI runtime packages (pywasm, httpx, h2, pillow, pytz, tzdata, flask, pyarrow)...")
    subprocess.run(
        [
            sys.executable, "-m", "pip", "install", "-q",
            "pywasm==2.2.1", "httpx>=0.27.0", "h2>=4.1.0", "pillow>=10.0.0",
            "pytz>=2024.1", "tzdata>=2024.1", "flask>=3.0.0", "pyarrow>=21.0.0",
        ],
        check=False,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline Latest-Schema NEPSE Replay + Dual Tunnels (No TMS)")
    parser.add_argument("--days", type=int, default=5, help="Max recent valid-schema trading days (default: 5)")
    parser.add_argument("--ui-hours", type=float, default=5.0, help="Hours to keep tunnels open (default: 5.0)")
    parser.add_argument("--app-pkg", type=Path, default=None, help="Path to app_v3.pkg")
    parser.add_argument("--ui-port", type=int, default=7860)
    parser.add_argument("--mdm-port", type=int, default=8160)
    args = parser.parse_args()

    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    app_pkg = args.app_pkg or _find_file(INPUT_DIR, ("app_v3.pkg", "app_v3.zip"))
    if not app_pkg or not app_pkg.is_file():
        raise FileNotFoundError(f"Could not locate app_v3.pkg under {INPUT_DIR}")

    if not (APP_DIR / "ui" / "clone_server.py").is_file():
        _log(f"Extracting {app_pkg} -> {APP_DIR}...")
        APP_DIR.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(app_pkg, "r") as zf:
            zf.extractall(APP_DIR)

    rclone_conf = APP_DIR / "truth_runner" / "rclone.conf"
    if not rclone_conf.is_file():
        rclone_conf = Path.home() / ".config" / "rclone" / "rclone.conf"
    if not rclone_conf.is_file():
        raise FileNotFoundError("rclone.conf not found in truth_runner/rclone.conf or ~/.config/rclone/rclone.conf")

    dates = _download_valid_days(rclone_conf, max(1, int(args.days)))
    _log(f"Using {len(dates)} latest-schema trading day(s): {', '.join(dates)}")

    _download_mdm_context(rclone_conf)
    _consolidate_dates(dates)
    _install_ui_deps()

    cloudflared_bin = _ensure_cloudflared()
    procs: list[subprocess.Popen] = []

    def _cleanup(*_a: object) -> None:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        sys.exit(0)

    signal.signal(signal.SIGINT, _cleanup)
    signal.signal(signal.SIGTERM, _cleanup)

    latest_date = dates[-1]
    yyyy = latest_date[:4]
    backup_root = APP_DIR / "truth_backup"
    yearly_an = backup_root / "analysis" / f"analysis_v3_{yyyy}.sqlite"
    yearly_fs = backup_root / "floorsheet" / f"floorsheet_{yyyy}.sqlite"
    yearly_idx = backup_root / "index_analysis" / f"index_analysis_{yyyy}.sqlite"
    yearly_ws = backup_root / "ws"

    # 1. Start Market Depth Memory V2 in pure offline archive mode if present
    mdm_runner = _find_file(INPUT_DIR, ("kaggle_mdm_run.py",))
    if mdm_runner and mdm_runner.is_file():
        mdm_env = os.environ.copy()
        mdm_env["MDM_DISABLE_LIVE_V3_DB"] = "1"
        if yearly_an.is_file():
            mdm_env["MDM_ARCHIVE_V3_DB"] = str(yearly_an)
        if yearly_fs.is_file():
            mdm_env["MDM_ARCHIVE_FS_DB"] = str(yearly_fs)
        if yearly_idx.is_file():
            mdm_env["MDM_ARCHIVE_INDEX_DB"] = str(yearly_idx)
        _log(f"Starting Market Depth Memory V2 (offline archive) on 127.0.0.1:{args.mdm_port}...")
        mdm_proc = subprocess.Popen(
            [sys.executable, "-u", str(mdm_runner)],
            cwd=str(WORK_ROOT),
            env=mdm_env,
        )
        procs.append(mdm_proc)
        time.sleep(2.0)
        mdm_tunnel, mdm_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.mdm_port}", "mdm")
        procs.append(mdm_tunnel)
        print(f"\nMARKET_DEPTH_OFFLINE_URL={mdm_url}", flush=True)
    else:
        _log("Warning: kaggle_mdm_run.py not found; skipping Market Depth Memory V2.")

    # 2. Start Main Web UI in pure YEARLY offline mode (NO TMS, NO RELAY)
    ui_env = os.environ.copy()
    ui_env["PYTHONPATH"] = f"{APP_DIR / 'ui'}{os.pathsep}{APP_DIR / 'analysis_v3'}{os.pathsep}{APP_DIR}"
    day_an_paths = [
        APP_DIR / "truth" / "analysis" / f"day_{d}.sqlite"
        for d in dates
        if (APP_DIR / "truth" / "analysis" / f"day_{d}.sqlite").is_file()
    ]
    ui_cmd = [
        sys.executable, "-u", str(APP_DIR / "ui" / "clone_server.py"),
        "--host", "0.0.0.0",
        "--port", str(args.ui_port),
    ]
    if yearly_an.is_file():
        ui_cmd.extend(["--yearly-analysis", str(yearly_an)])
    for ap in day_an_paths:
        ui_cmd.extend(["--yearly-analysis", str(ap)])
    ui_cmd.extend([
        "--yearly-floorsheet", str(yearly_fs),
        "--yearly-ws-dir", str(yearly_ws),
        "--ws-today-authority", "YEARLY",
        "--no-relay",
        "--business-date", latest_date,
    ])
    _log(f"Starting Main Web UI on 0.0.0.0:{args.ui_port} (offline YEARLY mode, latest={latest_date})...")
    ui_proc = subprocess.Popen(ui_cmd, cwd=str(APP_DIR / "ui"), env=ui_env)
    procs.append(ui_proc)
    time.sleep(2.0)

    ui_tunnel, ui_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.ui_port}", "ui")
    procs.append(ui_tunnel)
    print(f"WEB_UI_OFFLINE_URL={ui_url}/nepsealpha-readable/?symbol=NABIL&source=analysis\n", flush=True)

    keep_sec = max(60.0, float(args.ui_hours) * 3600.0)
    _log(f"Offline UI + MDM tunnels active for {args.ui_hours:.2f} hours...")
    deadline = time.monotonic() + keep_sec
    try:
        while time.monotonic() < deadline:
            time.sleep(15.0)
    finally:
        _cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())