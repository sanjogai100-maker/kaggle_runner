#!/usr/bin/env python3
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile
from pathlib import Path

GDRIVE_REMOTE = os.environ.get("NEPSE_GDRIVE_REMOTE", "gdrive:Nepse_truth").strip()
WORK_ROOT = Path(os.environ.get("NEPSE_WORK_ROOT", "/kaggle/working")).resolve()
APP_DIR = WORK_ROOT / "nepse_kaggle_app"
INPUT_DIR = Path(os.environ.get("NEPSE_INPUT_DIR", "/kaggle/input/nepse-new-runner")).resolve()
SHM_HOT_DIR = Path("/dev/shm/nepse_hot")


def _log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [OFFLINE_1M] {msg}", flush=True)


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


def _wait_local_port(port: int, timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.5)
    raise RuntimeError(f"Local server on port {port} did not start in time")


def _start_tunnel(cloudflared_bin: str, local_url: str, label: str, retries: int = 4) -> tuple[subprocess.Popen, str]:
    port = int(local_url.rsplit(":", 1)[-1])
    _wait_local_port(port)
    log_path = WORK_ROOT / f"cloudflared_{label}.log"
    pattern = re.compile(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com")
    last_tail = ""
    for attempt in range(1, retries + 1):
        log_file = open(log_path, "w", encoding="utf-8")
        proc = subprocess.Popen(
            [cloudflared_bin, "tunnel", "--no-autoupdate", "--protocol", "http2", "--url", local_url],
            stdout=log_file, stderr=subprocess.STDOUT, text=True,
        )
        deadline = time.monotonic() + 90.0
        url = ""
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                m = pattern.search(log_path.read_text(encoding="utf-8", errors="ignore"))
                if m:
                    url = m.group(0)
                    break
            except Exception:
                pass
            time.sleep(0.5)
        if url and proc.poll() is None:
            for _ in range(12):
                if proc.poll() is not None:
                    break
                try:
                    urllib.request.urlopen(url, timeout=5)
                    return proc, url
                except Exception:
                    time.sleep(1.5)
            if proc.poll() is None:
                return proc, url
        try:
            last_tail = log_path.read_text(encoding="utf-8", errors="ignore")[-400:]
        except Exception:
            last_tail = ""
        if proc.poll() is None:
            proc.terminate()
        _log(f"Cloudflare tunnel ({label}) attempt {attempt}/{retries} failed; retrying...")
        time.sleep(3.0)
    raise RuntimeError(f"Timed out waiting for Cloudflare tunnel ({label}): {last_tail}")


def _rclone_cmd(rclone_conf: Path) -> list[str]:
    return ["rclone", "--config", str(rclone_conf)]


def _list_available_dates(rclone_conf: Path) -> list[str]:
    res = subprocess.run(
        [*_rclone_cmd(rclone_conf), "lsf", "-R", "--files-only", f"{GDRIVE_REMOTE}/analysis"],
        capture_output=True, text=True, check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"rclone lsf failed: {res.stderr.strip()}")
    dates = sorted(set(re.findall(r"day_(\d{4}-\d{2}-\d{2})\.sqlite$", res.stdout, flags=re.MULTILINE)), reverse=True)
    if not dates:
        raise RuntimeError(f"No daily analysis databases found in {GDRIVE_REMOTE}/analysis")
    return dates


def _check_analysis_schema(db_path: Path, bdate: str) -> bool:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not {"an_database_identity", "an_buckets", "an_bucket_trades", "an_symbol_day_state", "an_day_stream"}.issubset(tables):
                return False
            ident = conn.execute("SELECT contract_version, schema_version FROM an_database_identity LIMIT 1").fetchone()
            if not ident or ident[0] != "STANDALONE_V3_READABLE_NEUTRAL" or int(ident[1]) != 3:
                return False
            return conn.execute("SELECT 1 FROM an_symbol_day_state WHERE business_date = ? LIMIT 1", (bdate,)).fetchone() is not None
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def _check_floorsheet_schema(db_path: Path) -> bool:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT v FROM fs_db_meta WHERE k='schema'").fetchone()
            return bool(row and row[0] == "floorsheet_truth_v4")
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def _check_index_schema(db_path: Path) -> bool:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT value FROM idx_meta WHERE key='schema_name'").fetchone()
            return bool(row and row[0] == "index_truth_v6")
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def _download_one_day(rclone_conf: Path, bdate: str) -> str | None:
    truth_root = APP_DIR / "truth"
    yyyy, ym = bdate[:4], bdate[:7]
    paths = {cat: truth_root / cat / f"day_{bdate}.sqlite" for cat in ("analysis", "floorsheet", "index_analysis")}
    for p in paths.values():
        p.parent.mkdir(parents=True, exist_ok=True)

    for cat in ("analysis", "floorsheet", "index_analysis"):
        remote_file = f"{GDRIVE_REMOTE}/{cat}/{yyyy}/{ym}/day_{bdate}.sqlite"
        local_file = paths[cat]
        if not (local_file.is_file() and local_file.stat().st_size > 0):
            subprocess.run([*_rclone_cmd(rclone_conf), "copyto", remote_file, str(local_file)], capture_output=True, check=False)

        ok = (
            _check_analysis_schema(local_file, bdate) if cat == "analysis"
            else _check_floorsheet_schema(local_file) if cat == "floorsheet"
            else _check_index_schema(local_file)
        )
        if not ok:
            _log(f"[SKIP] {bdate} failed {cat} schema check.")
            for p in paths.values():
                p.unlink(missing_ok=True)
            return None
    _log(f"[OK] {bdate} (analysis + floorsheet + index)")
    return bdate


def _download_valid_days_parallel(rclone_conf: Path, target_days: int, max_scan: int = 40) -> list[str]:
    candidates = _list_available_dates(rclone_conf)[:max_scan]
    valid: list[str] = []
    for i in range(0, len(candidates), 8):
        if len(valid) >= target_days:
            break
        batch = candidates[i : i + 8]
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = [pool.submit(_download_one_day, rclone_conf, d) for d in batch]
            for fut in as_completed(futs):
                res = fut.result()
                if res:
                    valid.append(res)
    valid = sorted(valid, reverse=True)[:target_days]
    if not valid:
        raise RuntimeError("No trading days matched the latest schema!")
    return sorted(valid)


def _download_mdm_context(rclone_conf: Path) -> None:
    mdm_ctx_dir = WORK_ROOT / "mdm_daily_context"
    mdm_data_dir = WORK_ROOT / "market_depth_live" / "data"
    mdm_ctx_dir.mkdir(parents=True, exist_ok=True)
    mdm_data_dir.mkdir(parents=True, exist_ok=True)

    for fname in ("mdm_state.sqlite.gz", "prior_context.json"):
        remote = f"{GDRIVE_REMOTE}/mdm_daily_context/{fname}"
        dest = mdm_ctx_dir / fname
        res = subprocess.run([*_rclone_cmd(rclone_conf), "copyto", remote, str(dest)], capture_output=True, check=False)
        if res.returncode == 0:
            _log(f"Downloaded {fname} ({dest.stat().st_size:,} bytes)")

    gz_path = mdm_ctx_dir / "mdm_state.sqlite.gz"
    sqlite_path = mdm_data_dir / "mdm_state.sqlite"
    if gz_path.is_file():
        SHM_HOT_DIR.mkdir(parents=True, exist_ok=True)
        hot_state = SHM_HOT_DIR / "mdm_state.sqlite"
        with gzip.open(gz_path, "rb") as fin, open(hot_state, "wb") as fout:
            shutil.copyfileobj(fin, fout)
        sqlite_path.unlink(missing_ok=True)
        sqlite_path.symlink_to(hot_state)
        _log(f"Loaded mdm_state.sqlite into RAM ({hot_state.stat().st_size:,} bytes)")

    prior_src = mdm_ctx_dir / "prior_context.json"
    if prior_src.is_file():
        shutil.copy2(prior_src, mdm_data_dir / "prior_context.json")


def _consolidate_dates(dates: list[str]) -> None:
    truth_runner = APP_DIR / "truth_runner"
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{truth_runner}{os.pathsep}{APP_DIR / 'analysis_v3'}{os.pathsep}{APP_DIR}"
    for bdate in dates:
        _log(f"Consolidating {bdate} (floorsheet + index)...")
        subprocess.run(
            [sys.executable, "-m", "transfer_database.transfer", "--only", "floorsheet", "--only", "index_analysis", "--date", bdate],
            cwd=str(truth_runner), env=env, check=False,
        )
        for cat in ("floorsheet", "index_analysis"):
            (APP_DIR / "truth" / cat / f"day_{bdate}.sqlite").unlink(missing_ok=True)


def _pin_hot_week_to_ram(dates: list[str], hot_days: int) -> list[str]:
    if hot_days <= 0 or not SHM_HOT_DIR.parent.exists():
        return []
    SHM_HOT_DIR.mkdir(parents=True, exist_ok=True)
    hot_dates = dates[-hot_days:]
    for bdate in hot_dates:
        ssd_file = APP_DIR / "truth" / "analysis" / f"day_{bdate}.sqlite"
        if ssd_file.is_file() and not ssd_file.is_symlink():
            ram_file = SHM_HOT_DIR / f"day_{bdate}.sqlite"
            shutil.move(str(ssd_file), str(ram_file))
            ssd_file.symlink_to(ram_file)
    _log(f"Pinned latest {len(hot_dates)} day(s) in RAM (/dev/shm): {', '.join(hot_dates)}")
    return hot_dates


def _warm_hot_days_bg(port: int, hot_dates: list[str]) -> None:
    time.sleep(3.0)
    for bdate in reversed(hot_dates[-2:]):
        try:
            urllib.request.urlopen(
                f"http://127.0.0.1:{port}/api/depth-scanner/whole-day?date={bdate}&min_wall=10000",
                timeout=30,
            ).read()
            _log(f"Pre-warmed RAM Depth Scanner cache for {bdate}")
        except Exception:
            pass


def _install_ui_deps() -> None:
    _log("Installing UI runtime packages...")
    subprocess.run(
        [
            sys.executable, "-m", "pip", "install", "-q",
            "pywasm==2.2.1", "httpx>=0.27.0", "h2>=4.1.0", "pillow>=10.0.0",
            "pytz>=2024.1", "tzdata>=2024.1", "flask>=3.0.0", "pyarrow>=21.0.0",
        ],
        check=False,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline 1-Month NEPSE Replay (SSD + 1-Week Hot RAM)")
    parser.add_argument("--days", type=int, default=22, help="Max trading days (default: 22)")
    parser.add_argument("--hot-ram-days", type=int, default=5, help="Latest days pinned in /dev/shm RAM (default: 5)")
    parser.add_argument("--ui-hours", type=float, default=5.0)
    parser.add_argument("--app-pkg", type=Path, default=None)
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

    dates = _download_valid_days_parallel(rclone_conf, max(1, int(args.days)))
    _log(f"Ready with {len(dates)} trading day(s): {dates[0]} .. {dates[-1]}")

    _download_mdm_context(rclone_conf)
    _consolidate_dates(dates)
    hot_dates = _pin_hot_week_to_ram(dates, int(args.hot_ram_days))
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
    yearly_fs = backup_root / "floorsheet" / f"floorsheet_{yyyy}.sqlite"
    yearly_idx = backup_root / "index_analysis" / f"index_analysis_{yyyy}.sqlite"
    yearly_ws = backup_root / "ws"

    mdm_runner = _find_file(INPUT_DIR, ("kaggle_mdm_run.py",))
    if mdm_runner and mdm_runner.is_file():
        mdm_env = os.environ.copy()
        mdm_env["MDM_DISABLE_LIVE_V3_DB"] = "1"
        if yearly_fs.is_file():
            mdm_env["MDM_ARCHIVE_FS_DB"] = str(yearly_fs)
        if yearly_idx.is_file():
            mdm_env["MDM_ARCHIVE_INDEX_DB"] = str(yearly_idx)
        _log(f"Starting Market Depth Memory V2 on 127.0.0.1:{args.mdm_port}...")
        mdm_proc = subprocess.Popen([sys.executable, "-u", str(mdm_runner)], cwd=str(WORK_ROOT), env=mdm_env)
        procs.append(mdm_proc)
        threading.Thread(target=_warm_hot_days_bg, args=(args.mdm_port, hot_dates), daemon=True).start()
        mdm_tunnel, mdm_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.mdm_port}", "mdm")
        procs.append(mdm_tunnel)
        print(f"\nMARKET_DEPTH_OFFLINE_URL={mdm_url}", flush=True)

    ui_env = os.environ.copy()
    ui_env["PYTHONPATH"] = f"{APP_DIR / 'ui'}{os.pathsep}{APP_DIR / 'analysis_v3'}{os.pathsep}{APP_DIR}"
    ui_cmd = [sys.executable, "-u", str(APP_DIR / "ui" / "clone_server.py"), "--host", "0.0.0.0", "--port", str(args.ui_port)]
    for d in dates:
        ap = APP_DIR / "truth" / "analysis" / f"day_{d}.sqlite"
        if ap.is_file():
            ui_cmd.extend(["--yearly-analysis", str(ap)])
    ui_cmd.extend(["--yearly-floorsheet", str(yearly_fs), "--yearly-ws-dir", str(yearly_ws), "--ws-today-authority", "YEARLY", "--no-relay", "--business-date", latest_date])
    _log(f"Starting Main Web UI on 0.0.0.0:{args.ui_port} (latest={latest_date})...")
    procs.append(subprocess.Popen(ui_cmd, cwd=str(APP_DIR / "ui"), env=ui_env))

    ui_tunnel, ui_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.ui_port}", "ui")
    procs.append(ui_tunnel)
    print(f"WEB_UI_OFFLINE_URL={ui_url}/nepsealpha-readable/?symbol=NABIL&source=analysis\n", flush=True)

    deadline = time.monotonic() + max(60.0, float(args.ui_hours) * 3600.0)
    try:
        while time.monotonic() < deadline:
            time.sleep(15.0)
    finally:
        _cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
