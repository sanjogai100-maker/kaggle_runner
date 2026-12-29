#!/usr/bin/env python3
"""
Offline NEPSE replay runner for GitHub Actions (Google Drive, no Kaggle, no TMS).

What it does:
  1. Extracts app_v3.pkg and market_depth_live.pkg from the local runner folder.
  2. Lists recent day_<date>.sqlite files in gdrive:Nepse_truth/analysis and downloads
     valid latest-schema days (analysis V3.4 + floorsheet v4 + index v6).
  3. Downloads the latest Market Depth context (mdm_state.sqlite.gz, prior_context.json).
  4. Consolidates floorsheet/index/optional-ws days into truth_backup/.
  5. Starts via subprocess:
       - Market Depth Memory V2 in offline archive mode on 127.0.0.1:8160
       - Main Web UI in YEARLY offline mode on 0.0.0.0:7860 (no relay, no TMS)
  6. Exposes both through Cloudflare Quick Tunnels and holds for --ui-hours.
"""
from __future__ import annotations

import argparse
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
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

NPT = ZoneInfo("Asia/Kathmandu")
DEFAULT_GDRIVE_REMOTE = "gdrive:Nepse_truth"
TRYCLOUDFLARE_RE = re.compile(r"https://[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.trycloudflare\.com")
LOG_FILES: list = []
LOG_LOCK = threading.Lock()


def _log(msg: str) -> None:
    ts = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S")
    with LOG_LOCK:
        print(f"[{ts} NPT] [OFFLINE] {msg}", flush=True)


def _find_file(root: Path, names: tuple[str, ...]) -> Path | None:
    if not root.exists():
        return None
    for name in names:
        matches = sorted(root.rglob(name))
        if matches:
            return matches[0]
    return None


def _rclone(conf: Path, *args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    rclone_bin = shutil.which("rclone") or "rclone"
    cmd = [rclone_bin, "--config", str(conf), *args]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)


def _ensure_cloudflared() -> str:
    existing = shutil.which("cloudflared")
    if existing:
        return existing
    target = Path("/tmp/cloudflared")
    if target.is_file() and os.access(target, os.X_OK):
        return str(target)
    _log("Downloading cloudflared...")
    url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64"
    with urllib.request.urlopen(url, timeout=60) as resp, open(target, "wb") as out:
        shutil.copyfileobj(resp, out)
    target.chmod(0o755)
    return str(target)


def _wait_local_port(port: int, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.5)
    raise RuntimeError(f"Local server on port {port} did not start in time")


def _start_tunnel(cloudflared_bin: str, local_url: str, label: str, work_root: Path, retries: int = 4) -> tuple[subprocess.Popen, str]:
    port = int(local_url.rsplit(":", 1)[-1])
    _wait_local_port(port)
    log_path = work_root / f"cloudflared_{label}.log"
    last_tail = ""
    for attempt in range(1, retries + 1):
        log_file = open(log_path, "w", encoding="utf-8")
        LOG_FILES.append(log_file)
        proc = subprocess.Popen(
            [cloudflared_bin, "tunnel", "--no-autoupdate", "--protocol", "http2", "--url", local_url],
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
                m = TRYCLOUDFLARE_RE.search(log_path.read_text(encoding="utf-8", errors="ignore"))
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
                    urllib.request.urlopen(url, timeout=5).read(1)
                    return proc, url
                except Exception:
                    time.sleep(1.5)
            if proc.poll() is None:
                return proc, url
        try:
            last_tail = log_path.read_text(encoding="utf-8", errors="ignore")[-500:]
        except Exception:
            last_tail = ""
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
        _log(f"Cloudflare tunnel ({label}) attempt {attempt}/{retries} failed; retrying...")
        time.sleep(3.0)
    raise RuntimeError(f"Timed out waiting for Cloudflare tunnel ({label}): {last_tail}")


def _upload_text(conf: Path, local_path: Path, remote_path: str) -> bool:
    res = _rclone(conf, "copyto", str(local_path), remote_path, timeout=60)
    if res.returncode != 0:
        _log(f"WARNING: rclone upload failed for {remote_path}: {res.stderr.strip()[:300]}")
        return False
    return True


def _prepare_bundles(runner_dir: Path, work_root: Path, rclone_conf: Path) -> tuple[Path, Path]:
    app_pkg = _find_file(runner_dir, ("app_v3.pkg", "app_v3.zip"))
    mdm_pkg = _find_file(runner_dir, ("market_depth_live.pkg", "market_depth_live.zip"))
    if not app_pkg:
        raise FileNotFoundError(f"app_v3.pkg not found under {runner_dir}")
    if not mdm_pkg:
        raise FileNotFoundError(f"market_depth_live.pkg not found under {runner_dir}")

    app_dir = work_root / "app"
    mdm_dir = work_root / "market_depth_live"
    for d in (app_dir, mdm_dir):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    _log(f"Extracting {app_pkg.name} -> {app_dir}")
    with zipfile.ZipFile(app_pkg, "r") as zf:
        zf.extractall(app_dir)
    _log(f"Extracting {mdm_pkg.name} -> {mdm_dir}")
    with zipfile.ZipFile(mdm_pkg, "r") as zf:
        zf.extractall(mdm_dir)

    for dest in (app_dir / "rclone.conf", app_dir / "truth_runner" / "rclone.conf"):
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(rclone_conf, dest)
        try:
            dest.chmod(0o600)
        except Exception:
            pass

    req = app_dir / "requirements.txt"
    if req.is_file():
        _log("Installing app Python requirements...")
        res = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "-r", str(req)], check=False)
        if res.returncode != 0:
            _log(f"WARNING: pip install returned {res.returncode}; continuing.")
    return app_dir, mdm_dir


def _check_analysis_schema(db_path: Path, bdate: str) -> bool:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            required = {"an_database_identity", "an_buckets", "an_bucket_trades", "an_symbol_day_state", "an_day_stream"}
            if not required.issubset(tables):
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


def _check_ws_schema(db_path: Path) -> bool:
    if not db_path.is_file() or db_path.stat().st_size < 4096:
        return False
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            return {"ws_ticks", "ws_quote_state", "ws_book_state", "ws_symbol_last"}.issubset(tables)
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def _list_available_dates(conf: Path, remote: str) -> list[str]:
    res = _rclone(conf, "lsf", "-R", "--files-only", f"{remote}/analysis", timeout=120)
    if res.returncode != 0:
        raise RuntimeError(f"rclone lsf failed: {res.stderr.strip()}")
    dates = sorted(
        set(re.findall(r"day_(\d{4}-\d{2}-\d{2})\.sqlite$", res.stdout, flags=re.MULTILINE)),
        reverse=True,
    )
    if not dates:
        raise RuntimeError(f"No daily analysis databases found in {remote}/analysis")
    return dates


def _download_one_day(conf: Path, remote: str, app_dir: Path, bdate: str) -> str | None:
    truth_root = app_dir / "truth"
    yyyy, ym = bdate[:4], bdate[:7]
    paths = {cat: truth_root / cat / f"day_{bdate}.sqlite" for cat in ("analysis", "floorsheet", "index_analysis")}
    for p in paths.values():
        p.parent.mkdir(parents=True, exist_ok=True)

    for cat in ("analysis", "floorsheet", "index_analysis"):
        remote_file = f"{remote}/{cat}/{yyyy}/{ym}/day_{bdate}.sqlite"
        local_file = paths[cat]
        if not (local_file.is_file() and local_file.stat().st_size > 0):
            r = _rclone(conf, "copyto", remote_file, str(local_file), timeout=600)
            if r.returncode != 0:
                _log(f"[SKIP] {bdate}: download failed for {cat}: {r.stderr.strip()[:200]}")
                for p in paths.values():
                    p.unlink(missing_ok=True)
                return None
        ok = (
            _check_analysis_schema(local_file, bdate) if cat == "analysis"
            else _check_floorsheet_schema(local_file) if cat == "floorsheet"
            else _check_index_schema(local_file)
        )
        if not ok:
            _log(f"[SKIP] {bdate}: failed {cat} schema check.")
            for p in paths.values():
                p.unlink(missing_ok=True)
            return None

    # WS daily is optional (older days may not have it on Drive).
    ws_dest = truth_root / "ws" / f"day_{bdate}.sqlite"
    ws_dest.parent.mkdir(parents=True, exist_ok=True)
    r = _rclone(conf, "copyto", f"{remote}/ws/{yyyy}/{ym}/day_{bdate}.sqlite", str(ws_dest), timeout=300)
    if r.returncode != 0 or not _check_ws_schema(ws_dest):
        ws_dest.unlink(missing_ok=True)

    _log(f"[OK] {bdate} (analysis + floorsheet + index)")
    return bdate


def _download_valid_days(conf: Path, remote: str, app_dir: Path, target_days: int, max_scan: int = 30) -> list[str]:
    candidates = _list_available_dates(conf, remote)[:max_scan]
    valid: list[str] = []
    idx = 0
    while idx < len(candidates) and len(valid) < target_days:
        need = target_days - len(valid)
        batch = candidates[idx : idx + min(4, need)]
        idx += len(batch)
        with ThreadPoolExecutor(max_workers=len(batch)) as pool:
            futs = [pool.submit(_download_one_day, conf, remote, app_dir, d) for d in batch]
            for fut in as_completed(futs):
                res = fut.result()
                if res:
                    valid.append(res)
    valid = sorted(valid, reverse=True)[:target_days]
    if not valid:
        raise RuntimeError("No trading days on Google Drive matched the latest schema!")
    return sorted(valid)


def _download_mdm_context(conf: Path, work_root: Path, mdm_dir: Path, remote: str) -> tuple[Path, Path]:
    ctx_dir = work_root / "mdm_daily_context"
    data_dir = mdm_dir / "data"
    ctx_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    for fname in ("mdm_state.sqlite.gz", "prior_context.json"):
        dest = ctx_dir / fname
        res = _rclone(conf, "copyto", f"{remote}/mdm_daily_context/{fname}", str(dest), timeout=180)
        if res.returncode == 0 and dest.is_file() and dest.stat().st_size > 0:
            _log(f"Downloaded {fname} from Drive ({dest.stat().st_size:,} bytes)")
        else:
            bundled = data_dir / fname
            if bundled.is_file():
                shutil.copy2(bundled, dest)
                _log(f"WARNING: Drive {fname} unavailable; using bundled copy.")

    gz_path = ctx_dir / "mdm_state.sqlite.gz"
    state_db = data_dir / "mdm_state.sqlite"
    if gz_path.is_file():
        tmp_db = state_db.with_suffix(".sqlite.tmp")
        with gzip.open(gz_path, "rb") as fin, open(tmp_db, "wb") as fout:
            shutil.copyfileobj(fin, fout)
        os.replace(tmp_db, state_db)
        _log(f"Decompressed mdm_state.sqlite ({state_db.stat().st_size:,} bytes)")

    prior_src = ctx_dir / "prior_context.json"
    prior_dst = data_dir / "prior_context.json"
    if prior_src.is_file():
        shutil.copy2(prior_src, prior_dst)
    return state_db, prior_dst


def _consolidate_dates(app_dir: Path, dates: list[str], rclone_conf: Path, remote: str) -> None:
    truth_runner = app_dir / "truth_runner"
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{truth_runner}{os.pathsep}{app_dir / 'analysis_v3'}{os.pathsep}{app_dir}"
    env["NEPSE_RCLONE_CONF_PATH"] = str(rclone_conf)
    env["RCLONE_CONFIG"] = str(rclone_conf)
    env["GDRIVE_REMOTE"] = remote
    for bdate in dates:
        only = ["--only", "floorsheet", "--only", "index_analysis"]
        if (app_dir / "truth" / "ws" / f"day_{bdate}.sqlite").is_file():
            only += ["--only", "ws"]
        _log(f"Consolidating {bdate} into truth_backup/...")
        res = subprocess.run(
            [sys.executable, "-m", "transfer_database.transfer", *only, "--date", bdate],
            cwd=str(truth_runner), env=env, check=False,
        )
        if res.returncode != 0:
            _log(f"WARNING: transfer_database returned {res.returncode} for {bdate}")


def _write_urls(conf: Path, remote: str, work_root: Path, ui_url: str, mdm_url: str, started_at: str, latest_date: str, days: list[str]) -> None:
    now = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S NPT")
    full_ui = f"{ui_url.rstrip('/')}/nepsealpha-readable/?symbol=NABIL&source=analysis" if ui_url else ""
    content = (
        "mode=offline\n"
        f"ui_url={ui_url}\n"
        f"ui_full_url={full_ui}\n"
        f"mdm_url={mdm_url}\n"
        f"latest_date={latest_date}\n"
        f"days={','.join(days)}\n"
        f"started_at={started_at}\n"
        f"updated_at={now}\n"
    )
    local = work_root / "offline_urls.txt"
    local.write_text(content, encoding="utf-8")
    _upload_text(conf, local, f"{remote}/offline_urls.txt")
    _upload_text(conf, local, "gdrive:Live_market_runner/latest_offline_urls.txt")


def _terminate(proc: subprocess.Popen | None, name: str, wait_sec: float = 8.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    _log(f"Stopping {name} (pid={proc.pid})...")
    try:
        proc.terminate()
        proc.wait(timeout=wait_sec)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=3)
        except Exception:
            pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline NEPSE Replay + Market Depth Memory V2 (Google Drive, No TMS)")
    parser.add_argument("--runner-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--rclone-conf", type=Path, default=Path(os.environ.get("NEPSE_RCLONE_CONF_PATH", "/tmp/rclone.conf")))
    parser.add_argument("--work-root", type=Path, default=Path(os.environ.get("NEPSE_WORK_ROOT", "/tmp/nepse_offline_run")))
    parser.add_argument("--days", type=int, default=5, help="Max recent valid-schema trading days (default: 5)")
    parser.add_argument("--ui-hours", type=float, default=5.0, help="Hours to keep tunnels open (default: 5.0)")
    parser.add_argument("--ui-port", type=int, default=7860)
    parser.add_argument("--mdm-port", type=int, default=8160)
    parser.add_argument("--no-tunnel", action="store_true", help="Local smoke-test mode: use localhost URLs only")
    args = parser.parse_args()

    if args.days < 1 or args.days > 40:
        raise ValueError("--days must be between 1 and 40")
    if args.ui_hours < 0.005:
        raise ValueError("--ui-hours must be at least 0.005")
    if args.ui_hours > 5.5:
        _log(f"WARNING: --ui-hours={args.ui_hours} exceeds max 5.5; clamping to 5.5 hours.")
        args.ui_hours = 5.5

    runner_dir = args.runner_dir.resolve()
    rclone_conf = args.rclone_conf.expanduser().resolve()
    work_root = args.work_root.expanduser().resolve()
    remote = os.environ.get("NEPSE_GDRIVE_REMOTE", DEFAULT_GDRIVE_REMOTE).strip().rstrip("/")
    if not rclone_conf.is_file():
        raise FileNotFoundError(f"rclone config not found: {rclone_conf}")

    os.environ["RCLONE_CONFIG"] = str(rclone_conf)
    os.environ["NEPSE_RCLONE_CONF_PATH"] = str(rclone_conf)
    os.environ["GDRIVE_REMOTE"] = remote
    os.environ["PYTHONUNBUFFERED"] = "1"

    work_root.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S NPT")

    app_dir, mdm_dir = _prepare_bundles(runner_dir, work_root, rclone_conf)
    dates = _download_valid_days(rclone_conf, remote, app_dir, args.days)
    latest_date = dates[-1]
    _log(f"Using {len(dates)} latest-schema trading day(s): {', '.join(dates)}")

    state_db, _prior_json = _download_mdm_context(rclone_conf, work_root, mdm_dir, remote)
    _consolidate_dates(app_dir, dates, rclone_conf, remote)

    backup_root = app_dir / "truth_backup"
    yearly_fs_files = sorted((backup_root / "floorsheet").glob("floorsheet_*.sqlite")) if (backup_root / "floorsheet").is_dir() else []
    yearly_idx_files = sorted((backup_root / "index_analysis").glob("index_analysis_*.sqlite")) if (backup_root / "index_analysis").is_dir() else []
    yearly_ws_dir = backup_root / "ws"
    latest_year = latest_date[:4]
    yearly_fs_latest = backup_root / "floorsheet" / f"floorsheet_{latest_year}.sqlite"
    yearly_idx_latest = backup_root / "index_analysis" / f"index_analysis_{latest_year}.sqlite"

    mdm_proc: subprocess.Popen | None = None
    mdm_tunnel: subprocess.Popen | None = None
    ui_proc: subprocess.Popen | None = None
    ui_tunnel: subprocess.Popen | None = None
    stop_requested = False

    def _handle_signal(signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True
        _log(f"Signal {signum} received; stopping offline runner...")

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        # 1) Market Depth Memory V2 in pure offline archive mode
        mdm_env = os.environ.copy()
        for key in ("MDM_LIVE_V3_DB", "MDM_LIVE_FS_DIR", "MDM_LIVE_INDEX_DIR", "MDM_ARCHIVE_FS_DB", "MDM_ARCHIVE_INDEX_DB"):
            mdm_env.pop(key, None)
        mdm_env.update({
            "PYTHONPATH": str(mdm_dir),
            "PYTHONUNBUFFERED": "1",
            "MDM_DISABLE_LIVE_V3_DB": "1",
            "MDM_ARCHIVE_V3_DB": str(app_dir / "truth" / "analysis" / f"day_{latest_date}.sqlite"),
            "MDM_STATE_DB": str(state_db),
            "MDM_HOST": "127.0.0.1",
            "MDM_PORT": str(args.mdm_port),
            "MDM_RELAY_HOST": "127.0.0.1",
            "MDM_RELAY_PORT": "8877",
        })
        if yearly_fs_latest.is_file():
            mdm_env["MDM_ARCHIVE_FS_DB"] = str(yearly_fs_latest)
        if yearly_idx_latest.is_file():
            mdm_env["MDM_ARCHIVE_INDEX_DB"] = str(yearly_idx_latest)
        _log(f"Starting Market Depth Memory V2 (offline archive) on 127.0.0.1:{args.mdm_port}...")
        mdm_proc = subprocess.Popen([sys.executable, "-u", "-m", "backend.server"], cwd=str(mdm_dir), env=mdm_env)
        _wait_local_port(args.mdm_port, timeout=60.0)

        if args.no_tunnel:
            mdm_url = f"http://127.0.0.1:{args.mdm_port}"
        else:
            cloudflared_bin = _ensure_cloudflared()
            mdm_tunnel, mdm_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.mdm_port}", "mdm", work_root)
        _log(f"MARKET_DEPTH_OFFLINE_URL={mdm_url}")

        # 2) Main Web UI in pure YEARLY offline mode (NO TMS, NO RELAY)
        ui_env = os.environ.copy()
        ui_env["PYTHONPATH"] = f"{app_dir / 'ui'}{os.pathsep}{app_dir / 'analysis_v3'}{os.pathsep}{app_dir}"
        ui_env["PYTHONUNBUFFERED"] = "1"
        ui_cmd = [
            sys.executable, "-u", str(app_dir / "ui" / "clone_server.py"),
            "--host", "0.0.0.0",
            "--port", str(args.ui_port),
            "--frontend", "readable",
        ]
        for d in dates:
            ap = app_dir / "truth" / "analysis" / f"day_{d}.sqlite"
            if ap.is_file():
                ui_cmd.extend(["--yearly-analysis", str(ap)])
        for fs in yearly_fs_files:
            ui_cmd.extend(["--yearly-floorsheet", str(fs)])
        if yearly_ws_dir.is_dir():
            ui_cmd.extend(["--yearly-ws-dir", str(yearly_ws_dir)])
        ui_cmd.extend([
            "--ws-today-authority", "YEARLY",
            "--no-relay",
            "--business-date", latest_date,
        ])
        _log(f"Starting Main Web UI on 0.0.0.0:{args.ui_port} (offline YEARLY mode, latest={latest_date})...")
        ui_proc = subprocess.Popen(ui_cmd, cwd=str(app_dir / "ui"), env=ui_env)
        _wait_local_port(args.ui_port, timeout=90.0)

        if args.no_tunnel:
            ui_url = f"http://127.0.0.1:{args.ui_port}"
        else:
            ui_tunnel, ui_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.ui_port}", "ui", work_root)
        _log(f"WEB_UI_OFFLINE_URL={ui_url}/nepsealpha-readable/?symbol=NABIL&source=analysis")
        _write_urls(rclone_conf, remote, work_root, ui_url, mdm_url, started_at, latest_date, dates)

        keep_sec = max(20.0, float(args.ui_hours) * 3600.0)
        _log(f"Offline UI + Market Depth active for {args.ui_hours:.2f} hours...")
        deadline = time.monotonic() + keep_sec
        while time.monotonic() < deadline and not stop_requested:
            if ui_proc.poll() is not None:
                _log(f"ERROR: Main Web UI exited early (rc={ui_proc.returncode}).")
                return 1
            if mdm_proc.poll() is not None:
                _log(f"ERROR: Market Depth server exited early (rc={mdm_proc.returncode}).")
                return 1
            time.sleep(5.0)
        return 0
    finally:
        _terminate(ui_tunnel, "UI tunnel")
        _terminate(mdm_tunnel, "Market Depth tunnel")
        _terminate(ui_proc, "Main Web UI", wait_sec=10.0)
        _terminate(mdm_proc, "Market Depth server")
        for fh in LOG_FILES:
            try:
                fh.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
