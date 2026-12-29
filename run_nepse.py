#!/usr/bin/env python3
"""
Live NEPSE runner for GitHub Actions (Google Drive, no Kaggle).

Downloads nothing itself except the latest Market Depth context and archive day from
Google Drive. It expects the runner folder (containing app_v3.pkg and
market_depth_live.pkg) to already be present locally.

What it starts via subprocess:
  1. Market Depth Memory V2 backend (backend.server) on 127.0.0.1:8160
  2. Main NEPSE app (hf_entrypoint.py): live TMS capture + Analysis V3 + Web UI + Drive upload
  3. A Cloudflare Quick Tunnel for Market Depth (the main app starts its own UI tunnel)

After the main app finishes a successful session, it rolls today's closed day into
mdm_state.sqlite, exports prior_context.json, and uploads both to
gdrive:Nepse_truth/mdm_daily_context/.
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
import time
import urllib.request
import zipfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

NPT = ZoneInfo("Asia/Kathmandu")
DEFAULT_GDRIVE_REMOTE = "gdrive:Nepse_truth"
TRYCLOUDFLARE_RE = re.compile(r"https://[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.trycloudflare\.com")
LOG_FILES: list = []


def _log(msg: str) -> None:
    ts = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts} NPT] [LIVE] {msg}", flush=True)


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

    # Keep the fresh GitHub-secret rclone config inside the extracted app so every
    # bundled helper (gdrive_sync, relay tunnel, UI URL upload) uses the same credentials.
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
            _log(f"WARNING: pip install returned {res.returncode}; continuing (hf_entrypoint will retry missing imports).")
    return app_dir, mdm_dir


def _download_mdm_context(conf: Path, work_root: Path, mdm_dir: Path, remote: str) -> tuple[Path, Path, Path]:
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
            else:
                _log(f"WARNING: {fname} unavailable from Drive and bundle.")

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
    return state_db, prior_dst, gz_path


def _download_latest_archive_analysis(conf: Path, archive_root: Path, remote: str, today_str: str) -> Path | None:
    res = _rclone(conf, "lsf", "-R", "--files-only", f"{remote}/analysis", timeout=120)
    if res.returncode != 0:
        _log(f"WARNING: could not list Drive analysis archive: {res.stderr.strip()[:200]}")
        return None
    dates = sorted(
        {d for d in re.findall(r"day_(\d{4}-\d{2}-\d{2})\.sqlite$", res.stdout, flags=re.MULTILINE) if d < today_str},
        reverse=True,
    )
    archive_root.mkdir(parents=True, exist_ok=True)
    for bdate in dates[:5]:
        yyyy, ym = bdate[:4], bdate[:7]
        dest = archive_root / f"day_{bdate}.sqlite"
        remote_file = f"{remote}/analysis/{yyyy}/{ym}/day_{bdate}.sqlite"
        _log(f"Downloading latest archive analysis day {bdate}...")
        r = _rclone(conf, "copyto", remote_file, str(dest), timeout=300)
        if r.returncode == 0 and _check_analysis_schema(dest, bdate):
            _log(f"Archive analysis ready: {dest.name} ({dest.stat().st_size:,} bytes)")
            return dest
        dest.unlink(missing_ok=True)
        _log(f"WARNING: archive analysis {bdate} failed validation; trying older day.")
    return None


def _write_urls(conf: Path, remote: str, work_root: Path, ui_url: str, mdm_url: str, started_at: str) -> None:
    now = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S NPT")
    full_ui = f"{ui_url.rstrip('/')}/nepsealpha-readable/?symbol=NABIL&source=analysis" if ui_url else ""
    content = (
        "mode=live\n"
        f"ui_url={ui_url}\n"
        f"ui_full_url={full_ui}\n"
        f"mdm_url={mdm_url}\n"
        f"started_at={started_at}\n"
        f"updated_at={now}\n"
    )
    local = work_root / "live_urls.txt"
    local.write_text(content, encoding="utf-8")
    _upload_text(conf, local, f"{remote}/live_urls.txt")
    if mdm_url:
        mdm_txt = work_root / "mdm_url.txt"
        mdm_txt.write_text(f"{mdm_url}\n", encoding="utf-8")
        _upload_text(conf, mdm_txt, f"{remote}/mdm_url.txt")


def _read_ui_url(app_dir: Path) -> str:
    p = app_dir / "ui_url.txt"
    if not p.is_file():
        return ""
    try:
        first = p.read_text(encoding="utf-8", errors="ignore").splitlines()[0].strip()
        return first if first.startswith("http") else ""
    except Exception:
        return ""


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


def _rollover_and_upload(
    conf: Path,
    remote: str,
    app_dir: Path,
    mdm_dir: Path,
    work_root: Path,
    state_db: Path,
    prior_json: Path,
    gz_path: Path,
    session_date: str,
    archive_db: Path | None,
) -> None:
    daily_an = app_dir / "truth" / "analysis" / f"day_{session_date}.sqlite"
    daily_fs = app_dir / "truth" / "floorsheet" / f"day_{session_date}.sqlite"
    if not daily_an.is_file():
        _log(f"No closed daily analysis DB for {session_date}; skipping Market Depth context rollover.")
        return

    out_json = work_root / "mdm_daily_context" / "prior_context.json"
    out_gz = work_root / "mdm_daily_context" / "mdm_state.sqlite.gz"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["PYTHONPATH"] = str(mdm_dir)
    env["PYTHONUNBUFFERED"] = "1"
    env["MDM_STATE_DB"] = str(state_db)
    env["MDM_LIVE_V3_DB"] = str(app_dir / "truth" / "analysis" / "analysis_v3_live.sqlite")
    env["MDM_LIVE_FS_DIR"] = str(app_dir / "truth" / "floorsheet")
    env["MDM_LIVE_INDEX_DIR"] = str(app_dir / "truth" / "index_analysis")
    env["MDM_ARCHIVE_V3_DB"] = str(archive_db) if archive_db else ""
    cmd = [
        sys.executable, "-m", "backend.context_rollover",
        "--state-db", str(state_db),
        "--out-json", str(out_json),
        "--date", session_date,
        "--v3-db", str(daily_an),
        "--gzip-out", str(out_gz),
    ]
    if daily_fs.is_file():
        cmd.extend(["--fs-db", str(daily_fs)])
    _log(f"Rolling over Market Depth context for {session_date}...")
    res = subprocess.run(cmd, cwd=str(mdm_dir), env=env, check=False)
    if res.returncode != 0:
        _log(f"WARNING: Market Depth context rollover failed (rc={res.returncode}); Drive context left unchanged.")
        return
    if not out_gz.is_file() or not out_json.is_file():
        _log("WARNING: rollover outputs missing; Drive context left unchanged.")
        return
    for local_file, fname in ((out_gz, "mdm_state.sqlite.gz"), (out_json, "prior_context.json")):
        r = _rclone(conf, "copyto", str(local_file), f"{remote}/mdm_daily_context/{fname}", timeout=300)
        if r.returncode == 0:
            _log(f"Uploaded updated {fname} to {remote}/mdm_daily_context/ ({local_file.stat().st_size:,} bytes)")
        else:
            _log(f"WARNING: failed uploading {fname}: {r.stderr.strip()[:300]}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Live NEPSE TMS capture + Market Depth Memory V2 runner (Google Drive)")
    parser.add_argument("--runner-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--rclone-conf", type=Path, default=Path(os.environ.get("NEPSE_RCLONE_CONF_PATH", "/tmp/rclone.conf")))
    parser.add_argument("--work-root", type=Path, default=Path(os.environ.get("NEPSE_WORK_ROOT", "/tmp/nepse_live_run")))
    parser.add_argument("--ui-hours", type=float, default=1.0, help="Post-upload UI keepalive hours (default: 1)")
    parser.add_argument("--ui-port", type=int, default=7860)
    parser.add_argument("--mdm-port", type=int, default=8160)
    args = parser.parse_args()

    runner_dir = args.runner_dir.resolve()
    rclone_conf = args.rclone_conf.expanduser().resolve()
    work_root = args.work_root.expanduser().resolve()
    remote = os.environ.get("NEPSE_GDRIVE_REMOTE", DEFAULT_GDRIVE_REMOTE).strip().rstrip("/")
    if not rclone_conf.is_file():
        raise FileNotFoundError(f"rclone config not found: {rclone_conf}")
    if args.ui_hours < 0 or args.ui_hours > 6:
        raise ValueError("--ui-hours must be between 0 and 6")

    os.environ["RCLONE_CONFIG"] = str(rclone_conf)
    os.environ["NEPSE_RCLONE_CONF_PATH"] = str(rclone_conf)
    os.environ["GDRIVE_REMOTE"] = remote
    os.environ["PYTHONUNBUFFERED"] = "1"

    work_root.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(NPT).strftime("%Y-%m-%d %H:%M:%S NPT")
    session_date = datetime.now(NPT).date().isoformat()

    app_dir, mdm_dir = _prepare_bundles(runner_dir, work_root, rclone_conf)
    state_db, prior_json, gz_path = _download_mdm_context(rclone_conf, work_root, mdm_dir, remote)
    archive_db = _download_latest_archive_analysis(rclone_conf, work_root / "archive_analysis", remote, session_date)

    mdm_proc: subprocess.Popen | None = None
    mdm_tunnel: subprocess.Popen | None = None
    main_proc: subprocess.Popen | None = None
    stop_requested = False

    def _handle_signal(signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True
        _log(f"Signal {signum} received; stopping live runner...")
        if main_proc is not None and main_proc.poll() is None:
            try:
                main_proc.send_signal(signal.SIGINT)
            except Exception:
                pass

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        # 1) Market Depth Memory V2 (live mode, reads the live V3 DB + relay 8877)
        mdm_env = os.environ.copy()
        mdm_env.update({
            "PYTHONPATH": str(mdm_dir),
            "PYTHONUNBUFFERED": "1",
            "MDM_DISABLE_LIVE_V3_DB": "0",
            "MDM_LIVE_V3_DB": str(app_dir / "truth" / "analysis" / "analysis_v3_live.sqlite"),
            "MDM_LIVE_FS_DIR": str(app_dir / "truth" / "floorsheet"),
            "MDM_LIVE_INDEX_DIR": str(app_dir / "truth" / "index_analysis"),
            "MDM_STATE_DB": str(state_db),
            "MDM_HOST": "127.0.0.1",
            "MDM_PORT": str(args.mdm_port),
            "MDM_RELAY_HOST": "127.0.0.1",
            "MDM_RELAY_PORT": "8877",
        })
        if archive_db:
            mdm_env["MDM_ARCHIVE_V3_DB"] = str(archive_db)
        else:
            mdm_env.pop("MDM_ARCHIVE_V3_DB", None)
        _log(f"Starting Market Depth Memory V2 on 127.0.0.1:{args.mdm_port}...")
        mdm_proc = subprocess.Popen([sys.executable, "-u", "-m", "backend.server"], cwd=str(mdm_dir), env=mdm_env)
        _wait_local_port(args.mdm_port, timeout=60.0)

        cloudflared_bin = _ensure_cloudflared()
        mdm_tunnel, mdm_url = _start_tunnel(cloudflared_bin, f"http://127.0.0.1:{args.mdm_port}", "mdm", work_root)
        _log(f"MARKET_DEPTH_LIVE_URL={mdm_url}")
        _write_urls(rclone_conf, remote, work_root, "", mdm_url, started_at)

        # 2) Main NEPSE app: live TMS capture + UI + Drive upload
        main_env = os.environ.copy()
        main_env.update({
            "PORT": str(args.ui_port),
            "HF_UI_PORT": str(args.ui_port),
            "NEPSE_RCLONE_CONF_PATH": str(rclone_conf),
            "RCLONE_CONFIG": str(rclone_conf),
            "GDRIVE_REMOTE": remote,
            "PYTHONUNBUFFERED": "1",
        })
        main_cmd = [
            sys.executable, "-u", str(app_dir / "hf_entrypoint.py"),
            "--ui-hours", str(args.ui_hours),
        ]
        _log(f"Starting main NEPSE live app on port {args.ui_port} (ui_hours={args.ui_hours})...")
        main_proc = subprocess.Popen(main_cmd, cwd=str(app_dir), env=main_env)

        ui_url_written = ""
        while main_proc.poll() is None and not stop_requested:
            if not ui_url_written:
                ui_url = _read_ui_url(app_dir)
                if ui_url:
                    ui_url_written = ui_url
                    _log(f"WEB_UI_LIVE_URL={ui_url}")
                    _write_urls(rclone_conf, remote, work_root, ui_url, mdm_url, started_at)
            if mdm_proc.poll() is not None:
                _log(f"WARNING: Market Depth server exited early (rc={mdm_proc.returncode}); live capture continues.")
                mdm_proc = None
            time.sleep(3.0)

        rc = main_proc.wait()
        _log(f"Main NEPSE live app exited with rc={rc}.")
        if not ui_url_written:
            ui_url = _read_ui_url(app_dir)
            if ui_url:
                _write_urls(rclone_conf, remote, work_root, ui_url, mdm_url, started_at)

        # Stop Market Depth before touching its state DB.
        _terminate(mdm_proc, "Market Depth server")
        mdm_proc = None
        _terminate(mdm_tunnel, "Market Depth tunnel")
        mdm_tunnel = None

        if rc == 0 and not stop_requested:
            _rollover_and_upload(
                rclone_conf, remote, app_dir, mdm_dir, work_root,
                state_db, prior_json, gz_path, session_date, archive_db,
            )
        return int(rc)
    finally:
        _terminate(main_proc, "main NEPSE app", wait_sec=15.0)
        _terminate(mdm_proc, "Market Depth server")
        _terminate(mdm_tunnel, "Market Depth tunnel")
        for fh in LOG_FILES:
            try:
                fh.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
