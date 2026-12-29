# kaggle_runner

GitHub Actions runner for the NEPSE app (live TMS capture + offline Market Depth replay).
The app packages and runner scripts live in this repository; the workflows run them
directly from the checked-out repo folder (no runner download from Google Drive).

## Files

- `app_v3.pkg` — main NEPSE app (live TMS capture, Analysis V3, Web UI, Drive upload).
- `market_depth_live.pkg` — Market Depth Memory V2 backend + PWA/mobile frontend.
- `run_nepse.py` — live orchestrator: starts Market Depth Memory V2 + main NEPSE app, opens tunnels, writes URLs to Drive, rolls over Market Depth context after close.
- `run_offline_5days.py` — offline orchestrator: downloads latest valid days from `gdrive:Nepse_truth`, starts Market Depth + Web UI in offline mode (no TMS), opens tunnels.
- `.github/workflows/start_nepse.yml` — live (“NEPSE Direct”) workflow: scheduled Mon–Fri 04:45/04:55 UTC (10:30/10:40 NPT) + manual dispatch.
- `.github/workflows/offline_5days_ui.yml` — manual offline workflow with inputs `days` (1–40) and `ui_hours` (0.005–5.5).

## Required repository secret

- `RCLONE_CONF_B64` — base64 of the rclone config for `gdrive:`. The workflows inject
  it as `/tmp/rclone.conf` at runtime and the runner copies it into the extracted app.
  No rclone config is stored in the packages or the repo.

## Where URLs are written

Live run:
- `gdrive:Nepse_truth/ui_url.txt` (written by main app)
- `gdrive:Nepse_truth/mdm_url.txt` (Market Depth URL)
- `gdrive:Nepse_truth/live_urls.txt` (combined)

Offline run:
- `gdrive:Nepse_truth/offline_urls.txt`
- `gdrive:Live_market_runner/latest_offline_urls.txt`

Tunnel URLs are redacted from public GitHub Actions logs.

## Data folders (unchanged)

- `gdrive:Nepse_truth/` — daily databases, `mdm_daily_context/`, URL files.
- `gdrive:Nepse_truth/mdm_daily_context/` — `mdm_state.sqlite.gz`, `prior_context.json`.
