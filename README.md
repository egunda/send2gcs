# send2gcs — DASH VOD Parallel Downloader & Verified GCS Uploader

A high-throughput, Google-themed web application (FastAPI + SQLite + multi-process Python workers) that parses MPEG-DASH VOD `.mpd` manifests (based on [egunda/dash-extract](https://github.com/egunda/dash-extract)) — or accepts pre-parsed URL lists — downloads segments in parallel, uploads them to Google Cloud Storage with **CRC32C + byte-size verification**, and **immediately deletes each local staged file once verified** so local disk stays free.

Runs on **port `7879`** by default.

---

## Key Features

- **Integrated DASH VOD Parser + Bypass Mode** (`dash_parser.py`):
  - Supports `SegmentTemplate + SegmentTimeline` (including `r="-1"`), fixed-duration `SegmentTemplate`, `SegmentList`, nested `<BaseURL>` inheritance, and deduplication.
  - **Bypass MPD parsing** toggle (auto-detected for `.m4s`/`.mp4`/`TsvHttpData-1.0` lists) for pre-parsed bulk URL files up to 100 MB.
- **Zero-Error Integrity Pipeline** (`transfer_engine.py`, `worker_proc.py`):
  - `Content-Length` validation + hardware-accelerated **CRC32C** computed on the fly during download.
  - Server-side `checksum="crc32c"` enforcement on GCS upload + post-upload `size` & `crc32c` verification.
  - **Immediate local file cleanup** after GCS verification succeeds + bounded staging queue so local disk never fills up.
  - Deterministic task interleaving across bitrate tiers to avoid sawtooth throughput dips.
- **Multi-Process Throughput + Adaptive CPU Guard**:
  - Spawns `1–16` isolated worker processes (breaking the Python GIL across multi-core VMs) with up to `512` parallel download/upload streams.
  - `TCP_NODELAY`, `SO_KEEPALIVE`, and in-process DNS caching with multi-IP round-robin (`net_tuning.py`).
  - **Aggressiveness Presets** (`Eco`, `Balanced`, `Aggressive`, `Turbo`) + live **Auto-Throttle CPU Guard** slider.
- **Dual GCP Authentication** (`auth_manager.py`):
  1. **GCP VM Service Account (Default)** — uses the Compute Engine metadata server (auto-refreshing; recommended for long-running jobs).
  2. **gcloud Auth (ADC)** — interactive web flow (`gcloud auth application-default login --no-launch-browser`) with one-click **Copy URL**, sign-in link, and code input.
- **Persistent Job Management & Auth** (`database.py`, `app.py`):
  - Login screen required before accessing the tool (default `admin` / `password`, PBKDF2-HMAC-SHA256 + `HttpOnly` server-side sessions, **Change Password** modal that revokes other sessions).
  - Full job lifecycle: list/filter all jobs, pause, resume, stop, retry failed, **edit & re-run**, **clone**, and delete.

---

## One-Command Install (Debian / Ubuntu / gLinux / GCP VM)

```bash
curl -fsSL https://raw.githubusercontent.com/egunda/send2gcs/main/install.sh | bash
```

Or from a cloned repository:

```bash
git clone https://github.com/egunda/send2gcs.git
cd send2gcs
chmod +x install.sh
./install.sh
```

### Installer Options
```bash
./install.sh \
  --install-dir /opt/send2gcs \
  --port 7879 \
  --auth-user admin \
  --auth-pass 'change-me-now'
```
Additional flags: `--no-systemd`, `--no-sysctl`, `--skip-apt`, `--skip-tests`.

---

## GCP VM Recommendations

1. Attach a Service Account to the VM with `roles/storage.objectAdmin` (or `storage.objects.create` + `storage.objects.get`) on the target GCS bucket and `storage-rw` / `cloud-platform` OAuth scope.
2. Co-locate the VM in the **same GCP region** as the destination GCS bucket for lowest upload RTT.
3. Access the UI securely over an IAP SSH tunnel without exposing port `7879` publicly:
   ```bash
   gcloud compute ssh <VM_NAME> --zone=<ZONE> -- -L 7879:localhost:7879
   ```
   Then open `http://localhost:7879` and sign in (default `admin` / `password` — change immediately via **Change Password** in the top bar).

---

## Running Tests

```bash
.venv/bin/pytest -v
```
