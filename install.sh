#!/usr/bin/env bash
# send2gcs installer for Debian / Ubuntu / gLinux / GCP VMs
#
# Usage (from cloned repo):
#   ./install.sh
#
# Usage (one-liner on a brand-new VM):
#   curl -fsSL https://raw.githubusercontent.com/egunda/send2gcs/main/install.sh | bash
#
# Optional flags:
#   --install-dir <PATH>   Target directory (default: /opt/send2gcs with sudo, else $HOME/send2gcs)
#   --port <PORT>          Listening port (default: 7879)
#   --auth-user <USER>     Initial UI login username (default: admin)
#   --auth-pass <PASS>     Initial UI login password (default: password)
#   --no-systemd           Do not install/start systemd service
#   --no-sysctl            Do not install kernel TCP sysctl tuning
#   --skip-apt             Skip apt-get package installation
#   --skip-tests           Skip post-install pytest verification

set -euo pipefail

REPO_URL="${SEND2GCS_REPO_URL:-https://github.com/egunda/send2gcs.git}"
INSTALL_DIR=""
PORT="7879"
AUTH_USER="admin"
AUTH_PASS="password"
ENABLE_SYSTEMD=1
ENABLE_SYSCTL=1
ENABLE_APT=1
RUN_TESTS=1

while [[ $# -gt 0 ]]; do
  case "$1" in
    --install-dir) INSTALL_DIR="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --auth-user) AUTH_USER="$2"; shift 2 ;;
    --auth-pass) AUTH_PASS="$2"; shift 2 ;;
    --no-systemd) ENABLE_SYSTEMD=0; shift ;;
    --no-sysctl) ENABLE_SYSCTL=0; shift ;;
    --skip-apt) ENABLE_APT=0; shift ;;
    --skip-tests) RUN_TESTS=0; shift ;;
    -h|--help)
      sed -n '2,18p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

log()  { printf "\033[1;34m[send2gcs]\033[0m %s\n" "$*"; }
ok()   { printf "\033[1;32m[  OK   ]\033[0m %s\n" "$*"; }
warn() { printf "\033[1;33m[ WARN  ]\033[0m %s\n" "$*"; }
err()  { printf "\033[1;31m[ ERROR ]\033[0m %s\n" "$*" >&2; }

SUDO=""
if [[ "${EUID}" -ne 0 ]]; then
  if command -v sudo >/dev/null 2>&1 && sudo -n true 2>/dev/null; then
    SUDO="sudo"
  elif command -v sudo >/dev/null 2>&1 && [[ -t 0 ]]; then
    SUDO="sudo"
  fi
fi

has_root() {
  [[ "${EUID}" -eq 0 || -n "${SUDO}" ]]
}

if [[ -z "${INSTALL_DIR}" ]]; then
  if has_root && [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
    INSTALL_DIR="/opt/send2gcs"
  else
    INSTALL_DIR="${HOME}/send2gcs"
  fi
fi

# ------------------------------------------------------------------
# 1. Install OS packages (Debian / Ubuntu / gLinux)
# ------------------------------------------------------------------
if [[ "${ENABLE_APT}" -eq 1 ]] && command -v apt-get >/dev/null 2>&1; then
  if has_root; then
    log "Installing system dependencies via apt-get..."
    PY_MINOR="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || echo '3')"
    ${SUDO} apt-get update -qq
    ${SUDO} apt-get install -y -qq \
      ca-certificates curl git python3 python3-pip python3-venv \
      "python${PY_MINOR}-venv" 2>/dev/null || \
      ${SUDO} apt-get install -y -qq ca-certificates curl git python3 python3-pip python3-venv
    ok "System packages installed."
  else
    warn "No passwordless sudo; skipping apt-get (assuming python3/git/curl are present)."
  fi
fi

# Verify python3 is present
if ! command -v python3 >/dev/null 2>&1; then
  err "python3 is required but not installed."
  exit 1
fi

# Optional check for gcloud CLI (needed only if using gcloud Auth instead of VM SA)
if ! command -v gcloud >/dev/null 2>&1; then
  warn "gcloud CLI not found. GCP VM Service Account auth will work out of the box;"
  warn "install google-cloud-cli if you also want interactive gcloud Auth."
fi

# ------------------------------------------------------------------
# 2. Populate target install directory
# ------------------------------------------------------------------
SCRIPT_DIR=""
if [[ -n "${BASH_SOURCE[0]:-}" && -f "${BASH_SOURCE[0]}" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi

if [[ -n "${SCRIPT_DIR}" && -f "${SCRIPT_DIR}/app.py" && -f "${SCRIPT_DIR}/requirements.txt" ]]; then
  if [[ "${SCRIPT_DIR}" != "${INSTALL_DIR}" ]]; then
    log "Copying application files from ${SCRIPT_DIR} -> ${INSTALL_DIR}..."
    if has_root && [[ "${INSTALL_DIR}" == /opt/* ]]; then
      ${SUDO} mkdir -p "${INSTALL_DIR}"
      ${SUDO} chown -R "${USER}:${USER}" "${INSTALL_DIR}"
    else
      mkdir -p "${INSTALL_DIR}"
    fi
    # Copy only clean source files (never data/, .venv/, __pycache__/, .git/)
    for item in \
      app.py auth_manager.py dash_parser.py database.py net_tuning.py \
      transfer_engine.py worker_proc.py requirements.txt pytest.ini \
      Dockerfile README.md install.sh send2gcs.service sysctl-dash-transfer.conf \
      static tests; do
      if [[ -e "${SCRIPT_DIR}/${item}" ]]; then
        cp -a "${SCRIPT_DIR}/${item}" "${INSTALL_DIR}/"
      fi
    done
    rm -rf "${INSTALL_DIR}/tests/__pycache__" "${INSTALL_DIR}/__pycache__"
  else
    log "Installing in-place at ${INSTALL_DIR}..."
  fi
else
  log "Cloning ${REPO_URL} into ${INSTALL_DIR}..."
  if has_root && [[ "${INSTALL_DIR}" == /opt/* ]]; then
    ${SUDO} mkdir -p "$(dirname "${INSTALL_DIR}")"
    if [[ -d "${INSTALL_DIR}/.git" ]]; then
      git -C "${INSTALL_DIR}" pull --ff-only
    else
      ${SUDO} git clone "${REPO_URL}" "${INSTALL_DIR}"
      ${SUDO} chown -R "${USER}:${USER}" "${INSTALL_DIR}"
    fi
  else
    mkdir -p "$(dirname "${INSTALL_DIR}")"
    if [[ -d "${INSTALL_DIR}/.git" ]]; then
      git -C "${INSTALL_DIR}" pull --ff-only
    else
      git clone "${REPO_URL}" "${INSTALL_DIR}"
    fi
  fi
fi

cd "${INSTALL_DIR}"
mkdir -p "${INSTALL_DIR}/data/staging"

# ------------------------------------------------------------------
# 3. Create Python virtual environment and install dependencies
# ------------------------------------------------------------------
log "Setting up Python virtual environment in ${INSTALL_DIR}/.venv..."
if python3 -m venv "${INSTALL_DIR}/.venv" 2>/dev/null; then
  "${INSTALL_DIR}/.venv/bin/pip" install --upgrade pip -q
  "${INSTALL_DIR}/.venv/bin/pip" install -r "${INSTALL_DIR}/requirements.txt" -q
elif command -v uv >/dev/null 2>&1 || [[ -x "${HOME}/.local/bin/uv" ]]; then
  UV_BIN="$(command -v uv || echo "${HOME}/.local/bin/uv")"
  log "Using uv (${UV_BIN}) to create virtual environment..."
  rm -rf "${INSTALL_DIR}/.venv"
  "${UV_BIN}" venv "${INSTALL_DIR}/.venv"
  "${UV_BIN}" pip install --python "${INSTALL_DIR}/.venv/bin/python" -r "${INSTALL_DIR}/requirements.txt"
else
  err "python3 -m venv failed (ensurepip missing) and uv is not installed."
  err "Run: sudo apt-get install -y python3-venv   or install uv: curl -LsSf https://astral.sh/uv/install.sh | sh"
  exit 1
fi
ok "Python dependencies installed."

# ------------------------------------------------------------------
# 4. Run test suite to verify installation integrity & auth
# ------------------------------------------------------------------
if [[ "${RUN_TESTS}" -eq 1 ]]; then
  log "Running verification test suite (pytest)..."
  "${INSTALL_DIR}/.venv/bin/pytest" -q
  ok "All tests passed."
fi

# ------------------------------------------------------------------
# 5. Apply optional Linux TCP sysctl tuning (BBR + keep-alive cwnd)
# ------------------------------------------------------------------
if [[ "${ENABLE_SYSCTL}" -eq 1 ]] && has_root && [[ -f "${INSTALL_DIR}/sysctl-dash-transfer.conf" ]]; then
  log "Applying TCP kernel tuning (/etc/sysctl.d/99-send2gcs.conf)..."
  ${SUDO} cp "${INSTALL_DIR}/sysctl-dash-transfer.conf" /etc/sysctl.d/99-send2gcs.conf
  ${SUDO} sysctl --system >/dev/null 2>&1 || warn "Some sysctl keys skipped in container/restricted kernel."
  ok "TCP sysctl tuning applied."
fi

# ------------------------------------------------------------------
# 6. Install & start systemd service
# ------------------------------------------------------------------
if [[ "${ENABLE_SYSTEMD}" -eq 1 ]] && has_root && command -v systemctl >/dev/null 2>&1; then
  log "Installing systemd service (send2gcs.service) on port ${PORT}..."
  SERVICE_TMP="$(mktemp)"
  cat > "${SERVICE_TMP}" <<EOF
[Unit]
Description=send2gcs — DASH VOD Parallel Downloader & Verified GCS Uploader
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${USER}
WorkingDirectory=${INSTALL_DIR}
ExecStart=${INSTALL_DIR}/.venv/bin/python ${INSTALL_DIR}/app.py
Restart=always
RestartSec=5
Environment=PORT=${PORT}
Environment=HOST=0.0.0.0
Environment=DASH_AUTH_USER=${AUTH_USER}
Environment=DASH_AUTH_PASSWORD=${AUTH_PASS}

[Install]
WantedBy=multi-user.target
EOF
  ${SUDO} cp "${SERVICE_TMP}" /etc/systemd/system/send2gcs.service
  rm -f "${SERVICE_TMP}"
  ${SUDO} systemctl daemon-reload
  ${SUDO} systemctl enable --now send2gcs
  sleep 2
  if curl -sf "http://127.0.0.1:${PORT}/api/health" >/dev/null; then
    ok "send2gcs service is running and healthy on port ${PORT}."
  else
    warn "Service started; check status with: sudo systemctl status send2gcs"
  fi
else
  log "Skipping systemd service installation."
  echo ""
  echo "Start manually with:"
  echo "  cd ${INSTALL_DIR} && PORT=${PORT} .venv/bin/python app.py"
fi

echo ""
ok "Installation complete!"
echo "  Install dir : ${INSTALL_DIR}"
echo "  Web UI      : http://$(hostname -f 2>/dev/null || hostname):${PORT}"
echo "  Default auth: ${AUTH_USER} / ${AUTH_PASS}  (change immediately via 'Change Password' in the UI)"
