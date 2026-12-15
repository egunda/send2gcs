"""GCP Authentication manager supporting VM Service Account (default) and gcloud Auth."""

from __future__ import annotations

import fcntl
import json
import os
import pty
import re
import select
import shutil
import struct
import subprocess
import termios
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple

import google.auth
import google.auth.compute_engine
import google.auth.transport.requests
import requests
from google.cloud import storage

from net_tuning import OptimizedHTTPAdapter, install_dns_cache

install_dns_cache(ttl_sec=60.0)


METADATA_BASE = "http://metadata.google.internal/computeMetadata/v1"
METADATA_HEADERS = {"Metadata-Flavor": "Google"}
AUTH_URL_RE = re.compile(r"https://accounts\.google\.com/o/oauth2/[^\s\x1b]+")
ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


@dataclass
class GCloudAuthSession:
  active: bool = False
  status: str = "idle"  # idle | waiting_for_code | completing | success | error
  auth_url: Optional[str] = None
  output_log: str = ""
  error: Optional[str] = None
  started_at: float = 0.0
  _proc: Optional[subprocess.Popen] = field(default=None, repr=False)
  _master_fd: Optional[int] = field(default=None, repr=False)
  _confirmed_gce_prompt: bool = False


class AuthManager:
  """Manages GCP VM Service Account and gcloud ADC authentication."""

  def __init__(self) -> None:
    self._lock = threading.RLock()
    self._gcloud_session = GCloudAuthSession()
    self._vm_cache: Optional[Tuple[float, Dict[str, Any]]] = None
    self._gcloud_cache: Optional[Tuple[float, Dict[str, Any]]] = None

  def invalidate_cache(self) -> None:
    with self._lock:
      self._vm_cache = None
      self._gcloud_cache = None

  # ------------------------------------------------------------------
  # Detection helpers
  # ------------------------------------------------------------------
  def detect_vm_service_account(self, use_cache: bool = True) -> Dict[str, Any]:
    """Check if running on a GCP VM with an attached Service Account."""
    now = time.monotonic()
    if use_cache and self._vm_cache and (now - self._vm_cache[0]) < 30.0:
      return self._vm_cache[1]
    result = self._detect_vm_service_account_uncached()
    self._vm_cache = (now, result)
    return result

  def _detect_vm_service_account_uncached(self) -> Dict[str, Any]:
    try:
      resp = requests.get(
          f"{METADATA_BASE}/instance/service-accounts/default/email",
          headers=METADATA_HEADERS,
          timeout=1.2,
      )
      if resp.status_code == 200 and resp.text.strip():
        email = resp.text.strip()
        proj_resp = requests.get(
            f"{METADATA_BASE}/project/project-id",
            headers=METADATA_HEADERS,
            timeout=1.2,
        )
        project_id = (
            proj_resp.text.strip() if proj_resp.status_code == 200 else None
        )
        scopes_resp = requests.get(
            f"{METADATA_BASE}/instance/service-accounts/default/scopes",
            headers=METADATA_HEADERS,
            timeout=1.2,
        )
        scopes = (
            [s.strip() for s in scopes_resp.text.splitlines() if s.strip()]
            if scopes_resp.status_code == 200
            else []
        )
        if not scopes:
          return {
              "available": False,
              "source": "gce_metadata_no_scopes",
              "account": email,
              "project_id": project_id,
              "detail": (
                  f"VM Service Account ({email}) has no OAuth scopes"
                  " attached (typical on Cloudtop). Use gcloud Auth here, or"
                  " deploy on a GCP VM with storage-rw / cloud-platform scope."
              ),
          }
        return {
            "available": True,
            "source": "gce_metadata",
            "account": email,
            "project_id": project_id,
            "detail": f"GCP VM Service Account ({email})",
        }
    except Exception:
      pass

    # Fallback: GOOGLE_APPLICATION_CREDENTIALS service account JSON key
    gac = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if gac and os.path.isfile(gac):
      try:
        with open(gac, "r", encoding="utf-8") as f:
          data = json.load(f)
        email = data.get("client_email") or data.get("type", "service_account")
        project_id = data.get("project_id")
        return {
            "available": True,
            "source": "service_account_file",
            "account": email,
            "project_id": project_id,
            "detail": f"Service Account key file ({email})",
        }
      except Exception as exc:
        return {
            "available": False,
            "source": "service_account_file",
            "account": None,
            "project_id": None,
            "detail": f"Invalid GOOGLE_APPLICATION_CREDENTIALS: {exc}",
        }

    return {
        "available": False,
        "source": "none",
        "account": None,
        "project_id": None,
        "detail": (
            "Not running on a GCP VM with a Service Account (and"
            " GOOGLE_APPLICATION_CREDENTIALS is not set). Deploy on a GCP VM"
            " or switch to gcloud Auth."
        ),
    }

  def _adc_file_path(self) -> str:
    env_dir = os.environ.get("CLOUDSDK_CONFIG")
    if env_dir:
      return os.path.join(env_dir, "application_default_credentials.json")
    return os.path.expanduser(
        "~/.config/gcloud/application_default_credentials.json"
    )

  def detect_gcloud_auth(self, use_cache: bool = True) -> Dict[str, Any]:
    """Check if gcloud CLI is installed and ADC credentials exist."""
    now = time.monotonic()
    if use_cache and self._gcloud_cache and (now - self._gcloud_cache[0]) < 30.0:
      return self._gcloud_cache[1]
    result = self._detect_gcloud_auth_uncached()
    self._gcloud_cache = (now, result)
    return result

  def _detect_gcloud_auth_uncached(self) -> Dict[str, Any]:
    gcloud_bin = shutil.which("gcloud")
    adc_path = self._adc_file_path()
    adc_exists = os.path.isfile(adc_path)

    active_account = None
    active_project = None
    if gcloud_bin:
      try:
        res = subprocess.run(
            [gcloud_bin, "config", "get-value", "account", "--quiet"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        val = res.stdout.strip()
        if val and val != "(unset)":
          active_account = val
      except Exception:
        pass
      try:
        res = subprocess.run(
            [gcloud_bin, "config", "get-value", "project", "--quiet"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        val = res.stdout.strip()
        if val and val != "(unset)":
          active_project = val
      except Exception:
        pass

    quota_project = None
    if adc_exists:
      try:
        with open(adc_path, "r", encoding="utf-8") as f:
          adc_data = json.load(f)
        quota_project = adc_data.get("quota_project_id") or adc_data.get(
            "project_id"
        )
      except Exception:
        pass

    return {
        "gcloud_installed": bool(gcloud_bin),
        "available": adc_exists,
        "adc_path": adc_path,
        "account": active_account or ("gcloud ADC" if adc_exists else None),
        "project_id": quota_project or active_project,
        "detail": (
            f"gcloud ADC ready ({active_account or adc_path})"
            if adc_exists
            else "Not authenticated with gcloud ADC yet. Click 'Authenticate with gcloud'."
        ),
    }

  def get_status(self, active_mode: str = "vm_service_account") -> Dict[str, Any]:
    vm_info = self.detect_vm_service_account()
    gcloud_info = self.detect_gcloud_auth()
    active_info = (
        vm_info if active_mode == "vm_service_account" else gcloud_info
    )
    with self._lock:
      session_state = {
          "active": self._gcloud_session.active,
          "status": self._gcloud_session.status,
          "auth_url": self._gcloud_session.auth_url,
          "error": self._gcloud_session.error,
          "output_tail": self._gcloud_session.output_log[-1000:],
      }
    return {
        "active_mode": active_mode,
        "authenticated": bool(active_info.get("available")),
        "active_account": active_info.get("account"),
        "active_project": active_info.get("project_id"),
        "active_detail": active_info.get("detail"),
        "vm_service_account": vm_info,
        "gcloud_adc": gcloud_info,
        "gcloud_login_session": session_state,
    }

  # ------------------------------------------------------------------
  # Credentials & Storage Client factory
  # ------------------------------------------------------------------
  def get_credentials(self, auth_mode: str) -> Tuple[Any, Optional[str]]:
    """Return (credentials, project_id) for the requested auth_mode."""
    if auth_mode == "vm_service_account":
      vm_info = self.detect_vm_service_account()
      if vm_info["source"] == "gce_metadata":
        creds = google.auth.compute_engine.Credentials()
        return creds, vm_info.get("project_id")
      if vm_info["source"] == "service_account_file":
        gac = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
        creds, proj = google.auth.load_credentials_from_file(gac)
        return creds, proj
      raise RuntimeError(
          "GCP VM Service Account is not available on this host. Deploy on a"
          " GCP VM with an attached Service Account, set"
          " GOOGLE_APPLICATION_CREDENTIALS, or switch to gcloud Auth."
      )

    if auth_mode == "gcloud_adc":
      adc_path = self._adc_file_path()
      if not os.path.isfile(adc_path):
        raise RuntimeError(
            "gcloud Application Default Credentials not found. Click"
            " 'Authenticate with gcloud' first."
        )
      creds, proj = google.auth.load_credentials_from_file(adc_path)
      return creds, proj

    raise ValueError(f"Unsupported auth_mode: {auth_mode}")

  def build_storage_client(
      self, auth_mode: str, pool_maxsize: int = 64
  ) -> storage.Client:
    """Create a thread-safe GCS Client with an enlarged HTTP connection pool."""
    creds, project_id = self.get_credentials(auth_mode)
    # Refresh once upfront to validate credentials before spawning workers
    auth_req = google.auth.transport.requests.Request()
    if not creds.valid:
      creds.refresh(auth_req)

    client = storage.Client(project=project_id, credentials=creds)
    # Scale urllib3 connection pool + TCP_NODELAY & TCP_KEEPALIVE for GCS uploads
    adapter = OptimizedHTTPAdapter(
        pool_connections=max(64, pool_maxsize),
        pool_maxsize=max(64, pool_maxsize),
    )
    client._http.mount("https://", adapter)
    client._http.mount("http://", adapter)
    return client

  def test_bucket_access(
      self, auth_mode: str, bucket_name: str
  ) -> Dict[str, Any]:
    """Verify credentials can access and write to the specified GCS bucket."""
    clean_bucket = bucket_name.strip().removeprefix("gs://").split("/")[0]
    if not clean_bucket:
      return {"ok": False, "error": "Bucket name is required."}
    try:
      client = self.build_storage_client(auth_mode, pool_maxsize=8)
      bucket = client.bucket(clean_bucket)
      perms = bucket.test_iam_permissions(
          ["storage.objects.create", "storage.objects.get"]
      )
      has_create = "storage.objects.create" in perms
      has_get = "storage.objects.get" in perms
      return {
          "ok": has_create,
          "bucket": clean_bucket,
          "permissions": perms,
          "message": (
              f"Verified write & read access to gs://{clean_bucket}"
              if (has_create and has_get)
              else (
                  f"Verified write access to gs://{clean_bucket}"
                  if has_create
                  else (
                      f"Connected to gs://{clean_bucket}, but missing"
                      " storage.objects.create permission."
                  )
              )
          ),
      }
    except Exception as exc:
      return {"ok": False, "bucket": clean_bucket, "error": str(exc)}

  # ------------------------------------------------------------------
  # Interactive web-driven gcloud auth login
  # ------------------------------------------------------------------
  def start_gcloud_login(self) -> Dict[str, Any]:
    """Start `gcloud auth application-default login --no-launch-browser` in a PTY."""
    gcloud_bin = shutil.which("gcloud")
    if not gcloud_bin:
      return {
          "ok": False,
          "error": "gcloud CLI is not installed on this machine.",
      }

    with self._lock:
      self._cleanup_gcloud_session_locked()
      master_fd, slave_fd = pty.openpty()
      # Set a very wide PTY so long OAuth URLs never line-wrap with \r\n
      try:
        winsize = struct.pack("HHHH", 40, 4096, 0, 0)
        fcntl.ioctl(slave_fd, termios.TIOCSWINSZ, winsize)
      except OSError:
        pass
      env = dict(os.environ)
      env["CLOUDSDK_CORE_DISABLE_PROMPTS"] = "0"
      env["COLUMNS"] = "4096"
      proc = subprocess.Popen(
          [
              gcloud_bin,
              "auth",
              "application-default",
              "login",
              "--no-launch-browser",
          ],
          stdin=slave_fd,
          stdout=slave_fd,
          stderr=slave_fd,
          close_fds=True,
          env=env,
      )
      os.close(slave_fd)

      self._gcloud_session = GCloudAuthSession(
          active=True,
          status="waiting_for_code",
          started_at=time.time(),
          _proc=proc,
          _master_fd=master_fd,
      )
      reader = threading.Thread(
          target=self._read_gcloud_pty,
          args=(proc, master_fd),
          daemon=True,
      )
      reader.start()

    # Wait briefly (up to 10s) for gcloud to emit the OAuth URL
    deadline = time.time() + 10.0
    while time.time() < deadline:
      with self._lock:
        if self._gcloud_session.auth_url or not self._gcloud_session.active:
          break
      time.sleep(0.15)

    return self.get_status("gcloud_adc")["gcloud_login_session"]

  def _read_gcloud_pty(self, proc: subprocess.Popen, master_fd: int) -> None:
    try:
      while True:
        rlist, _, _ = select.select([master_fd], [], [], 0.25)
        if rlist:
          try:
            chunk = os.read(master_fd, 4096)
          except OSError:
            break
          if not chunk:
            break
          text = ANSI_ESCAPE_RE.sub("", chunk.decode("utf-8", errors="replace"))
          with self._lock:
            self._gcloud_session.output_log += text
            # Auto-confirm GCE VM warning prompt ("Do you want to continue (Y/n)?")
            if (
                not self._gcloud_session._confirmed_gce_prompt
                and "Do you want to continue (Y/n)?" in self._gcloud_session.output_log
            ):
              self._gcloud_session._confirmed_gce_prompt = True
              try:
                os.write(master_fd, b"y\n")
              except OSError:
                pass
            if not self._gcloud_session.auth_url:
              m = AUTH_URL_RE.search(self._gcloud_session.output_log)
              if m:
                self._gcloud_session.auth_url = m.group(0).strip()
        if proc.poll() is not None:
          break
    finally:
      rc = proc.wait()
      try:
        os.close(master_fd)
      except OSError:
        pass
      with self._lock:
        if self._gcloud_session._proc is proc:
          self._gcloud_session.active = False
          self._gcloud_session._master_fd = None
          self._gcloud_session._proc = None
          if rc == 0:
            self._gcloud_session.status = "success"
            self._gcloud_session.error = None
            self._gcloud_cache = None
          else:
            self._gcloud_session.status = "error"
            self._gcloud_session.error = (
                f"gcloud exited with code {rc}. Check log output."
            )

  def submit_gcloud_code(self, code: str) -> Dict[str, Any]:
    """Feed the OAuth verification code back to the running gcloud process."""
    clean_code = code.strip()
    if not clean_code:
      return {"ok": False, "error": "Verification code cannot be empty."}
    with self._lock:
      fd = self._gcloud_session._master_fd
      if not self._gcloud_session.active or fd is None:
        return {
            "ok": False,
            "error": "No active gcloud login session. Start login again.",
        }
      self._gcloud_session.status = "completing"
      try:
        os.write(fd, (clean_code + "\n").encode("utf-8"))
      except OSError as exc:
        self._gcloud_session.status = "error"
        self._gcloud_session.error = str(exc)
        return {"ok": False, "error": str(exc)}

    # Wait up to 15s for gcloud to exchange the code and write ADC
    deadline = time.time() + 15.0
    while time.time() < deadline:
      with self._lock:
        if not self._gcloud_session.active:
          break
      time.sleep(0.2)

    return self.get_status("gcloud_adc")

  def cancel_gcloud_login(self) -> Dict[str, Any]:
    with self._lock:
      self._cleanup_gcloud_session_locked()
    return self.get_status("gcloud_adc")["gcloud_login_session"]

  def _cleanup_gcloud_session_locked(self) -> None:
    proc = self._gcloud_session._proc
    fd = self._gcloud_session._master_fd
    if proc is not None and proc.poll() is None:
      try:
        proc.terminate()
        proc.wait(timeout=2)
      except Exception:
        try:
          proc.kill()
        except Exception:
          pass
    if fd is not None:
      try:
        os.close(fd)
      except OSError:
        pass
    self._gcloud_session = GCloudAuthSession()
