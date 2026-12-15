"""Isolated worker process for multi-process DASH VOD download & GCS upload.

Each worker process has its own Python GIL, HTTP/TCP connection pool, and GCS
client, allowing linear throughput scaling across multi-core GCP VMs while
respecting the coordinator's live CPU-guard throttle value.
"""

from __future__ import annotations

import base64
import concurrent.futures
import logging
import os
import queue
import random
import threading
import time
from typing import Any, Dict, List, Optional

import google_crc32c
import requests

from auth_manager import AuthManager
from net_tuning import OptimizedHTTPAdapter, install_dns_cache

logger = logging.getLogger("dash_transfer.worker")

CHUNK_SIZE = 512 * 1024

CONTENT_TYPE_MAP = {
    ".mpd": "application/dash+xml",
    ".m4s": "video/iso.segment",
    ".mp4": "video/mp4",
    ".m4a": "audio/mp4",
    ".m4v": "video/mp4",
    ".cmfv": "video/mp4",
    ".cmfa": "audio/mp4",
    ".cmft": "application/mp4",
    ".vtt": "text/vtt",
    ".ttml": "application/ttml+xml",
    ".xml": "application/xml",
}


def _guess_content_type(url: str) -> str:
  path_no_qs = url.split("?", 1)[0].lower()
  _, ext = os.path.splitext(path_no_qs)
  return CONTENT_TYPE_MAP.get(ext, "application/octet-stream")


def _safe_remove(path: Optional[str]) -> None:
  if path:
    try:
      os.remove(path)
    except OSError:
      pass


def run_worker_shard(
    worker_idx: int,
    job_id: str,
    bucket_name: str,
    auth_mode: str,
    job_staging_dir: str,
    tasks: List[Dict[str, Any]],
    dl_threads: int,
    ul_threads: int,
    max_retries: int,
    verify_ssl: bool,
    stop_event: Any,
    throttle_delay: Any,
    event_queue: Any,
) -> None:
  """Entrypoint executed inside each spawned worker process."""
  install_dns_cache(ttl_sec=60.0)

  try:
    auth = AuthManager()
    gcs_client = auth.build_storage_client(
        auth_mode, pool_maxsize=max(64, ul_threads + 32)
    )
    bucket = gcs_client.bucket(bucket_name)
  except Exception as exc:
    event_queue.put(("worker_error", worker_idx, f"GCS init failed: {exc}"))
    return

  http_session = requests.Session()
  http_adapter = OptimizedHTTPAdapter(
      pool_connections=max(64, dl_threads + 32),
      pool_maxsize=max(64, dl_threads + 32),
  )
  http_session.mount("http://", http_adapter)
  http_session.mount("https://", http_adapter)
  http_session.headers.update({
      "User-Agent": "DASH-VOD-GCS-Transfer/1.0",
      "Accept-Encoding": "identity",
  })

  # Per-process byte & active counters flushed to coordinator every 200ms
  counter_lock = threading.Lock()
  counters = {
      "dl_bytes": 0,
      "ul_bytes": 0,
      "active_dl": 0,
      "active_ul": 0,
      "staged": 0,
  }
  stats_stop = threading.Event()

  def _stats_flusher() -> None:
    while not stats_stop.wait(0.25):
      with counter_lock:
        dl_b = counters["dl_bytes"]
        ul_b = counters["ul_bytes"]
        counters["dl_bytes"] = 0
        counters["ul_bytes"] = 0
        a_dl = counters["active_dl"]
        a_ul = counters["active_ul"]
        stg = counters["staged"]
      event_queue.put(("stats", worker_idx, dl_b, ul_b, a_dl, a_ul, stg))

  flusher = threading.Thread(target=_stats_flusher, daemon=True)
  flusher.start()

  upload_queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue(
      maxsize=max(ul_threads * 4, 64)
  )

  def _maybe_throttle() -> None:
    d = float(throttle_delay.value)
    if d > 0.001:
      # Sleep in small chunks so stop_event remains responsive
      end = time.monotonic() + d
      while time.monotonic() < end and not stop_event.is_set():
        time.sleep(min(0.05, end - time.monotonic()))

  def _upload_one(task: Dict[str, Any]) -> None:
    task_id = task["id"]
    local_path = task.get("local_path")
    gcs_path = task["gcs_object_path"]
    expected_size = int(task.get("size_bytes") or 0)
    expected_crc = task.get("crc32c_b64")

    if not local_path or not os.path.isfile(local_path):
      event_queue.put((
          "task_update",
          {
              "task_id": task_id,
              "status": "failed",
              "last_error": "Staged local file missing before upload",
              "clear_local_path": True,
          },
      ))
      return

    content_type = _guess_content_type(task["url"])
    last_err = ""

    for attempt in range(1, max_retries + 1):
      if stop_event.is_set():
        event_queue.put((
            "task_update",
            {
                "task_id": task_id,
                "status": "downloaded",
                "size_bytes": expected_size,
                "crc32c_b64": expected_crc,
                "local_path": local_path,
            },
        ))
        return
      _maybe_throttle()
      try:
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(
            local_path,
            content_type=content_type,
            checksum="crc32c",
            timeout=300,
        )
        if blob.size is None or blob.crc32c is None:
          blob.reload()
        remote_size = int(blob.size or 0)
        remote_crc = blob.crc32c
        if remote_size != expected_size:
          raise IOError(
              f"GCS size mismatch: local={expected_size}, remote={remote_size}"
          )
        if expected_crc and remote_crc and remote_crc != expected_crc:
          raise IOError(
              f"GCS CRC32C mismatch: local={expected_crc}, remote={remote_crc}"
          )

        with counter_lock:
          counters["ul_bytes"] += expected_size
        _safe_remove(local_path)
        event_queue.put((
            "task_update",
            {
                "task_id": task_id,
                "status": "verified",
                "attempts": attempt,
                "size_bytes": expected_size,
                "crc32c_b64": expected_crc,
                "clear_local_path": True,
                "clear_error": True,
            },
        ))
        return
      except Exception as exc:
        last_err = f"Upload attempt {attempt}/{max_retries} failed: {exc}"
        if attempt < max_retries:
          backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
          if stop_event.wait(backoff):
            event_queue.put((
                "task_update",
                {
                    "task_id": task_id,
                    "status": "downloaded",
                    "size_bytes": expected_size,
                    "crc32c_b64": expected_crc,
                    "local_path": local_path,
                },
            ))
            return

    _safe_remove(local_path)
    event_queue.put((
        "task_update",
        {
            "task_id": task_id,
            "status": "failed",
            "attempts": max_retries,
            "last_error": last_err,
            "clear_local_path": True,
        },
    ))

  def _upload_worker_loop() -> None:
    while True:
      try:
        item = upload_queue.get(timeout=0.5)
      except queue.Empty:
        if stop_event.is_set():
          return
        continue
      if item is None:
        upload_queue.task_done()
        return
      try:
        with counter_lock:
          counters["staged"] = max(0, counters["staged"] - 1)
          counters["active_ul"] += 1
        _upload_one(item)
      finally:
        with counter_lock:
          counters["active_ul"] = max(0, counters["active_ul"] - 1)
        upload_queue.task_done()

  ul_pool_threads: List[threading.Thread] = []
  for i in range(max(1, ul_threads)):
    ut = threading.Thread(
        target=_upload_worker_loop, name=f"p{worker_idx}-ul-{i}", daemon=True
    )
    ut.start()
    ul_pool_threads.append(ut)

  def _download_one(task: Dict[str, Any]) -> None:
    if stop_event.is_set():
      return
    with counter_lock:
      counters["active_dl"] += 1
    try:
      task_id = task["id"]
      url = task["url"]
      final_path = os.path.join(job_staging_dir, f"{task_id}.staged")
      part_path = f"{final_path}.part"
      last_err = ""

      for attempt in range(1, max_retries + 1):
        if stop_event.is_set():
          _safe_remove(part_path)
          return
        _maybe_throttle()
        try:
          with http_session.get(
              url, stream=True, verify=verify_ssl, timeout=(15, 60)
          ) as resp:
            resp.raise_for_status()
            hdr = resp.headers.get("Content-Length")
            expected_len = int(hdr) if hdr and hdr.isdigit() else None
            crc = google_crc32c.Checksum()
            written = 0
            with open(part_path, "wb") as f:
              for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                if stop_event.is_set():
                  raise InterruptedError("Stopped during download")
                if not chunk:
                  continue
                f.write(chunk)
                n = len(chunk)
                written += n
                crc.update(chunk)
                with counter_lock:
                  counters["dl_bytes"] += n
            if expected_len is not None and written != expected_len:
              raise IOError(
                  f"Incomplete download: expected {expected_len}, got {written}"
              )
            if written == 0:
              raise IOError("Downloaded 0 bytes")

          os.replace(part_path, final_path)
          crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
          staged = dict(task)
          staged["size_bytes"] = written
          staged["crc32c_b64"] = crc_b64
          staged["local_path"] = final_path
          while not stop_event.is_set():
            try:
              upload_queue.put(staged, timeout=0.5)
              with counter_lock:
                counters["staged"] += 1
              return
            except queue.Full:
              continue
          return
        except InterruptedError:
          _safe_remove(part_path)
          return
        except Exception as exc:
          _safe_remove(part_path)
          last_err = f"Download attempt {attempt}/{max_retries} failed: {exc}"
          if attempt < max_retries:
            backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
            if stop_event.wait(backoff):
              return

      event_queue.put((
          "task_update",
          {
              "task_id": task_id,
              "status": "failed",
              "attempts": max_retries,
              "last_error": last_err,
              "clear_local_path": True,
          },
      ))
    finally:
      with counter_lock:
        counters["active_dl"] = max(0, counters["active_dl"] - 1)

  try:
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, dl_threads), thread_name_prefix=f"p{worker_idx}-dl"
    ) as dl_pool:
      futs = [dl_pool.submit(_download_one, t) for t in tasks]
      for f in concurrent.futures.as_completed(futs):
        try:
          f.result()
        except Exception:
          pass
  finally:
    for _ in ul_pool_threads:
      upload_queue.put(None)
    for ut in ul_pool_threads:
      ut.join()
    stats_stop.set()
    flusher.join(timeout=2)
    with counter_lock:
      dl_b = counters["dl_bytes"]
      ul_b = counters["ul_bytes"]
    event_queue.put(("stats", worker_idx, dl_b, ul_b, 0, 0, 0))
    event_queue.put(("worker_done", worker_idx))
    http_session.close()
