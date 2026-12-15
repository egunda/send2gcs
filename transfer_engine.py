"""High-throughput parallel DASH VOD downloader, GCS uploader, verifier, and cleaner."""

from __future__ import annotations

import base64
import collections
import concurrent.futures
import hashlib
import logging
import math
import mimetypes
import multiprocessing
import os
import queue
import random
import shutil
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

import google_crc32c
import requests

from auth_manager import AuthManager
from dash_parser import fetch_and_parse_mpd, url_to_gcs_object_path
from database import StateDB
from net_tuning import OptimizedHTTPAdapter, install_dns_cache
from worker_proc import run_worker_shard

install_dns_cache(ttl_sec=60.0)

logger = logging.getLogger("dash_transfer")

CHUNK_SIZE = 512 * 1024  # 512 KiB streaming read chunks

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


class SpeedMeter:
  """Thread-safe sliding-window throughput meter (bytes/sec)."""

  def __init__(self, window_sec: float = 5.0):
    self.window_sec = window_sec
    self._lock = threading.Lock()
    self._samples: Deque[Tuple[float, int]] = collections.deque()
    self._total = 0

  def add(self, nbytes: int) -> None:
    if nbytes <= 0:
      return
    now = time.monotonic()
    with self._lock:
      self._samples.append((now, nbytes))
      self._total += nbytes
      self._prune_locked(now)

  def _prune_locked(self, now: float) -> None:
    cutoff = now - self.window_sec
    while self._samples and self._samples[0][0] < cutoff:
      self._samples.popleft()

  def bytes_per_sec(self) -> float:
    now = time.monotonic()
    with self._lock:
      self._prune_locked(now)
      if not self._samples:
        return 0.0
      total = sum(b for _, b in self._samples)
      span = max(1.0, min(self.window_sec, now - self._samples[0][0] + 0.25))
      return total / span


def guess_content_type(url_or_path: str) -> str:
  path_no_qs = url_or_path.split("?", 1)[0].lower()
  _, ext = os.path.splitext(path_no_qs)
  if ext in CONTENT_TYPE_MAP:
    return CONTENT_TYPE_MAP[ext]
  guessed, _ = mimetypes.guess_type(path_no_qs)
  return guessed or "application/octet-stream"


def compute_file_checksums(path: str) -> Tuple[int, str, str]:
  """Return (size_bytes, crc32c_b64, md5_b64) for a local file."""
  crc = google_crc32c.Checksum()
  md5 = hashlib.md5()
  total = 0
  with open(path, "rb") as f:
    while True:
      chunk = f.read(CHUNK_SIZE)
      if not chunk:
        break
      total += len(chunk)
      crc.update(chunk)
      md5.update(chunk)
  crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
  md5_b64 = base64.b64encode(md5.digest()).decode("ascii")
  return total, crc_b64, md5_b64


class HostCPUMonitor:
  """Zero-dependency Linux /proc/stat host CPU utilization monitor."""

  def __init__(self) -> None:
    self.cpu_count = os.cpu_count() or 1
    self._lock = threading.Lock()
    self._prev_total = 0
    self._prev_idle = 0
    self._cpu_pct = 0.0
    self._last_sample = 0.0
    self._read_proc_stat()

  def _read_proc_stat(self) -> Tuple[int, int]:
    try:
      with open("/proc/stat", "r", encoding="utf-8") as f:
        line = f.readline()
      parts = [int(x) for x in line.split()[1:]]
      idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
      total = sum(parts)
      return total, idle
    except Exception:
      return 0, 0

  def sample(self) -> float:
    now = time.monotonic()
    with self._lock:
      if now - self._last_sample < 0.8:
        return self._cpu_pct
      total, idle = self._read_proc_stat()
      if self._prev_total > 0 and total > self._prev_total:
        dt = total - self._prev_total
        di = idle - self._prev_idle
        self._cpu_pct = max(0.0, min(100.0, (1.0 - (di / dt)) * 100.0))
      self._prev_total = total
      self._prev_idle = idle
      self._last_sample = now
      return self._cpu_pct


class _ActiveJobRuntime:
  def __init__(self, job_id: str, cpu_limit_pct: int = 85):
    self.job_id = job_id
    self.stop_event = threading.Event()
    self.mp_stop_event: Any = None
    self.stop_reason: str = "paused"  # paused | cancelled
    self.dl_meter = SpeedMeter(window_sec=5.0)
    self.ul_meter = SpeedMeter(window_sec=5.0)
    self.thread: Optional[threading.Thread] = None
    self.active_downloads = 0
    self.active_uploads = 0
    self.staged_files = 0
    self.worker_processes = 1
    self.cpu_limit_pct = cpu_limit_pct
    self.throttle_delay_sec = 0.0
    self.lock = threading.Lock()


class TransferEngine:
  """Coordinates parallel manifest parsing, downloading, GCS uploading, verification, and cleanup."""

  def __init__(
      self,
      db: StateDB,
      auth: AuthManager,
      default_staging_dir: str,
      storage_client_factory: Optional[Callable[[str, int], Any]] = None,
  ):
    self.db = db
    self.auth = auth
    self.default_staging_dir = default_staging_dir
    self._custom_factory = storage_client_factory is not None
    self._storage_client_factory = (
        storage_client_factory or self.auth.build_storage_client
    )
    os.makedirs(self.default_staging_dir, exist_ok=True)
    self._lock = threading.RLock()
    self._runtimes: Dict[str, _ActiveJobRuntime] = {}
    self.cpu_monitor = HostCPUMonitor()

  def get_staging_dir(self) -> str:
    settings = self.db.get_settings()
    custom = (settings.get("staging_dir") or "").strip()
    path = custom if custom else self.default_staging_dir
    os.makedirs(path, exist_ok=True)
    return path

  def get_disk_stats(self) -> Dict[str, Any]:
    staging = self.get_staging_dir()
    usage = shutil.disk_usage(staging)
    staged_bytes = 0
    staged_count = 0
    for root, _, files in os.walk(staging):
      for fname in files:
        fpath = os.path.join(root, fname)
        try:
          staged_bytes += os.path.getsize(fpath)
          staged_count += 1
        except OSError:
          pass
    return {
        "staging_dir": staging,
        "disk_total_bytes": usage.total,
        "disk_used_bytes": usage.used,
        "disk_free_bytes": usage.free,
        "staged_bytes": staged_bytes,
        "staged_files": staged_count,
    }

  def get_system_stats(self) -> Dict[str, Any]:
    cpu_pct = round(self.cpu_monitor.sample(), 1)
    max_throttle = 0.0
    active_procs = 0
    with self._lock:
      for rt in self._runtimes.values():
        if rt.thread and rt.thread.is_alive():
          max_throttle = max(max_throttle, rt.throttle_delay_sec)
          active_procs += rt.worker_processes
    return {
        "cpu_percent": cpu_pct,
        "cpu_count": self.cpu_monitor.cpu_count,
        "throttling": max_throttle > 0.005,
        "throttle_delay_ms": round(max_throttle * 1000.0),
        "active_worker_processes": active_procs,
    }

  def update_live_cpu_limit(self, cpu_limit_pct: int) -> None:
    clamped = max(20, min(100, int(cpu_limit_pct)))
    with self._lock:
      for rt in self._runtimes.values():
        rt.cpu_limit_pct = clamped

  def get_live_stats(self, job_id: Optional[str] = None) -> Dict[str, Any]:
    with self._lock:
      if job_id:
        rt = self._runtimes.get(job_id)
        if not rt:
          return {
              "running": False,
              "download_bps": 0.0,
              "upload_bps": 0.0,
              "active_downloads": 0,
              "active_uploads": 0,
              "staged_files": 0,
              "worker_processes": 0,
              "throttle_delay_ms": 0,
          }
        return {
            "running": rt.thread is not None and rt.thread.is_alive(),
            "download_bps": rt.dl_meter.bytes_per_sec(),
            "upload_bps": rt.ul_meter.bytes_per_sec(),
            "active_downloads": rt.active_downloads,
            "active_uploads": rt.active_uploads,
            "staged_files": rt.staged_files,
            "worker_processes": rt.worker_processes,
            "throttle_delay_ms": round(rt.throttle_delay_sec * 1000.0),
        }
      # Aggregate across all active jobs
      dl_bps = 0.0
      ul_bps = 0.0
      active_jobs = []
      for jid, rt in list(self._runtimes.items()):
        if rt.thread and rt.thread.is_alive():
          active_jobs.append(jid)
          dl_bps += rt.dl_meter.bytes_per_sec()
          ul_bps += rt.ul_meter.bytes_per_sec()
      return {
          "active_jobs": active_jobs,
          "download_bps": dl_bps,
          "upload_bps": ul_bps,
      }

  # ------------------------------------------------------------------
  # Job lifecycle controls
  # ------------------------------------------------------------------
  def start_job(self, job_id: str) -> bool:
    with self._lock:
      existing = self._runtimes.get(job_id)
      if existing and existing.thread and existing.thread.is_alive():
        return False
      rt = _ActiveJobRuntime(job_id)
      t = threading.Thread(
          target=self._run_job, args=(rt,), name=f"job-{job_id}", daemon=True
      )
      rt.thread = t
      self._runtimes[job_id] = rt
      t.start()
      return True

  def pause_job(self, job_id: str) -> bool:
    with self._lock:
      rt = self._runtimes.get(job_id)
      if rt and rt.thread and rt.thread.is_alive():
        rt.stop_reason = "paused"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()
        return True
    job = self.db.get_job(job_id)
    if job and job["status"] in ("pending", "running", "parsing"):
      self.db.update_job_status(job_id, "paused")
      return True
    return False

  def cancel_job(self, job_id: str) -> bool:
    with self._lock:
      rt = self._runtimes.get(job_id)
      if rt and rt.thread and rt.thread.is_alive():
        rt.stop_reason = "cancelled"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()
        return True
    job = self.db.get_job(job_id)
    if job:
      self.db.update_job_status(job_id, "cancelled", finished=True)
      self._cleanup_job_staging(job_id)
      return True
    return False

  def retry_failed(self, job_id: str) -> Tuple[int, int]:
    m_cnt, t_cnt = self.db.reset_failed_for_retry(job_id)
    self.db.recompute_job_counts(job_id)
    self.start_job(job_id)
    return m_cnt, t_cnt

  def shutdown(self) -> None:
    with self._lock:
      for rt in self._runtimes.values():
        rt.stop_reason = "paused"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()

  def _cleanup_job_staging(self, job_id: str) -> None:
    job_dir = os.path.join(self.get_staging_dir(), job_id)
    if os.path.isdir(job_dir):
      shutil.rmtree(job_dir, ignore_errors=True)

  # ------------------------------------------------------------------
  # Main job execution pipeline
  # ------------------------------------------------------------------
  def _run_job(self, rt: _ActiveJobRuntime) -> None:
    job_id = rt.job_id
    job = self.db.get_job(job_id)
    if not job:
      return

    worker_procs = max(1, min(16, int(job.get("worker_processes") or 1)))
    dl_workers = max(1, int(job["download_workers"]))
    ul_workers = max(1, int(job["upload_workers"]))
    rt.cpu_limit_pct = max(20, min(100, int(job.get("cpu_limit_pct") or 85)))
    max_retries = max(1, int(job["max_retries"]))
    skip_existing = bool(job["skip_existing"])
    verify_ssl = bool(job["verify_ssl"])
    bucket_name = (
        job["bucket_name"].strip().removeprefix("gs://").split("/")[0]
    )
    gcs_prefix = job["gcs_prefix"] or ""
    auth_mode = job["auth_mode"]

    # Build GCS client upfront so auth failures fail fast before downloading
    try:
      gcs_client = self._storage_client_factory(auth_mode, max(64, ul_workers + 32))
      bucket = gcs_client.bucket(bucket_name)
    except Exception as exc:
      logger.exception("Job %s failed to initialize GCS client", job_id)
      self.db.update_job_status(
          job_id, "failed", error_message=f"GCS auth error: {exc}", finished=True
      )
      return

    # Shared HTTP session with TCP_NODELAY, TCP_KEEPALIVE, and enlarged pool
    http_session = requests.Session()
    http_adapter = OptimizedHTTPAdapter(
        pool_connections=max(64, dl_workers + 32),
        pool_maxsize=max(64, dl_workers + 32),
    )
    http_session.mount("http://", http_adapter)
    http_session.mount("https://", http_adapter)
    http_session.headers.update({
        "User-Agent": "DASH-VOD-GCS-Transfer/1.0",
        "Accept-Encoding": "identity",
    })

    job_staging_dir = os.path.join(self.get_staging_dir(), job_id)
    os.makedirs(job_staging_dir, exist_ok=True)

    # Batched SQLite writer: collapses hundreds of per-file commits/sec into
    # ~4 bulk transactions/sec so worker threads never contend on SQLite locks.
    db_update_queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue()

    def _enqueue_db_update(update: Dict[str, Any]) -> None:
      db_update_queue.put(update)

    def _db_writer_loop() -> None:
      batch: List[Dict[str, Any]] = []
      last_flush = time.monotonic()
      while True:
        try:
          item = db_update_queue.get(timeout=0.2)
          if item is None:
            if batch:
              self.db.batch_update_tasks(batch)
              batch.clear()
            return
          batch.append(item)
        except queue.Empty:
          pass
        now = time.monotonic()
        if batch and (len(batch) >= 80 or (now - last_flush) >= 0.25):
          self.db.batch_update_tasks(batch)
          batch.clear()
          last_flush = now

    db_writer_thread = threading.Thread(
        target=_db_writer_loop, name=f"db-batch-{job_id}", daemon=True
    )
    db_writer_thread.start()

    # Background metrics sampler thread (persists speed & progress to SQLite)
    metrics_stop = threading.Event()

    def _metrics_loop() -> None:
      while not metrics_stop.wait(2.0):
        try:
          counts = self.db.recompute_job_counts(job_id)
          self.db.record_metric(
              job_id,
              rt.dl_meter.bytes_per_sec(),
              rt.ul_meter.bytes_per_sec(),
              int(counts.get("verified_files", 0))
              + int(counts.get("skipped_files", 0)),
              int(counts.get("total_files", 0)),
          )
        except Exception:
          pass

    metrics_thread = threading.Thread(target=_metrics_loop, daemon=True)
    metrics_thread.start()

    try:
      # --------------------------------------------------------------
      # Phase 1: Parse all pending MPD manifests in parallel
      # --------------------------------------------------------------
      pending_manifests = self.db.get_pending_manifests(job_id)
      if pending_manifests:
        self.db.update_job_status(job_id, "parsing")
        parse_workers = min(16, max(1, len(pending_manifests)))
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=parse_workers, thread_name_prefix="mpd-parse"
        ) as pool:
          future_map = {
              pool.submit(
                  fetch_and_parse_mpd,
                  m["url"],
                  http_session,
                  verify_ssl,
                  30,
              ): m
              for m in pending_manifests
          }
          for fut in concurrent.futures.as_completed(future_map):
            if rt.stop_event.is_set():
              break
            m = future_map[fut]
            try:
              res = fut.result()
              if res.error:
                self.db.mark_manifest_failed(m["id"], res.error)
              else:
                task_pairs = [
                    (u, url_to_gcs_object_path(u, gcs_prefix))
                    for u in res.urls
                ]
                self.db.mark_manifest_parsed(
                    m["id"], job_id, task_pairs, max_retries, res.warnings
                )
            except Exception as exc:
              self.db.mark_manifest_failed(m["id"], str(exc))
            self.db.recompute_job_counts(job_id)

      if rt.stop_event.is_set():
        self._finalize_stopped(rt)
        return

      # --------------------------------------------------------------
      # Phase 2: Parallel Download -> Bounded Staging -> Parallel Upload -> Verify -> Delete
      # --------------------------------------------------------------
      self.db.update_job_status(job_id, "running")
      pending_tasks = self.db.get_tasks_by_status(job_id, ["pending"])
      already_downloaded = self.db.get_tasks_by_status(job_id, ["downloaded"])

      # Pre-fetch existing GCS objects in bulk (single paginated list_blobs call)
      # instead of issuing 1 GET round-trip per file!
      existing_objects: Dict[str, Tuple[int, Optional[str]]] = {}
      if skip_existing and pending_tasks and hasattr(gcs_client, "list_blobs"):
        try:
          list_prefix = f"{gcs_prefix}/" if gcs_prefix else None
          blobs_iter = gcs_client.list_blobs(
              bucket_name,
              prefix=list_prefix,
              fields="items(name,size,crc32c),nextPageToken",
          )
          for b in blobs_iter:
            if rt.stop_event.is_set():
              break
            if b.name and (b.size or 0) > 0:
              existing_objects[b.name] = (int(b.size or 0), b.crc32c)
          logger.info(
              "Job %s: pre-indexed %d existing GCS objects under prefix '%s'",
              job_id,
              len(existing_objects),
              gcs_prefix,
          )
        except Exception as exc:
          logger.warning(
              "Job %s: bulk GCS listing failed (%s); continuing without skip-existing",
              job_id,
              exc,
          )

      # Fast-path mark any already-existing GCS objects as skipped in one batch
      if skip_existing and existing_objects and pending_tasks:
        remaining_pending: List[Dict[str, Any]] = []
        skip_batch: List[Dict[str, Any]] = []
        for t in pending_tasks:
          hit = existing_objects.get(t["gcs_object_path"])
          if hit is not None:
            skip_batch.append({
                "task_id": t["id"],
                "status": "skipped",
                "size_bytes": hit[0],
                "crc32c_b64": hit[1],
                "clear_error": True,
                "clear_local_path": True,
            })
          else:
            remaining_pending.append(t)
        if skip_batch:
          self.db.batch_update_tasks(skip_batch)
          self.db.recompute_job_counts(job_id)
        pending_tasks = remaining_pending

      # Interleave pending tasks deterministically across episodes & bitrate tiers
      # (HD video, SD video, audio) so large & small segments overlap instead of
      # producing a bitrate-ladder sawtooth and stalling uploaders on tiny chunks.
      if len(pending_tasks) > 1:
        random.Random(job_id).shuffle(pending_tasks)

      # Decide between multi-process execution (breaks Python GIL across cores!)
      # and single-process execution (used for 1 worker_process or injected test fakes).
      use_multiprocess = (
          worker_procs > 1
          and not self._custom_factory
          and len(pending_tasks) >= worker_procs * 2
      )

      if use_multiprocess:
        # First drain any small number of already-downloaded files in-process
        for task in already_downloaded:
          if rt.stop_event.is_set():
            break
          lp = task.get("local_path")
          if lp and os.path.isfile(lp):
            self._upload_verify_and_cleanup(
                rt, task, bucket, max_retries, _enqueue_db_update
            )
          else:
            _enqueue_db_update({
                "task_id": task["id"],
                "status": "pending",
                "clear_local_path": True,
            })
            pending_tasks.append(task)

        if pending_tasks and not rt.stop_event.is_set():
          self._run_multiprocess_pool(
              rt=rt,
              job_id=job_id,
              bucket_name=bucket_name,
              auth_mode=auth_mode,
              job_staging_dir=job_staging_dir,
              pending_tasks=pending_tasks,
              worker_procs=worker_procs,
              dl_workers=dl_workers,
              ul_workers=ul_workers,
              max_retries=max_retries,
              verify_ssl=verify_ssl,
              enqueue_db=_enqueue_db_update,
          )
      else:
        rt.worker_processes = 1
        # Bounded queue caps how many files sit on local disk waiting for upload
        max_staged = max(ul_workers * 4, 128)
        upload_queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue(
            maxsize=max_staged
        )

        def _enqueue_for_upload(item: Dict[str, Any]) -> None:
          while not rt.stop_event.is_set():
            try:
              upload_queue.put(item, timeout=0.5)
              with rt.lock:
                rt.staged_files += 1
              return
            except queue.Full:
              continue

        # Upload worker function
        def _upload_worker() -> None:
          while True:
            try:
              task = upload_queue.get(timeout=0.5)
            except queue.Empty:
              if rt.stop_event.is_set():
                return
              continue
            if task is None:
              upload_queue.task_done()
              return
            try:
              with rt.lock:
                rt.staged_files = max(0, rt.staged_files - 1)
                rt.active_uploads += 1
              self._upload_verify_and_cleanup(
                  rt, task, bucket, max_retries, _enqueue_db_update
              )
            finally:
              with rt.lock:
                rt.active_uploads = max(0, rt.active_uploads - 1)
              upload_queue.task_done()

        # Start upload worker pool
        upload_threads: List[threading.Thread] = []
        for i in range(ul_workers):
          ut = threading.Thread(
              target=_upload_worker,
              name=f"gcs-ul-{job_id}-{i}",
              daemon=True,
          )
          ut.start()
          upload_threads.append(ut)

        # Re-enqueue any tasks already downloaded before a pause/restart
        for task in already_downloaded:
          if rt.stop_event.is_set():
            break
          lp = task.get("local_path")
          if lp and os.path.isfile(lp):
            _enqueue_for_upload(task)
          else:
            _enqueue_db_update({
                "task_id": task["id"],
                "status": "pending",
                "clear_local_path": True,
            })
            pending_tasks.append(task)

        # Download worker function
        def _download_one(task: Dict[str, Any]) -> None:
          if rt.stop_event.is_set():
            return
          with rt.lock:
            rt.active_downloads += 1
          try:
            staged_task = self._download_task(
                rt,
                task,
                http_session,
                job_staging_dir,
                max_retries,
                verify_ssl,
                _enqueue_db_update,
            )
            if staged_task is not None and not rt.stop_event.is_set():
              _enqueue_for_upload(staged_task)
          finally:
            with rt.lock:
              rt.active_downloads = max(0, rt.active_downloads - 1)

        if pending_tasks and not rt.stop_event.is_set():
          with concurrent.futures.ThreadPoolExecutor(
              max_workers=dl_workers, thread_name_prefix=f"dl-{job_id}"
          ) as dl_pool:
            futs = [dl_pool.submit(_download_one, t) for t in pending_tasks]
            for f in concurrent.futures.as_completed(futs):
              try:
                f.result()
              except Exception as exc:
                logger.warning("Download worker unexpected error: %s", exc)

        # Signal upload workers to drain and exit
        for _ in upload_threads:
          upload_queue.put(None)
        for ut in upload_threads:
          ut.join()

      # Flush all pending batched SQLite updates before finalizing job counts
      db_update_queue.put(None)
      db_writer_thread.join(timeout=15)

      # Finalize job status
      counts = self.db.recompute_job_counts(job_id)
      self.db.record_metric(
          job_id,
          rt.dl_meter.bytes_per_sec(),
          rt.ul_meter.bytes_per_sec(),
          int(counts.get("verified_files", 0))
          + int(counts.get("skipped_files", 0)),
          int(counts.get("total_files", 0)),
      )

      if rt.stop_event.is_set():
        self._finalize_stopped(rt)
      else:
        failed_total = int(counts.get("failed_files", 0)) + int(
            counts.get("failed_manifests", 0)
        )
        if failed_total == 0:
          self.db.update_job_status(job_id, "completed", finished=True)
          self._cleanup_job_staging(job_id)
        else:
          self.db.update_job_status(
              job_id,
              "completed_with_errors",
              error_message=f"{failed_total} item(s) failed after retries.",
              finished=True,
          )
          # Clean up any leftover empty staging directory
          if os.path.isdir(job_staging_dir) and not os.listdir(job_staging_dir):
            shutil.rmtree(job_staging_dir, ignore_errors=True)
    finally:
      if db_writer_thread.is_alive():
        db_update_queue.put(None)
        db_writer_thread.join(timeout=10)
      metrics_stop.set()
      metrics_thread.join(timeout=3)
      http_session.close()

  def _run_multiprocess_pool(
      self,
      rt: _ActiveJobRuntime,
      job_id: str,
      bucket_name: str,
      auth_mode: str,
      job_staging_dir: str,
      pending_tasks: List[Dict[str, Any]],
      worker_procs: int,
      dl_workers: int,
      ul_workers: int,
      max_retries: int,
      verify_ssl: bool,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> None:
    """Spawn N independent worker processes to bypass the Python GIL."""
    ctx = multiprocessing.get_context("spawn")
    mp_stop = ctx.Event()
    throttle_val = ctx.Value("d", 0.0)
    event_q = ctx.Queue(maxsize=20000)

    rt.mp_stop_event = mp_stop
    rt.worker_processes = worker_procs
    if rt.stop_event.is_set():
      mp_stop.set()
      return

    dl_per_proc = max(1, math.ceil(dl_workers / worker_procs))
    ul_per_proc = max(1, math.ceil(ul_workers / worker_procs))

    procs: List[Any] = []
    for i in range(worker_procs):
      shard = pending_tasks[i::worker_procs]
      if not shard:
        continue
      p = ctx.Process(
          target=run_worker_shard,
          args=(
              i,
              job_id,
              bucket_name,
              auth_mode,
              job_staging_dir,
              shard,
              dl_per_proc,
              ul_per_proc,
              max_retries,
              verify_ssl,
              mp_stop,
              throttle_val,
              event_q,
          ),
          daemon=True,
      )
      p.start()
      procs.append(p)

    # Track per-worker active counts so aggregated totals are exact
    per_worker_active: Dict[int, Tuple[int, int, int]] = {}
    finished_workers = 0
    expected_workers = len(procs)
    last_cpu_check = time.monotonic()

    try:
      while finished_workers < expected_workers:
        if rt.stop_event.is_set() and not mp_stop.is_set():
          mp_stop.set()

        # Adaptive CPU Guard: check host CPU every 1s and adjust throttle delay
        now = time.monotonic()
        if now - last_cpu_check >= 1.0:
          last_cpu_check = now
          cpu_pct = self.cpu_monitor.sample()
          limit = rt.cpu_limit_pct
          cur_delay = float(throttle_val.value)
          if limit < 100 and cpu_pct > limit:
            new_delay = min(0.8, cur_delay + 0.04)
          elif cpu_pct < max(10, limit - 8):
            new_delay = max(0.0, cur_delay - 0.04)
          else:
            new_delay = cur_delay
          throttle_val.value = new_delay
          rt.throttle_delay_sec = new_delay

        # Drain available events in bursts
        try:
          evt = event_q.get(timeout=0.2)
        except queue.Empty:
          # Check if all worker processes exited unexpectedly
          if not any(p.is_alive() for p in procs):
            break
          continue

        kind = evt[0]
        if kind == "task_update":
          enqueue_db(evt[1])
        elif kind == "stats":
          _, widx, dl_b, ul_b, a_dl, a_ul, stg = evt
          if dl_b:
            rt.dl_meter.add(dl_b)
          if ul_b:
            rt.ul_meter.add(ul_b)
          per_worker_active[widx] = (a_dl, a_ul, stg)
          with rt.lock:
            rt.active_downloads = sum(v[0] for v in per_worker_active.values())
            rt.active_uploads = sum(v[1] for v in per_worker_active.values())
            rt.staged_files = sum(v[2] for v in per_worker_active.values())
        elif kind == "worker_done":
          finished_workers += 1
        elif kind == "worker_error":
          logger.error("Worker %s error: %s", evt[1], evt[2])
          finished_workers += 1
    finally:
      mp_stop.set()
      # Drain remaining queued task updates so none are lost
      while True:
        try:
          evt = event_q.get_nowait()
          if evt[0] == "task_update":
            enqueue_db(evt[1])
        except queue.Empty:
          break
      for p in procs:
        p.join(timeout=10)
        if p.is_alive():
          p.terminate()
      rt.mp_stop_event = None
      rt.throttle_delay_sec = 0.0
      with rt.lock:
        rt.active_downloads = 0
        rt.active_uploads = 0
        rt.staged_files = 0

  def _finalize_stopped(self, rt: _ActiveJobRuntime) -> None:
    job_id = rt.job_id
    if rt.stop_reason == "cancelled":
      self.db.update_job_status(job_id, "cancelled", finished=True)
      self._cleanup_job_staging(job_id)
    else:
      self.db.update_job_status(job_id, "paused")

  # ------------------------------------------------------------------
  # Individual file download (with Content-Length check + CRC32C + retry)
  # ------------------------------------------------------------------
  def _download_task(
      self,
      rt: _ActiveJobRuntime,
      task: Dict[str, Any],
      session: requests.Session,
      job_staging_dir: str,
      max_retries: int,
      verify_ssl: bool,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> Optional[Dict[str, Any]]:
    task_id = task["id"]
    url = task["url"]

    final_path = os.path.join(job_staging_dir, f"{task_id}.staged")
    part_path = f"{final_path}.part"
    last_err = ""

    for attempt in range(1, max_retries + 1):
      if rt.stop_event.is_set():
        self._safe_remove(part_path)
        return None

      try:
        with session.get(
            url, stream=True, verify=verify_ssl, timeout=(15, 60)
        ) as resp:
          resp.raise_for_status()
          expected_len_hdr = resp.headers.get("Content-Length")
          expected_len = (
              int(expected_len_hdr)
              if expected_len_hdr and expected_len_hdr.isdigit()
              else None
          )

          crc = google_crc32c.Checksum()
          written = 0

          with open(part_path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
              if rt.stop_event.is_set():
                raise InterruptedError("Job stopped during download")
              if not chunk:
                continue
              f.write(chunk)
              n = len(chunk)
              written += n
              crc.update(chunk)
              rt.dl_meter.add(n)

          if expected_len is not None and written != expected_len:
            raise IOError(
                f"Incomplete download: expected {expected_len} bytes, got {written}"
            )
          if written == 0:
            raise IOError("Downloaded 0 bytes from origin")

        os.replace(part_path, final_path)
        crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
        updated = dict(task)
        updated["size_bytes"] = written
        updated["crc32c_b64"] = crc_b64
        updated["md5_b64"] = None
        updated["local_path"] = final_path
        return updated

      except InterruptedError:
        self._safe_remove(part_path)
        return None
      except Exception as exc:
        self._safe_remove(part_path)
        last_err = f"Download attempt {attempt}/{max_retries} failed: {exc}"
        logger.warning("Task %s (%s): %s", task_id, url, last_err)
        if attempt < max_retries:
          backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
          if rt.stop_event.wait(backoff):
            return None

    enqueue_db({
        "task_id": task_id,
        "status": "failed",
        "attempts": max_retries,
        "last_error": last_err,
        "clear_local_path": True,
    })
    return None

  # ------------------------------------------------------------------
  # Individual file upload -> CRC32C & size verification -> local delete
  # ------------------------------------------------------------------
  def _upload_verify_and_cleanup(
      self,
      rt: _ActiveJobRuntime,
      task: Dict[str, Any],
      bucket: Any,
      max_retries: int,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> None:
    task_id = task["id"]
    local_path = task.get("local_path")
    gcs_path = task["gcs_object_path"]
    expected_size = int(task.get("size_bytes") or 0)
    expected_crc = task.get("crc32c_b64")
    md5_b64 = task.get("md5_b64")

    if not local_path or not os.path.isfile(local_path):
      enqueue_db({
          "task_id": task_id,
          "status": "failed",
          "last_error": "Staged local file missing before upload",
          "clear_local_path": True,
      })
      return

    # Recompute checksums if resuming a previously staged file without them
    if not expected_crc or expected_size <= 0:
      expected_size, expected_crc, md5_b64 = compute_file_checksums(local_path)

    content_type = guess_content_type(task["url"])
    last_err = ""

    for attempt in range(1, max_retries + 1):
      if rt.stop_event.is_set():
        # Persist staged path so resume uploads without re-downloading
        enqueue_db({
            "task_id": task_id,
            "status": "downloaded",
            "size_bytes": expected_size,
            "crc32c_b64": expected_crc,
            "md5_b64": md5_b64,
            "local_path": local_path,
        })
        return

      try:
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(
            local_path,
            content_type=content_type,
            checksum="crc32c",
            timeout=300,
        )

        # Verify uploaded object size & CRC32C directly against GCS metadata
        if blob.size is None or blob.crc32c is None:
          blob.reload()
        remote_size = int(blob.size or 0)
        remote_crc = blob.crc32c
        if remote_size != expected_size:
          raise IOError(
              f"GCS size mismatch for {gcs_path}: local={expected_size},"
              f" remote={remote_size}"
          )
        if expected_crc and remote_crc and remote_crc != expected_crc:
          raise IOError(
              f"GCS CRC32C mismatch for {gcs_path}: local={expected_crc},"
              f" remote={remote_crc}"
          )

        # Upload & verification succeeded! Record speed and delete local file immediately.
        rt.ul_meter.add(expected_size)
        self._safe_remove(local_path)
        enqueue_db({
            "task_id": task_id,
            "status": "verified",
            "attempts": attempt,
            "size_bytes": expected_size,
            "crc32c_b64": expected_crc,
            "md5_b64": md5_b64,
            "clear_local_path": True,
            "clear_error": True,
        })
        return

      except Exception as exc:
        last_err = f"Upload attempt {attempt}/{max_retries} failed: {exc}"
        logger.warning("Task %s (%s): %s", task_id, gcs_path, last_err)
        if attempt < max_retries:
          backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
          if rt.stop_event.wait(backoff):
            enqueue_db({
                "task_id": task_id,
                "status": "downloaded",
                "size_bytes": expected_size,
                "crc32c_b64": expected_crc,
                "md5_b64": md5_b64,
                "local_path": local_path,
            })
            return

    # Exhausted retries: remove staged file so disk never fills up; retry will re-download cleanly
    self._safe_remove(local_path)
    enqueue_db({
        "task_id": task_id,
        "status": "failed",
        "attempts": max_retries,
        "last_error": last_err,
        "clear_local_path": True,
    })

  @staticmethod
  def _safe_remove(path: Optional[str]) -> None:
    if path:
      try:
        os.remove(path)
      except OSError:
        pass
