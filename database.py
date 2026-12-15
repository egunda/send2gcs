"""Persistent SQLite state store for DASH VOD Transfer jobs, tasks, and metrics."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, Iterable, List, Optional, Tuple


DEFAULT_SETTINGS: Dict[str, Any] = {
    "auth_mode": "vm_service_account",  # 'vm_service_account' | 'gcloud_adc'
    "bucket_name": "",
    "gcs_prefix": "",
    "aggressiveness": "aggressive",  # eco | balanced | aggressive | turbo | custom
    "worker_processes": min(4, max(1, (os.cpu_count() or 2) // 2)),
    "download_workers": 128,
    "upload_workers": 128,
    "cpu_limit_pct": 85,
    "max_retries": 5,
    "skip_existing": True,
    "verify_ssl": False,
    "staging_dir": "",
}


class StateDB:
  """Thread-safe SQLite store (WAL mode) for jobs, manifests, tasks, and metrics."""

  def __init__(self, db_path: str):
    self.db_path = db_path
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    self._lock = threading.RLock()
    self._local = threading.local()
    self._init_schema()

  def _conn(self) -> sqlite3.Connection:
    conn = getattr(self._local, "conn", None)
    if conn is None:
      conn = sqlite3.connect(
          self.db_path, timeout=30.0, check_same_thread=False
      )
      conn.row_factory = sqlite3.Row
      conn.execute("PRAGMA journal_mode=WAL;")
      conn.execute("PRAGMA synchronous=NORMAL;")
      conn.execute("PRAGMA busy_timeout=30000;")
      conn.execute("PRAGMA foreign_keys=ON;")
      self._local.conn = conn
    return conn

  @contextmanager
  def transaction(self):
    with self._lock:
      conn = self._conn()
      try:
        yield conn
        conn.commit()
      except Exception:
        conn.rollback()
        raise

  def _init_schema(self) -> None:
    with self.transaction() as conn:
      conn.executescript(
          """
          CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
          );

          CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            status TEXT NOT NULL,
            bucket_name TEXT NOT NULL,
            gcs_prefix TEXT NOT NULL DEFAULT '',
            auth_mode TEXT NOT NULL DEFAULT 'vm_service_account',
            worker_processes INTEGER NOT NULL DEFAULT 4,
            download_workers INTEGER NOT NULL DEFAULT 128,
            upload_workers INTEGER NOT NULL DEFAULT 128,
            cpu_limit_pct INTEGER NOT NULL DEFAULT 85,
            max_retries INTEGER NOT NULL DEFAULT 5,
            skip_existing INTEGER NOT NULL DEFAULT 1,
            verify_ssl INTEGER NOT NULL DEFAULT 0,
            bypass_parsing INTEGER NOT NULL DEFAULT 0,
            total_manifests INTEGER NOT NULL DEFAULT 0,
            parsed_manifests INTEGER NOT NULL DEFAULT 0,
            failed_manifests INTEGER NOT NULL DEFAULT 0,
            total_files INTEGER NOT NULL DEFAULT 0,
            downloaded_files INTEGER NOT NULL DEFAULT 0,
            uploaded_files INTEGER NOT NULL DEFAULT 0,
            verified_files INTEGER NOT NULL DEFAULT 0,
            skipped_files INTEGER NOT NULL DEFAULT 0,
            failed_files INTEGER NOT NULL DEFAULT 0,
            bytes_downloaded INTEGER NOT NULL DEFAULT 0,
            bytes_uploaded INTEGER NOT NULL DEFAULT 0,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            finished_at REAL,
            error_message TEXT
          );

          CREATE TABLE IF NOT EXISTS manifests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            url TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            segment_count INTEGER NOT NULL DEFAULT 0,
            warnings TEXT,
            error TEXT,
            updated_at REAL NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_manifests_job ON manifests(job_id);

          CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            manifest_id INTEGER NOT NULL REFERENCES manifests(id) ON DELETE CASCADE,
            url TEXT NOT NULL,
            gcs_object_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 5,
            size_bytes INTEGER NOT NULL DEFAULT 0,
            crc32c_b64 TEXT,
            md5_b64 TEXT,
            local_path TEXT,
            last_error TEXT,
            updated_at REAL NOT NULL,
            UNIQUE(job_id, url)
          );
          CREATE INDEX IF NOT EXISTS idx_tasks_job_status ON tasks(job_id, status);
          CREATE INDEX IF NOT EXISTS idx_tasks_manifest ON tasks(manifest_id);

          CREATE TABLE IF NOT EXISTS metrics_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            ts REAL NOT NULL,
            download_bps REAL NOT NULL,
            upload_bps REAL NOT NULL,
            verified_files INTEGER NOT NULL,
            total_files INTEGER NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_metrics_job_ts ON metrics_history(job_id, ts);

          CREATE TABLE IF NOT EXISTS users (
            username TEXT PRIMARY KEY,
            salt TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            created_at REAL NOT NULL
          );

          CREATE TABLE IF NOT EXISTS sessions (
            token_hash TEXT PRIMARY KEY,
            username TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
            created_at REAL NOT NULL,
            expires_at REAL NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_sessions_expires ON sessions(expires_at);
          """
      )
      # Safe schema migration for existing DBs
      cols = {
          row["name"]
          for row in conn.execute("PRAGMA table_info(jobs)").fetchall()
      }
      if "bypass_parsing" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN bypass_parsing INTEGER NOT NULL DEFAULT 0"
        )
      if "worker_processes" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN worker_processes INTEGER NOT NULL DEFAULT 4"
        )
      if "cpu_limit_pct" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN cpu_limit_pct INTEGER NOT NULL DEFAULT 85"
        )

  # ------------------------------------------------------------------
  # Settings
  # ------------------------------------------------------------------
  def get_settings(self) -> Dict[str, Any]:
    result = dict(DEFAULT_SETTINGS)
    conn = self._conn()
    rows = conn.execute("SELECT key, value FROM settings").fetchall()
    for r in rows:
      try:
        result[r["key"]] = json.loads(r["value"])
      except Exception:
        result[r["key"]] = r["value"]
    return result

  def update_settings(self, updates: Dict[str, Any]) -> Dict[str, Any]:
    with self.transaction() as conn:
      for k, v in updates.items():
        if k in DEFAULT_SETTINGS:
          conn.execute(
              "INSERT INTO settings(key, value) VALUES (?, ?)"
              " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
              (k, json.dumps(v)),
          )
    return self.get_settings()

  # ------------------------------------------------------------------
  # Jobs
  # ------------------------------------------------------------------
  def create_job(
      self,
      name: str,
      manifest_urls: List[str],
      bucket_name: str,
      gcs_prefix: str = "",
      auth_mode: str = "vm_service_account",
      worker_processes: int = 4,
      download_workers: int = 128,
      upload_workers: int = 128,
      cpu_limit_pct: int = 85,
      max_retries: int = 5,
      skip_existing: bool = True,
      verify_ssl: bool = False,
      bypass_parsing: bool = False,
      direct_tasks: Optional[List[Tuple[str, str]]] = None,
  ) -> str:
    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    eff_retries = max(1, int(max_retries))
    with self.transaction() as conn:
      conn.execute(
          """
          INSERT INTO jobs (
            id, name, status, bucket_name, gcs_prefix, auth_mode,
            worker_processes, download_workers, upload_workers, cpu_limit_pct,
            max_retries, skip_existing, verify_ssl, bypass_parsing,
            total_manifests, parsed_manifests, total_files,
            created_at, updated_at
          ) VALUES (?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          """,
          (
              job_id,
              name or f"Transfer {time.strftime('%Y-%m-%d %H:%M:%S')}",
              bucket_name.strip(),
              gcs_prefix.strip().strip("/"),
              auth_mode,
              max(1, int(worker_processes)),
              max(1, int(download_workers)),
              max(1, int(upload_workers)),
              max(20, min(100, int(cpu_limit_pct))),
              eff_retries,
              1 if skip_existing else 0,
              1 if verify_ssl else 0,
              1 if bypass_parsing else 0,
              1 if bypass_parsing else len(manifest_urls),
              1 if bypass_parsing else 0,
              len(direct_tasks) if (bypass_parsing and direct_tasks) else 0,
              now,
              now,
          ),
      )
      if bypass_parsing and direct_tasks:
        cur = conn.execute(
            "INSERT INTO manifests(job_id, url, status, segment_count, updated_at)"
            " VALUES (?, ?, 'parsed', ?, ?)",
            (
                job_id,
                f"Direct URL list ({len(direct_tasks)} pre-parsed URLs — MPD parsing bypassed)",
                len(direct_tasks),
                now,
            ),
        )
        manifest_id = cur.lastrowid
        conn.executemany(
            """
            INSERT OR IGNORE INTO tasks (
              job_id, manifest_id, url, gcs_object_path,
              status, attempts, max_retries, updated_at
            ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
            """,
            [
                (job_id, manifest_id, url, gcs_path, eff_retries, now)
                for url, gcs_path in direct_tasks
            ],
        )
      else:
        conn.executemany(
            "INSERT INTO manifests(job_id, url, status, updated_at) VALUES (?, ?, 'pending', ?)",
            [(job_id, u, now) for u in manifest_urls],
        )
    return job_id

  def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
    row = self._conn().execute(
        "SELECT * FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return dict(row) if row else None

  def list_jobs(
      self,
      limit: int = 500,
      status: Optional[str] = None,
      search: Optional[str] = None,
  ) -> List[Dict[str, Any]]:
    where: List[str] = []
    params: List[Any] = []
    if status and status != "all":
      where.append("status = ?")
      params.append(status)
    if search:
      where.append("(name LIKE ? OR bucket_name LIKE ? OR gcs_prefix LIKE ? OR id LIKE ?)")
      pat = f"%{search}%"
      params.extend([pat, pat, pat, pat])
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    rows = self._conn().execute(
        f"SELECT * FROM jobs {where_sql} ORDER BY created_at DESC LIMIT ?",
        [*params, limit],
    ).fetchall()
    return [dict(r) for r in rows]

  def get_job_source_urls(self, job_id: str) -> List[str]:
    """Return the original input URLs for a job (direct tasks if bypassed, else manifests)."""
    job = self.get_job(job_id)
    if not job:
      return []
    conn = self._conn()
    if job.get("bypass_parsing"):
      rows = conn.execute(
          "SELECT url FROM tasks WHERE job_id=? ORDER BY id", (job_id,)
      ).fetchall()
    else:
      rows = conn.execute(
          "SELECT url FROM manifests WHERE job_id=? ORDER BY id", (job_id,)
      ).fetchall()
    return [r["url"] for r in rows]

  def update_job_config(
      self,
      job_id: str,
      *,
      name: Optional[str] = None,
      bucket_name: Optional[str] = None,
      gcs_prefix: Optional[str] = None,
      auth_mode: Optional[str] = None,
      worker_processes: Optional[int] = None,
      download_workers: Optional[int] = None,
      upload_workers: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
      max_retries: Optional[int] = None,
      skip_existing: Optional[bool] = None,
      verify_ssl: Optional[bool] = None,
      reset_all_tasks: bool = False,
      recompute_path_fn=None,
  ) -> Optional[Dict[str, Any]]:
    """Update a job's configuration, optionally resetting all tasks for a fresh re-run."""
    job = self.get_job(job_id)
    if not job:
      return None

    new_name = (name.strip() if name is not None else job["name"]) or job["name"]
    new_bucket = (
        bucket_name.strip().removeprefix("gs://").split("/")[0]
        if bucket_name is not None
        else job["bucket_name"]
    )
    new_prefix = (
        gcs_prefix.strip().strip("/")
        if gcs_prefix is not None
        else (job["gcs_prefix"] or "")
    )
    new_auth = auth_mode or job["auth_mode"]
    new_procs = max(
        1, min(16, int(worker_processes if worker_processes is not None else job.get("worker_processes", 4)))
    )
    new_dl = max(
        1, min(512, int(download_workers if download_workers is not None else job["download_workers"]))
    )
    new_ul = max(
        1, min(512, int(upload_workers if upload_workers is not None else job["upload_workers"]))
    )
    new_cpu = max(
        20, min(100, int(cpu_limit_pct if cpu_limit_pct is not None else job.get("cpu_limit_pct", 85)))
    )
    new_retries = max(
        1, min(20, int(max_retries if max_retries is not None else job["max_retries"]))
    )
    new_skip = 1 if (skip_existing if skip_existing is not None else bool(job["skip_existing"])) else 0
    new_ssl = 1 if (verify_ssl if verify_ssl is not None else bool(job["verify_ssl"])) else 0
    prefix_changed = new_prefix != (job["gcs_prefix"] or "")
    now = time.time()

    with self.transaction() as conn:
      conn.execute(
          """
          UPDATE jobs SET
            name=?, bucket_name=?, gcs_prefix=?, auth_mode=?,
            worker_processes=?, download_workers=?, upload_workers=?,
            cpu_limit_pct=?, max_retries=?, skip_existing=?, verify_ssl=?,
            updated_at=?
          WHERE id=?
          """,
          (
              new_name,
              new_bucket,
              new_prefix,
              new_auth,
              new_procs,
              new_dl,
              new_ul,
              new_cpu,
              new_retries,
              new_skip,
              new_ssl,
              now,
              job_id,
          ),
      )

      if prefix_changed and recompute_path_fn is not None:
        task_rows = conn.execute(
            "SELECT id, url FROM tasks WHERE job_id=?", (job_id,)
        ).fetchall()
        conn.executemany(
            "UPDATE tasks SET gcs_object_path=? WHERE id=?",
            [(recompute_path_fn(r["url"], new_prefix), r["id"]) for r in task_rows],
        )

      if reset_all_tasks:
        conn.execute(
            "UPDATE tasks SET status='pending', attempts=0, max_retries=?,"
            " last_error=NULL, local_path=NULL, updated_at=? WHERE job_id=?",
            (new_retries, now, job_id),
        )
        if not job.get("bypass_parsing"):
          conn.execute(
              "UPDATE manifests SET status='pending', error=NULL, updated_at=?"
              " WHERE job_id=?",
              (now, job_id),
          )
        conn.execute("DELETE FROM metrics_history WHERE job_id=?", (job_id,))
        conn.execute(
            "UPDATE jobs SET status='pending', finished_at=NULL,"
            " error_message=NULL, updated_at=? WHERE id=?",
            (now, job_id),
        )
      else:
        conn.execute(
            "UPDATE tasks SET max_retries=? WHERE job_id=?",
            (new_retries, job_id),
        )

    return self.recompute_job_counts(job_id)

  def clone_job(
      self,
      source_job_id: str,
      *,
      name: Optional[str] = None,
      bucket_name: Optional[str] = None,
      gcs_prefix: Optional[str] = None,
      auth_mode: Optional[str] = None,
      worker_processes: Optional[int] = None,
      download_workers: Optional[int] = None,
      upload_workers: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
      max_retries: Optional[int] = None,
      skip_existing: Optional[bool] = None,
      verify_ssl: Optional[bool] = None,
      recompute_path_fn=None,
  ) -> Optional[str]:
    """Clone an existing job's URLs and settings into a brand-new job."""
    src = self.get_job(source_job_id)
    if not src:
      return None
    urls = self.get_job_source_urls(source_job_id)
    if not urls:
      return None

    new_name = (name.strip() if name else f"{src['name']} (Copy)")
    new_bucket = (
        bucket_name.strip().removeprefix("gs://").split("/")[0]
        if bucket_name is not None
        else src["bucket_name"]
    )
    new_prefix = (
        gcs_prefix.strip().strip("/")
        if gcs_prefix is not None
        else (src["gcs_prefix"] or "")
    )
    bypass = bool(src.get("bypass_parsing"))
    direct_tasks = (
        [(u, recompute_path_fn(u, new_prefix)) for u in urls]
        if (bypass and recompute_path_fn is not None)
        else None
    )
    return self.create_job(
        name=new_name,
        manifest_urls=urls,
        bucket_name=new_bucket,
        gcs_prefix=new_prefix,
        auth_mode=auth_mode or src["auth_mode"],
        worker_processes=int(
            worker_processes if worker_processes is not None else src.get("worker_processes", 4)
        ),
        download_workers=int(
            download_workers if download_workers is not None else src["download_workers"]
        ),
        upload_workers=int(
            upload_workers if upload_workers is not None else src["upload_workers"]
        ),
        cpu_limit_pct=int(
            cpu_limit_pct if cpu_limit_pct is not None else src.get("cpu_limit_pct", 85)
        ),
        max_retries=int(
            max_retries if max_retries is not None else src["max_retries"]
        ),
        skip_existing=(
            skip_existing if skip_existing is not None else bool(src["skip_existing"])
        ),
        verify_ssl=(
            verify_ssl if verify_ssl is not None else bool(src["verify_ssl"])
        ),
        bypass_parsing=bypass,
        direct_tasks=direct_tasks,
    )

  def update_job_status(
      self,
      job_id: str,
      status: str,
      error_message: Optional[str] = None,
      finished: bool = False,
  ) -> None:
    now = time.time()
    with self.transaction() as conn:
      if finished:
        conn.execute(
            "UPDATE jobs SET status=?, error_message=COALESCE(?, error_message),"
            " updated_at=?, finished_at=? WHERE id=?",
            (status, error_message, now, now, job_id),
        )
      else:
        conn.execute(
            "UPDATE jobs SET status=?, error_message=COALESCE(?, error_message),"
            " updated_at=? WHERE id=?",
            (status, error_message, now, job_id),
        )

  def update_job_workers(
      self,
      job_id: str,
      download_workers: int,
      upload_workers: int,
      worker_processes: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
  ) -> None:
    with self.transaction() as conn:
      if worker_processes is not None and cpu_limit_pct is not None:
        conn.execute(
            "UPDATE jobs SET download_workers=?, upload_workers=?,"
            " worker_processes=?, cpu_limit_pct=?, updated_at=? WHERE id=?",
            (
                max(1, int(download_workers)),
                max(1, int(upload_workers)),
                max(1, int(worker_processes)),
                max(20, min(100, int(cpu_limit_pct))),
                time.time(),
                job_id,
            ),
        )
      else:
        conn.execute(
            "UPDATE jobs SET download_workers=?, upload_workers=?, updated_at=?"
            " WHERE id=?",
            (
                max(1, int(download_workers)),
                max(1, int(upload_workers)),
                time.time(),
                job_id,
            ),
        )

  def delete_job(self, job_id: str) -> None:
    with self.transaction() as conn:
      conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))

  def recompute_job_counts(self, job_id: str) -> Dict[str, Any]:
    """Recalculate authoritative job counters from manifests & tasks tables.

    Performs the aggregate SELECTs outside the write lock (safe in WAL mode)
    so worker batch commits are not blocked on large jobs.
    """
    now = time.time()
    conn = self._conn()
    m_row = conn.execute(
        """
        SELECT
          COUNT(*) AS total_manifests,
          SUM(CASE WHEN status = 'parsed' THEN 1 ELSE 0 END) AS parsed_manifests,
          SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_manifests
        FROM manifests WHERE job_id = ?
        """,
        (job_id,),
    ).fetchone()
    t_row = conn.execute(
        """
        SELECT
          COUNT(*) AS total_files,
          SUM(CASE WHEN status IN ('downloaded', 'uploading', 'verified') THEN 1 ELSE 0 END) AS downloaded_files,
          SUM(CASE WHEN status = 'verified' THEN 1 ELSE 0 END) AS verified_files,
          SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END) AS skipped_files,
          SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_files,
          COALESCE(SUM(CASE WHEN status IN ('downloaded', 'uploading', 'verified') THEN size_bytes ELSE 0 END), 0) AS bytes_downloaded,
          COALESCE(SUM(CASE WHEN status = 'verified' THEN size_bytes ELSE 0 END), 0) AS bytes_uploaded
        FROM tasks WHERE job_id = ?
        """,
        (job_id,),
    ).fetchone()

    total_manifests = m_row["total_manifests"] or 0
    parsed_manifests = m_row["parsed_manifests"] or 0
    failed_manifests = m_row["failed_manifests"] or 0
    total_files = t_row["total_files"] or 0
    downloaded_files = t_row["downloaded_files"] or 0
    verified_files = t_row["verified_files"] or 0
    skipped_files = t_row["skipped_files"] or 0
    failed_files = t_row["failed_files"] or 0
    bytes_downloaded = t_row["bytes_downloaded"] or 0
    bytes_uploaded = t_row["bytes_uploaded"] or 0

    with self.transaction() as wconn:
      wconn.execute(
          """
          UPDATE jobs SET
            total_manifests=?, parsed_manifests=?, failed_manifests=?,
            total_files=?, downloaded_files=?, uploaded_files=?,
            verified_files=?, skipped_files=?, failed_files=?,
            bytes_downloaded=?, bytes_uploaded=?, updated_at=?
          WHERE id=?
          """,
          (
              total_manifests,
              parsed_manifests,
              failed_manifests,
              total_files,
              downloaded_files,
              verified_files,
              verified_files,
              skipped_files,
              failed_files,
              bytes_downloaded,
              bytes_uploaded,
              now,
              job_id,
          ),
      )
      row = wconn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
      return dict(row) if row else {}

  def batch_update_tasks(self, updates: List[Dict[str, Any]]) -> None:
    """Commit many task status updates in a single SQLite transaction."""
    if not updates:
      return
    now = time.time()
    with self.transaction() as conn:
      for u in updates:
        sets = ["updated_at = ?"]
        params: List[Any] = [now]
        if u.get("status") is not None:
          sets.append("status = ?")
          params.append(u["status"])
        if u.get("attempts") is not None:
          sets.append("attempts = ?")
          params.append(u["attempts"])
        if u.get("size_bytes") is not None:
          sets.append("size_bytes = ?")
          params.append(u["size_bytes"])
        if u.get("crc32c_b64") is not None:
          sets.append("crc32c_b64 = ?")
          params.append(u["crc32c_b64"])
        if u.get("md5_b64") is not None:
          sets.append("md5_b64 = ?")
          params.append(u["md5_b64"])
        if u.get("clear_local_path"):
          sets.append("local_path = NULL")
        elif u.get("local_path") is not None:
          sets.append("local_path = ?")
          params.append(u["local_path"])
        if u.get("clear_error"):
          sets.append("last_error = NULL")
        elif u.get("last_error") is not None:
          sets.append("last_error = ?")
          params.append(str(u["last_error"])[:2000])
        params.append(u["task_id"])
        conn.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)

  # ------------------------------------------------------------------
  # Manifests & Tasks
  # ------------------------------------------------------------------
  def get_pending_manifests(self, job_id: str) -> List[Dict[str, Any]]:
    rows = self._conn().execute(
        "SELECT * FROM manifests WHERE job_id=? AND status='pending' ORDER BY id",
        (job_id,),
    ).fetchall()
    return [dict(r) for r in rows]

  def list_manifests(self, job_id: str) -> List[Dict[str, Any]]:
    rows = self._conn().execute(
        "SELECT * FROM manifests WHERE job_id=? ORDER BY id", (job_id,)
    ).fetchall()
    return [dict(r) for r in rows]

  def mark_manifest_parsed(
      self,
      manifest_id: int,
      job_id: str,
      tasks: Iterable[Tuple[str, str]],
      max_retries: int,
      warnings: Optional[List[str]] = None,
  ) -> int:
    now = time.time()
    task_list = list(tasks)
    with self.transaction() as conn:
      conn.executemany(
          """
          INSERT OR IGNORE INTO tasks (
            job_id, manifest_id, url, gcs_object_path,
            status, attempts, max_retries, updated_at
          ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
          """,
          [
              (job_id, manifest_id, url, gcs_path, max_retries, now)
              for url, gcs_path in task_list
          ],
      )
      conn.execute(
          "UPDATE manifests SET status='parsed', segment_count=?, warnings=?,"
          " error=NULL, updated_at=? WHERE id=?",
          (
              len(task_list),
              "\n".join(warnings) if warnings else None,
              now,
              manifest_id,
          ),
      )
    return len(task_list)

  def mark_manifest_failed(self, manifest_id: int, error: str) -> None:
    now = time.time()
    with self.transaction() as conn:
      conn.execute(
          "UPDATE manifests SET status='failed', error=?, updated_at=? WHERE id=?",
          (error[:2000], now, manifest_id),
      )

  def get_tasks_by_status(
      self, job_id: str, statuses: List[str]
  ) -> List[Dict[str, Any]]:
    placeholders = ",".join("?" for _ in statuses)
    rows = self._conn().execute(
        f"SELECT * FROM tasks WHERE job_id=? AND status IN ({placeholders}) ORDER BY id",
        [job_id, *statuses],
    ).fetchall()
    return [dict(r) for r in rows]

  def list_tasks(
      self,
      job_id: str,
      status: Optional[str] = None,
      search: Optional[str] = None,
      limit: int = 100,
      offset: int = 0,
  ) -> Tuple[List[Dict[str, Any]], int]:
    where = ["job_id = ?"]
    params: List[Any] = [job_id]
    if status and status != "all":
      where.append("status = ?")
      params.append(status)
    if search:
      where.append("(url LIKE ? OR gcs_object_path LIKE ? OR last_error LIKE ?)")
      pat = f"%{search}%"
      params.extend([pat, pat, pat])
    where_sql = " AND ".join(where)
    conn = self._conn()
    total = conn.execute(
        f"SELECT COUNT(*) FROM tasks WHERE {where_sql}", params
    ).fetchone()[0]
    rows = conn.execute(
        f"SELECT * FROM tasks WHERE {where_sql} ORDER BY id LIMIT ? OFFSET ?",
        [*params, limit, offset],
    ).fetchall()
    return [dict(r) for r in rows], total

  def update_task(
      self,
      task_id: int,
      *,
      status: Optional[str] = None,
      attempts: Optional[int] = None,
      size_bytes: Optional[int] = None,
      crc32c_b64: Optional[str] = None,
      md5_b64: Optional[str] = None,
      local_path: Optional[str] = None,
      clear_local_path: bool = False,
      last_error: Optional[str] = None,
      clear_error: bool = False,
  ) -> None:
    sets = ["updated_at = ?"]
    params: List[Any] = [time.time()]
    if status is not None:
      sets.append("status = ?")
      params.append(status)
    if attempts is not None:
      sets.append("attempts = ?")
      params.append(attempts)
    if size_bytes is not None:
      sets.append("size_bytes = ?")
      params.append(size_bytes)
    if crc32c_b64 is not None:
      sets.append("crc32c_b64 = ?")
      params.append(crc32c_b64)
    if md5_b64 is not None:
      sets.append("md5_b64 = ?")
      params.append(md5_b64)
    if clear_local_path:
      sets.append("local_path = NULL")
    elif local_path is not None:
      sets.append("local_path = ?")
      params.append(local_path)
    if clear_error:
      sets.append("last_error = NULL")
    elif last_error is not None:
      sets.append("last_error = ?")
      params.append(last_error[:2000])
    params.append(task_id)
    with self.transaction() as conn:
      conn.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)

  def reset_failed_for_retry(self, job_id: str) -> Tuple[int, int]:
    """Reset failed manifests and failed tasks back to pending for retry."""
    now = time.time()
    with self.transaction() as conn:
      m_cur = conn.execute(
          "UPDATE manifests SET status='pending', error=NULL, updated_at=?"
          " WHERE job_id=? AND status='failed'",
          (now, job_id),
      )
      t_cur = conn.execute(
          "UPDATE tasks SET status='pending', attempts=0, last_error=NULL,"
          " local_path=NULL, updated_at=? WHERE job_id=? AND status='failed'",
          (now, job_id),
      )
      conn.execute(
          "UPDATE jobs SET status='pending', finished_at=NULL, error_message=NULL,"
          " updated_at=? WHERE id=?",
          (now, job_id),
      )
      return m_cur.rowcount, t_cur.rowcount

  def recover_interrupted_jobs(self) -> List[str]:
    """Recover jobs that were active when the process previously exited."""
    now = time.time()
    resumable_jobs: List[str] = []
    with self.transaction() as conn:
      rows = conn.execute(
          "SELECT id FROM jobs WHERE status IN ('running', 'parsing')"
      ).fetchall()
      for r in rows:
        jid = r["id"]
        resumable_jobs.append(jid)
        # Reset in-flight downloading tasks to pending
        conn.execute(
            "UPDATE tasks SET status='pending', local_path=NULL, updated_at=?"
            " WHERE job_id=? AND status='downloading'",
            (now, jid),
        )
        # Reset in-flight uploading tasks to downloaded if file exists, else pending
        up_rows = conn.execute(
            "SELECT id, local_path FROM tasks WHERE job_id=? AND status='uploading'",
            (jid,),
        ).fetchall()
        for ur in up_rows:
          lp = ur["local_path"]
          if lp and os.path.isfile(lp):
            conn.execute(
                "UPDATE tasks SET status='downloaded', updated_at=? WHERE id=?",
                (now, ur["id"]),
            )
          else:
            conn.execute(
                "UPDATE tasks SET status='pending', local_path=NULL, updated_at=? WHERE id=?",
                (now, ur["id"]),
            )
        conn.execute(
            "UPDATE jobs SET status='paused', updated_at=? WHERE id=?",
            (now, jid),
        )
    return resumable_jobs

  # ------------------------------------------------------------------
  # Persistent Metrics History
  # ------------------------------------------------------------------
  def record_metric(
      self,
      job_id: str,
      download_bps: float,
      upload_bps: float,
      verified_files: int,
      total_files: int,
  ) -> None:
    try:
      with self.transaction() as conn:
        conn.execute(
            """
            INSERT INTO metrics_history(job_id, ts, download_bps, upload_bps, verified_files, total_files)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (job_id, time.time(), download_bps, upload_bps, verified_files, total_files),
        )
    except sqlite3.IntegrityError:
      # Job was deleted concurrently while worker thread was shutting down
      pass

  def get_metrics_history(
      self, job_id: str, limit: int = 240
  ) -> List[Dict[str, Any]]:
    rows = self._conn().execute(
        """
        SELECT ts, download_bps, upload_bps, verified_files, total_files
        FROM metrics_history
        WHERE job_id = ?
        ORDER BY ts DESC
        LIMIT ?
        """,
        (job_id, limit),
    ).fetchall()
    return [dict(r) for r in reversed(rows)]

  def get_global_summary(self) -> Dict[str, Any]:
    row = self._conn().execute(
        """
        SELECT
          COUNT(*) AS total_jobs,
          COALESCE(SUM(total_manifests), 0) AS total_manifests,
          COALESCE(SUM(total_files), 0) AS total_files,
          COALESCE(SUM(verified_files), 0) AS verified_files,
          COALESCE(SUM(skipped_files), 0) AS skipped_files,
          COALESCE(SUM(failed_files), 0) AS failed_files,
          COALESCE(SUM(bytes_downloaded), 0) AS bytes_downloaded,
          COALESCE(SUM(bytes_uploaded), 0) AS bytes_uploaded
        FROM jobs
        """
    ).fetchone()
    return dict(row) if row else {}

  # ------------------------------------------------------------------
  # Users & Sessions (PBKDF2-HMAC-SHA256 + SHA-256 session tokens)
  # ------------------------------------------------------------------
  @staticmethod
  def _hash_password(password: str, salt: str) -> str:
    dk = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), 200_000
    )
    return dk.hex()

  @staticmethod
  def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()

  def ensure_default_user(
      self, username: str = "admin", password: str = "password"
  ) -> None:
    """Create the default user if no users exist yet."""
    with self.transaction() as conn:
      cnt = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
      if cnt == 0:
        salt = secrets.token_hex(16)
        pw_hash = self._hash_password(password, salt)
        conn.execute(
            "INSERT INTO users(username, salt, password_hash, created_at)"
            " VALUES (?, ?, ?, ?)",
            (username, salt, pw_hash, time.time()),
        )

  def verify_user(self, username: str, password: str) -> bool:
    if not username or not password:
      return False
    row = self._conn().execute(
        "SELECT salt, password_hash FROM users WHERE username = ?",
        (username,),
    ).fetchone()
    if not row:
      # Run a dummy PBKDF2 to keep timing constant on unknown usernames
      self._hash_password(password, "00" * 16)
      return False
    candidate = self._hash_password(password, row["salt"])
    return hmac.compare_digest(candidate, row["password_hash"])

  def create_session(self, username: str, ttl_sec: int = 7 * 86400) -> str:
    token = secrets.token_urlsafe(32)
    token_hash = self._hash_token(token)
    now = time.time()
    with self.transaction() as conn:
      conn.execute("DELETE FROM sessions WHERE expires_at < ?", (now,))
      conn.execute(
          "INSERT INTO sessions(token_hash, username, created_at, expires_at)"
          " VALUES (?, ?, ?, ?)",
          (token_hash, username, now, now + ttl_sec),
      )
    return token

  def get_session_user(self, token: Optional[str]) -> Optional[str]:
    if not token or len(token) < 16:
      return None
    token_hash = self._hash_token(token)
    now = time.time()
    row = self._conn().execute(
        "SELECT username, expires_at FROM sessions WHERE token_hash = ?",
        (token_hash,),
    ).fetchone()
    if not row:
      return None
    if row["expires_at"] < now:
      self.delete_session(token)
      return None
    return str(row["username"])

  def delete_session(self, token: Optional[str]) -> None:
    if not token:
      return
    token_hash = self._hash_token(token)
    with self.transaction() as conn:
      conn.execute("DELETE FROM sessions WHERE token_hash = ?", (token_hash,))

  def change_password(
      self,
      username: str,
      current_password: str,
      new_password: str,
      keep_token: Optional[str] = None,
  ) -> bool:
    """Verify current password, update PBKDF2 hash, and revoke other sessions."""
    if not self.verify_user(username, current_password):
      return False
    salt = secrets.token_hex(16)
    pw_hash = self._hash_password(new_password, salt)
    keep_hash = self._hash_token(keep_token) if keep_token else None
    with self.transaction() as conn:
      conn.execute(
          "UPDATE users SET salt = ?, password_hash = ? WHERE username = ?",
          (salt, pw_hash, username),
      )
      if keep_hash:
        conn.execute(
            "DELETE FROM sessions WHERE username = ? AND token_hash != ?",
            (username, keep_hash),
        )
      else:
        conn.execute("DELETE FROM sessions WHERE username = ?", (username,))
    return True
