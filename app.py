"""FastAPI server for DASH VOD Downloader & GCS Uploader (port 7879)."""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from auth_manager import AuthManager
from dash_parser import parse_input_url_list, url_to_gcs_object_path
from database import StateDB
from transfer_engine import TransferEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("dash_transfer.app")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DASH_DATA_DIR", os.path.join(BASE_DIR, "data"))
DB_PATH = os.path.join(DATA_DIR, "state.db")
STAGING_DIR = os.environ.get(
    "DASH_STAGING_DIR", os.path.join(DATA_DIR, "staging")
)
STATIC_DIR = os.path.join(BASE_DIR, "static")
SESSION_COOKIE_NAME = "dash_session"
SESSION_TTL_SECONDS = 7 * 86400

# Strictly whitelisted public paths — every other path requires a valid session
PUBLIC_EXACT_PATHS = {
    "/login",
    "/static/styles.css",
    "/api/login",
    "/api/logout",
    "/api/session",
    "/api/health",
}


class LoginRequest(BaseModel):
  username: str
  password: str


class ChangePasswordRequest(BaseModel):
  current_password: str
  new_password: str


class SettingsUpdate(BaseModel):
  auth_mode: Optional[str] = None
  bucket_name: Optional[str] = None
  gcs_prefix: Optional[str] = None
  aggressiveness: Optional[str] = None
  worker_processes: Optional[int] = None
  download_workers: Optional[int] = None
  upload_workers: Optional[int] = None
  cpu_limit_pct: Optional[int] = None
  max_retries: Optional[int] = None
  skip_existing: Optional[bool] = None
  verify_ssl: Optional[bool] = None
  staging_dir: Optional[str] = None


class BucketTestRequest(BaseModel):
  auth_mode: Optional[str] = None
  bucket_name: str


class GCloudCodeRequest(BaseModel):
  code: str


class JobModifyRequest(BaseModel):
  name: Optional[str] = None
  bucket_name: Optional[str] = None
  gcs_prefix: Optional[str] = None
  auth_mode: Optional[str] = None
  worker_processes: Optional[int] = None
  download_workers: Optional[int] = None
  upload_workers: Optional[int] = None
  cpu_limit_pct: Optional[int] = None
  max_retries: Optional[int] = None
  skip_existing: Optional[bool] = None
  verify_ssl: Optional[bool] = None
  auto_start: bool = True
  reset_all_tasks: bool = False


def create_app(
    db_path: str = DB_PATH,
    staging_dir: str = STAGING_DIR,
    storage_client_factory=None,
) -> FastAPI:
  db = StateDB(db_path)
  db.ensure_default_user(
      username=os.environ.get("DASH_AUTH_USER", "admin"),
      password=os.environ.get("DASH_AUTH_PASSWORD", "password"),
  )
  auth = AuthManager()
  engine = TransferEngine(
      db=db,
      auth=auth,
      default_staging_dir=staging_dir,
      storage_client_factory=storage_client_factory,
  )

  @asynccontextmanager
  async def lifespan(_app: FastAPI):
    recovered = db.recover_interrupted_jobs()
    if recovered:
      logger.info(
          "Recovered %d interrupted job(s) into paused state: %s",
          len(recovered),
          recovered,
      )
    yield
    engine.shutdown()

  app = FastAPI(
      title="DASH VOD Downloader & GCS Uploader",
      version="1.0.0",
      lifespan=lifespan,
  )
  app.state.db = db
  app.state.auth = auth
  app.state.engine = engine

  @app.middleware("http")
  async def enforce_authentication(request: Request, call_next):
    path = request.url.path
    if path in PUBLIC_EXACT_PATHS:
      return await call_next(request)

    token = request.cookies.get(SESSION_COOKIE_NAME)
    user = db.get_session_user(token)
    if not user:
      if path == "/":
        return RedirectResponse(url="/login", status_code=302)
      return JSONResponse(
          status_code=401, content={"detail": "Authentication required"}
      )

    request.state.user = user
    response = await call_next(request)
    if path == "/" or path.startswith("/api/"):
      response.headers["Cache-Control"] = "no-store"
    return response

  if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

  @app.get("/login", include_in_schema=False)
  def login_page(request: Request):
    if db.get_session_user(request.cookies.get(SESSION_COOKIE_NAME)):
      return RedirectResponse(url="/", status_code=302)
    return FileResponse(os.path.join(STATIC_DIR, "login.html"))

  @app.post("/api/login")
  def api_login(payload: LoginRequest, response: Response) -> Dict[str, Any]:
    username = payload.username.strip()
    if not db.verify_user(username, payload.password):
      raise HTTPException(
          status_code=401, detail="Invalid username or password."
      )
    token = db.create_session(username, ttl_sec=SESSION_TTL_SECONDS)
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=token,
        max_age=SESSION_TTL_SECONDS,
        httponly=True,
        samesite="lax",
        path="/",
    )
    return {"ok": True, "username": username}

  @app.post("/api/logout")
  def api_logout(request: Request, response: Response) -> Dict[str, Any]:
    token = request.cookies.get(SESSION_COOKIE_NAME)
    db.delete_session(token)
    response.delete_cookie(key=SESSION_COOKIE_NAME, path="/")
    return {"ok": True}

  @app.get("/api/session")
  def api_session(request: Request) -> Dict[str, Any]:
    user = db.get_session_user(request.cookies.get(SESSION_COOKIE_NAME))
    return {"authenticated": bool(user), "username": user}

  @app.post("/api/change-password")
  def api_change_password(
      payload: ChangePasswordRequest, request: Request
  ) -> Dict[str, Any]:
    username = getattr(request.state, "user", None)
    if not username:
      raise HTTPException(status_code=401, detail="Authentication required")
    if len(payload.new_password) < 6:
      raise HTTPException(
          status_code=400,
          detail="New password must be at least 6 characters long.",
      )
    if payload.current_password == payload.new_password:
      raise HTTPException(
          status_code=400,
          detail="New password must be different from the current password.",
      )
    current_token = request.cookies.get(SESSION_COOKIE_NAME)
    ok = db.change_password(
        username,
        payload.current_password,
        payload.new_password,
        keep_token=current_token,
    )
    if not ok:
      raise HTTPException(
          status_code=401, detail="Current password is incorrect."
      )
    return {
        "ok": True,
        "message": "Password updated. All other active sessions have been signed out.",
    }

  @app.get("/", include_in_schema=False)
  def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))

  @app.get("/api/health")
  def health() -> Dict[str, Any]:
    return {"status": "ok"}

  # ------------------------------------------------------------------
  # Overview & Settings
  # ------------------------------------------------------------------
  @app.get("/api/overview")
  def overview(request: Request) -> Dict[str, Any]:
    settings = db.get_settings()
    jobs = db.list_jobs(limit=500)
    live_global = engine.get_live_stats()
    # Attach live stats to each active job
    for j in jobs:
      j["live"] = engine.get_live_stats(j["id"])
    return {
        "user": getattr(request.state, "user", None),
        "settings": settings,
        "auth": auth.get_status(settings["auth_mode"]),
        "disk": engine.get_disk_stats(),
        "system": engine.get_system_stats(),
        "summary": db.get_global_summary(),
        "live": live_global,
        "jobs": jobs,
    }

  @app.get("/api/settings")
  def get_settings() -> Dict[str, Any]:
    return db.get_settings()

  @app.put("/api/settings")
  def put_settings(payload: SettingsUpdate) -> Dict[str, Any]:
    updates = {k: v for k, v in payload.model_dump().items() if v is not None}
    if "auth_mode" in updates and updates["auth_mode"] not in (
        "vm_service_account",
        "gcloud_adc",
    ):
      raise HTTPException(status_code=400, detail="Invalid auth_mode")
    if "worker_processes" in updates:
      updates["worker_processes"] = max(1, min(16, int(updates["worker_processes"])))
    if "download_workers" in updates:
      updates["download_workers"] = max(1, min(512, int(updates["download_workers"])))
    if "upload_workers" in updates:
      updates["upload_workers"] = max(1, min(512, int(updates["upload_workers"])))
    if "cpu_limit_pct" in updates:
      updates["cpu_limit_pct"] = max(20, min(100, int(updates["cpu_limit_pct"])))
      engine.update_live_cpu_limit(updates["cpu_limit_pct"])
    if "max_retries" in updates:
      updates["max_retries"] = max(1, min(20, int(updates["max_retries"])))
    return db.update_settings(updates)

  # ------------------------------------------------------------------
  # Auth endpoints
  # ------------------------------------------------------------------
  @app.get("/api/auth/status")
  def auth_status(mode: Optional[str] = None) -> Dict[str, Any]:
    active_mode = mode or db.get_settings()["auth_mode"]
    return auth.get_status(active_mode)

  @app.post("/api/auth/test-bucket")
  def test_bucket(req: BucketTestRequest) -> Dict[str, Any]:
    mode = req.auth_mode or db.get_settings()["auth_mode"]
    return auth.test_bucket_access(mode, req.bucket_name)

  @app.post("/api/auth/gcloud/start")
  def gcloud_start() -> Dict[str, Any]:
    return auth.start_gcloud_login()

  @app.post("/api/auth/gcloud/code")
  def gcloud_code(req: GCloudCodeRequest) -> Dict[str, Any]:
    return auth.submit_gcloud_code(req.code)

  @app.post("/api/auth/gcloud/cancel")
  def gcloud_cancel() -> Dict[str, Any]:
    return auth.cancel_gcloud_login()

  # ------------------------------------------------------------------
  # Jobs endpoints
  # ------------------------------------------------------------------
  @app.post("/api/jobs")
  async def create_job(request: Request) -> Dict[str, Any]:
    # Allow huge pasted URL lists and uploaded files (up to 100 MB per part)
    form = await request.form(
        max_part_size=100 * 1024 * 1024, max_files=10, max_fields=100
    )

    def _fstr(key: str, default: str = "") -> str:
      val = form.get(key)
      return str(val) if val is not None else default

    def _fint(key: str) -> Optional[int]:
      val = form.get(key)
      if val is None or str(val).strip() == "":
        return None
      return int(str(val).strip())

    def _fbool(key: str) -> Optional[bool]:
      val = form.get(key)
      if val is None or str(val).strip() == "":
        return None
      return str(val).strip().lower() in ("1", "true", "yes", "on")

    bucket_name = _fstr("bucket_name")
    gcs_prefix = _fstr("gcs_prefix")
    name = _fstr("name")
    urls_text = _fstr("urls_text")
    auth_mode = _fstr("auth_mode") or None
    aggressiveness = _fstr("aggressiveness") or None
    worker_processes = _fint("worker_processes")
    download_workers = _fint("download_workers")
    upload_workers = _fint("upload_workers")
    cpu_limit_pct = _fint("cpu_limit_pct")
    max_retries = _fint("max_retries")
    skip_existing = _fbool("skip_existing")
    verify_ssl = _fbool("verify_ssl")
    bypass_parsing = bool(_fbool("bypass_parsing"))
    file = form.get("file")

    settings = db.get_settings()
    combined_text = urls_text or ""
    if file is not None and hasattr(file, "read"):
      raw_bytes = await file.read()
      try:
        file_text = raw_bytes.decode("utf-8", errors="replace")
      except Exception as exc:
        raise HTTPException(
            status_code=400, detail=f"Failed to read uploaded file: {exc}"
        )
      combined_text = f"{combined_text}\n{file_text}"

    input_urls = parse_input_url_list(combined_text)
    if not input_urls:
      raise HTTPException(
          status_code=400,
          detail="No valid HTTP/HTTPS URLs found in input.",
      )

    clean_bucket = bucket_name.strip().removeprefix("gs://").split("/")[0]
    if not clean_bucket:
      raise HTTPException(status_code=400, detail="GCS bucket name is required.")

    eff_auth_mode = auth_mode or settings["auth_mode"]
    eff_procs = max(1, min(16, worker_processes or int(settings["worker_processes"])))
    eff_dl = max(1, min(512, download_workers or int(settings["download_workers"])))
    eff_ul = max(1, min(512, upload_workers or int(settings["upload_workers"])))
    eff_cpu = max(20, min(100, cpu_limit_pct or int(settings["cpu_limit_pct"])))
    eff_retries = max_retries or int(settings["max_retries"])
    eff_skip = (
        settings["skip_existing"] if skip_existing is None else skip_existing
    )
    eff_ssl = settings["verify_ssl"] if verify_ssl is None else verify_ssl

    # Persist last-used destination & settings
    db.update_settings({
        "bucket_name": clean_bucket,
        "gcs_prefix": gcs_prefix.strip().strip("/"),
        "auth_mode": eff_auth_mode,
        "aggressiveness": aggressiveness or settings.get("aggressiveness", "aggressive"),
        "worker_processes": eff_procs,
        "download_workers": eff_dl,
        "upload_workers": eff_ul,
        "cpu_limit_pct": eff_cpu,
        "max_retries": eff_retries,
        "skip_existing": eff_skip,
        "verify_ssl": eff_ssl,
    })

    direct_tasks = (
        [(u, url_to_gcs_object_path(u, gcs_prefix)) for u in input_urls]
        if bypass_parsing
        else None
    )
    default_label = (
        f"Direct Transfer ({len(input_urls)} files)"
        if bypass_parsing
        else f"DASH Transfer ({len(input_urls)} manifests)"
    )

    job_id = db.create_job(
        name=name.strip() or default_label,
        manifest_urls=input_urls,
        bucket_name=clean_bucket,
        gcs_prefix=gcs_prefix,
        auth_mode=eff_auth_mode,
        worker_processes=eff_procs,
        download_workers=eff_dl,
        upload_workers=eff_ul,
        cpu_limit_pct=eff_cpu,
        max_retries=eff_retries,
        skip_existing=eff_skip,
        verify_ssl=eff_ssl,
        bypass_parsing=bypass_parsing,
        direct_tasks=direct_tasks,
    )
    engine.start_job(job_id)
    job = db.get_job(job_id)
    return {
        "job_id": job_id,
        "manifest_count": 1 if bypass_parsing else len(input_urls),
        "file_count": len(input_urls) if bypass_parsing else 0,
        "bypass_parsing": bypass_parsing,
        "job": job,
    }

  @app.get("/api/jobs")
  def list_all_jobs(
      status: str = Query("all"),
      search: str = Query(""),
      limit: int = Query(500, ge=1, le=2000),
  ) -> Dict[str, Any]:
    jobs = db.list_jobs(
        limit=limit, status=status, search=search.strip() or None
    )
    for j in jobs:
      j["live"] = engine.get_live_stats(j["id"])
    return {"jobs": jobs, "total": len(jobs)}

  @app.get("/api/jobs/{job_id}")
  def get_job(job_id: str) -> Dict[str, Any]:
    job = db.get_job(job_id)
    if not job:
      raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job": job,
        "live": engine.get_live_stats(job_id),
        "manifests": db.list_manifests(job_id),
        "metrics": db.get_metrics_history(job_id, limit=240),
    }

  @app.get("/api/jobs/{job_id}/tasks")
  def get_job_tasks(
      job_id: str,
      status: str = Query("all"),
      search: str = Query(""),
      limit: int = Query(100, ge=1, le=500),
      offset: int = Query(0, ge=0),
  ) -> Dict[str, Any]:
    job = db.get_job(job_id)
    if not job:
      raise HTTPException(status_code=404, detail="Job not found")
    tasks, total = db.list_tasks(
        job_id, status=status, search=search.strip() or None, limit=limit, offset=offset
    )
    return {"tasks": tasks, "total": total, "limit": limit, "offset": offset}

  @app.post("/api/jobs/{job_id}/pause")
  def pause_job(job_id: str) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    engine.pause_job(job_id)
    return {"ok": True, "job": db.get_job(job_id)}

  @app.post("/api/jobs/{job_id}/resume")
  def resume_job(
      job_id: str,
      worker_processes: Optional[int] = Query(None, ge=1, le=16),
      download_workers: Optional[int] = Query(None, ge=1, le=512),
      upload_workers: Optional[int] = Query(None, ge=1, le=512),
      cpu_limit_pct: Optional[int] = Query(None, ge=20, le=100),
  ) -> Dict[str, Any]:
    job = db.get_job(job_id)
    if not job:
      raise HTTPException(status_code=404, detail="Job not found")
    if any(
        v is not None
        for v in (worker_processes, download_workers, upload_workers, cpu_limit_pct)
    ):
      db.update_job_workers(
          job_id,
          download_workers or int(job["download_workers"]),
          upload_workers or int(job["upload_workers"]),
          worker_processes=worker_processes or int(job.get("worker_processes") or 4),
          cpu_limit_pct=cpu_limit_pct or int(job.get("cpu_limit_pct") or 85),
      )
    engine.start_job(job_id)
    return {"ok": True, "job": db.get_job(job_id)}

  @app.post("/api/jobs/{job_id}/retry-failed")
  def retry_failed(job_id: str) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    m_cnt, t_cnt = engine.retry_failed(job_id)
    return {
        "ok": True,
        "retried_manifests": m_cnt,
        "retried_tasks": t_cnt,
        "job": db.get_job(job_id),
    }

  @app.post("/api/jobs/{job_id}/cancel")
  @app.post("/api/jobs/{job_id}/stop")
  def cancel_job(job_id: str) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    engine.cancel_job(job_id)
    return {"ok": True, "job": db.get_job(job_id)}

  @app.put("/api/jobs/{job_id}")
  def edit_job(job_id: str, payload: JobModifyRequest) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    # Pause cleanly before modifying an active job
    engine.pause_job(job_id)
    updated = db.update_job_config(
        job_id,
        name=payload.name,
        bucket_name=payload.bucket_name,
        gcs_prefix=payload.gcs_prefix,
        auth_mode=payload.auth_mode,
        worker_processes=payload.worker_processes,
        download_workers=payload.download_workers,
        upload_workers=payload.upload_workers,
        cpu_limit_pct=payload.cpu_limit_pct,
        max_retries=payload.max_retries,
        skip_existing=payload.skip_existing,
        verify_ssl=payload.verify_ssl,
        reset_all_tasks=payload.reset_all_tasks,
        recompute_path_fn=url_to_gcs_object_path,
    )
    if payload.auto_start:
      engine.start_job(job_id)
      updated = db.get_job(job_id)
    return {"ok": True, "job": updated}

  @app.post("/api/jobs/{job_id}/rerun")
  def rerun_job(
      job_id: str, payload: Optional[JobModifyRequest] = None
  ) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    engine.pause_job(job_id)
    req = payload or JobModifyRequest(reset_all_tasks=True, auto_start=True)
    updated = db.update_job_config(
        job_id,
        name=req.name,
        bucket_name=req.bucket_name,
        gcs_prefix=req.gcs_prefix,
        auth_mode=req.auth_mode,
        worker_processes=req.worker_processes,
        download_workers=req.download_workers,
        upload_workers=req.upload_workers,
        cpu_limit_pct=req.cpu_limit_pct,
        max_retries=req.max_retries,
        skip_existing=req.skip_existing,
        verify_ssl=req.verify_ssl,
        reset_all_tasks=True,
        recompute_path_fn=url_to_gcs_object_path,
    )
    engine.start_job(job_id)
    return {"ok": True, "job": db.get_job(job_id) or updated}

  @app.post("/api/jobs/{job_id}/clone")
  def clone_job(
      job_id: str, payload: Optional[JobModifyRequest] = None
  ) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    req = payload or JobModifyRequest(auto_start=True)
    new_id = db.clone_job(
        job_id,
        name=req.name,
        bucket_name=req.bucket_name,
        gcs_prefix=req.gcs_prefix,
        auth_mode=req.auth_mode,
        worker_processes=req.worker_processes,
        download_workers=req.download_workers,
        upload_workers=req.upload_workers,
        cpu_limit_pct=req.cpu_limit_pct,
        max_retries=req.max_retries,
        skip_existing=req.skip_existing,
        verify_ssl=req.verify_ssl,
        recompute_path_fn=url_to_gcs_object_path,
    )
    if not new_id:
      raise HTTPException(
          status_code=400, detail="Source job has no URLs to clone."
      )
    if req.auto_start:
      engine.start_job(new_id)
    return {"ok": True, "job_id": new_id, "job": db.get_job(new_id)}

  @app.delete("/api/jobs/{job_id}")
  def delete_job(job_id: str) -> Dict[str, Any]:
    if not db.get_job(job_id):
      raise HTTPException(status_code=404, detail="Job not found")
    engine.cancel_job(job_id)
    db.delete_job(job_id)
    return {"ok": True}

  return app


app = create_app()

if __name__ == "__main__":
  port = int(os.environ.get("PORT", "7879"))
  host = os.environ.get("HOST", "0.0.0.0")
  uvicorn.run(
      "app:app",
      host=host,
      port=port,
      reload=False,
      log_level="info",
      timeout_keep_alive=120,
  )
