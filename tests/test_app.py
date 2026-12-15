"""End-to-end and unit tests for DASH VOD Downloader & GCS Uploader."""

from __future__ import annotations

import base64
import http.server
import os
import socketserver
import threading
import time
from typing import Dict

import google_crc32c
from fastapi.testclient import TestClient

from app import create_app
from dash_parser import (
    parse_input_url_list,
    parse_mpd_xml,
    url_to_gcs_object_path,
)
from database import StateDB


# ------------------------------------------------------------------
# Fake GCS Client with real CRC32C verification
# ------------------------------------------------------------------
class FakeBlob:
  def __init__(self, bucket: "FakeBucket", name: str):
    self._bucket = bucket
    self.name = name
    self.size = None
    self.crc32c = None
    self.content_type = None

  def upload_from_filename(
      self, filename: str, content_type=None, checksum=None, timeout=None
  ):
    with open(filename, "rb") as f:
      data = f.read()
    crc = google_crc32c.Checksum()
    crc.update(data)
    crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
    assert checksum == "crc32c"
    self.size = len(data)
    self.crc32c = crc_b64
    self.content_type = content_type
    with self._bucket._lock:
      self._bucket.objects[self.name] = {
          "data": data,
          "size": self.size,
          "crc32c": self.crc32c,
          "content_type": content_type,
      }

  def reload(self):
    with self._bucket._lock:
      obj = self._bucket.objects[self.name]
      self.size = obj["size"]
      self.crc32c = obj["crc32c"]


class FakeBucket:
  def __init__(self, name: str):
    self.name = name
    self._lock = threading.Lock()
    self.objects: Dict[str, dict] = {}

  def blob(self, name: str) -> FakeBlob:
    return FakeBlob(self, name)

  def get_blob(self, name: str):
    with self._lock:
      obj = self.objects.get(name)
    if not obj:
      return None
    b = FakeBlob(self, name)
    b.size = obj["size"]
    b.crc32c = obj["crc32c"]
    return b


class FakeGCSClient:
  def __init__(self):
    self.buckets: Dict[str, FakeBucket] = {}

  def bucket(self, name: str) -> FakeBucket:
    if name not in self.buckets:
      self.buckets[name] = FakeBucket(name)
    return self.buckets[name]


# ------------------------------------------------------------------
# Parser unit tests
# ------------------------------------------------------------------
def test_parse_segment_timeline_and_dedup():
  mpd = b"""<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT12S">
    <Period>
      <AdaptationSet mimeType="video/mp4">
        <SegmentTemplate timescale="90000"
                         initialization="video/init-$RepresentationID$.mp4"
                         media="video/chunk-$RepresentationID$-$Number%05d$.m4s"
                         startNumber="1">
          <SegmentTimeline>
            <S t="0" d="180000" r="2"/>
          </SegmentTimeline>
        </SegmentTemplate>
        <Representation id="v1" bandwidth="2000000"/>
      </AdaptationSet>
    </Period>
  </MPD>"""
  urls, warnings = parse_mpd_xml("https://cdn.example.com/vod/m1/manifest.mpd", mpd)
  assert not warnings
  assert urls == [
      "https://cdn.example.com/vod/m1/manifest.mpd",
      "https://cdn.example.com/vod/m1/video/init-v1.mp4",
      "https://cdn.example.com/vod/m1/video/chunk-v1-00001.m4s",
      "https://cdn.example.com/vod/m1/video/chunk-v1-00002.m4s",
      "https://cdn.example.com/vod/m1/video/chunk-v1-00003.m4s",
  ]


def test_parse_fixed_duration_and_segment_list():
  mpd = b"""<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT5S">
    <BaseURL>https://origin.test/content/</BaseURL>
    <Period>
      <AdaptationSet>
        <SegmentTemplate timescale="1000" duration="2000"
                         initialization="init.mp4" media="seg-$Number$.m4s" startNumber="1"/>
        <Representation id="1" bandwidth="500000"/>
      </AdaptationSet>
      <AdaptationSet>
        <Representation id="a1" bandwidth="128000">
          <SegmentList>
            <Initialization sourceURL="audio/init.mp4"/>
            <SegmentURL media="audio/seg-1.m4s"/>
            <SegmentURL media="audio/seg-2.m4s"/>
          </SegmentList>
        </Representation>
      </AdaptationSet>
    </Period>
  </MPD>"""
  urls, _ = parse_mpd_xml("https://origin.test/content/stream.mpd", mpd)
  # 5s / 2s -> ceil(2.5) = 3 segments
  assert "https://origin.test/content/seg-3.m4s" in urls
  assert "https://origin.test/content/audio/init.mp4" in urls
  assert "https://origin.test/content/audio/seg-2.m4s" in urls


def test_url_to_gcs_object_path_and_input_list():
  assert (
      url_to_gcs_object_path(
          "https://cdn.example.com/vod/movie1/video/chunk-00001.m4s",
          "archive/2026/",
      )
      == "archive/2026/vod/movie1/video/chunk-00001.m4s"
  )
  parsed = parse_input_url_list(
      "TsvHttpData-1.0\n# comment\nhttps://a.com/1.mpd\n\nhttps://a.com/1.mpd\nhttps://b.com/2.mpd\n"
  )
  assert parsed == ["https://a.com/1.mpd", "https://b.com/2.mpd"]


def test_auth_cannot_be_bypassed(tmp_path):
  fake_gcs = FakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "state.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  with TestClient(app) as client:
    # 1. Unauthenticated GET / must redirect to /login, never serve tool UI
    r_root = client.get("/", follow_redirects=False)
    assert r_root.status_code == 302
    assert r_root.headers["location"] == "/login"

    # 2. Login page is accessible
    r_login_page = client.get("/login")
    assert r_login_page.status_code == 200
    assert "Sign in" in r_login_page.text

    # 3. Every protected API, docs, and static app file returns 401 unauthenticated
    protected_requests = [
        ("GET", "/api/overview"),
        ("GET", "/api/settings"),
        ("PUT", "/api/settings"),
        ("GET", "/api/auth/status"),
        ("POST", "/api/auth/test-bucket"),
        ("POST", "/api/auth/gcloud/start"),
        ("POST", "/api/auth/gcloud/code"),
        ("POST", "/api/auth/gcloud/cancel"),
        ("GET", "/api/jobs"),
        ("POST", "/api/jobs"),
        ("GET", "/api/jobs/nonexistent"),
        ("PUT", "/api/jobs/nonexistent"),
        ("GET", "/api/jobs/nonexistent/tasks"),
        ("POST", "/api/jobs/nonexistent/pause"),
        ("POST", "/api/jobs/nonexistent/resume"),
        ("POST", "/api/jobs/nonexistent/stop"),
        ("POST", "/api/jobs/nonexistent/cancel"),
        ("POST", "/api/jobs/nonexistent/retry-failed"),
        ("POST", "/api/jobs/nonexistent/clone"),
        ("POST", "/api/jobs/nonexistent/rerun"),
        ("DELETE", "/api/jobs/nonexistent"),
        ("GET", "/docs"),
        ("GET", "/openapi.json"),
        ("GET", "/static/app.js"),
        ("GET", "/static/index.html"),
        ("POST", "/api/change-password"),
    ]
    for method, path in protected_requests:
      resp = client.request(method, path)
      assert resp.status_code == 401, f"Auth bypassed on {method} {path}: {resp.status_code}"

    # 4. Forged / tampered session cookie cannot bypass auth
    client.cookies.set("dash_session", "forged-token-0123456789abcdef0123456789")
    assert client.get("/api/overview").status_code == 401
    assert client.get("/", follow_redirects=False).status_code == 302
    client.cookies.clear()

    # 5. Wrong credentials rejected
    for u, p in [("admin", "wrong"), ("hacker", "password"), ("", ""), ("admin", "")]:
      r_bad = client.post("/api/login", json={"username": u, "password": p})
      assert r_bad.status_code == 401
      assert "dash_session" not in r_bad.cookies

    # 6. Valid default credentials (admin / password) succeed & set HttpOnly cookie
    r_ok = client.post("/api/login", json={"username": "admin", "password": "password"})
    assert r_ok.status_code == 200
    assert r_ok.json()["username"] == "admin"
    set_cookie_hdr = r_ok.headers.get("set-cookie", "").lower()
    assert "httponly" in set_cookie_hdr
    captured_token = client.cookies.get("dash_session")
    assert captured_token

    # Authenticated access works
    assert client.get("/").status_code == 200
    assert client.get("/api/overview").status_code == 200
    assert client.get("/api/overview").json()["user"] == "admin"
    # Already logged in -> /login redirects to /
    assert client.get("/login", follow_redirects=False).status_code == 302

    # 7. Logout invalidates session server-side — replaying old token fails with 401
    assert client.post("/api/logout").status_code == 200
    assert client.get("/api/overview").status_code == 401
    client.cookies.set("dash_session", captured_token)
    assert client.get("/api/overview").status_code == 401
    assert client.get("/", follow_redirects=False).status_code == 302


def test_change_password_and_session_revocation(tmp_path):
  fake_gcs = FakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "state.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )
  with TestClient(app) as client_a, TestClient(app) as client_b:
    # Both clients log in with default credentials
    assert client_a.post(
        "/api/login", json={"username": "admin", "password": "password"}
    ).status_code == 200
    assert client_b.post(
        "/api/login", json={"username": "admin", "password": "password"}
    ).status_code == 200

    # Wrong current password rejected
    assert client_a.post(
        "/api/change-password",
        json={"current_password": "wrong", "new_password": "newpassword123"},
    ).status_code == 401

    # Too short new password rejected
    assert client_a.post(
        "/api/change-password",
        json={"current_password": "password", "new_password": "123"},
    ).status_code == 400

    # Valid password change succeeds
    res = client_a.post(
        "/api/change-password",
        json={"current_password": "password", "new_password": "newpassword123"},
    )
    assert res.status_code == 200

    # client_a stays signed in; client_b's old session is revoked
    assert client_a.get("/api/overview").status_code == 200
    assert client_b.get("/api/overview").status_code == 401

    # Old password no longer works; new password works
    assert client_b.post(
        "/api/login", json={"username": "admin", "password": "password"}
    ).status_code == 401
    assert client_b.post(
        "/api/login", json={"username": "admin", "password": "newpassword123"}
    ).status_code == 200


def test_large_multipart_urls_over_1mb_and_job_controls(tmp_path):
  fake_gcs = FakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "state.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )
  # Build a >1.5 MB pasted URL payload with TsvHttpData-1.0 header
  lines = ["TsvHttpData-1.0"] + [
      f"https://cdn.example.com/vod/bigbatch/video/chunk-{i:06d}.m4s"
      for i in range(30000)
  ]
  big_text = "\n".join(lines)
  assert len(big_text.encode("utf-8")) > 1500 * 1024

  with TestClient(app) as client:
    assert client.post(
        "/api/login", json={"username": "admin", "password": "password"}
    ).status_code == 200
    resp = client.post(
        "/api/jobs",
        data={
            "bucket_name": "big-bucket",
            "gcs_prefix": "batch",
            "urls_text": big_text,
            "bypass_parsing": "true",
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["file_count"] == 30000
    jid = body["job_id"]
    assert client.post(f"/api/jobs/{jid}/pause").status_code == 200
    assert client.post(f"/api/jobs/{jid}/stop").status_code == 200

    # Clone job with edited prefix & name
    clone_resp = client.post(
        f"/api/jobs/{jid}/clone",
        json={
            "name": "Cloned Big Batch",
            "bucket_name": "big-bucket-2",
            "gcs_prefix": "cloned-prefix",
            "worker_processes": 2,
            "download_workers": 32,
            "upload_workers": 32,
            "auto_start": False,
        },
    )
    assert clone_resp.status_code == 200, clone_resp.text
    cloned_id = clone_resp.json()["job_id"]
    assert cloned_id != jid
    assert clone_resp.json()["job"]["total_files"] == 30000
    assert clone_resp.json()["job"]["bucket_name"] == "big-bucket-2"

    # Edit job config & prefix (without auto-start)
    edit_resp = client.put(
        f"/api/jobs/{cloned_id}",
        json={
            "name": "Edited Batch",
            "gcs_prefix": "edited-prefix",
            "auto_start": False,
            "reset_all_tasks": True,
        },
    )
    assert edit_resp.status_code == 200
    assert edit_resp.json()["job"]["name"] == "Edited Batch"
    assert edit_resp.json()["job"]["gcs_prefix"] == "edited-prefix"

    # List all jobs
    list_resp = client.get("/api/jobs")
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] == 2

    assert client.delete(f"/api/jobs/{cloned_id}").status_code == 200
    assert client.delete(f"/api/jobs/{jid}").status_code == 200


def test_crash_recovery(tmp_path):
  db = StateDB(str(tmp_path / "state.db"))
  jid = db.create_job("test", ["https://example.com/a.mpd"], "my-bucket")
  db.update_job_status(jid, "running")
  m = db.get_pending_manifests(jid)[0]
  db.mark_manifest_parsed(m["id"], jid, [("https://example.com/a.mpd", "a.mpd")], 3)
  t = db.get_tasks_by_status(jid, ["pending"])[0]
  db.update_task(t["id"], status="downloading")

  recovered = db.recover_interrupted_jobs()
  assert jid in recovered
  assert db.get_job(jid)["status"] == "paused"
  assert db.get_tasks_by_status(jid, ["pending"])[0]["id"] == t["id"]


# ------------------------------------------------------------------
# Full End-to-End Pipeline Test (HTTP origin -> Parallel DL -> Fake GCS -> Verify -> Local Cleanup)
# ------------------------------------------------------------------
def test_end_to_end_download_upload_verify_and_cleanup(tmp_path):
  # Build a small DASH VOD fixture served over local HTTP
  files = {
      "/vod/movie1/manifest.mpd": b"""<?xml version="1.0" encoding="utf-8"?>
      <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT12S">
        <Period>
          <AdaptationSet mimeType="video/mp4">
            <SegmentTemplate timescale="90000"
                             initialization="video/init-$RepresentationID$.mp4"
                             media="video/chunk-$RepresentationID$-$Number%05d$.m4s"
                             startNumber="1">
              <SegmentTimeline>
                <S t="0" d="180000" r="5"/>
              </SegmentTimeline>
            </SegmentTemplate>
            <Representation id="v1" bandwidth="1500000"/>
          </AdaptationSet>
        </Period>
      </MPD>""",
      "/vod/movie1/video/init-v1.mp4": b"INIT_HEADER_" + os.urandom(4096),
  }
  for i in range(1, 7):
    files[f"/vod/movie1/video/chunk-v1-{i:05d}.m4s"] = (
        f"CHUNK_{i}_".encode() + os.urandom(8192)
    )

  # Inject a transient 503 on first request to chunk 3 to test retry resilience
  fail_once = {"/vod/movie1/video/chunk-v1-00003.m4s": True}
  fail_lock = threading.Lock()

  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      with fail_lock:
        if fail_once.get(self.path):
          fail_once[self.path] = False
          self.send_response(503)
          self.end_headers()
          self.wfile.write(b"Temporary origin error")
          return
      data = files.get(self.path)
      if data is None:
        self.send_response(404)
        self.end_headers()
        return
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
  srv_thread.start()

  fake_gcs = FakeGCSClient()
  staging_dir = str(tmp_path / "staging")
  app = create_app(
      db_path=str(tmp_path / "state.db"),
      staging_dir=staging_dir,
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  try:
    with TestClient(app) as client:
      # Authenticate first
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200

      # Verify UI HTML loads cleanly
      resp = client.get("/")
      assert resp.status_code == 200
      assert "DASH VOD Transfer" in resp.text

      mpd_url = f"http://127.0.0.1:{port}/vod/movie1/manifest.mpd"
      create_resp = client.post(
          "/api/jobs",
          data={
              "bucket_name": "test-vod-bucket",
              "gcs_prefix": "mirror",
              "name": "E2E Movie 1",
              "urls_text": mpd_url,
              "download_workers": "4",
              "upload_workers": "4",
              "max_retries": "3",
              "skip_existing": "false",
          },
      )
      assert create_resp.status_code == 200
      job_id = create_resp.json()["job_id"]

      # Wait for background transfer to finish
      deadline = time.time() + 20.0
      final_job = None
      while time.time() < deadline:
        detail = client.get(f"/api/jobs/{job_id}").json()
        final_job = detail["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.2)

      assert final_job is not None
      assert final_job["status"] == "completed", final_job
      assert final_job["total_manifests"] == 1
      assert final_job["parsed_manifests"] == 1
      assert final_job["total_files"] == 8  # 1 mpd + 1 init + 6 chunks
      assert final_job["verified_files"] == 8
      assert final_job["failed_files"] == 0

      # Verify every single file in Fake GCS matches exact bytes & mirrored path
      bucket = fake_gcs.buckets["test-vod-bucket"]
      assert len(bucket.objects) == 8
      for rel_path, expected_bytes in files.items():
        gcs_obj_path = "mirror" + rel_path
        assert gcs_obj_path in bucket.objects
        assert bucket.objects[gcs_obj_path]["data"] == expected_bytes

      # Verify local staging directory is completely cleaned up (zero leftover files!)
      leftover = []
      for root, _, fnames in os.walk(staging_dir):
        for fn in fnames:
          leftover.append(os.path.join(root, fn))
      assert leftover == [], f"Leftover local staged files found: {leftover}"
  finally:
    server.shutdown()
    server.server_close()
