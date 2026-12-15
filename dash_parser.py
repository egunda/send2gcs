"""DASH VOD MPD manifest parser.

Adapted from https://github.com/egunda/dash-extract (dash-extract.py)
with deduplication, SegmentTimeline r=-1 handling, ceil for fixed-duration
segments, and GCS object path mirroring.
"""

from __future__ import annotations

import math
import posixpath
import re
from dataclasses import dataclass, field
from typing import List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlparse
from xml.etree import ElementTree as ET

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

NS = "urn:mpeg:dash:schema:mpd:2011"


@dataclass
class ParseResult:
  mpd_url: str
  urls: List[str] = field(default_factory=list)
  warnings: List[str] = field(default_factory=list)
  error: Optional[str] = None


def Q(tag: str) -> str:
  """Clark-notation qualified tag: {urn:mpeg:dash:schema:mpd:2011}Tag."""
  return f"{{{NS}}}{tag}"


def find(el: ET.Element, tag: str) -> Optional[ET.Element]:
  """Find a child element by tag, handling namespaced and bare MPDs."""
  r = el.find(Q(tag))
  if r is not None:
    return r
  return el.find(tag)


def findall(el: ET.Element, tag: str) -> List[ET.Element]:
  """Find all child elements by tag, handling namespaced and bare MPDs."""
  r = el.findall(Q(tag))
  if r:
    return r
  return el.findall(tag)


def get_base_url(element: ET.Element, parent_base_url: str) -> str:
  """Extract <BaseURL> text from element and resolve against parent."""
  burl_el = find(element, "BaseURL")
  if burl_el is not None and burl_el.text and burl_el.text.strip():
    href = burl_el.text.strip()
    if href.startswith("http://") or href.startswith("https://"):
      return href
    return urljoin(parent_base_url, href)
  return parent_base_url


def resolve(base: str, path: Optional[str]) -> str:
  """Resolve a segment path against a base URL."""
  if not path:
    return base
  if path.startswith("http://") or path.startswith("https://"):
    return path
  return urljoin(base, path)


def expand(
    template: str,
    rep_id: str,
    bandwidth: str,
    number: int,
    time: Optional[int] = None,
) -> str:
  """Expand DASH SegmentTemplate identifier tokens."""
  s = template
  s = s.replace("$$", "\x00DOLLAR\x00")
  s = s.replace("$RepresentationID$", str(rep_id))
  s = s.replace("$Bandwidth$", str(bandwidth))
  # Zero-padded number: $Number%05d$
  s = re.sub(
      r"\$Number%0(\d+)d\$", lambda m: str(number).zfill(int(m.group(1))), s
  )
  s = s.replace("$Number$", str(number))
  if time is not None:
    s = re.sub(
        r"\$Time%0(\d+)d\$", lambda m: str(time).zfill(int(m.group(1))), s
    )
    s = s.replace("$Time$", str(time))
  return s.replace("\x00DOLLAR\x00", "$")


def parse_iso8601_duration(s: Optional[str]) -> Optional[float]:
  """Convert ISO 8601 duration (PT0H9M54.00S, PT3600S, etc.) to seconds."""
  if not s:
    return None
  m = re.match(
      r"P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)D)?"
      r"(?:T(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?)?",
      s.strip(),
  )
  if not m:
    return None
  y, mo, d, h, mi, sec = (float(v or 0) for v in m.groups())
  return y * 365 * 86400 + mo * 30 * 86400 + d * 86400 + h * 3600 + mi * 60 + sec


def process_segment_template(
    st: ET.Element,
    rep_id: str,
    bw: str,
    base_url: str,
    period_dur_sec: Optional[float],
    out: List[str],
    warnings: List[str],
) -> None:
  """Extract all segment URLs from a SegmentTemplate element."""
  timescale = float(st.get("timescale") or 1)
  init = st.get("initialization")
  media = st.get("media")
  start = int(st.get("startNumber") or 1)
  dur_ticks = st.get("duration")

  # Initialization segment
  if init is not None:
    out.append(resolve(base_url, expand(init, rep_id, bw, 0)))

  # SegmentTimeline — explicit segment list with timing
  tl = find(st, "SegmentTimeline")
  if tl is not None and media is not None:
    t, number = 0, start
    s_elements = findall(tl, "S")
    for idx, s_el in enumerate(s_elements):
      t_attr = s_el.get("t")
      if t_attr is not None:
        t = int(t_attr)
      d = int(s_el.get("d") or 0)
      repeat = int(s_el.get("r") or 0)
      if repeat < 0:
        # ISO/IEC 23009-1: r=-1 means repeat until next S@t or end of period
        next_t: Optional[int] = None
        if idx + 1 < len(s_elements) and s_elements[idx + 1].get("t") is not None:
          next_t = int(s_elements[idx + 1].get("t"))  # type: ignore[arg-type]
        elif period_dur_sec is not None and d > 0:
          next_t = int(round(period_dur_sec * timescale))
        if next_t is not None and d > 0 and next_t > t:
          count = max(1, math.ceil((next_t - t) / d))
          repeat = count - 1
        else:
          warnings.append(
              f"rep {rep_id}: SegmentTimeline r={repeat} could not determine"
              " repeat count; emitting 1 segment"
          )
          repeat = 0
      for _ in range(repeat + 1):
        out.append(resolve(base_url, expand(media, rep_id, bw, number, t)))
        t += d
        number += 1
    return

  # Fixed duration — compute segment count from period duration
  if dur_ticks is not None and media is not None:
    if period_dur_sec is not None:
      seg_dur_sec = float(dur_ticks) / timescale
      if seg_dur_sec > 0:
        # Use ceil so a trailing partial segment is not dropped
        n_segs = max(1, math.ceil(period_dur_sec / seg_dur_sec))
        for i in range(n_segs):
          out.append(resolve(base_url, expand(media, rep_id, bw, start + i)))
    else:
      warnings.append(
          f"rep {rep_id}: fixed-duration SegmentTemplate but no period"
          " duration found — segments skipped"
      )


def process_segment_list(
    sl: ET.Element, base_url: str, out: List[str]
) -> None:
  """Extract all segment URLs from a SegmentList element."""
  init_el = find(sl, "Initialization")
  if init_el is not None:
    src = init_el.get("sourceURL")
    if src:
      out.append(resolve(base_url, src))
  for seg_el in findall(sl, "SegmentURL"):
    media = seg_el.get("media")
    if media:
      out.append(resolve(base_url, media))


def parse_mpd_xml(
    mpd_url: str, xml_bytes: bytes
) -> Tuple[List[str], List[str]]:
  """Walk an MPD XML tree and return deduplicated (urls, warnings).

  Always includes `mpd_url` first, followed by all initialization segments,
  media segments, and BaseURL-only representations.
  """
  root = ET.fromstring(xml_bytes)
  raw_urls: List[str] = [mpd_url]
  warnings: List[str] = []

  mpd_base = get_base_url(root, mpd_url)
  mpd_dur = parse_iso8601_duration(root.get("mediaPresentationDuration"))

  for period in findall(root, "Period"):
    p_base = get_base_url(period, mpd_base)
    p_dur = parse_iso8601_duration(period.get("duration"))
    eff_dur = p_dur if p_dur is not None else mpd_dur

    for adapt in findall(period, "AdaptationSet"):
      a_base = get_base_url(adapt, p_base)
      a_st = find(adapt, "SegmentTemplate")
      a_sl = find(adapt, "SegmentList")

      for rep in findall(adapt, "Representation"):
        rep_id = rep.get("id", "")
        bw = rep.get("bandwidth", "0")
        r_base = get_base_url(rep, a_base)

        r_st = find(rep, "SegmentTemplate")
        r_sl = find(rep, "SegmentList")

        st = r_st if r_st is not None else a_st
        sl = r_sl if r_sl is not None else a_sl

        if st is not None:
          process_segment_template(
              st, rep_id, bw, r_base, eff_dur, raw_urls, warnings
          )
        elif sl is not None:
          process_segment_list(sl, r_base, raw_urls)
        elif r_base != a_base:
          raw_urls.append(r_base)

  # Deduplicate while preserving order
  seen = set()
  deduped: List[str] = []
  for u in raw_urls:
    if u not in seen:
      seen.add(u)
      deduped.append(u)

  return deduped, warnings


def fetch_and_parse_mpd(
    mpd_url: str,
    session: Optional[requests.Session] = None,
    verify_ssl: bool = False,
    timeout: int = 30,
) -> ParseResult:
  """Fetch an MPD manifest over HTTP(S) and extract all segment URLs."""
  client = session or requests
  try:
    response = client.get(mpd_url, verify=verify_ssl, timeout=timeout)
    response.raise_for_status()
  except Exception as exc:
    return ParseResult(mpd_url=mpd_url, error=f"Fetch error: {exc}")

  try:
    urls, warnings = parse_mpd_xml(mpd_url, response.content)
  except ET.ParseError as exc:
    return ParseResult(mpd_url=mpd_url, error=f"XML parse error: {exc}")
  except Exception as exc:
    return ParseResult(mpd_url=mpd_url, error=f"Parse error: {exc}")

  return ParseResult(mpd_url=mpd_url, urls=urls, warnings=warnings)


def url_to_gcs_object_path(url: str, gcs_prefix: str = "") -> str:
  """Mirror a URL's path into a clean GCS object path.

  Example:
    https://cdn.example.com/vod/movie1/video/chunk-00001.m4s
    with prefix 'archive/2026' -> 'archive/2026/vod/movie1/video/chunk-00001.m4s'
  """
  parsed = urlparse(url)
  raw_path = unquote(parsed.path or "")
  norm_path = posixpath.normpath(raw_path).lstrip("/")
  if norm_path in ("", "."):
    norm_path = "index.mpd"
  # Prevent path traversal components
  parts = [p for p in norm_path.split("/") if p and p not in (".", "..")]
  clean_rel = "/".join(parts)

  prefix = (gcs_prefix or "").strip().strip("/")
  if prefix:
    return f"{prefix}/{clean_rel}"
  return clean_rel


def parse_input_url_list(text: str) -> List[str]:
  """Parse pasted or uploaded text into a deduplicated list of URLs.

  Skips blank lines, comments (#), and bulk-transfer header lines such as
  'TsvHttpData-1.0'.
  """
  urls: List[str] = []
  seen = set()
  for raw_line in text.splitlines():
    line = raw_line.strip()
    if not line or line.startswith("#"):
      continue
    if "tsvhttpdata-1.0" in line.lower():
      continue
    # Support CSV/TSV lines where URL might be first column
    if "," in line and not line.startswith("http"):
      continue
    token = line.split()[0].strip().strip('"').strip("'")
    if token.startswith("http://") or token.startswith("https://"):
      if token not in seen:
        seen.add(token)
        urls.append(token)
  return urls
