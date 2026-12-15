"""TCP socket tuning and thread-safe DNS caching for high-throughput transfers."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List, Tuple

from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection


def build_tcp_socket_options() -> List[Tuple[int, int, int]]:
  """Build low-latency, long-lived TCP socket options for urllib3 pools."""
  opts: List[Tuple[int, int, int]] = list(HTTPConnection.default_socket_options)
  # Disable Nagle's algorithm so small DASH chunks & HTTP headers flush immediately
  opts.append((socket.IPPROTO_TCP, socket.TCP_NODELAY, 1))
  # Enable TCP keep-alive so pooled connections survive NAT/firewall idle timeouts
  opts.append((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1))
  if hasattr(socket, "TCP_KEEPIDLE"):
    opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30))
  if hasattr(socket, "TCP_KEEPINTVL"):
    opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10))
  if hasattr(socket, "TCP_KEEPCNT"):
    opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 6))
  return opts


class OptimizedHTTPAdapter(HTTPAdapter):
  """HTTPAdapter with TCP_NODELAY, TCP_KEEPALIVE, and enlarged connection pools."""

  def __init__(
      self,
      pool_connections: int = 64,
      pool_maxsize: int = 64,
      max_retries: int = 0,
      **kwargs: Any,
  ):
    self._socket_options = build_tcp_socket_options()
    super().__init__(
        pool_connections=pool_connections,
        pool_maxsize=pool_maxsize,
        max_retries=max_retries,
        **kwargs,
    )

  def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
    pool_kwargs.setdefault("socket_options", self._socket_options)
    return super().init_poolmanager(
        connections, maxsize, block=block, **pool_kwargs
    )


_dns_installed = False
_dns_lock = threading.Lock()
_dns_cache: Dict[Tuple[Any, ...], Tuple[float, List[Any], int]] = {}
_SKIP_DNS_HOSTS = {"localhost", "127.0.0.1", "::1", "metadata.google.internal"}


def install_dns_cache(ttl_sec: float = 60.0) -> None:
  """Install a thread-safe, TTL-bounded DNS cache with multi-IP round-robin.

  Avoids repeated getaddrinfo() syscalls across dozens of worker threads and
  rotates across all returned CDN edge IPs when a domain has multiple A/AAAA records.
  """
  global _dns_installed
  with _dns_lock:
    if _dns_installed:
      return
    orig_getaddrinfo = socket.getaddrinfo

    def cached_getaddrinfo(
        host, port, family=0, type=0, proto=0, flags=0
    ):
      if not host or str(host).lower() in _SKIP_DNS_HOSTS:
        return orig_getaddrinfo(host, port, family, type, proto, flags)

      key = (host, port, family, type, proto, flags)
      now = time.monotonic()
      with _dns_lock:
        entry = _dns_cache.get(key)
        if entry is not None and (now - entry[0]) < ttl_sec:
          ts, results, idx = entry
          n = len(results)
          if n > 1:
            rotated = results[idx:] + results[:idx]
            _dns_cache[key] = (ts, results, (idx + 1) % n)
            return rotated
          return results

      results = orig_getaddrinfo(host, port, family, type, proto, flags)
      if results:
        with _dns_lock:
          _dns_cache[key] = (time.monotonic(), results, 1 % len(results))
      return results

    socket.getaddrinfo = cached_getaddrinfo  # type: ignore[assignment]
    _dns_installed = True
