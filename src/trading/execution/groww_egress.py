"""Per-account Groww egress: bind HTTPS calls to one EC2 private IP.

Groww never receives the IP as an API field. It reads the public source IP of
the TCP connection. Binding the socket to an account's private IP makes AWS
translate that call to the Elastic IP associated with that private IP.
"""
from __future__ import annotations

import ipaddress
import os
import threading
import types
from contextlib import contextmanager
from typing import Any, Iterator

import requests
from requests.adapters import HTTPAdapter
from urllib3.poolmanager import PoolManager

_thread = threading.local()
_patch_lock = threading.Lock()
_patched = False
_orig_request = None
_orig_get = None
_orig_post = None
_orig_put = None

DEFAULT_PUBLIC_IP_CHECK_URL = "https://api.ipify.org"


def normalize_ipv4(value: Any, *, field_name: str = "ip") -> str:
    """Return a canonical IPv4 string, or '' when value is empty."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    try:
        addr = ipaddress.ip_address(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name} '{raw}': expected an IPv4 address.") from exc
    if addr.version != 4:
        raise ValueError(f"Invalid {field_name} '{raw}': Groww static IP must be IPv4.")
    return str(addr)


class SourceAddressAdapter(HTTPAdapter):
    """Force urllib3 sockets to start from one local IPv4 address."""

    def __init__(self, source_ip: str, **kwargs: Any) -> None:
        self._source_ip = normalize_ipv4(source_ip, field_name="source_ip")
        super().__init__(**kwargs)

    def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
        pool_kwargs["source_address"] = (self._source_ip, 0)
        self.poolmanager = PoolManager(
            num_pools=connections,
            maxsize=maxsize,
            block=block,
            **pool_kwargs,
        )


def current_source_ip() -> str:
    return str(getattr(_thread, "source_ip", "") or "")


@contextmanager
def groww_egress(source_ip: str | None) -> Iterator[None]:
    """Bind Groww HTTP calls on this thread to *source_ip* when it is set."""
    install_requests_egress_patch()
    previous = current_source_ip()
    bound = normalize_ipv4(source_ip, field_name="source_ip") if source_ip else ""
    _thread.source_ip = bound
    try:
        yield
    finally:
        _thread.source_ip = previous


def _session_for(source_ip: str) -> requests.Session:
    session = requests.Session()
    adapter = SourceAddressAdapter(source_ip)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _dispatch(method: str, orig, url, *args, **kwargs):
    source_ip = current_source_ip()
    if not source_ip:
        return orig(url, *args, **kwargs)
    session = _session_for(source_ip)
    try:
        return getattr(session, method)(url, *args, **kwargs)
    finally:
        session.close()


def _wrapped_request(method, url, **kwargs):
    source_ip = current_source_ip()
    if not source_ip:
        return _orig_request(method, url, **kwargs)
    session = _session_for(source_ip)
    try:
        return session.request(method, url, **kwargs)
    finally:
        session.close()


def _wrapped_get(url, *args, **kwargs):
    return _dispatch("get", _orig_get, url, *args, **kwargs)


def _capture_response(response, kwargs) -> None:
    captured = getattr(_thread, "capture", None)
    if captured is None:
        return
    try:
        headers = kwargs.get("headers") or {}
        request_id = ""
        for k, v in dict(headers).items():
            if str(k).lower() == "x-request-id":
                request_id = str(v)
        try:
            body = response.json()
        except Exception:
            body = str(getattr(response, "text", "") or "")[:4000]
        response_ids = {}
        for k, v in dict(getattr(response, "headers", {}) or {}).items():
            if str(k).lower() in ("x-request-id", "x-correlation-id", "x-amzn-trace-id", "traceparent"):
                response_ids[str(k).lower()] = str(v)
        captured.append(
            {
                "http_status": getattr(response, "status_code", None),
                "request_id": request_id,
                "response_ids": response_ids,
                "response": body,
            }
        )
    except Exception:
        # Diagnostics must never change the outcome of an order request.
        pass


@contextmanager
def capture_groww_responses():
    """Capture HTTP details for one order request on the current thread."""
    install_requests_egress_patch()
    previous = getattr(_thread, "capture", None)
    captured: list[dict] = []
    _thread.capture = captured
    try:
        yield captured
    finally:
        _thread.capture = previous


def _wrapped_post(url, *args, **kwargs):
    response = _dispatch("post", _orig_post, url, *args, **kwargs)
    _capture_response(response, kwargs)
    return response


def _wrapped_put(url, *args, **kwargs):
    response = _dispatch("put", _orig_put, url, *args, **kwargs)
    _capture_response(response, kwargs)
    return response


def install_requests_egress_patch() -> None:
    """Patch requests so Groww SDK calls honor the current thread's source IP."""
    global _patched, _orig_request, _orig_get, _orig_post, _orig_put
    with _patch_lock:
        if _patched:
            return
        _orig_request = requests.request
        _orig_get = requests.get
        _orig_post = requests.post
        _orig_put = requests.put
        requests.request = _wrapped_request
        requests.get = _wrapped_get
        requests.post = _wrapped_post
        requests.put = _wrapped_put
        _patched = True


class GrowwClientProxy:
    """Delegate GrowwAPI calls while pinning this thread to one source IP."""

    def __init__(self, client: Any, source_ip: str) -> None:
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_source_ip", normalize_ipv4(source_ip, field_name="source_ip"))

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        def _bound(proxy, *args, **kwargs):
            with groww_egress(proxy._source_ip):
                return getattr(proxy._client, name)(*args, **kwargs)

        _bound.__name__ = getattr(attr, "__name__", name)
        return types.MethodType(_bound, self)


def bind_groww_client(client: Any, source_ip: str | None) -> Any:
    ip = normalize_ipv4(source_ip, field_name="source_ip") if source_ip else ""
    if not ip or client is None:
        return client
    return GrowwClientProxy(client, ip)


def public_ip_check_url() -> str:
    return str(os.getenv("GROWW_PUBLIC_IP_CHECK_URL") or DEFAULT_PUBLIC_IP_CHECK_URL).strip()


def discover_public_ip(source_ip: str | None = None, *, timeout: float = 10.0) -> str:
    """Return the public IPv4 seen when the request leaves from *source_ip*."""
    url = public_ip_check_url()
    with groww_egress(source_ip):
        response = requests.get(url, timeout=timeout)
        response.raise_for_status()
        observed = normalize_ipv4(response.text.strip(), field_name="observed public IP")
    if not observed:
        raise RuntimeError(f"Public IP check at {url} returned an empty body.")
    return observed


def verify_account_egress(source_ip: str, static_ip: str) -> tuple[bool, str, str]:
    """
    Check that traffic bound to *source_ip* appears on the internet as *static_ip*.

    Returns (ok, observed_ip, error_message).
    """
    expected = normalize_ipv4(static_ip, field_name="static_ip")
    bind_ip = normalize_ipv4(source_ip, field_name="source_ip")
    if not bind_ip or not expected:
        return False, "", "source_ip and static_ip are both required for egress verification."
    try:
        observed = discover_public_ip(bind_ip)
    except Exception as exc:
        return False, "", f"Could not verify egress from {bind_ip}: {exc}"
    if observed != expected:
        return (
            False,
            observed,
            f"Egress IP mismatch: bound {bind_ip}, expected public {expected}, observed {observed}.",
        )
    return True, observed, ""
