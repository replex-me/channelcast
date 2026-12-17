"""httpx + tenacity 기반 Meta/Threads 회복탄력성 HTTP 클라이언트 및 컨테이너 폴러.

보강 사항:
- 비멱등 발행 POST는 자동 재시도 금지 (GET 또는 idempotent=True 요청만 tenacity 재시도)
- 에러/로그 문자열에서 access_token / client_secret / fb_exchange_token 쿼리 값 자동 마스킹
- X-App-Usage + X-Business-Use-Case-Usage 헤더 동시 파싱 및 75%/90% 감속
- 429 Retry-After 이중 대기 제거
"""
from __future__ import annotations

import json
import re
import time
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential_jitter

from .governance import META_HARD_CIRCUIT_CODES, META_TRANSIENT_CODES

META_GRAPH_BASE = "https://graph.facebook.com/v22.0"
THREADS_GRAPH_BASE = "https://graph.threads.net/v1.0"

_SECRET_QUERY_RE = re.compile(
    r"(access_token|client_secret|fb_exchange_token|refresh_token|X-Amz-Signature|X-Amz-Security-Token)=([^&\s\"'\\]+)",
    re.IGNORECASE,
)
_SECRET_AUTH_RE = re.compile(r"((?:Bearer|OAuth)\s+)([A-Za-z0-9._\-+/=]{8,})", re.IGNORECASE)
_SECRET_JSON_RE = re.compile(
    r'("(?:access_token|refresh_token|client_secret|pageAccessToken|instagramAccessToken|threadsAccessToken)"\s*:\s*")([^"]+)(")',
    re.IGNORECASE,
)
_SECRET_WEBHOOK_RE = re.compile(
    r"(https?://(?:hooks\.slack\.com/services|discord(?:app)?\.com/api/webhooks|api\.telegram\.org/bot)/)([^\s\"'\\]+)",
    re.IGNORECASE,
)


def sanitize_secret_text(text: str) -> str:
    """Redact tokens, auth headers, presigned signatures, and webhook secrets from logs/errors."""
    redacted = _SECRET_QUERY_RE.sub(r"\1=***REDACTED***", str(text))
    redacted = _SECRET_AUTH_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _SECRET_JSON_RE.sub(r"\1***REDACTED***\3", redacted)
    return _SECRET_WEBHOOK_RE.sub(r"\1***REDACTED***", redacted)


class MetaApiError(RuntimeError):
    """Meta / Threads Graph API 구조화 예외."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 0,
        error_code: int | None = None,
        error_subcode: int | None = None,
        retry_after_sec: int | None = None,
        raw_body: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(sanitize_secret_text(message))
        self.status_code = status_code
        self.error_code = error_code
        self.error_subcode = error_subcode
        self.retry_after_sec = retry_after_sec
        self.raw_body = raw_body or {}

    @property
    def is_hard_circuit(self) -> bool:
        return self.error_code in META_HARD_CIRCUIT_CODES

    @property
    def is_transient(self) -> bool:
        return self.status_code in (429, 500, 502, 503, 504) or (self.error_code in META_TRANSIENT_CODES)


class TransientMetaError(MetaApiError):
    """멱등 요청에 한해 tenacity 자동 재시도 대상인 일시 오류."""


@dataclass
class UsageSnapshot:
    call_count_pct: int = 0
    total_time_pct: int = 0

    @property
    def peak_pct(self) -> int:
        return max(self.call_count_pct, self.total_time_pct)


def _parse_usage_header(headers: httpx.Headers) -> UsageSnapshot:
    call_pct = 0
    time_pct = 0
    raw_app = headers.get("x-app-usage") or headers.get("X-App-Usage")
    if raw_app:
        with suppress(Exception):
            d = json.loads(raw_app)
            call_pct = max(call_pct, int(d.get("call_count", 0)))
            time_pct = max(time_pct, int(d.get("total_time", 0)))
    raw_buc = headers.get("x-business-use-case-usage") or headers.get("X-Business-Use-Case-Usage")
    if raw_buc:
        with suppress(Exception):
            d = json.loads(raw_buc)
            for entries in d.values():
                if isinstance(entries, list):
                    for e in entries:
                        if isinstance(e, dict):
                            call_pct = max(call_pct, int(e.get("call_count", 0)))
                            time_pct = max(time_pct, int(e.get("total_time", 0)))
    return UsageSnapshot(call_count_pct=call_pct, total_time_pct=time_pct)


def _parse_meta_error(resp: httpx.Response) -> MetaApiError:
    body: dict[str, Any] = {}
    try:
        body = resp.json()
    except Exception:
        body = {"raw_text": resp.text[:400]}
    err = body.get("error") if isinstance(body, dict) else {}
    err = err if isinstance(err, dict) else {}
    code = err.get("code")
    subcode = err.get("error_subcode")
    msg = err.get("message") or resp.text[:300] or f"HTTP {resp.status_code}"
    retry_after = None
    if "retry-after" in resp.headers:
        try:
            retry_after = int(resp.headers["retry-after"])
        except ValueError:
            pass
    formatted = f"Meta API HTTP {resp.status_code} (code={code}, subcode={subcode}): {msg}"
    cls = TransientMetaError if (resp.status_code in (429, 500, 502, 503, 504) or code in META_TRANSIENT_CODES) else MetaApiError
    return cls(
        formatted,
        status_code=resp.status_code,
        error_code=code,
        error_subcode=subcode,
        retry_after_sec=retry_after,
        raw_body=body,
    )


class ResilientMetaClient:
    """Meta Graph API / Threads API 공용 회복탄력성 HTTP 클라이언트."""

    def __init__(self, client: httpx.Client | None = None, timeout_sec: float = 30.0) -> None:
        self._owns_client = client is None
        self.client = client or httpx.Client(timeout=timeout_sec, http2=False)
        self.last_usage = UsageSnapshot()

    def close(self) -> None:
        if self._owns_client:
            self.client.close()

    def __enter__(self) -> ResilientMetaClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _single_request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        try:
            resp = self.client.request(method, url, params=params, data=data, headers=headers, timeout=timeout)
        except httpx.TransportError as exc:
            # URL 쿼리에 포함된 시크릿을 예외 메시지에서 즉시 마스킹
            raise httpx.TransportError(sanitize_secret_text(str(exc))) from None

        self.last_usage = _parse_usage_header(resp.headers)
        if self.last_usage.peak_pct >= 90:
            time.sleep(15.0)
        elif self.last_usage.peak_pct >= 75:
            time.sleep(3.0)

        if resp.status_code >= 400:
            raise _parse_meta_error(resp)
        return resp.json() if resp.content else {}

    def request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        idempotent: bool | None = None,
    ) -> dict[str, Any]:
        """GET 또는 명시적 idempotent=True 요청만 자동 재시도한다 (발행 POST 중복 게시 방지)."""
        allow_retry = idempotent if idempotent is not None else (method.upper() == "GET")
        if not allow_retry:
            return self._single_request(method, url, params=params, data=data, headers=headers, timeout=timeout)

        retrying = Retrying(
            retry=retry_if_exception_type((TransientMetaError, httpx.TransportError)),
            wait=wait_exponential_jitter(multiplier=2.0, max=60.0),
            stop=stop_after_attempt(4),
            reraise=True,
        )
        for attempt in retrying:
            with attempt:
                return self._single_request(method, url, params=params, data=data, headers=headers, timeout=timeout)
        return {}

    def get(self, url: str, *, params: dict[str, Any] | None = None, timeout: float | None = None) -> dict[str, Any]:
        return self.request("GET", url, params=params, timeout=timeout, idempotent=True)

    def post(
        self,
        url: str,
        *,
        data: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        idempotent: bool = False,
    ) -> dict[str, Any]:
        return self.request("POST", url, data=data, headers=headers, timeout=timeout, idempotent=idempotent)

    def wait_container_ready(
        self,
        base_url: str,
        creation_id: str,
        access_token: str,
        *,
        timeout_sec: int = 180,
        poll_interval_sec: float = 3.0,
    ) -> str:
        """IG(Reels/Carousel Child/Parent) 및 Threads 이미지 컨테이너 완료 상태 폴링."""
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            body = self.get(
                f"{base_url}/{creation_id}",
                params={"fields": "status_code,status", "access_token": access_token},
                timeout=20.0,
            )
            status = str(body.get("status_code") or body.get("status") or "").upper()
            if status in ("FINISHED", "PUBLISHED", "READY"):
                return status
            if status in ("ERROR", "EXPIRED"):
                raise MetaApiError(f"컨테이너 처리 실패 ({creation_id}): {body}", raw_body=body)
            time.sleep(poll_interval_sec)
        raise TimeoutError(f"컨테이너 처리 시간 초과 ({timeout_sec}s): {creation_id}")
