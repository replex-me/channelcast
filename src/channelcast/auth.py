"""인증 및 토큰 라이프사이클 관리자 (헤드리스 안전 + Meta 60일 토큰 사전 갱신).

보강 사항:
- 만료 24시간 미만 구간(0 < remaining_sec < 86400)에서 조기 EXPIRED 오판 버그 수정 (math.ceil)
- Threads 자동 갱신 시도 후 최종 상태 기준으로 알림 1회만 발송 (중복 알림 제거)
- 로그·알림 전송 전 access_token 등 시크릿 쿼리 마스킹(sanitize_secret_text)
- 손상된 단일 채널 토큰 JSON이 전체 Watchdog을 중단시키지 않도록 예외 격리
"""
from __future__ import annotations

import json
import math
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow

from .contracts import ChannelsConfig, Platform, expand_path
from .http_client import THREADS_GRAPH_BASE, ResilientMetaClient, sanitize_secret_text
from .ledger import PublishingLedger, utc_now_iso
from .notify import Notifier

YOUTUBE_SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.force-ssl",
    "https://www.googleapis.com/auth/youtube.readonly",
]


class AuthRequiredError(RuntimeError):
    """비대화형 환경에서 토큰이 없거나 만료되어 수동 재인증이 필요할 때 발생."""


def atomic_write_secret_json(path: Path, payload: dict[str, Any]) -> None:
    """Write JSON atomically with 0600 permissions (only chmod newly created parent dir)."""
    parent_existed = path.parent.exists()
    path.parent.mkdir(parents=True, exist_ok=True)
    if not parent_existed:
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def save_meta_token(
    token_path: Path,
    *,
    platform: Platform,
    access_token: str,
    token_type: str = "system_user",  # noqa: S107
    expires_at: str | None = None,
) -> dict[str, Any]:
    """Single source of truth for persisting Meta/Threads tokens matching auth.py & adapters/meta.py."""
    existing: dict[str, Any] = {}
    if token_path.exists():
        try:
            raw = json.loads(token_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                existing = raw
        except (json.JSONDecodeError, OSError):
            existing = {}

    tok = access_token.strip()
    if not tok:
        raise ValueError("Access token cannot be empty.")

    if platform == Platform.THREADS:
        existing["threadsAccessToken"] = tok
        if expires_at:
            existing["threadsExpiresAt"] = expires_at
        elif not existing.get("threadsExpiresAt"):
            existing["threadsExpiresAt"] = (datetime.now(UTC) + timedelta(days=60)).isoformat(timespec="seconds")
    else:
        normalized_type = (
            "system_user_permanent"  # noqa: S105
            if token_type in ("system_user", "system_user_permanent")
            else "expiring_60d"
        )
        existing["tokenType"] = normalized_type
        if platform == Platform.FACEBOOK:
            existing["pageAccessToken"] = tok
        elif platform == Platform.INSTAGRAM:
            existing["instagramAccessToken"] = tok
            if not existing.get("pageAccessToken"):
                existing["pageAccessToken"] = tok
        if normalized_type != "system_user_permanent":  # noqa: S105
            existing["expiresAt"] = expires_at or (datetime.now(UTC) + timedelta(days=60)).isoformat(timespec="seconds")

    atomic_write_secret_json(token_path, existing)
    return existing


def load_youtube_credentials(
    client_secret_path: Path,
    token_path: Path,
    *,
    non_interactive: bool = True,
    oauth_port: int = 0,
    channel_label: str = "",
) -> Credentials:
    """Load YouTube OAuth2 credentials. Never opens a browser when non_interactive=True."""
    creds: Credentials | None = None
    if token_path.exists():
        try:
            creds = Credentials.from_authorized_user_file(str(token_path), YOUTUBE_SCOPES)
        except Exception as exc:
            if non_interactive:
                raise AuthRequiredError(
                    f"Corrupt YouTube token file ({channel_label or token_path.name}): {sanitize_secret_text(str(exc))}"
                ) from exc
            creds = None

    if creds and creds.valid:
        return creds

    if creds and creds.refresh_token and (creds.expired or not creds.valid):
        try:
            creds.refresh(Request())
            atomic_write_secret_json(token_path, json.loads(creds.to_json()))
            return creds
        except Exception as exc:
            if non_interactive:
                raise AuthRequiredError(
                    f"YouTube token refresh failed ({channel_label or token_path.name}): {sanitize_secret_text(str(exc))}. "
                    f"Re-authenticate via 'channelcast auth login' (GCP Testing apps expire every 7 days)."
                ) from exc

    if non_interactive:
        raise AuthRequiredError(
            f"YouTube OAuth token missing or expired ({channel_label or token_path.name}). "
            f"Run 'channelcast auth login --channel <ch> --platform youtube' interactively."
        )

    if not client_secret_path.exists():
        raise FileNotFoundError(f"YouTube OAuth client_secret.json 없음: {client_secret_path}")

    flow = InstalledAppFlow.from_client_secrets_file(str(client_secret_path), YOUTUBE_SCOPES)
    creds = flow.run_local_server(port=oauth_port, prompt="consent", open_browser=True)
    atomic_write_secret_json(token_path, json.loads(creds.to_json()))
    return creds


def load_meta_token_file(token_path: Path) -> dict[str, Any]:
    if not token_path.exists():
        raise AuthRequiredError(f"Meta 토큰 파일 없음: {token_path}")
    try:
        data = json.loads(token_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise AuthRequiredError(f"Meta 토큰 JSON 손상 ({token_path.name}): {exc}") from exc
    if not isinstance(data, dict):
        raise AuthRequiredError(f"Meta 토큰 JSON 형식 오류 ({token_path.name})")
    return data


@dataclass(frozen=True)
class TokenHealthResult:
    token_key: str
    status: str
    days_remaining: int | None
    message: str


class TokenLifecycleManager:
    """전 엔드포인트(YouTube 4개국 + Meta 5개 시장) 토큰 헬스체크 · 사전 갱신 · 알림."""

    def __init__(
        self,
        channels_cfg: ChannelsConfig,
        ledger: PublishingLedger,
        notifier: Notifier,
        http_client: ResilientMetaClient | None = None,
    ) -> None:
        self.cfg = channels_cfg
        self.ledger = ledger
        self.notifier = notifier
        self.http_client = http_client

    def run_watchdog(
        self,
        *,
        refresh_meta: bool = True,
        now: datetime | None = None,
    ) -> list[TokenHealthResult]:
        now_dt = now.astimezone(UTC) if now else datetime.now(UTC)
        results: list[TokenHealthResult] = []

        for ch_key, prof in self.cfg.channels.items():
            if prof.youtube.enabled and prof.youtube.tokenPath:
                results.append(self._check_youtube_token(ch_key, prof.youtube.clientSecretPath, prof.youtube.tokenPath))
            if prof.meta.enabled and prof.meta.tokenPath:
                results.extend(self._check_meta_tokens(ch_key, prof.meta.tokenPath, refresh=refresh_meta, now_dt=now_dt))

        return results

    def _check_youtube_token(self, ch_key: str, secret_raw: str, token_raw: str) -> TokenHealthResult:
        tkey = f"{Platform.YOUTUBE.value}:{ch_key}"
        tpath = expand_path(token_raw)
        try:
            load_youtube_credentials(
                expand_path(secret_raw),
                tpath,
                non_interactive=True,
                channel_label=tkey,
            )
            self.ledger.upsert_token_state(
                token_key=tkey,
                platform=Platform.YOUTUBE.value,
                channel_key=ch_key,
                token_type="oauth_refresh",  # noqa: S106
                token_file_path=str(tpath),
                status="ACTIVE",
                last_verified_at=utc_now_iso(),
                last_alert_level=None,
            )
            return TokenHealthResult(tkey, "ACTIVE", None, "YouTube OAuth valid")
        except Exception as exc:
            safe_err = sanitize_secret_text(str(exc))
            self.ledger.upsert_token_state(
                token_key=tkey,
                platform=Platform.YOUTUBE.value,
                channel_key=ch_key,
                token_type="oauth_refresh",  # noqa: S106
                token_file_path=str(tpath),
                status="EXPIRED",
                last_alert_level="CRITICAL",
            )
            self.notifier.notify("CRITICAL", f"YouTube 토큰 만료 ({tkey})", safe_err)
            return TokenHealthResult(tkey, "EXPIRED", 0, safe_err)

    def _check_meta_tokens(
        self,
        ch_key: str,
        token_raw: str,
        *,
        refresh: bool,
        now_dt: datetime,
    ) -> list[TokenHealthResult]:
        tpath = expand_path(token_raw)
        out: list[TokenHealthResult] = []
        try:
            data = load_meta_token_file(tpath)
        except AuthRequiredError as exc:
            msg = sanitize_secret_text(str(exc))
            for plat in (Platform.INSTAGRAM, Platform.FACEBOOK, Platform.THREADS):
                tkey = f"{plat.value}:{ch_key}"
                self.ledger.upsert_token_state(
                    token_key=tkey,
                    platform=plat.value,
                    channel_key=ch_key,
                    token_type="expiring_60d",  # noqa: S106
                    token_file_path=str(tpath),
                    status="EXPIRED",
                    last_alert_level="CRITICAL",
                )
                out.append(TokenHealthResult(tkey, "EXPIRED", 0, msg))
            return out

        token_type = data.get("tokenType", "expiring_60d")
        gov = self.cfg.governance

        for plat, field in ((Platform.FACEBOOK, "pageAccessToken"), (Platform.INSTAGRAM, "instagramAccessToken")):
            tkey = f"{plat.value}:{ch_key}"
            tok = data.get(field) or data.get("pageAccessToken") or ""
            if not tok:
                self.ledger.upsert_token_state(
                    token_key=tkey,
                    platform=plat.value,
                    channel_key=ch_key,
                    token_type=token_type,
                    token_file_path=str(tpath),
                    status="EXPIRED",
                    last_alert_level="CRITICAL",
                )
                out.append(TokenHealthResult(tkey, "EXPIRED", 0, f"Missing {field}"))
                continue

            if token_type == "system_user_permanent":  # noqa: S105
                self.ledger.upsert_token_state(
                    token_key=tkey,
                    platform=plat.value,
                    channel_key=ch_key,
                    token_type="system_user_permanent",  # noqa: S106
                    token_file_path=str(tpath),
                    status="ACTIVE",
                    expires_at=None,
                    last_verified_at=utc_now_iso(),
                    last_alert_level=None,
                )
                out.append(TokenHealthResult(tkey, "ACTIVE", None, "System User permanent token"))
                continue

            out.append(self._evaluate_expiry(tkey, plat.value, ch_key, tpath, data.get("expiresAt"), now_dt, gov, emit_alert=True))

        # Threads 60일 토큰: 갱신 구간이면 먼저 갱신 시도 후 최종 상태 기준으로 1회만 알림
        th_key = f"{Platform.THREADS.value}:{ch_key}"
        th_tok = data.get("threadsAccessToken", "")
        if not th_tok:
            self.ledger.upsert_token_state(
                token_key=th_key,
                platform=Platform.THREADS.value,
                channel_key=ch_key,
                token_type="expiring_60d",  # noqa: S106
                token_file_path=str(tpath),
                status="EXPIRED",
                last_alert_level="CRITICAL",
            )
            out.append(TokenHealthResult(th_key, "EXPIRED", 0, "Missing threadsAccessToken"))
            return out

        th_exp = data.get("threadsExpiresAt") or data.get("expiresAt")
        pre = self._evaluate_expiry(th_key, Platform.THREADS.value, ch_key, tpath, th_exp, now_dt, gov, emit_alert=False)

        if refresh and pre.days_remaining is not None and 0 < pre.days_remaining <= gov.tokenWarnDays:
            refreshed = self._try_refresh_threads_token(tpath, data, th_tok, now_dt)
            if refreshed:
                final_res = self._evaluate_expiry(
                    th_key, Platform.THREADS.value, ch_key, tpath, data.get("threadsExpiresAt"), now_dt, gov, emit_alert=True
                )
                out.append(final_res)
                return out

        final_res = self._evaluate_expiry(th_key, Platform.THREADS.value, ch_key, tpath, th_exp, now_dt, gov, emit_alert=True)
        out.append(final_res)
        return out

    def _evaluate_expiry(
        self,
        tkey: str,
        platform: str,
        ch_key: str,
        tpath: Path,
        expires_at_raw: str | None,
        now_dt: datetime,
        gov: Any,
        *,
        emit_alert: bool,
    ) -> TokenHealthResult:
        if not expires_at_raw:
            self.ledger.upsert_token_state(
                token_key=tkey,
                platform=platform,
                channel_key=ch_key,
                token_type="expiring_60d",  # noqa: S106
                token_file_path=str(tpath),
                status="ACTIVE",
                last_verified_at=utc_now_iso(),
                last_alert_level=None,
            )
            return TokenHealthResult(tkey, "ACTIVE", None, "만료일 미기재(수동 확인 권장)")

        exp_dt = datetime.fromisoformat(expires_at_raw)
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=UTC)
        remaining_sec = (exp_dt - now_dt).total_seconds()
        days_left = 0 if remaining_sec <= 0 else math.ceil(remaining_sec / 86400)

        if remaining_sec <= 0:
            status, level = "EXPIRED", "CRITICAL"
            msg = f"만료됨 ({expires_at_raw})"
        elif days_left <= gov.tokenCriticalDays:
            status, level = "EXPIRING_SOON", "CRITICAL"
            msg = f"D-{days_left} 만료 임박 ({expires_at_raw})"
        elif days_left <= gov.tokenHighDays:
            status, level = "EXPIRING_SOON", "HIGH"
            msg = f"D-{days_left} 만료 경고 ({expires_at_raw})"
        elif days_left <= gov.tokenWarnDays:
            status, level = "EXPIRING_SOON", "WARN"
            msg = f"D-{days_left} 갱신 구간 ({expires_at_raw})"
        else:
            status, level = "ACTIVE", None
            msg = f"정상 (D-{days_left})"

        self.ledger.upsert_token_state(
            token_key=tkey,
            platform=platform,
            channel_key=ch_key,
            token_type="expiring_60d",  # noqa: S106
            token_file_path=str(tpath),
            status=status,
            expires_at=exp_dt.isoformat(timespec="seconds"),
            last_verified_at=utc_now_iso(),
            last_alert_level=level,
        )
        if emit_alert and level:
            self.notifier.notify(level, f"토큰 만료 알림 ({tkey})", msg)
        return TokenHealthResult(tkey, status, days_left, msg)

    def _try_refresh_threads_token(
        self,
        tpath: Path,
        data: dict[str, Any],
        current_token: str,
        now_dt: datetime,
    ) -> bool:
        client = self.http_client or ResilientMetaClient()
        try:
            resp = client.get(
                f"{THREADS_GRAPH_BASE}/refresh_access_token",
                params={"grant_type": "th_refresh_token", "access_token": current_token},
                timeout=20.0,
            )
            new_token = resp.get("access_token")
            expires_in = int(resp.get("expires_in", 60 * 86400))
            if not new_token:
                return False
            data["threadsAccessToken"] = new_token
            data["threadsExpiresAt"] = (now_dt + timedelta(seconds=expires_in)).isoformat(timespec="seconds")
            data["lastRefreshedAt"] = now_dt.isoformat(timespec="seconds")
            atomic_write_secret_json(tpath, data)
            self.notifier.notify("INFO", f"Threads 60일 토큰 자동 갱신 완료 ({tpath.name})", f"신규 만료: {data['threadsExpiresAt']}")
            return True
        except Exception as exc:
            self.notifier.notify("WARN", f"Threads 토큰 자동 갱신 실패 ({tpath.name})", sanitize_secret_text(str(exc)))
            return False
        finally:
            if self.http_client is None:
                client.close()
