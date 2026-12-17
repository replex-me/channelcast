"""YouTube 일일 쿼터 예산기(PT 자정 리셋) + 엔드포인트 속도 제한 · 독립 서킷 브레이커."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from .contracts import GovernanceConfig, Platform
from .ledger import PublishingLedger, utc_now_iso

PT_TZ = ZoneInfo("America/Los_Angeles")

YT_QUOTA_COSTS: dict[str, int] = {
    "channels.list": 1,
    "videos.insert": 1600,
    "videos.update": 50,
    "captions.insert": 400,
    "commentThreads.insert": 50,
}

META_HARD_CIRCUIT_CODES: frozenset[int] = frozenset({10, 190, 368})
META_TRANSIENT_CODES: frozenset[int] = frozenset({1, 2, 4, 17, 32, 613})


class QuotaGovernor:
    """YouTube PT 자정 기준 일일 쿼터(기본 8,500/10,000 캡) Reserve-Commit-Refund 관리자."""

    def __init__(self, ledger: PublishingLedger, cfg: GovernanceConfig) -> None:
        self.ledger = ledger
        self.cfg = cfg

    @staticmethod
    def current_pt_day(now: datetime | None = None) -> str:
        dt = now.astimezone(PT_TZ) if now else datetime.now(PT_TZ)
        return dt.strftime("%Y-%m-%d")

    @staticmethod
    def next_pt_reset_utc_iso(now: datetime | None = None, margin_minutes: int = 10) -> str:
        dt = now.astimezone(PT_TZ) if now else datetime.now(PT_TZ)
        tomorrow = (dt + timedelta(days=1)).date()
        reset_pt = datetime(tomorrow.year, tomorrow.month, tomorrow.day, 0, margin_minutes, tzinfo=PT_TZ)
        return reset_pt.astimezone(UTC).isoformat(timespec="seconds")

    def used_today(self, now: datetime | None = None) -> int:
        return self.ledger.get_quota_used(self.cfg.youtubeQuotaScope, self.current_pt_day(now))

    def remaining(self, now: datetime | None = None) -> int:
        return max(0, self.cfg.youtubeDailyQuotaCap - self.used_today(now))

    def reserve(
        self,
        operation: str,
        *,
        job_id: str | None = None,
        step_key: str | None = None,
        units: int | None = None,
        now: datetime | None = None,
    ) -> int | None:
        cost = units if units is not None else YT_QUOTA_COSTS.get(operation, 50)
        return self.ledger.reserve_quota(
            quota_scope=self.cfg.youtubeQuotaScope,
            quota_day=self.current_pt_day(now),
            cap=self.cfg.youtubeDailyQuotaCap,
            units=cost,
            job_id=job_id,
            step_key=step_key,
            operation=operation,
        )

    def commit(self, entry_id: int) -> None:
        self.ledger.finalize_quota(entry_id, committed=True)

    def refund(self, entry_id: int) -> None:
        self.ledger.finalize_quota(entry_id, committed=False)


class VelocityAndCircuitGovernor:
    """엔드포인트별 로컬 일일 상한, 최소 쿨다운, 독립 서킷 브레이커 관리."""

    def __init__(self, ledger: PublishingLedger, cfg: GovernanceConfig) -> None:
        self.ledger = ledger
        self.cfg = cfg

    @staticmethod
    def token_key(channel_key: str, platform: Platform) -> str:
        return f"{platform.value}:{channel_key}"

    def check_can_publish(
        self,
        channel_key: str,
        platform: Platform,
        *,
        channel_timezone: str = "UTC",
        now: datetime | None = None,
    ) -> tuple[bool, str, str]:
        now_dt = now.astimezone(UTC) if now else datetime.now(UTC)
        tkey = self.token_key(channel_key, platform)
        tstate = self.ledger.get_token_state(tkey)

        if tstate:
            if tstate["status"] in ("EXPIRED", "REVOKED"):
                return False, "GOVERNANCE_TOKEN_INVALID", f"토큰 상태 불가({tkey}): {tstate['status']}"
            if tstate["circuit_state"] == "OPEN":
                opened_until = tstate.get("circuit_opened_until")
                if not opened_until:
                    return False, "GOVERNANCE_CIRCUIT_OPEN_MANUAL", f"서킷 수동 잠금 상태({tkey}): 정책/인증 오류 확인 후 해제 필요"
                if datetime.fromisoformat(opened_until) > now_dt:
                    return False, "GOVERNANCE_CIRCUIT_OPEN", f"서킷 일시 차단 중({tkey}): {opened_until} 까지"
                self.ledger.set_circuit_state(
                    tkey,
                    circuit_state="HALF_OPEN",
                    consecutive_failures=tstate["consecutive_failures"],
                    opened_until=None,
                )

        # 채널 로컬 자정 기준 일일 발행 상한
        tz = ZoneInfo(channel_timezone)
        local_now = now_dt.astimezone(tz)
        local_midnight_utc = datetime(local_now.year, local_now.month, local_now.day, 0, 0, tzinfo=tz).astimezone(UTC)
        daily_cap = self.cfg.dailyPublishLimit.get(platform.value, 2)
        pub_today = self.ledger.count_published_since(channel_key, platform, local_midnight_utc.isoformat(timespec="seconds"))
        if pub_today >= daily_cap:
            return False, "GOVERNANCE_DAILY_CAP", f"일일 발행 상한 도달({tkey}): {pub_today}/{daily_cap}"

        last_pub = self.ledger.last_published_at(channel_key, platform)
        if last_pub:
            elapsed = (now_dt - datetime.fromisoformat(last_pub)).total_seconds()
            if elapsed < self.cfg.minCooldownSec:
                wait_sec = int(self.cfg.minCooldownSec - elapsed)
                return False, "GOVERNANCE_COOLDOWN", f"연속 발행 쿨다운({tkey}): {wait_sec}초 후 가능"

        return True, "OK", ""

    def record_success(self, channel_key: str, platform: Platform) -> None:
        tkey = self.token_key(channel_key, platform)
        if self.ledger.get_token_state(tkey):
            self.ledger.set_circuit_state(tkey, circuit_state="CLOSED", consecutive_failures=0, opened_until=None)

    def record_failure(
        self,
        channel_key: str,
        platform: Platform,
        *,
        hard_trip: bool = False,
        now: datetime | None = None,
    ) -> str:
        """실패 기록. 이미 수동 잠금(OPEN + opened_until=None)인 경우 절대 자동 해제로 완화하지 않는다."""
        now_dt = now.astimezone(UTC) if now else datetime.now(UTC)
        tkey = self.token_key(channel_key, platform)
        tstate = self.ledger.get_token_state(tkey)
        if not tstate:
            self.ledger.upsert_token_state(
                token_key=tkey,
                platform=platform.value,
                channel_key=channel_key,
                token_type="unknown",  # noqa: S106
                token_file_path="",
                status="ACTIVE",
                last_verified_at=utc_now_iso(),
            )
            failures = 1
            already_manual_locked = False
        else:
            failures = int(tstate["consecutive_failures"]) + 1
            already_manual_locked = (
                tstate["circuit_state"] == "OPEN" and tstate.get("circuit_opened_until") is None
            )

        if hard_trip or already_manual_locked:
            self.ledger.set_circuit_state(tkey, circuit_state="OPEN", consecutive_failures=failures, opened_until=None)
            return "OPEN_MANUAL"
        if failures >= 3:
            until = (now_dt + timedelta(minutes=self.cfg.circuitOpenMinutes)).isoformat(timespec="seconds")
            self.ledger.set_circuit_state(tkey, circuit_state="OPEN", consecutive_failures=failures, opened_until=until)
            return "OPEN"
        self.ledger.set_circuit_state(tkey, circuit_state="CLOSED", consecutive_failures=failures, opened_until=None)
        return "CLOSED"
