"""타임존 · preferredDays · UTC 충돌 회피 · Day 1 앵커 기준 Day 3/5 시차 슬롯 스케줄러."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from .contracts import ChannelProfile, Platform, Target
from .ledger import PublishingLedger, to_utc_iso

WEEKDAY_MAP: dict[str, int] = {
    "MON": 0,
    "TUE": 1,
    "WED": 2,
    "THU": 3,
    "FRI": 4,
    "SAT": 5,
    "SUN": 6,
}


def compute_next_slot(
    profile: ChannelProfile,
    *,
    now: datetime | None = None,
    min_lead_hours: int = 2,
    occupied_slots_utc: set[str] | None = None,
    day_offset_days: int = 0,
    respect_preferred_days: bool = True,
    max_lookahead_days: int = 21,
) -> str:
    """채널 타임존·preferredDays·UTC 정규화 기예약 충돌을 반영해 다음 발행 시각(로컬 ISO-8601)을 계산한다."""
    tz = ZoneInfo(profile.timezone)
    base_now = now.astimezone(tz) if now else datetime.now(tz)
    earliest = base_now + timedelta(hours=min_lead_hours, days=day_offset_days)
    slots = sorted(
        profile.preferredSlotsLocal,
        key=lambda s: (int(s.split(":")[0]), int(s.split(":")[1])),
    )
    occupied = {to_utc_iso(s) for s in (occupied_slots_utc or set())}

    allowed_weekdays = (
        {WEEKDAY_MAP[d.upper()] for d in profile.preferredDays if d.upper() in WEEKDAY_MAP}
        if (respect_preferred_days and profile.preferredDays)
        else set(range(7))
    )
    if not allowed_weekdays:
        allowed_weekdays = set(range(7))

    for pass_weekdays in (allowed_weekdays, set(range(7))):
        for d in range(0, max_lookahead_days):
            day = (earliest + timedelta(days=d)).date()
            if day.weekday() not in pass_weekdays:
                continue
            for slot in slots:
                hh, mm = (int(part) for part in slot.split(":"))
                cand = datetime(day.year, day.month, day.day, hh, mm, tzinfo=tz)
                if cand < earliest:
                    continue
                if cand.astimezone(UTC).isoformat(timespec="seconds") not in occupied:
                    return cand.isoformat(timespec="seconds")

    return earliest.isoformat(timespec="seconds")


def compute_channel_target_slot(
    channel_key: str,
    profile: ChannelProfile,
    platform: Platform,
    target: Target,
    ledger: PublishingLedger,
    *,
    now: datetime | None = None,
    anchor_local_iso: str | None = None,
) -> str:
    """Day 1 앵커 슬롯을 기준으로 Day 3(IG Carousel/FB Album) · Day 5(Threads) 시차를 보장한다."""
    occupied_utc = ledger.list_scheduled_slots_utc(channel_key, platform)
    delay_days = 0
    if target in (Target.IG_CAROUSEL, Target.FB_ALBUM):
        delay_days = profile.meta.carouselDelayDays
    elif target == Target.THREADS:
        delay_days = profile.meta.threadsDelayDays

    if delay_days > 0 and anchor_local_iso:
        anchor_dt = datetime.fromisoformat(anchor_local_iso)
        return compute_next_slot(
            profile,
            now=anchor_dt,
            min_lead_hours=0,
            occupied_slots_utc=occupied_utc,
            day_offset_days=delay_days,
            respect_preferred_days=False,
        )

    return compute_next_slot(
        profile,
        now=now,
        occupied_slots_utc=occupied_utc,
        day_offset_days=delay_days,
        respect_preferred_days=(delay_days == 0),
    )
