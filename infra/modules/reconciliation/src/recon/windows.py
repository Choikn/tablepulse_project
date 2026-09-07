"""5분 reconciliation 윈도우 시각 계산 + KST/UTC 파티션 변환.

윈도우와 ``ingested_at`` 은 **UTC**. S3 Bronze 시간 파티션(``year/month/day/hour``)은
Firehose ``custom_time_zone="Asia/Seoul"`` 때문에 **KST wall-clock**이다. Detect는
UTC 5분 윈도우를 KST 파티션으로 변환해 prune한 뒤, 그 안에서 UTC ``ingested_at``
으로 다시 필터한다 (`docs/data-processing/04` §7, CLAUDE.md §3).

KST는 DST가 없어 항상 UTC+9.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

WINDOW_SECONDS = 300
KST = timezone(timedelta(hours=9))


def floor_to_window(dt: datetime, seconds: int = WINDOW_SECONDS) -> datetime:
    epoch = int(dt.timestamp())
    return datetime.fromtimestamp((epoch // seconds) * seconds, tz=UTC)


def target_window_start(now_utc: datetime, lag_minutes: int) -> datetime:
    """검사 대상 닫힌 윈도우의 시작(UTC).

    ``lag_minutes`` 는 Flink RECON 행이 확정되기까지의 지연을 흡수한다. Flink는
    윈도우 첫 이벤트 시각 + ``WINDOW_MS + _GRACE_MS`` (=10분) processing-time 타이머
    후에 행을 쓰므로 최악 ~T+15분. 기본 lag 20분.
    """
    return floor_to_window(now_utc - timedelta(minutes=lag_minutes))


def window_end(window_start: datetime) -> datetime:
    return window_start + timedelta(seconds=WINDOW_SECONDS)


def window_sk(window_start: datetime) -> str:
    """Flink RECON 행 SK. ``flink/.../projections.py::_window_sk`` 와 반드시 일치."""
    return "WINDOW#" + window_start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M")


def _hour_floor_kst(dt_utc: datetime) -> datetime:
    return dt_utc.astimezone(KST).replace(minute=0, second=0, microsecond=0)


def kst_partition_tuples(w_start: datetime, w_end: datetime) -> list[dict[str, str]]:
    """윈도우가 걸치는 KST ``(year,month,day,hour)`` 파티션들.

    보통 1개, KST 시각 경계를 걸치면 2개. 경로 형식과 동일하게 zero-pad.
    """
    cur = _hour_floor_kst(w_start)
    last = _hour_floor_kst(w_end - timedelta(seconds=1))
    out: list[dict[str, str]] = []
    while cur <= last:
        out.append(
            {
                "year": f"{cur.year:04d}",
                "month": f"{cur.month:02d}",
                "day": f"{cur.day:02d}",
                "hour": f"{cur.hour:02d}",
            }
        )
        cur += timedelta(hours=1)
    return out


def kst_date_tuples(lo_utc: datetime, hi_utc: datetime) -> list[dict[str, str]]:
    """``[lo, hi]`` 를 덮는 KST ``(year,month,day)`` 파티션들 (hour 생략).

    Targeted settlement 쿼리처럼 넓은 sequence 범위를 훑을 때 사용.
    """
    cur = lo_utc.astimezone(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    last = hi_utc.astimezone(KST).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    out: list[dict[str, str]] = []
    while cur <= last:
        out.append(
            {
                "year": f"{cur.year:04d}",
                "month": f"{cur.month:02d}",
                "day": f"{cur.day:02d}",
            }
        )
        cur += timedelta(days=1)
    return out
