"""core 里的年份不能写死 2026；跨年后目录名、日期、扫描停止条件都要跟着走。

## 背景（2026-12-13 审计实测）

dahkg 的列表口径是短期号（346），期号 = 年内第几天。2027-01-01 起期号回到 001：

  1. `forum._year_of(短期号)` 兜底写死 2026 → 产物目录变成 `澳门_2026_001期`
     `backfill.fallback_date(1)` → `2026-01-01`
  2. `dahkg.scan_period` 靠「出现比目标更旧的期号」停页：目标是 001 时没有比它更小的数，
     会一路翻到 max_pages（本地一次扫 200 页 × 多轮）
  3. `dahkg.detect_current_period` 取第 1 页期号的最大值：跨年夜 365 > 001，会把当期判成往期

aocai / tuku 用整期号（2026365 → 2027001），本身单调，不受影响。
仓库里只有 cloud/core/*.pyc，这里直接测工作区的 core 源码（改完要重编 pyc）。
"""
from __future__ import annotations

import calendar
import sys
import time
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))


def _find_workspace_src() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "dahkg.py").is_file():
            return parent
    return _REPO


_WORKSPACE = _find_workspace_src()
if not (_WORKSPACE / "core" / "dahkg.py").is_file():
    pytest.skip("找不到 core/dahkg.py 源码", allow_module_level=True)
sys.path.append(str(_WORKSPACE))

from core import backfill, dahkg, forum  # noqa: E402


def _bj(year: int, month: int, day: int, hour: int = 12, minute: int = 3) -> float:
    """北京时间 year-month-day hour:minute 对应的 unix 秒。"""
    return float(calendar.timegm((year, month, day, hour - 8, minute, 0)))


def _ms(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(_bj(year, month, day, hour, minute) * 1000)


# ---------------------------------------------------------------- 1. 年份兜底
def test_year_of_short_period_follows_the_calendar(monkeypatch):
    monkeypatch.setattr(time, "time", lambda: _bj(2027, 1, 1))
    assert forum._year_of(1) == 2027, "短期号 001 的年份必须是当年，不能写死 2026"
    assert forum._year_of(346) == 2027
    monkeypatch.setattr(time, "time", lambda: _bj(2026, 12, 12))
    assert forum._year_of(346) == 2026


def test_year_of_full_period_unchanged():
    assert forum._year_of(2027001) == 2027
    assert forum._year_of(1, 2027001) == 2027          # fallback 是整期号 → 取它的年份
    assert forum._year_of(1, 2027) == 2027             # fallback 是年份 → 原样用


def test_fallback_date_follows_the_calendar(monkeypatch):
    monkeypatch.setattr(time, "time", lambda: _bj(2027, 1, 1))
    assert backfill.fallback_date(1) == "2027-01-01"
    assert backfill.fallback_date(365) == "2027-12-31"
    monkeypatch.setattr(time, "time", lambda: _bj(2026, 12, 12))
    assert backfill.fallback_date(346) == "2026-12-12"
    assert backfill.fallback_date(2027001) == "2027-01-01"     # 整期号不受日历影响


# ---------------------------------------------------------------- 2. 扫描停止条件
def _row(sid: int, period: int, year: int, ms: int) -> dict:
    return {"singaporeId": sid, "periods": period, "year": year, "createTime": ms,
            "nickname": "u", "title": "t", "senderId": 1}


class _FakeList:
    """按页返回固定的列表行，并数一共被取了几页。"""

    def __init__(self, pages: dict[int, list[dict]], depth: int):
        self.pages, self.depth, self.calls = pages, depth, 0

    def __call__(self, page: int, page_size: int = 20) -> list[dict]:
        self.calls += 1
        return self.pages.get(page, [])


def test_scan_stops_after_passing_the_old_year_block(monkeypatch):
    """元旦扫 001 期：第 1 页是 001，第 2 页起是去年的 365。
    旧逻辑里 365 不比 001 小 → 不算「更旧」→ 翻满 max_pages。"""
    new = [_row(i, 1, 2027, _ms(2027, 1, 1, 11, i % 60)) for i in range(1, 21)]
    old = [_row(1000 + i, 365, 2026, _ms(2026, 12, 31, 20, i % 60)) for i in range(20)]
    fake = _FakeList({1: new, **{p: old for p in range(2, 61)}}, 60)
    monkeypatch.setattr(dahkg, "fetch_list_page", fake)
    items, scan = dahkg.scan_period(1, max_pages=60, page_workers=1)
    assert len(items) == 20 and {it["tid"] for it in items} == set(range(1, 21))
    assert fake.calls <= 12, f"扫到去年的期号就该停，实际取了 {fake.calls} 页"


def test_scan_keeps_going_while_old_year_block_comes_first(monkeypatch):
    """万一源站把 365 期排在 001 期前面：没扫到本期帖子之前不能停。"""
    old = [_row(1000 + i, 365, 2026, _ms(2026, 12, 31, 20, i % 60)) for i in range(20)]
    new = [_row(i, 1, 2027, _ms(2027, 1, 1, 11, i % 60)) for i in range(1, 21)]
    fake = _FakeList({**{p: old for p in range(1, 6)}, 6: new, 7: old, 8: old, 9: old}, 9)
    monkeypatch.setattr(dahkg, "fetch_list_page", fake)
    items, _scan = dahkg.scan_period(1, max_pages=60, page_workers=1)
    assert {it["tid"] for it in items} == set(range(1, 21)), "001 期的帖子必须扫到"


def test_scan_rules_on_an_ordinary_day_are_unchanged(monkeypatch):
    """同一年内：比目标小的期号才算更旧，比目标大的（更新期）照常跨过去。"""
    newer = [_row(i, 347, 2026, _ms(2026, 12, 13, 10, i % 60)) for i in range(20)]
    mine = [_row(100 + i, 346, 2026, _ms(2026, 12, 12, 18, i % 60)) for i in range(20)]
    older = [_row(300 + i, 345, 2026, _ms(2026, 12, 11, 22, i % 60)) for i in range(20)]
    fake = _FakeList({1: newer, 2: mine, **{p: older for p in range(3, 60)}}, 59)
    monkeypatch.setattr(dahkg, "fetch_list_page", fake)
    items, _scan = dahkg.scan_period(346, max_pages=59, page_workers=1)
    assert {it["tid"] for it in items} == set(range(100, 120))
    assert fake.calls <= 12


# ---------------------------------------------------------------- 3. 当期探测
def test_detect_current_period_is_year_aware(monkeypatch):
    """第 1 页里同时有去年的 365 和今年的 001：当期是 001，不是数字最大的 365。"""
    rows = [_row(1, 365, 2026, _ms(2026, 12, 31, 23, 50)), _row(2, 1, 2027, _ms(2027, 1, 1, 0, 10))]
    monkeypatch.setattr(dahkg, "fetch_list_page", lambda page, page_size=20: rows)
    assert dahkg.detect_current_period() == 1


def test_detect_current_period_ordinary_day(monkeypatch):
    rows = [_row(1, 347, 2026, _ms(2026, 12, 13, 10, 0)), _row(2, 347, 2026, _ms(2026, 12, 13, 9, 0))]
    monkeypatch.setattr(dahkg, "fetch_list_page", lambda page, page_size=20: rows)
    assert dahkg.detect_current_period() == 347
