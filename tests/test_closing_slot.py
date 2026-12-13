"""封盘档（21:55）：补上「末档扫描之后到封盘之间」发出的帖子。

## 背景（2026-12-13 实测，346 期最终产物 vs 源站独立重扫）
末档 20:40 的计划阶段 20:41~20:44 扫完列表，之后到 21:35 封盘之间源站还在收帖，
而末档之后再没有档位 —— 这段帖子永久缺（逐帖向详情接口核实过发帖时间）：
    dahkg 39 帖（20:45:44 ~ 21:24:55，全部属于 346 期）
    aocai 78 帖（20:45 ~ 21:39）
    tuku  87 帖（20:40 ~ 21:02）
合并日志自己也记着「plan 后新发 16 / 23 / 51 帖」—— 按 plan 内/外分类时不判失败，
但下一档会全量重采把它补上；末档没有下一档。

封盘（21:35）之后列表不再变，这时再跑一次就是完整的一期。

## 设计
21:55 作为最后一档。源站第 1 页此时已经是新一期，所以这一档**锁定**在当天那一期
（PERIOD_LOCK_POLICY = keep_ledger，机制早就有、一直没用上），把当天那一期完整重采一遍。
其余五档照常按源站当前期号走。

## 采哪一期由日历决定（2026-12-13 复查）
期号 = 年内第几天，所以「当天那一期」由日历唯一确定。首版直接返回台账期号，两个口子：
  · 21:35 之后若有别的档位补跑成功，台账会被推到新一期 → 封盘档锁到新一期，
    只采到开头几十帖，当天那一期的尾巴永久缺，而 21:55 被记成已完成；
  · 白天五档一次都没发布成功 → 台账停在昨天那一期 → 封盘档原样再采一遍昨天。
现在以「档位所属日历日」为准，台账只是用来定口径（短期号 / 整期号）。
"""
from __future__ import annotations

import inspect
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _period, runner  # noqa: E402

_CLOSING = "21:55"
BJ = timezone(timedelta(hours=8))


def _at(month: int, day: int, hour: int, minute: int = 0, year: int = 2026) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=BJ)


# 2026-12-12 = 346 期，2026-12-13 = 347 期
_AT_CLOSING = _at(12, 12, 21, 56)


def _hub_slots(name: str) -> tuple[str, ...]:
    text = (_REPO / ".github" / "workflows" / name).read_text(encoding="utf-8")
    return tuple(s for s in re.search(r'HUB_SLOTS:\s*"([^"]+)"', text).group(1).split() if s)


def _lock(tmp_path: Path, ledger_period: int, page: list[int], slot: str = _CLOSING,
          now: datetime = _AT_CLOSING, source: str = "dahkg") -> dict:
    ledger = tmp_path / f"current_period_{source}.json"
    ledger.write_text(json.dumps({"period": ledger_period, "source": source}), encoding="utf-8")
    said: list[str] = []
    got = _period.detect_period_safe(
        source, ledger, log=said.append, first_page_rows=[{"periods": p} for p in page],
        lock_ledger=_period.lock_policy(slot) == "keep_ledger", slot=slot, now=now,
    )
    got["said"] = said
    return got


def test_only_the_closing_slot_locks_the_ledger():
    policy = _period.PERIOD_LOCK_POLICY
    assert set(policy) == set(_hub_slots("crawl.yml")) == set(_hub_slots("alarm.yml")), (
        "换期策略的键必须就是全部档位（以前键里还留着 20:15/20:50，早已不是档位）"
    )
    locked = sorted(k for k, v in policy.items() if v == "keep_ledger")
    assert locked == [_CLOSING], f"只有封盘档锁台账期号，实际锁的是 {locked}"
    assert _hub_slots("crawl.yml")[-1] == _CLOSING, "封盘档必须是最后一档（防线2 的末档判定取最后一个）"


def test_closing_slot_collects_the_day_s_period_not_the_new_one(tmp_path):
    """21:55：源站第 1 页已经是 347 期，台账 346 期且与日历一致 → 采 346 期（把尾巴补全），不换期。"""
    got = _lock(tmp_path, 346, [347, 347])
    assert got["period"] == 346, "封盘档必须采当天那一期"
    assert "锁定档位" in got["evidence"]["reason"]
    assert any("与日历一致" in line for line in got["said"]), got["said"]
    assert not any("纠正" in line for line in got["said"]), "台账正常时不该出现纠正"


def test_rerun_of_the_closing_slot_still_locks_the_ledger(tmp_path):
    """gate 自愈补跑带后缀：「21:55(补跑)」也必须锁在当天那一期，否则补跑会换到新一期。"""
    assert _period.lock_policy("21:55(补跑)") == "keep_ledger"
    assert _period.lock_policy(" 21:55 ") == "keep_ledger"
    for slot in ("12:00(补跑)", "20:35(补跑)", "20:35", "", "verify", None):
        assert _period.lock_policy(slot) == "allow_switch", slot
    got = _lock(tmp_path, 346, [347], slot="21:55(补跑)", now=_at(12, 12, 23, 40))
    assert got["period"] == 346


@pytest.mark.parametrize("ledger,source", [
    (347, "dahkg"),          # 台账被 21:35 之后的补跑推到了新一期
    (2026347, "aocai"),      # 整期号口径同理
])
def test_ledger_pushed_to_the_new_period_is_corrected(tmp_path, ledger, source):
    """台账已经是 347 → 封盘档仍然采 346（当天那一期），并明说不一致。"""
    got = _lock(tmp_path, ledger, [347], source=source)
    assert got["period"] == (2026346 if ledger >= 1_000_000 else 346)
    assert got["evidence"]["ledger"] == ledger, "证据里保留台账原值，便于事后追查"
    assert got["caliber"] == ("full" if ledger >= 1_000_000 else "short")
    assert any("不一致" in line and "纠正" in line for line in got["said"]), got["said"]


def test_ledger_stuck_at_yesterday_is_corrected(tmp_path):
    """白天五档一次都没发布成功，台账还停在 345 → 封盘档采 346，不是把 345 再采一遍。"""
    got = _lock(tmp_path, 345, [347])
    assert got["period"] == 346
    assert any("纠正" in line for line in got["said"]), got["said"]


def test_rerun_after_midnight_still_collects_the_previous_day(tmp_path):
    """补跑跨过零点（00:30 跑「21:55(补跑)」）：档位属于昨天 → 采 346，不是 347。"""
    got = _lock(tmp_path, 346, [347], slot="21:55(补跑)", now=_at(12, 13, 0, 30))
    assert got["period"] == 346


def test_manual_run_before_the_slot_time_belongs_to_yesterday(tmp_path):
    """白天手动跑 slot=21:55（验证用）补的是昨天那一档 → 采 346。"""
    got = _lock(tmp_path, 346, [347], now=_at(12, 13, 4, 0))
    assert got["period"] == 346


def test_closing_slot_across_new_year():
    """12-31 的封盘档采 365；元旦凌晨补跑它，仍是 365（短期号数值上「变小」不是回退）。"""
    assert _period.calendar_period(_period.slot_day(_CLOSING, _at(12, 31, 22, 0)), 365) == 365
    late = _period.slot_day("21:55(补跑)", _at(1, 1, 0, 30, year=2027))
    assert (late.year, late.timetuple().tm_yday) == (2026, 365)
    assert _period.calendar_period(late, 2026365) == 2026365


def test_slot_day_follows_the_slot_clock_time():
    day = _period.slot_day
    assert day("12:00", _at(12, 13, 12, 0)).toordinal() == _at(12, 13, 12, 0).toordinal()   # 到点即今天
    assert day("12:00", _at(12, 13, 11, 59)).toordinal() == _at(12, 12, 11, 59).toordinal()  # 差 1 分钟算昨天
    assert day("verify", _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()     # 非档位名：今天
    assert day("", _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()
    assert day(None, _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()


def test_other_slots_still_follow_the_source(tmp_path):
    """其余档位不锁：20:35 档即便源站已经换期，也照常按源站当前期号走。"""
    for slot in ("12:00", "15:00", "18:00", "19:50", "20:35"):
        assert _period.PERIOD_LOCK_POLICY.get(slot, "allow_switch") == "allow_switch", slot
    ledger = tmp_path / "current_period_dahkg.json"
    ledger.write_text(json.dumps({"period": 346, "source": "dahkg"}), encoding="utf-8")
    got = _period.detect_period_safe("dahkg", ledger, log=lambda m: None, first_page_rows=[{"periods": 347}])
    assert got["period"] == 347


def test_plan_wires_the_policy_and_merge_treats_it_as_final():
    plan_src = inspect.getsource(runner.do_plan)
    assert "_period.lock_policy(slot)" in plan_src
    assert "lock_ledger=lock_ledger, slot=slot" in plan_src, "计划必须把档位名传给期号判定（封盘档按日历定一期）"
    merge_src = inspect.getsource(runner.do_merge_summary)
    assert '_slot_now == _slots_all[-1]' in merge_src, "末档 = HUB_SLOTS 的最后一个（封盘档）"
