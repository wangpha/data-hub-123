"""带档位的运行采哪一期：档位属于哪一天，就采那一天的那一期（_period.lock_policy）。

## 背景（2026-12-13）
期号 = 年内第几天，源站每晚换到下一期（六合彩 21:30 开奖之后）。当天最后一档是 20:35 ——
用户明确再往后的数据不需要（当天曾加过的 21:55 封盘档已撤）。

带档位的运行有三种时刻，源站已经不在（或随时可能不在）档位所属日的那一期上，必须锁定，
否则会采到别的期、还把台账写成错的：
  · 当天最后一档（HUB_SLOTS 的最后一个，任何时刻、含补跑）；
  · 21:30 之后：末档的补跑、夜里的兜底补跑、源站恢复后的补采；
  · 档位属于更早的一天：第二天上午补昨天的末档。
其余时刻（各档准点轮、换期前的补跑）照常按源站当前期号走 —— 当天首档的换期靠它完成。

## 采哪一期由日历决定
台账只是用来定口径（短期号 / 整期号）。台账被换期之后的补跑推到新一期、或白天各档一次都没发布
停在昨天那一期时，锁定的一方按「档位所属日历日」纠正，并明说不一致。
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

SLOTS = ("12:00", "15:00", "18:00", "19:50", "20:35")
BJ = timezone(timedelta(hours=8))


def _at(month: int, day: int, hour: int, minute: int = 0, year: int = 2026) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=BJ)


def _hub_slots(name: str) -> tuple[str, ...]:
    text = (_REPO / ".github" / "workflows" / name).read_text(encoding="utf-8")
    return tuple(s for s in re.search(r'HUB_SLOTS:\s*"([^"]+)"', text).group(1).split() if s)


@pytest.fixture(autouse=True)
def _slots_env(monkeypatch):
    monkeypatch.setenv("HUB_SLOTS", " ".join(SLOTS))


def _lock(tmp_path: Path, ledger_period: int, page: list[int], slot: str, now: datetime,
          source: str = "dahkg") -> dict:
    ledger = tmp_path / f"current_period_{source}.json"
    ledger.write_text(json.dumps({"period": ledger_period, "source": source}), encoding="utf-8")
    said: list[str] = []
    got = _period.detect_period_safe(
        source, ledger, log=said.append, first_page_rows=[{"periods": p} for p in page],
        lock_ledger=_period.lock_policy(slot, now) == "keep_ledger", slot=slot, now=now,
    )
    got["said"] = said
    return got


def test_five_slots_and_the_last_one_is_2035():
    assert _hub_slots("crawl.yml") == SLOTS
    assert _hub_slots("alarm.yml") == SLOTS, "两个 workflow 的档位表必须同源"
    assert "21:55" not in _hub_slots("crawl.yml"), "封盘档已撤：用户明确 20:35 之后的数据不需要"


def test_on_time_runs_of_the_first_four_slots_follow_the_source(tmp_path):
    """12:00 / 15:00 / 18:00 / 19:50 准点轮：档位属于今天、源站还在今天这一期上 → 按源站走。
    12:00 那一轮台账还是昨天那一期，换期就靠它完成。"""
    for slot in SLOTS[:-1]:
        hour, minute = (int(x) for x in slot.split(":"))
        now = _at(12, 13, hour, minute + 5)
        assert _period.lock_policy(slot, now) == "allow_switch", slot
    got = _lock(tmp_path, 346, [347], "12:00", _at(12, 13, 12, 5))
    assert got["period"] == 347 and "换期" in got["evidence"]["reason"], got


def test_last_slot_locks_even_on_its_on_time_run(tmp_path):
    """20:35 准点轮：之后没有档位，补跑可能落在换期之后 —— 任何时刻都采当天那一期。"""
    assert _period.lock_policy("20:35", _at(12, 13, 20, 36)) == "keep_ledger"
    assert _period.lock_policy(" 20:35 ", _at(12, 13, 20, 36)) == "keep_ledger", "手填带空格要先归一化"
    got = _lock(tmp_path, 347, [347], "20:35", _at(12, 13, 20, 36))
    assert got["period"] == 347, "末档必须采当天那一期"
    assert "锁定档位" in got["evidence"]["reason"]
    assert any("与日历一致" in line for line in got["said"]), got["said"]
    assert not any("纠正" in line for line in got["said"]), "台账正常时不该出现纠正"


def test_ledger_stuck_at_yesterday_is_corrected_on_the_last_slot(tmp_path):
    """白天四档一次都没发布成功，台账还停在 346 → 20:35 采 347，不是把 346 再采一遍。"""
    got = _lock(tmp_path, 346, [347], "20:35", _at(12, 13, 20, 36))
    assert got["period"] == 347
    assert any("纠正" in line for line in got["said"]), got["said"]


@pytest.mark.parametrize("hour,minute", [(20, 56), (21, 26), (22, 41), (23, 40)])
def test_rerun_of_the_last_slot_after_the_switch_collects_the_day(tmp_path, hour, minute):
    """夜里的兜底补跑 / Job14 的补跑：源站已经在下一期上，仍然采当天那一期。"""
    slot = "20:35(补跑)"
    assert _period.lock_policy(slot, _at(12, 13, hour, minute)) == "keep_ledger"
    got = _lock(tmp_path, 347, [348], slot, _at(12, 13, hour, minute))
    assert got["period"] == 347, (hour, minute)


@pytest.mark.parametrize("ledger,source", [
    (348, "dahkg"),          # 台账被 21:30 之后的补跑推到了新一期
    (2026348, "aocai"),      # 整期号口径同理
])
def test_ledger_pushed_to_the_new_period_is_corrected(tmp_path, ledger, source):
    """台账已经是 348 → 仍然采 347（档位所属日那一期），并明说不一致。"""
    got = _lock(tmp_path, ledger, [348], "20:35(补跑)", _at(12, 13, 22, 41), source=source)
    assert got["period"] == (2026347 if ledger >= 1_000_000 else 347)
    assert got["evidence"]["ledger"] == ledger, "证据里保留台账原值，便于事后追查"
    assert got["caliber"] == ("full" if ledger >= 1_000_000 else "short")
    assert any("不一致" in line and "纠正" in line for line in got["said"]), got["said"]


def test_any_slot_locks_once_the_source_may_have_switched(tmp_path):
    """21:30 之后触发的任何带档位的运行（哪怕是 18:00 的补跑）都不能跟着源站走到下一期。"""
    for slot in ("12:00(补跑)", "18:00", "19:50(补跑)"):
        assert _period.lock_policy(slot, _at(12, 13, 21, 30)) == "keep_ledger", slot
        assert _period.lock_policy(slot, _at(12, 13, 21, 29)) == "allow_switch", slot
    got = _lock(tmp_path, 348, [348], "18:00(补跑)", _at(12, 13, 21, 35))
    assert got["period"] == 347


def test_rerun_after_midnight_still_collects_the_previous_day(tmp_path):
    """补跑跨过零点（00:30 跑「20:35(补跑)」）：档位属于昨天 → 采 347，不是 348。"""
    got = _lock(tmp_path, 348, [348], "20:35(补跑)", _at(12, 14, 0, 30))
    assert got["period"] == 347


def test_manual_run_before_the_slot_time_belongs_to_yesterday(tmp_path):
    """第二天上午手动跑 slot=20:35（补昨天的末档）→ 采 347（档位所属日那一期），不是源站当前的 348。"""
    assert _period.lock_policy("20:35", _at(12, 14, 11, 5)) == "keep_ledger"
    got = _lock(tmp_path, 348, [348], "20:35", _at(12, 14, 11, 5))
    assert got["period"] == 347


def test_across_new_year():
    """12-31 的末档采 365；元旦凌晨补跑它，仍是 365（短期号数值上「变小」不是回退）。"""
    assert _period.calendar_period(_period.slot_day("20:35", _at(12, 31, 20, 36)), 365) == 365
    late = _period.slot_day("20:35(补跑)", _at(1, 1, 0, 30, year=2027))
    assert (late.year, late.timetuple().tm_yday) == (2026, 365)
    assert _period.calendar_period(late, 2026365) == 2026365


def test_slot_day_follows_the_slot_clock_time():
    day = _period.slot_day
    assert day("12:00", _at(12, 13, 12, 0)).toordinal() == _at(12, 13, 12, 0).toordinal()   # 到点即今天
    assert day("12:00", _at(12, 13, 11, 59)).toordinal() == _at(12, 12, 11, 59).toordinal()  # 差 1 分钟算昨天
    assert day("verify", _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()     # 非档位名：今天
    assert day("", _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()
    assert day(None, _at(12, 13, 3, 0)).toordinal() == _at(12, 13, 3, 0).toordinal()


@pytest.mark.parametrize("slot", ["", None, "manual", "verify", "same-slot-running", "busy", "abc"])
def test_runs_without_a_slot_name_follow_the_source(slot):
    """不带档位 / 非档位名：永远按源站走（手动验证、闹钟自测都靠它）。"""
    assert _period.lock_policy(slot, _at(12, 13, 23, 0)) == "allow_switch", slot


def test_without_the_slot_table_only_the_clock_rules_apply(monkeypatch, tmp_path):
    """HUB_SLOTS 没设（本地 / 测试）：不知道哪个是末档，21:30 之后照样锁 —— 换期之后的口子不依赖档位表。"""
    monkeypatch.delenv("HUB_SLOTS")
    assert _period.lock_policy("20:35", _at(12, 13, 20, 36)) == "allow_switch"
    assert _period.lock_policy("20:35", _at(12, 13, 21, 30)) == "keep_ledger"


def test_plan_wires_the_policy_and_merge_treats_the_last_two_slots_as_final():
    plan_src = inspect.getsource(runner.do_plan)
    assert "_period.lock_policy(slot)" in plan_src
    assert "lock_ledger=lock_ledger, slot=slot" in plan_src, "计划必须把档位名传给期号判定（按档位所属日定一期）"
    merge_src = inspect.getsource(runner.do_merge_summary)
    assert "final_slot=_is_final_slot" in merge_src
    # 最后两档（19:50、20:35）没有可交的下一档：19:50 必须补齐全部遗留、自己不许失败；20:35 是末档
    assert "_idx >= len(_slots_all) - 2" in merge_src
