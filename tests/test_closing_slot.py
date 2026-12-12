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
21:55 作为最后一档。源站第 1 页此时已经是新一期，所以这一档**锁定台账期号**
（PERIOD_LOCK_POLICY = keep_ledger，机制早就有、一直没用上），把当天那一期完整重采一遍。
其余五档照常按源站当前期号走。
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _period, runner  # noqa: E402

_CLOSING = "21:55"


def _hub_slots(name: str) -> tuple[str, ...]:
    text = (_REPO / ".github" / "workflows" / name).read_text(encoding="utf-8")
    return tuple(s for s in re.search(r'HUB_SLOTS:\s*"([^"]+)"', text).group(1).split() if s)


def test_only_the_closing_slot_locks_the_ledger():
    policy = _period.PERIOD_LOCK_POLICY
    assert set(policy) == set(_hub_slots("crawl.yml")) == set(_hub_slots("alarm.yml")), (
        "换期策略的键必须就是全部档位（以前键里还留着 20:15/20:50，早已不是档位）"
    )
    locked = sorted(k for k, v in policy.items() if v == "keep_ledger")
    assert locked == [_CLOSING], f"只有封盘档锁台账期号，实际锁的是 {locked}"
    assert _hub_slots("crawl.yml")[-1] == _CLOSING, "封盘档必须是最后一档（防线2 的末档判定取最后一个）"


def test_closing_slot_collects_the_day_s_period_not_the_new_one(tmp_path):
    """21:55：源站第 1 页已经是 348 期，台账还是 347 期 → 采 347 期（把尾巴补全），不换期。"""
    ledger = tmp_path / "current_period_dahkg.json"
    ledger.write_text(json.dumps({"period": 347, "source": "dahkg"}), encoding="utf-8")
    rows = [{"periods": 348}, {"periods": 348}]
    slot = _CLOSING
    lock = _period.PERIOD_LOCK_POLICY.get(slot, "allow_switch") == "keep_ledger"
    got = _period.detect_period_safe("dahkg", ledger, log=lambda m: None, first_page_rows=rows, lock_ledger=lock)
    assert got["period"] == 347, "封盘档必须采台账里当天那一期"
    assert "锁定档位" in got["evidence"]["reason"]


def test_rerun_of_the_closing_slot_still_locks_the_ledger(tmp_path):
    """gate 自愈补跑带后缀：「21:55(补跑)」也必须锁台账期号，否则补跑会换到新一期。"""
    assert _period.lock_policy("21:55(补跑)") == "keep_ledger"
    assert _period.lock_policy(" 21:55 ") == "keep_ledger"
    for slot in ("12:00(补跑)", "20:35(补跑)", "20:35", "", "verify", None):
        assert _period.lock_policy(slot) == "allow_switch", slot
    ledger = tmp_path / "current_period_dahkg.json"
    ledger.write_text(json.dumps({"period": 347, "source": "dahkg"}), encoding="utf-8")
    got = _period.detect_period_safe(
        "dahkg", ledger, log=lambda m: None, first_page_rows=[{"periods": 348}],
        lock_ledger=_period.lock_policy("21:55(补跑)") == "keep_ledger",
    )
    assert got["period"] == 347


def test_other_slots_still_follow_the_source(tmp_path):
    """其余档位不锁：20:35 档即便源站已经换期（补跑跨过 21:35），也照常按源站当前期号走。"""
    for slot in ("12:00", "15:00", "18:00", "19:50", "20:35"):
        assert _period.PERIOD_LOCK_POLICY.get(slot, "allow_switch") == "allow_switch", slot
    ledger = tmp_path / "current_period_dahkg.json"
    ledger.write_text(json.dumps({"period": 347, "source": "dahkg"}), encoding="utf-8")
    got = _period.detect_period_safe("dahkg", ledger, log=lambda m: None, first_page_rows=[{"periods": 348}])
    assert got["period"] == 348


def test_plan_wires_the_policy_and_merge_treats_it_as_final():
    import inspect

    plan_src = inspect.getsource(runner.do_plan)
    assert "_period.lock_policy(slot)" in plan_src
    assert "lock_ledger=lock_ledger" in plan_src
    merge_src = inspect.getsource(runner.do_merge_summary)
    assert '_slot_now == _slots_all[-1]' in merge_src, "末档 = HUB_SLOTS 的最后一个（封盘档）"
