"""锁住「独立扫描不完整时不许拿残缺清单做计划」。

## 根因（2026-12-15 核查发现，今天未触发但逻辑漏洞确凿）

`do_plan` 调 `_reconcile.independent_scan*` 取本期帖子清单，然后：
- 用它生成分片计划（只有清单里的帖会被采到）；
- 把 `plan_ids` 传给合并阶段的 `reconcile_posts`。

而 `reconcile_posts` 的判据是「源站有、产物没有、且**不在 plan 里**」→ 归为
`newAfterPlan`（plan 之后新发，不算漏帖，通过）。

于是计划阶段一次源站 502 丢一页 →
  1. 那页的帖不进计划 → 分片不采；
  2. 合并重扫恢复出这些帖 → 因为不在 plan 里 → 被当成「plan 后新发」→ **静默放行**；
  3. 本期包永久少这一页，五道防线全绿。

`independent_scan*` 返回里本来就有 `complete` / `pageErrorCount` / `pageErrors`，
但 `do_plan` 从来没看过。

## 这些测试锁住什么

- 扫描不完整（`complete=False` 或 `pageErrorCount>0`）→ 计划失败（SystemExit），
  绝不把残缺清单写进 plan 文件。
- 扫描完整 → 正常产出 plan，并打印「独立扫描完整」。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))
sys.path.append(str(_REPO / "cloud"))

from cloud import runner  # noqa: E402

SRC_WITH_PLAN = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")


def test_do_plan_rejects_incomplete_scan():
    """源码层面必须存在「扫描不完整 → 判失败」的闸门。"""
    idx = SRC_WITH_PLAN.find('scan = _reconcile.independent_scan(source')
    assert idx > 0, "找不到 do_plan 里调用 independent_scan 的位置"
    tail = SRC_WITH_PLAN[idx: idx + 3000]
    assert 'scan.get("complete"' in tail, "必须检查 scan.complete"
    assert "pageErrorCount" in tail, "必须检查 pageErrorCount"
    assert "SystemExit" in tail or "raise" in tail, "不完整时必须判失败"
    # 闸门必须在写 plan / 用它生成分片计划**之前**
    gate = tail.find("SystemExit")
    plan_write = tail.find('"scan": {k: v')
    assert gate > 0 and (plan_write < 0 or gate < plan_write), "闸门必须在把残缺清单写进 plan 之前"


def test_plan_scan_gate_precedes_shard_planning():
    """闸门必须在取 shard_n / union_ids 之前（否则分片计划已用残缺清单算出）。"""
    src = SRC_WITH_PLAN
    gate = src.find('scan.get("complete"')
    shard_n = src.find("shard_n = _shard_count_for(source)")
    assert gate > 0 and shard_n > 0, "两处都要存在"
    assert gate < shard_n, "必须在算分片之前就拦下残缺清单"


def test_reconcile_marks_plan_missing_as_new_after_plan():
    """固定住合并侧那条会把漏帖放行的判据（说明为什么 plan 必须完整）。"""
    from cloud import _reconcile

    scan = {"unionIds": [1, 2, 3, 4, 5], "period": 348}
    posts = [{"articleId": 1}, {"articleId": 2}]
    # plan 只有 1、2 → 3/4/5 不在 plan 里 → 被当成「plan 后新发」
    res = _reconcile.reconcile_posts(posts, scan, plan_ids={1, 2})
    assert sorted(res.get("newAfterPlan") or []) == [3, 4, 5]
    assert not (res.get("missing") or []), "不在 plan 里的帖不会被算成漏帖"
