"""锁住「预算公式自我抵消」与「实测每图成本必须被用上」。

## 缺陷（2026-12-11 实测，run 48790975642）

`cloud/budget.py::estimate_effective_seconds` 的公式：

    miss_cost = (e2e - hist × hcost) / (1 - hist)
    hit_rate  = min(1.0, min(raw_rate, hist))
    effective = miss_cost × (1 - hit_rate) + hcost × hit_rate

当 `raw_rate >= hist`（缓存池比本片图多，常态）时 `hit_rate == hist`，代入：

    effective = [(e2e - hist×hcost)/(1-hist)] × (1-hist) + hcost×hist
              = e2e - hist×hcost + hcost×hist
              = e2e                      ← **恒等于 e2e，hist 完全抵消**

实测验证（`AMD EPYC 7763`，e2e=1.040）：

    hist=0.35 → effective=1.0400
    hist=0.50 → effective=1.0400
    hist=0.71 → effective=1.0400
    hist=0.90 → effective=1.0400

也就是说：**传什么命中率都没用，容量估算永远按「历史平均 E2E」算。**

## 后果（run 48790975642 分片 dahkg#6）

    [shard] 本片 3045 图 … 按上一轮实测命中率 71% 估算，有效 1.040 秒/次，
            预计 52.8 分钟（分片上限 30.0）
    [shard] ⏱ 分片容量内只能处理 51 帖

而实际这一档 OCR **全部命中缓存**（`新识别 0`，615/533/300 张全命中），
3045 图只跑 4.5 分钟 = **0.089 秒/图**。估算高估 **6.7 倍**。

→ 容量被低估 6.7 倍 → 136 帖写进 unfinished 交 merge
→ merge 强制 `NO_IMAGES=true`（只汇总不采集）→ 这 136 帖的图全 `<empty>`
→ 防线2 判失败 → 整档 failure（20:40 档 run 48784529254 实测 464 张图）

## 修法

1. 分片额外上报**实测**每图成本 `ocrEffectiveSecMeasured`
   = 本片总耗时 ÷ 本片图数
2. merge 取各片中位落盘 `state/effective_<源>.json`
3. plan 读它并写进 plan json（`measuredEffectiveSec`）传给分片
4. 分片**优先用实测值**替代公式估算（带 0.02~3.0 秒/图 护栏）
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))


def _load_budget():
    path = _REPO / "cloud" / "budget.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/budget.py")
    spec = importlib.util.spec_from_file_location("_budget_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_formula_self_cancels_when_pool_is_large():
    """文档化缺陷：raw_rate >= hist 时 effective 恒等于 e2e。

    这不是「希望它如此」，而是**锁住当前已知行为**，防止有人误以为
    命中率参数在起作用。真正的修法是用实测值（见下面三个测试）。
    """
    b = _load_budget()
    cpu = "AMD EPYC 7763"
    e2e = b.RUNNER_CPU_E2E_SECONDS[cpu]
    for hist in (0.35, 0.50, 0.71, 0.90):
        r = b.estimate_effective_seconds(cpu, 999_999, 1000, hit_rate_history=hist)
        assert abs(r["effective"] - e2e) < 0.002, (
            f"hist={hist} 时 effective={r['effective']} 应恒等于 e2e={e2e}"
            f"（公式自我抵消，命中率参数无效）—— 若此断言失败，说明公式被改过，"
            f"必须重新评估容量估算是否可靠"
        )


def test_shard_reports_measured_effective_seconds():
    """分片必须上报实测每图成本 `ocrEffectiveSecMeasured`。

    公式估算与实测差 6.7 倍（估 0.593 vs 实测 0.089 秒/图），
    所以必须另外上报实测值，供下一轮直接用。
    """
    path = _REPO / "cloud" / "runner.py"
    src = path.read_text(encoding="utf-8")
    assert '"ocrEffectiveSecMeasured"' in src, (
        "分片 json 必须含 `ocrEffectiveSecMeasured`（本片总耗时 ÷ 本片图数）—— "
        "公式估算在 raw_rate>=hist 时恒等于 e2e，命中率参数被抵消，"
        "实测差 6.7 倍导致大量截断"
    )


def test_merge_persists_measured_effective_seconds():
    """merge 必须把实测每图成本落盘 `effective_<源>.json` 并进 publish 白名单。"""
    runner = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert 'f"effective_{source}.json"' in runner, (
        "merge 必须落盘 effective_<源>.json（实测每图成本中位），供下一轮分片预算用"
    )
    yml = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    assert '"effective_$S.json"' in yml, (
        "publish 的 state 白名单必须含 effective_$S.json —— "
        "否则和 hitrate 一样提交不进数据仓，下一轮读不到"
    )


def test_shard_prefers_measured_effective_seconds():
    """分片必须**优先用实测每图成本**，而不是公式估算。

    护栏：实测值须在 0.02~3.0 秒/图之间（0.02=全命中量级，3.0=极慢机器上限），
    超范围视为异常数据不用 —— 避免脏数据把容量算成无限。
    """
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert "measuredEffectiveSec" in src, (
        "plan 必须把实测每图成本写进 plan json（measuredEffectiveSec）传给分片"
    )
    assert 'budget_est["effective"] = _eff_measured' in src, (
        "分片必须用实测值**覆盖** budget_est['effective']（公式估算会自我抵消）"
    )
    assert "0.02 <= _eff_measured <= 3.0" in src, (
        "实测值必须有合理区间护栏 0.02~3.0 秒/图，避免脏数据把容量算成无限"
    )


def test_measured_value_requires_large_sample():
    """实测每图成本必须带样本量护栏（≥500 图/片）。

    ## 为什么（run 48795605730 实测教训）

    验证轮每片只有 **40 图**，实测出 1.108 秒/图（区间 0.574~2.350，差 4 倍）。
    若拿它算 3045 图 = **56.2 分钟** → 又会截断 → 又走
    「截断 → merge 补抓 → 图 `<empty>` → 整档 failure」的死循环。

    **小样本的实测值比公式估算更不可靠**，所以必须按样本量过滤。
    """
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert '"ocrEffectiveSampleImages"' in src, (
        "分片必须上报实测样本量 `ocrEffectiveSampleImages` —— "
        "否则 merge 无法判断实测值是否可信（40 图的样本会算出 56 分钟）"
    )
    assert "_eff_n >= 500" in src, (
        "merge 必须只采信 ≥500 图/片 的实测样本 —— "
        "小样本噪声可达 4 倍，比公式估算更不可靠"
    )
    assert "本轮无足够大的实测样本" in src, (
        "样本不足时必须如实记录，不能静默跳过（否则下一轮不知道为什么退回公式）"
    )
