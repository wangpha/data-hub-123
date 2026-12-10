"""锁住「源站给旧帖追加图片必须重抓」与「plan 不得谎报片数够用」。

## 根因一：detail_needs_refresh 只判「从无到有」，不判数量变化

run 48295426399（19:50 档 tuku 帖 43148115）：

    源站详情 `pictureList` = **4** 个（API 直查 `/unite49/h5/article/detail` 确认）
    `process_detail` 能正确产出 4 张
    但产物只有 **1** 张 → 防线2 判「声明 4 / 实际 1，delta -3」→ 整轮失败

缺的 3 张都是 12-09 20:07 上传，而帖子的 `createTime` 是 12-08 21:42
—— 源站给**旧帖追加了图片**。正文长度和指纹都没变，所以
`listDescLen` / `listDescHash` 判据全部通过，只有图片数量变了。

原判据：
    if not cached.get("images") and (item.get("pictureList") or item.get("pictureId")):
        return True
缓存有 1 张、源站 4 张 → 不重抓 → **永久缺 3 张**。

## 根因二：plan 谎报「片数够用」

run 48248244577（15:00 档）原文：

    [plan] 片数够用：全片预估 460.5 分钟 ÷ 14 片 = 每片 32.9 分钟（预算 22.5 分钟）

32.9 > 22.5 却写「够用」。走到该分支是因为 `_need` 被
`_cap = min(_cap, _matrix_shard_cap)` 压住（SHARD_MAP 给 14 片到顶），
**不是因为够用**。分片按 22.5 分钟预算跑 32.9 分钟的活 → 截断：

    「1 批因时间预算不足未处理，已把 582 张图标为 not_processed」
    859 张图状态 `<empty>`、430 张无缓存、fullText 还原 6240/6670

18:00 档两个分片直接 SIGTERM。

同一份数据在 20:40 档跑完了（1306 帖 / 16842 图 / 分片最慢 11.4 分），
差别在缓存命中率 —— 20:40 是第五档缓存已积累，15:00 是第二档。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))


def _find_workspace_src() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "scraper.py").is_file():
            return parent
    return Path(__file__).resolve().parents[1]


_WORKSPACE_SRC = _find_workspace_src()
if (_WORKSPACE_SRC / "core" / "scraper.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/scraper.py 源码", allow_module_level=True)

from core import scraper  # noqa: E402


def _mk(cached_n: int, list_n: int):
    """构造「标题/长度/指纹全一致，只有图片数量不同」的缓存与列表行。"""
    desc = "x" * 509
    h = scraper._desc_hash(desc)
    cached = {
        "images": [{"url": f"u{i}"} for i in range(cached_n)],
        "updateTime": 1,
        "listTitle": "t",
        "listDescLen": len(desc),
        "listDescHash": h,
        "text": "正文",
    }
    item = {
        "title": "t",
        "description": desc,
        "updateTime": 1,
        "pictureList": [{"imageUrl": f"u{i}"} for i in range(list_n)],
    }
    return item, cached


def test_appended_images_must_trigger_refresh():
    """源站给旧帖追加图片（缓存 1 张 → 列表 4 张）必须重抓。

    实测帖 43148115：源站 12-09 20:07 给 12-08 21:42 的旧帖追加了 3 张图，
    正文长度/指纹都没变，只有图片数量变了 → 原判据漏掉 → 永久缺 3 张。
    """
    item, cached = _mk(1, 4)
    assert scraper.detail_needs_refresh(item, cached), (
        "缓存 1 张、源站 4 张必须重抓 —— 源站给旧帖追加了图片。"
        "原判据只判「从无到有」，漏掉数量变化 → 永久缺 3 张（实测帖 43148115）。"
    )


@pytest.mark.parametrize(
    "cached_n,list_n,expect",
    [
        (1, 4, True),    # 追加图片 → 重抓
        (4, 3, True),    # 删除图片 → 重抓
        (0, 4, True),    # 从无到有 → 重抓
        (4, 4, False),   # 数量不变 → 不重抓（关键：否则每轮全量重抓详情）
        (0, 0, False),   # 两边都没有 → 不重抓
        (4, 0, False),   # 列表行无 pictureList → 不能当 0 用，不重抓
    ],
)
def test_refresh_matrix(cached_n, list_n, expect):
    """图片数量变化的完整判据矩阵。

    ⚠ (4,4) 必须 False —— 否则每轮都重抓全部详情，把缓存变成无用。
    ⚠ (4,0) 必须 False —— 有些源列表行没有 pictureList 字段，
      不能把「字段缺失」当成「源站删光了图」。
    """
    item, cached = _mk(cached_n, list_n)
    got = scraper.detail_needs_refresh(item, cached)
    assert got == expect, (
        f"缓存 {cached_n} 张 / 列表 {list_n} 张 → 期望 refresh={expect}，实际 {got}"
    )


def test_plan_must_not_report_enough_when_over_budget():
    """plan 不得在「每片预估 > 预算」时谎报「片数够用」。

    实测 15:00 档原文：
        [plan] 片数够用：全片预估 460.5 分钟 ÷ 14 片 = 每片 32.9 分钟（预算 22.5 分钟）
    32.9 > 22.5 却写「够用」→ 分片截断 582 张图、859 张状态 `<empty>`。
    """
    path = _REPO / "cloud" / "runner.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/runner.py")
    src = path.read_text(encoding="utf-8")

    assert "片数不足" in src, (
        "plan 必须在每片预估超过预算时如实报「片数不足」—— "
        "实测 15:00 档每片 32.9 分 > 预算 22.5 分却写「够用」，"
        "导致 582 张图被截断、859 张状态 `<empty>`。"
    )
    assert "超过** 预算" in src or "超过预算" in src, (
        "必须明确写出「超过预算」，让下游知道容量不够"
    )


def test_plan_uses_measured_hit_rate_when_pool_unavailable():
    """plan 拿不到缓存池时必须退回上轮**实测**命中率，不能当 0%。

    实测 prepare job 只恢复 state、不恢复 OCR 缓存 →
    `_pool_size` 恒为 0 → 估算命中率 0% → 每张图按 100% 新识别算成本
    → 全片预估 460.5 分钟（虚高）→ 容量误判。
    """
    path = _REPO / "cloud" / "runner.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/runner.py")
    src = path.read_text(encoding="utf-8")

    assert "上轮实测命中率" in src, (
        "plan 必须在缓存池数不到时退回 hitrate_<源>.json 的实测命中率，"
        "而不是直接当 0%（实测 15:00 档因 0% 估算导致容量误判）"
    )
    assert 'f"hitrate_{source}.json"' in src, (
        "必须读 hitrate_<源>.json —— 那是 merge 落盘的实测命中率"
    )
