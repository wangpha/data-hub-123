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


def test_append_images_detected_via_update_time():
    """源站给旧帖追加图片必须重抓 —— 判据是 `updateTime` 变化。

    ## 为什么不是「图片数量」判据（2026-12-11 实测更正）

    2026-12-10 我加过「缓存图片数 != 列表行 pictureList 数 → 重抓」。
    **实测三源列表行都没有 `pictureList`**：

        dahkg 列表行：browsePoint/content/createTime/headImg/img/imgTotal/...
                      → 有 imgTotal，无 pictureList
        tuku  列表行：articleId/clickCount/.../headPic/title/updateTime/...
                      → 只有 headPic（用户头像），无 pictureList

    `pictureList` 只存在于**详情接口**，而 `detail_needs_refresh` 的 `item`
    是列表行 → 那个判据恒不触发，是死代码（已删）。

    ## 真正的判据

    源站改帖（含追加图片）会改 `updateTime`，本函数开头第一判据就是它：

        if as_int(cached.get("updateTime")) != as_int(item.get("updateTime")):
            return True

    实测 19:50 档 tuku 帖 43157645：
        产物 updateTime 1796823824003（采集时的版本）
        源站 updateTime 1796904448722（20:07 追加 3 张图之后）
        两者不等 → 判重抓 ✅
    """
    desc = "x" * 509
    cached = {
        "images": [{"url": "a"}],
        "updateTime": 1796823824003,
        "listTitle": "t",
        "listDescLen": len(desc),
        "listDescHash": scraper._desc_hash(desc),
        "text": "正文",
    }
    item = {
        "title": "t",
        "description": desc,
        # 源站追加图片后 updateTime 变了
        "updateTime": 1796904448722,
    }
    assert scraper.detail_needs_refresh(item, cached), (
        "源站追加图片后 updateTime 变化 → 必须重抓。"
        "实测 19:50 档帖 43157645：产物 1796823824003 vs 源站 1796904448722。"
    )


def test_no_picturelist_dead_code():
    """`detail_needs_refresh` 不得再有「列表行 pictureList 数量」判据。

    实测三源列表行都没有 pictureList（dahkg 有 imgTotal，tuku 只有 headPic），
    该判据恒不触发 —— 留着就是死代码。

    ⚠ 只查**代码行**，不查注释（注释里要解释为什么删，含同名字符串）。
    """
    import re

    src = Path(scraper.__file__).read_text(encoding="utf-8")
    # 去掉注释后再找
    code = "\n".join(
        line.split("#")[0] for line in src.splitlines()
    )
    assert "_list_img_n" not in code, (
        "不得有 `_list_img_n`（列表行 pictureList 数量）判据 —— "
        "实测三源列表行都没有该字段，判据恒不触发，是死代码。"
        "源站改帖靠 updateTime 判据覆盖（实测帖 43157645 已验证）。"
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


def test_publish_commits_hitrate_to_data_repo():
    """publish 必须把 hitrate_<源>.json 提交进数据仓，否则 plan 永远读不到。

    ## 根因（2026-12-10 实测）

    merge 每次都写 hitrate（日志：「已落盘实测命中率 hitrate_dahkg.json：35%」），
    但 publish 的 state 白名单**漏了它**：

        for pat in "user_shard_$S.json" "snapshot_$S"_*.json "hashsnapshot_$S"_*.json \
                   "imagecost_$S.json" "pending_$S.json" "current_period_$S.json"; do

    数据仓 state 目录实查（`gh api repos/wangpha/data-hub-123-store/contents/state`）：
        有 user_shard_aocai/dahkg/tuku.json
        **无任何 hitrate_*.json**

    → plan 阶段读不到 → 估算命中率恒为 0% → 每张图按 100% 新识别算成本
    → 全片预估 460.5 分钟（虚高）→ 容量误判 → 15:00 档截断 582 张图。

    而 plan job **不 restore actions/cache**（只检出数据仓），
    所以 hitrate 只能靠 publish 提交进数据仓这一条路。
    """
    path = _REPO / ".github" / "workflows" / "crawl.yml"
    if not path.is_file():
        pytest.skip("找不到 crawl.yml")
    src = path.read_text(encoding="utf-8")

    assert '"hitrate_$S.json"' in src, (
        "publish 的 state 白名单必须包含 hitrate_$S.json —— "
        "实测数据仓 state 里没有任何 hitrate_*.json，"
        "导致 plan 永远读不到实测命中率、容量估算恒按 0%。"
    )


def test_plan_logs_when_hitrate_missing():
    """plan 读不到实测命中率时必须明说，不能静默当 0%。

    静默 0% 会让容量被高估而不留痕迹 —— 实测 15:00 档就是这么炸的。
    """
    path = _REPO / "cloud" / "runner.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/runner.py")
    src = path.read_text(encoding="utf-8")

    assert "无实测命中率" in src, (
        "plan 读不到 hitrate 时必须如实记录「无实测命中率」，"
        "不能静默按 0% 估算 —— 那会让容量虚高且无迹可循"
    )
