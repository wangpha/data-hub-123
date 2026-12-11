"""锁住「批次硬上限不得误杀冷图」与「防线2 不得重复计数」。

## 背景：同一类错误第三次出现（2026-12-09）

本轮排查中，**三次**把热缓存数据当成真实耗时：

| 位置 | 错误依据 | 实测冷图 |
|---|---|---|
| `download_image` timeout | 「单张 0.2~1.25s」→ 15s | max **44.69s** |
| 批次硬上限公式 | 「单图最坏 20s」→ `n*20/w*1.5` | 每张给 30s < 44.69s |
| `_IMAGE_DOWNLOAD_MAX` | 「正常 1~3 秒，60 秒足够」 | 三源并发抢带宽时被撞 |

同一批 URL 反复拉会命中 Cloudflare 边缘缓存，实测对照：
    并发1  中位 0.97s（冷，回源）
    并发12 中位 0.07s（热，边缘命中）→ 快 14 倍

## 实测证据

### ① 批次硬上限误杀（run 48146356012 三源并发）

从 CI 日志反推公式实际给每张的预算（`20 × 1.5 = 30`）：

    shard3   21张 12并发 硬上限  52s → 每张 29.7s
    shard3  116张 12并发 硬上限 290s → 每张 30.0s
    shard9   18张 12并发 硬上限  45s → 每张 30.0s
    shard12  63张 12并发 硬上限 158s → 每张 30.1s

而实测冷图单张最坏 **44.69s**（探针 run 48140261542，336 并发）。
30s < 44.69s → 正常慢图被硬上限判死。

实证：5 张 1.1~2.4MB 的**正常大图**（本地实测 1.6~2.3s 就能下完）
被 `abandoned: hard cap reached` 判死 → 防线2 报「能下到却没下」→ exit 40。

### ② 防线2 重复计数（同一个 run）

    真实漏图 **5 张**（唯一 URL 5 个）
    逐帖累加 `retryable_total += _reply_bad_total` → 5（按记录数）
    probe 循环 `retryable_total += 1` → 又加 4（按唯一 URL）
    → 9

日志写「能下到却没下 9」，比真实多 4。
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

#: 探针 run 48140261542 实测：336 并发、135 张冷图，单张最坏耗时。
MEASURED_COLD_IMAGE_MAX_SECONDS = 44.69


def test_batch_hard_cap_fits_measured_cold_images():
    """批次硬上限给每张的预算必须 ≥ 实测冷图最坏耗时。

    公式 `n * X / workers * 1.5` 里 X=20 → 每张实际只有 30s，
    小于实测 44.69s → 正常慢图被 `abandoned: hard cap reached` 误杀。
    """
    src = Path(scraper.__file__).read_text(encoding="utf-8")
    # 三处公式（主下载 / 重试轮 / 镜像轮）都必须用 45
    assert "* 20.0 / max(1, workers) * 1.5" not in src, (
        "批次硬上限公式不得用 `* 20.0` —— 每张只给 30s，"
        f"小于实测冷图最坏 {MEASURED_COLD_IMAGE_MAX_SECONDS}s。"
        "run 48146356012 实测：5 张正常大图被 abandoned 判死 → 防线2 不通过。"
    )
    for token in (
        "len(_to_download) * 45.0 / max(1, workers) * 1.5",
        "len(_remaining) * 45.0 / max(1, retry_workers) * 1.5",
        "len(_mirror_jobs) * 45.0 / max(1, workers) * 1.5",
    ):
        assert token in src, (
            f"缺少 `{token}` —— 主下载/重试/镜像三处公式都必须按实测冷图"
            f"上界 {MEASURED_COLD_IMAGE_MAX_SECONDS}s 给预算，不能只改一处。"
        )


def test_batch_cap_per_image_budget_is_enough():
    """按公式算出的每张预算必须 ≥ 实测冷图上界。"""
    src = Path(scraper.__file__).read_text(encoding="utf-8")
    import re

    for m in re.finditer(r"len\(\w+\) \* (\d+(?:\.\d+)?) / max\(1, \w+\) \* (\d+(?:\.\d+)?)", src):
        per_image = float(m.group(1)) * float(m.group(2))
        assert per_image >= MEASURED_COLD_IMAGE_MAX_SECONDS, (
            f"公式给每张 {per_image}s < 实测冷图最坏 {MEASURED_COLD_IMAGE_MAX_SECONDS}s"
        )


def test_defense2_does_not_double_count_retryable(monkeypatch):
    """防线2 有 probe 时 retryable_total 必须从 0 重算。

    实测 run 48146356012：真实漏图 5 张，逐帖累加 5 + probe 又加 4 = 9。
    """
    path = _REPO / "cloud" / "_reconcile.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/_reconcile.py")
    src = path.read_text(encoding="utf-8")

    # probe 循环前必须有清零（2026-12-12 循环改成同时取分片记录的错误原因，写法跟着变）
    import re

    assert re.search(r"retryable_total = 0\s*\n\s*for _u, _info in probe\.items\(\):", src), (
        "probe 循环前必须 `retryable_total = 0` —— "
        "收集阶段已逐帖累加过（按记录数），probe 又按唯一 URL 加一遍，"
        "同一张图被计两次。实测 5 张漏图被报成 9 张。"
    )
    # 行为上的锁：3 帖各 1 张坏图（收集阶段逐帖累加 3），求证判 2 张我方漏图 + 1 张源站已删
    # → retryable 必须是 2，不能是 3 + 2 = 5。
    from cloud import _reconcile as rec

    kinds = {"https://x/1.png": "recoverable", "https://x/2.png": "recoverable", "https://x/3.png": "absent"}
    posts = [
        {"articleId": i, "text": "正文", "replies": [],
         "images": [{"url": f"https://x/{i}.png", "downloadStatus": "error"}]}
        for i in (1, 2, 3)
    ]
    monkeypatch.setattr(
        rec, "probe_image_urls",
        lambda urls, log=None, **kw: {u: {"kind": kinds[u]} for u in urls},
    )
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=True)
    assert r["retryableImages"] == 2, f"retryable 被重复计数：{r['retryableImages']}（应为 2）"
    assert r["unrecoverableImages"] == 1


def test_drip_timeout_must_be_retryable():
    """「服务端滴流」必须与 `abandoned: hard cap reached` 同档（可重试）。

    两者语义完全等价 —— 都是「我方等超时没下完」，不是 404 也不是我方漏抓。
    但白名单原来只有 "abandoned"，没有「滴流」/「仍未完成」。

    实测 run 48152864705 分片 dahkg#9：帖 1564486 的 4 张回复图
    全部 error「下载超过 60 秒仍未完成（服务端滴流）」，
    分片日志里**没有探针、没有重试轮、没有镜像轮替** —— 一次都没重试。
    而这 4 张本地实测 1.75~1.94s 就能下完（1.5~1.7MB），源站完全正常
    → 防线2 判「能下到却没下 4」→ 整轮 exit 40。
    """
    assert scraper._transient_image_error("下载超过 60 秒仍未完成（服务端滴流）"), (
        "「服务端滴流」必须可重试 —— 它与 `abandoned: hard cap reached` 语义等价，"
        "都是「我方等超时」。判 False 会让正常图一次重试机会都没有直接判死。"
    )
    assert scraper._transient_image_error("abandoned: hard cap reached"), (
        "`abandoned: hard cap reached` 必须可重试（2026-12-07 已修，不能回退）"
    )
    # 数字变了也要能识别（_IMAGE_DOWNLOAD_MAX 可调）
    assert scraper._transient_image_error("下载超过 120 秒仍未完成（服务端滴流）"), (
        "不能靠数字 60 匹配 —— _IMAGE_DOWNLOAD_MAX 可调，要匹配「滴流」/「仍未完成」"
    )


def test_genuine_failures_stay_non_retryable():
    """真不该重试的必须保持不可重试（不能为了修漏而放宽判定）。"""
    for err in (
        "HTTP 404",
        "HTTP 429（源站限流，已停止重试）",
        "图片内容为空",
        "图片不完整或不是可识别的图片",
        "不是图片: text/html",
    ):
        assert not scraper._transient_image_error(err), (
            f"{err!r} 不该重试：限流重试会加剧限流，404/坏图重试是白等。"
        )


def test_every_ci_download_call_passes_cache_dir():
    """CI 走的每个 `download_images` 调用都必须传 cache_dir / target_period。

    `download_images` 里的索引命中判定是 `if cache_dir is not None` ——
    不传就整段跳过，URL→sha 索引存在也用不上，每轮全部重新下载 + 重新识别。

    实测（run 48157285104 三源并发）：
        tuku 合并日志「另有 **0** 张命中 OCR 缓存索引主动跳过下载」
        dahkg 1722 张 / aocai 1327 张
        而 tuku 的 url-index.json **有 3203 条**（merge 日志实读）

    根因：`MODULE_OF["tuku"] = "core.scraper"`，走 `scraper.process_media`，
    它原来调 `download_images` 不传这两个参数；`forum.process_media`（dahkg/aocai）
    一直传了，所以只有 tuku 漏。

    ⚠ 只管 CI 五档链路：`core/backfill.py` 与 `core/history.py` 的调用不在
    五档路径上（CI 只用 `backfill.fallback_date`），不改。
    """
    import re

    src = Path(scraper.__file__).read_text(encoding="utf-8")
    calls = re.findall(r"download_images\((.{0,400}?)\)\n", src, re.S)
    assert calls, "没找到 download_images 调用，测试失效"
    missing = [c.strip().replace("\n", " ")[:80] for c in calls if "cache_dir" not in c]
    assert not missing, (
        f"这些 download_images 调用没传 cache_dir → URL→sha 索引整段被跳过：\n"
        + "\n".join(f"  {m}" for m in missing)
    )
    for c in calls:
        assert "target_period" in c, (
            "必须同时传 target_period —— 索引判据 ocr_cache_ready 要按期号复算"
        )


def test_ocr_hit_rate_is_measured_not_assumed():
    """分片上报的 OCR 命中率必须是**实测**，不能是预算假设值。

    ## 假统计的证据（12:00 档 run 48225085626 分片 dahkg#7）

    json 报的：
        ocrCacheHit   10132   ← 全局缓存池条数，不是本片命中
        ocrCacheMiss  0       ← 恒为 0（池比图多，max(0, ...) 兜成 0）
        ocrHitRate    0.35    ← budget_est["hit_rate"]，假设值

    实际（同一分片的 OCR 日志）：
        「[OCR] 完成 262 张：新识别 156，缓存命中 106」
        本片 1058 张图，索引命中 173（16%），新识别 429

    `ocr_post_images` **一直返回**真实的 `cache_hit` / `cache_miss`
    （core/scraper.py L6081-6083），但 runner 的 `_timed_opi` 包装只读了
    `timing.ocr`，真实命中数被丢弃。

    ## 后果：假数据自循环

    merge 读 35% → 写回 `hitrate_<源>.json` → 下一轮 plan/shard 读它当
    「实测命中率」→ 永远 35%。实测两轮 merge 都报：
        「命中率中位 35%（35%-35%，14 片）」
    14 片全同值 = 常量，不是实测。

    预算按 35% 估、实际 16% → 分片容量被高估。
    """
    path = _REPO / "cloud" / "runner.py"
    if not path.is_file():
        pytest.skip("找不到 cloud/runner.py")
    src = path.read_text(encoding="utf-8")

    # 1) 包装函数必须读真实命中数
    assert 'stats["ocr"]["cacheHit"]' in src, (
        "runner 的 _timed_opi 必须累加 ocr_post_images 返回的真实 cache_hit —— "
        "只读 timing.ocr 会把真实命中率丢掉。"
    )
    assert 'stats["ocr"]["cacheMiss"]' in src, (
        "同样必须累加真实 cache_miss"
    )

    # 2) 分片 json 不得再把估算值当实测上报
    assert '"ocrHitRate": round(budget_est.get("hit_rate", 0.0), 4)' not in src, (
        "ocrHitRate 不得填 budget_est 的假设值 —— 那是估算不是实测。"
        "实测 12:00 档真实命中率 16%，上报 35%。"
    )
    assert '"ocrCacheHit": budget_est.get("cached", 0)' not in src, (
        "ocrCacheHit 不得填全局缓存池条数 —— 那是池大小不是本片命中数。"
        "实测上报 10132，本片实际命中 173。"
    )

    # 3) 估算值可以保留，但必须明确标注
    assert "ocrHitRateEstimated" in src, (
        "估算值若要保留必须改名标注，不能与实测字段同名混淆"
    )
