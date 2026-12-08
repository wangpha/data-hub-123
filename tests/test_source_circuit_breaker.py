"""锁住「源站不响应时熔断 + 不丢已成功的批次 + 不因部分失败而误熔断」。

## 背景（2026-12-08 用户指出「几百张图怎么可能要这么久」）

实测（验证轮 48114251206 分片 dahkg#0）：

    本片只有 23 帖 / 208 张图，却跑了 27.1 分钟
    下载占 23.4 分钟，结果 0 张成功

三个叠加根因：

1. **单图最坏 92.7 秒**：`download_image` 的 `attempts=3` × `(8s connect + 30s read)`。
   实测模拟「接受连接但不发数据」的源站：92.7s。
   而源站正常时单张只要 **0.2~1.25 秒**（12:00 档实测：24 张 4.7s、221 张 100.8s）。
2. **强制最少等 120 秒**：`_cap = max(120.0, ...)` —— 11 张图按公式只要 55 秒，
   却硬等 120 秒（实测那 11 张等了 279.1s，0 张成功）。
3. **没有全局熔断**：208 张图打出 1000+ 次请求（主下载 12 并发 × 3 attempts +
   探针 + 3 轮重试 + 镜像轮替），全部白等。

## 本测试怎么防回归
三件事必须同时成立：

- 连续 N 批**一张都没拿到** → 熔断，剩余批次标记 not_processed（不白等）
- **部分成功**（哪怕 1 张）→ 不熔断，后续批次照常跑（不丢图）
- 熔断时**预取池里已成功的批次必须收割**（实测第 3 批在第 2 批熔断时已完成）
"""
from __future__ import annotations

import os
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
    return Path(__file__).resolve().parents[1]


_WORKSPACE_SRC = _find_workspace_src()
if (_WORKSPACE_SRC / "core" / "forum.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/forum.py 源码", allow_module_level=True)

from core import forum  # noqa: E402


def _posts(n: int) -> list[dict]:
    return [
        {
            "articleId": i,
            "userId": 100 + i,
            "username": f"u{i}",
            "title": "t",
            "content": "",
            "images": [{"url": f"https://img/{i}.png"}],
            "replies": [],
            "commentsAll": [],
        }
        for i in range(n)
    ]


def _install(monkeypatch, ok_batches: set[int]):
    """让第 index 批（0-based）成功与否可控，并记录被调用的批次。"""
    called: list[int] = []

    def fake_dl(posts, out_dir, workers, delay, referer=None, *a, **kw):
        idx = posts[0]["articleId"]
        called.append(idx)
        ok = idx in ok_batches
        for p in posts:
            for im in p.get("images") or []:
                if ok:
                    im["localPath"] = f"images/x/{idx}.png"
                    im["downloadStatus"] = "downloaded"
                else:
                    im["localPath"] = None
                    im["downloadStatus"] = "error"
        return {
            "unique": 1,
            "downloaded": 1 if ok else 0,
            "skipped": 0,
            "failed": 0 if ok else 1,
            "linked": 0,
        }

    def fake_ocr(posts, *a, **kw):
        for p in posts:
            for im in p.get("images") or []:
                im["ocr"] = {"status": "ok", "imageUrl": im.get("url")}
        return {"ok": 1}

    monkeypatch.setattr(forum, "download_images", fake_dl)
    monkeypatch.setattr(forum, "ocr_post_images", fake_ocr)
    monkeypatch.setenv("HUB_MEDIA_BUDGET_SEC", "600")
    monkeypatch.setenv("HUB_MEDIA_STARTED_AT", str(time.time()))
    monkeypatch.setenv("QODE_OCR_DML", "0")
    monkeypatch.setenv("QODE_NO_GPU_LEASE", "1")
    return called


def test_circuit_breaks_on_consecutive_dead_batches(tmp_path, monkeypatch):
    """连续 2 批一张都没拿到 → 熔断，剩余批次标记未处理（不白等）。"""
    called = _install(monkeypatch, ok_batches=set())   # 全部失败
    posts = _posts(5)
    stats = forum.process_media(
        posts,
        tmp_path,
        tmp_path / ".cache",
        342,
        download_workers=2,
        delay=0.0,
        referer=None,
        download_enabled=True,
        ocr_enabled=True,
        force_ocr=False,
        chunk_images=1,
    )
    skipped = stats.get("skippedBatches") or []
    assert skipped, "连续全失败必须熔断，不能把 5 批全跑完白等"
    # 熔断后剩余批次必须被标记为未处理（交下轮补），不能静默丢弃
    not_processed = [
        im
        for p in posts
        for im in p.get("images") or []
        if (im.get("ocr") or {}).get("status") == "not_processed"
    ]
    assert not_processed, "被熔断跳过的批次必须标记 not_processed，不能留空 ocr"
    assert len(called) < 5, f"熔断后不该继续跑全部批次，实际跑了 {len(called)} 批"


def test_no_circuit_break_on_partial_success(tmp_path, monkeypatch):
    """部分成功（哪怕 1 张）→ 不熔断，后续批次照常跑（不能丢图）。"""
    # 第 0 批失败，第 1 批成功 → 计数清零，后续全跑
    called = _install(monkeypatch, ok_batches={1, 2, 3, 4})
    posts = _posts(5)
    stats = forum.process_media(
        posts,
        tmp_path,
        tmp_path / ".cache",
        342,
        download_workers=2,
        delay=0.0,
        referer=None,
        download_enabled=True,
        ocr_enabled=True,
        force_ocr=False,
        chunk_images=1,
    )
    skipped = stats.get("skippedBatches") or []
    assert not skipped, f"有成功批次时不得熔断，实际跳过 {skipped}"
    # 关键：5 批必须**全部跑完**（含第 0 批失败的也要试过），不能因一次失败就停
    assert len(called) == 5, f"有成功批次时 5 批必须全跑，实际只跑 {len(called)} 批"
    # 成功的 4 批必须真的下载成功
    downloaded = [
        im
        for p in posts
        for im in p.get("images") or []
        if im.get("downloadStatus") == "downloaded"
    ]
    assert len(downloaded) == 4, f"成功的 4 批必须下载成功，实际 {len(downloaded)}"


def test_harvests_completed_prefetch_batches(tmp_path, monkeypatch):
    """熔断时预取池里已成功的批次必须收割，不能白丢。

    预取深度 MEDIA_PREFETCH_UNITS=2：处理第 2 批（index=1）时，
    池里已提交 index=2。若它已完成且成功，熔断必须把它算进成果
    而不是标未处理。

    ⚠ index=3 此时**还没提交**（预取深度 2），所以它被标未处理是正确的。
    """
    # 0、1 批失败（触发熔断），2 批成功（已在预取池里）
    called = _install(monkeypatch, ok_batches={2})
    posts = _posts(5)
    stats = forum.process_media(
        posts,
        tmp_path,
        tmp_path / ".cache",
        342,
        download_workers=2,
        delay=0.0,
        referer=None,
        download_enabled=True,
        ocr_enabled=True,
        force_ocr=False,
        chunk_images=1,
    )
    skipped = stats.get("skippedBatches") or []
    assert 2 not in skipped, (
        f"第 2 批已成功且在预取池里，不得被熔断标记为未处理（skipped={skipped}）"
    )
    # 它必须真的拿到 OCR 结果
    got = (posts[2]["images"][0].get("ocr") or {}).get("status")
    assert got == "ok", f"预取池里成功的批次必须走完 OCR，实际 status={got}"


def test_single_image_timeout_is_tight():
    """单图超时必须容纳**实测冷图**的最坏耗时，不能按热缓存压缩。

    ## 为什么这条断言在 2026-12-09 被推翻重写

    2026-12-08 我断言 `timeout == (5, 15)`，依据是「源站正常时单张
    0.2~1.25s」。**那个数据是热缓存的** —— 同一批 URL 反复拉，Cloudflare
    边缘直接命中。实测对照（同一批 URL）：

        并发1  中位 0.97s   ← 冷，回源
        并发12 中位 0.07s   ← 热，边缘命中（快 14 倍）

    CI 探针 run 48140261542 用**冷图**重测（14 runner 齐射 × 24 并发
    = 336 连接，真实 `download_image`，CF MISS 65 / HIT 70）：

        shard2 并发24  45.6s  吞吐 2.96 张/s  成功 125/135  中位 0.07s
        **max 44.69s**   网络失败 0 张

    冷图单张最坏 44.69s。`(5,15)` 的 15s 会把这类**正常**慢图判死，再送进
    低并发重试队列 —— 验证轮 48126236180 分片 dahkg#0 的 102 张
    「下载超过 60 秒仍未完成（服务端滴流）」正是这么来的。

    所以：read timeout 必须 ≥ 实测冷图上界 × 1.5。
    """
    import inspect

    from core import scraper

    sig = inspect.signature(scraper.download_image)
    attempts = sig.parameters["attempts"].default
    timeout = sig.parameters["timeout"].default
    assert attempts == 1, (
        f"内层 attempts 必须是 1（重试交给外层探针/多轮/镜像），实际 {attempts}。"
        f"原来 3 次与外层 3 轮叠加 = 单张 9 次请求。"
    )
    # 探针 run 48140261542 实测：336 并发、135 张冷图，单张最坏 44.69s
    measured_cold_max = 44.69
    assert float(timeout[1]) >= measured_cold_max * 1.5, (
        f"单图 read timeout 必须 ≥ {measured_cold_max * 1.5:.1f}s"
        f"（实测冷图最坏 {measured_cold_max}s，留 1.5 倍余量），实际 {timeout[1]}s。"
        f"旧值 15s 会把正常冷图判死 → 送进低并发重试队列 → "
        f"102 张「服务端滴流」就是这么来的。"
    )
    assert float(timeout[0]) <= 8.0, (
        f"connect timeout 不需要放宽：TCP 握手实测 0.25s（8/8 成功），实际 {timeout[0]}s"
    )


def test_no_forced_120s_minimum():
    """批次硬上限不得有 `max(120.0, ...)` 这种无依据的强制下限。

    实测：11 张图按公式只要 55s，却硬等 120s（实际等了 279.1s，0 张成功）。
    """
    src = Path(forum.__file__).read_text(encoding="utf-8")
    assert "max(120.0," not in src, (
        "批次硬上限不得有 max(120.0, ...) 强制下限 —— 小批量会被迫白等 120 秒"
    )
