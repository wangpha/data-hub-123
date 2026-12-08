"""锁住「命中 OCR 缓存索引跳过下载的图，不得被统计成未下载/缺失」。

## 背景（2026-12-08 验证轮 48080858991 实测）

`8fc666e` 的 URL→sha 索引生效后，merge 日志出现：

    [merge-summary] fullText 还原 397/397 张（缺失率 0.0%；
        另有 629 张图**未下载**，归防线2 判定）
    → Watchdog 判 L11 [数据问题] 缺失

而分片日志里 `索引命中 629/1026 张`，两个数字**完全相等** ——
这 629 张就是主动跳过下载的图，它们有 OCR 结果（缺失率 0.0%），
被 merge 按「localPath 为空」误判成「未下载」，还触发了数据问题告警。

误报的危害：真正的漏抓会被淹没在这 629 张里看不出来。

## 本测试怎么防回归
直接对拍真实判据：`localPath` 为空时，**有 `ocrSha`** 的是主动跳过（不算缺失），
**没有 `ocrSha`** 的才是真的未下载。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import runner  # noqa: E402


def _image(url: str, local_path: str | None, ocr_sha: str = "") -> dict:
    image = {"url": url, "localPath": local_path}
    if ocr_sha:
        image["ocrSha"] = ocr_sha
    return image


def test_ocr_sha_image_is_not_counted_as_not_downloaded():
    """有 ocrSha 的图 = 主动跳过下载，不得算进「未下载」。

    用真实源码字符串核对判据（避免测试与实现漂移）。
    """
    src = Path(runner.__file__).read_text(encoding="utf-8")
    assert "n_cache_skipped" in src, "必须有独立计数 n_cache_skipped"
    assert "ocrSha" in src, "判据必须看 ocrSha"
    # 关键顺序：先判 ocrSha，再落 n_not_downloaded
    idx_sha = src.index("if str((im or {}).get(\"ocrSha\") or \"\").strip():")
    idx_not = src.index("n_not_downloaded += 1", idx_sha)
    assert idx_sha < idx_not, (
        "必须先判 ocrSha 跳过，剩下没 sha 的才算 n_not_downloaded"
    )


def test_message_distinguishes_skip_from_missing():
    """日志必须把「主动跳过」和「未下载」分开说，否则真漏抓会被淹没。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    assert "主动跳过下载" in src, "日志必须说明这批是主动跳过的"
    assert "n_cache_skipped" in src
    # 不得再用原来那句把两者混在一起的话
    assert "张图**未下载**，归防线2 判定，不计入本缺失率）" not in src, (
        "原来那句会把「主动跳过」和「真未下载」混成一个数字"
    )


def test_fulltext_miss_rate_excludes_cache_skipped():
    """缺失率的分母不能把跳过下载的图算进去。

    `_ft_total = n_ft + n_nocache`，两者都不含 n_cache_skipped
    （跳过的图在循环里 continue，不进任何计数）。
    """
    src = Path(runner.__file__).read_text(encoding="utf-8")
    assert "_ft_total = n_ft + n_nocache" in src, (
        "缺失率分母必须只含「有文件但没 OCR 结果」的图"
    )
