"""锁住「图片重试不得并发塌陷」与「单图超时要能容纳源站真实的慢图」。

## 根因（2026-12-09 用户要求「不要靠猜，要从根本解决」）

### 实测证据链

**① 源站正常，不是瓶颈。**
本地 4 轮单发 20/20 成功，中位 1.6s；DNS 0.001s，TLS 握手 0.5s（8/8 成功）。

**② 并发没有打爆源站。**
CI 探针（run 48140261542）：14 个 runner 齐射 × 24 并发 = **336 条连接**，
用**真实 `scraper.download_image`** 拉 135 张冷图（CF MISS 65 / HIT 70）：

    shard2 并发24  45.6s  吞吐 2.96 张/s  成功 125/135  中位 0.07s  max 44.69s
    网络失败 0 张（那 10 张 FileNotFoundError 是探针自身 24 线程写同名
    .part 文件的 bug，不是源站问题）

**③ 真正慢的地方是重试队列。**
CI 验证轮 48126236180 分片 dahkg#0（363 张图 → error 135，其中 102 张
「下载超过 60 秒仍未完成（服务端滴流）」）：

    [图片] 重试1 仍在下载 3/56，在途 53，已用 15s（硬上限 600s）
    [图片] 重试1 仍在下载 4/56，在途 52，已用 30s（硬上限 600s）
    ... 每 15 秒只完成 1 张 ...
    [图片] 重试1 仍在下载 52/56，在途 4，已用 315s（硬上限 600s）

56 张、**4 并发**、315 秒完成 52 张 = **0.165 张/s**。
而同一批图在 24 并发下是 2.96 张/s —— 慢 **18 倍**。

根因：`retry_workers = max(2, min(4, workers // 2))` 把重试并发从主下载的
12 砍到 4。失败图全部排进这条低并发队列串行过，第 2 批因此耗 723.5s。

### 由此必须成立的两条

1. **重试并发不得低于主下载并发。**
   336 并发实测不伤源站，没有理由在重试时自己把并发砍到 4。

2. **单图 read timeout 必须容纳源站真实的慢图。**
   探针实测冷图单张 **max 44.69s**。
   2026-12-08 我把 `timeout` 从 `(8,30)` 改成 `(5,15)` —— 那是在只有**热缓存**
   数据（单张 0.07~1.25s）时拍的，没有冷图依据。15s 会把 44.69s 的正常慢图
   直接判死，再送进低并发重试队列，**这个改动本身就是 102 张失败的制造者之一**。
   所以必须按实测冷图上界给足余量，而不是按热缓存压缩。
"""
from __future__ import annotations

import inspect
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


def test_retry_workers_must_not_collapse():
    """重试并发不得低于主下载并发。

    旧公式 `max(2, min(4, workers // 2))` 把 12 砍成 4，
    实测 0.165 张/s vs 24 并发的 2.96 张/s（慢 18 倍）。
    """
    src = Path(scraper.__file__).read_text(encoding="utf-8")
    assert "max(2, min(4, max(1, int(workers)) // 2))" not in src, (
        "图片重试并发不得用 `max(2, min(4, workers//2))` 砍到 4 —— "
        "实测 56 张/4 并发/315s = 0.165 张/s，而 24 并发是 2.96 张/s。"
        "336 并发实测不伤源站，重试没有理由自砍并发。"
    )


def test_retry_workers_formula_keeps_full_concurrency():
    """验证修复后的公式：重试并发 == 主下载并发（不少于）。"""
    # 修复后的写法必须让 retry_workers >= workers
    src = Path(scraper.__file__).read_text(encoding="utf-8")
    assert "retry_workers = max(1, int(workers))" in src or \
           "retry_workers = max(1, int(workers))" in src.replace("  ", " "), (
        "重试并发必须等于主下载并发 `max(1, int(workers))`，"
        "让失败图按与正常图相同的并行度补回来。"
    )


def test_single_image_timeout_fits_measured_cold_images():
    """单图 read timeout 必须容纳探针实测的冷图最坏耗时 44.69s。

    `(5,15)` 是 2026-12-08 在只有热缓存数据时拍的（热图单张 0.07~1.25s），
    15s 会把 44.69s 的正常冷图判死 → 送进低并发重试队列。
    """
    sig = inspect.signature(scraper.download_image)
    timeout = sig.parameters["timeout"].default
    read_timeout = float(timeout[1])
    assert read_timeout >= MEASURED_COLD_IMAGE_MAX_SECONDS * 1.5, (
        f"单图 read timeout 必须 ≥ {MEASURED_COLD_IMAGE_MAX_SECONDS * 1.5:.1f}s"
        f"（实测冷图最坏 {MEASURED_COLD_IMAGE_MAX_SECONDS}s，留 1.5 倍余量），"
        f"实际 {read_timeout}s。旧值 15s 会把正常冷图判死。"
    )


def test_retry_worker_timeout_matches_main_download():
    """重试轮的超时不得比主下载更紧。

    `retry_worker` 原来显式传 `timeout=(5, 15)`，与主下载默认脱钩。
    重试的图本就是「主下载没成功的图」，给更短的超时等于再杀一次。
    """
    src = Path(scraper.__file__).read_text(encoding="utf-8")
    # 重试轮不得再硬编码一个比主下载更紧的 timeout
    assert "timeout=(5, 15)," not in src, (
        "重试轮不得硬编码 timeout=(5,15) —— 必须用主下载的默认值，"
        "否则重试的图（本就是没成功的图）会被更短的超时再杀一次。"
    )
