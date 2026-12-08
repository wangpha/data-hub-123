"""锁住「单批下载超时不得连累其余批次」。

## 背景（2026-12-08 18:00 档实测数据缺失）

`sh0.log`（dahkg#0 分片）实测时间线：

    12:20:33  [图片] 开始下载 24 张，12 并发
    12:20:33  [媒体] 等待第 1/6 批下载结果…
    12:25:33  ⚠ 第 1/6 批下载超时（TimeoutError，已等 300s）
              → 放弃本批及剩余 5 批，交 unfinished 下一轮补
    12:26:03  ⚠ 6 批因时间预算不足未处理，已把 969 张图标为 not_processed

第 1 批只有 **24 张**图卡住，剩余 5 批 **969 张图从未试过**就被丢弃。
根因是两层叠加：

    ① `downloader = ThreadPoolExecutor(max_workers=1)` —— 批次**串行**下载，
       一批卡死时后续批次根本没被提交到池里；
    ② 超时分支 `break` 并把 `range(index, len(chunks))` 全部标为跳过。

## 本测试怎么防回归

直接调用真实 `core.forum.process_media`（不是断言某个魔法数字）：
让**第 1 批**的 `download_images` 睡到超过批次超时，其余批次秒回，
断言其余批次的图仍被下载 + OCR，而不是被连累成 not_processed。
"""
from __future__ import annotations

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


def _post(article_id: int, images: int) -> dict:
    """一个只带正文图的帖子（图数决定它落在哪个下载批次）。"""
    return {
        "articleId": article_id,
        "userId": 1000 + article_id,
        "username": f"user{article_id}",
        "title": f"第 {article_id} 帖",
        "content": "",
        "images": [
            {"url": f"https://img.example.com/{article_id}_{i}.png"}
            for i in range(images)
        ],
        "replies": [],
        "commentsAll": [],
    }


@pytest.fixture
def media_env(monkeypatch):
    """给媒体流水线一个充裕但有限的时间预算。

    预算要够「正常批次跑完」，又要让「卡住 30s 的那批」必然超时 ——
    这样唯一的变量就是「一批卡住」，而不是「预算本身不够」。
    """
    monkeypatch.setenv("HUB_MEDIA_BUDGET_SEC", "40")
    monkeypatch.setenv("HUB_MEDIA_STARTED_AT", str(time.time()))
    monkeypatch.setenv("QODE_OCR_DML", "0")
    monkeypatch.setenv("QODE_NO_GPU_LEASE", "1")


def test_stuck_batch_does_not_cancel_remaining_batches(
    tmp_path, monkeypatch, media_env
):
    """第 1 批卡死时，第 2..N 批必须照常下载 + OCR。

    旧实现：第 1 批超时 → `break` → 全部批次标 not_processed，
    这里 2/3 批的图会**一张都没有 OCR 结果**。
    """
    calls: list[int] = []
    real_download = forum.download_images

    def fake_download(posts, out_dir, workers, delay, referer=None, *a, **kw):
        # 只有 articleId=0 的那批卡死（睡到超过批次超时），其余批次立刻成功
        stuck = posts[0].get("articleId") == 0
        calls.append(len(posts))
        if stuck:
            time.sleep(30.0)
        for post in posts:
            for image in post.get("images") or []:
                path = out_dir / "images" / "x" / f"{image['url'].rsplit('/', 1)[-1]}"
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"\x89PNG\r\n\x1a\n")
                image["localPath"] = str(path)
                image["downloadStatus"] = "downloaded"
        return {"unique": 1, "downloaded": 1, "skipped": 0, "failed": 0}

    monkeypatch.setattr(forum, "download_images", fake_download)

    ocr_seen: list[list[dict]] = []

    def fake_ocr(posts, *a, **kw):
        ocr_seen.append(list(posts))
        for post in posts:
            for image in post.get("images") or []:
                image["ocr"] = {
                    "status": "ok",
                    "imageUrl": image.get("url"),
                    "cacheHit": True,
                }
        return {"ok": 1}

    monkeypatch.setattr(forum, "ocr_post_images", fake_ocr)

    # 3 批：每批 1 帖 1 图（chunk_images=1 → 每帖一批）
    posts = [_post(i, 1) for i in range(3)]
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

    # 关键断言：第 2、3 批的图**必须**拿到 OCR 结果，不能被第 1 批连累
    processed = [
        image["url"]
        for post in posts
        for image in post.get("images") or []
        if (image.get("ocr") or {}).get("status") == "ok"
    ]
    assert len(processed) >= 2, (
        f"第 1 批卡住时，其余批次必须照常 OCR；实际只有 {len(processed)} 张处理过。"
        f"download_images 被调用 {len(calls)} 次，ocr_post_images 收到 {len(ocr_seen)} 批"
    )
    # 至少有一批图被如实标为未处理（第 1 批），且不是全部
    not_processed = [
        image["url"]
        for post in posts
        for image in post.get("images") or []
        if (image.get("ocr") or {}).get("status") == "not_processed"
    ]
    assert len(not_processed) < len(posts), (
        f"不能因为一批卡住就把全部 {len(posts)} 批都标成 not_processed"
    )
    assert stats is not None
