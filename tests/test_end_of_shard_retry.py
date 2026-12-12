"""锁住「收尾补下」：全部批次跑完后，源站瞬时故障没下到的图各再下一次。

## 为什么需要（2026-12-12）

用户裁决：「503 偶尔一两张、正常波动就不用管，交给下一档，但要确保最后的数据的完整性。」

最后一档（20:40）没有下一档。run 48873184845 的 3 张 503 图是下一轮才补回来的 ——
同样的情况发生在最后一档就是永久缺失。

查清的事实：aocai 图床的过载保护回 503 + Retry-After: 10，坏窗口 ≥21 秒；
`download_images` 的三轮重试在 2 / 4 秒后就打，全落在坏窗口里。
所以等到全部批次跑完（离首次失败已几秒到几分钟）再各下一次。

## 规则

- 只补「源站瞬时故障」这一类（5xx / 超时 / 到硬上限被放弃）；404 这类永久错误不补。
- 没有这类图时完全不触发（不下载、不识别、不加时间）。
- 只重下这几张、只识别补回来的这几张：其余图的状态与 cacheHit 统计必须原样。
- 仍失败的保持 error，交防线2 分类（非最后一档交下一档，最后一档判不通过）。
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
        if (parent / "core" / "scraper.py").is_file():
            return parent
    return Path(__file__).resolve().parents[1]


_WORKSPACE_SRC = _find_workspace_src()
if (_WORKSPACE_SRC / "core" / "scraper.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/scraper.py 源码", allow_module_level=True)

from core import forum, scraper  # noqa: E402

SRC_503 = "503 Server Error: Service Unavailable for url: https://api.mnvtp.com/IMService/forumimg/v27-17b2184bdf3cc3e1a3d2a447cfdc134a.jpg"


def _post(article_id: int, images: int) -> dict:
    return {
        "articleId": article_id,
        "userId": 1000 + article_id,
        "username": f"user{article_id}",
        "title": f"第 {article_id} 帖",
        "content": "",
        "images": [{"url": f"https://img.example.com/{article_id}_{i}.png"} for i in range(images)],
        "replies": [],
        "commentsAll": [],
    }


@pytest.fixture
def media_env(monkeypatch):
    monkeypatch.setenv("HUB_MEDIA_BUDGET_SEC", "40")
    monkeypatch.setenv("QODE_OCR_DML", "0")
    monkeypatch.setenv("QODE_NO_GPU_LEASE", "1")


# ---------------------------------------------------------------- download_images：只动指定的图
def test_download_images_only_urls_touches_only_those_images(tmp_path, monkeypatch):
    posts = [_post(1, 3)]
    untouched = posts[0]["images"][1:]
    for image in untouched:
        image["downloadStatus"] = "downloaded"       # 已经下好的，状态不能被改
        image["localPath"] = "images/old.png"
    asked: list[str] = []

    def fake_one(url, destination, delay, referer=None, **kw):
        asked.append(url)
        Path(destination).parent.mkdir(parents=True, exist_ok=True)
        Path(destination).write_bytes(b"\x89PNG\r\n\x1a\n")
        return "downloaded"

    monkeypatch.setattr(scraper, "download_image", fake_one)
    target = posts[0]["images"][0]["url"]

    scraper.download_images(
        posts, tmp_path, 2, 0.0, cache_dir=None, target_period=346, only_urls={target},
    )

    assert asked == [target], f"只应请求指定的那一张，实际请求 {asked}"
    assert posts[0]["images"][0]["downloadStatus"] == "downloaded"
    assert posts[0]["images"][0]["localPath"]
    for image in untouched:
        assert image["downloadStatus"] == "downloaded" and image["localPath"] == "images/old.png"


# ---------------------------------------------------------------- ocr_post_images：只识别指定的图
def test_ocr_post_images_only_images_leaves_other_images_untouched(tmp_path):
    posts = [_post(2, 2)]
    keep, fresh = posts[0]["images"]
    keep["ocr"] = {"status": "ok", "cacheHit": True, "sentinel": True}

    scraper.ocr_post_images(
        posts, tmp_path, tmp_path / ".cache", 346, False, False, reuse_pool=False,
        only_images={id(fresh)},
    )

    assert keep["ocr"] == {"status": "ok", "cacheHit": True, "sentinel": True}, (
        "整帖重跑会重建每张图的识别摘要，把其余图的 cacheHit 统计改写"
    )
    assert fresh["ocr"]["status"] == "disabled" and fresh["ocr"].get("sentinel") is None


# ---------------------------------------------------------------- 收尾补下本体
def test_retry_rescues_503_but_not_404(tmp_path, monkeypatch):
    posts = [_post(3, 3)]
    bad_503, gone_404, ok = posts[0]["images"]
    bad_503.update(downloadStatus="error", downloadError=SRC_503)
    gone_404.update(downloadStatus="error", downloadError="404 Client Error: Not Found for url: https://x/3_1.png")
    dl_calls: list[set[str] | None] = []
    ocr_calls: list[set[int] | None] = []

    def fake_download(posts_, out_dir, workers, delay, referer=None, *a, **kw):
        only = kw.get("only_urls")
        dl_calls.append(only)
        for post in posts_:
            for image in post.get("images") or []:
                if image.get("url") in (only or ()):
                    image.update(downloadStatus="downloaded", localPath="images/new.png")

    def fake_ocr(posts_, out_dir, cache_dir, period, enabled, force, max_images=0, **kw):
        ocr_calls.append(kw.get("only_images"))
        for post in posts_:
            for image in post.get("images") or []:
                if id(image) in (kw.get("only_images") or ()):
                    image["ocr"] = {"status": "ok", "cacheHit": False}
        return {"cache_hit": 0, "cache_miss": 1}

    monkeypatch.setattr(scraper, "download_images", fake_download)
    monkeypatch.setattr(scraper, "ocr_post_images", fake_ocr)

    result = scraper.retry_transient_images(
        posts, tmp_path, tmp_path / ".cache", 346, workers=2, delay=0.0,
    )

    assert dl_calls == [{bad_503["url"]}], "只应重下 503 那一张，404 不补"
    assert ocr_calls == [{id(bad_503)}], "只应识别补回来的那一张"
    assert result["urls"] == 1 and result["rescued"] == 1
    assert result["images"] == [bad_503]
    assert bad_503["downloadStatus"] == "downloaded" and bad_503["ocr"]["status"] == "ok"
    assert gone_404["downloadStatus"] == "error", "404 是源站已删，不能被改写"
    assert "ocr" not in ok, "本来就下好的图不能被重新识别"


def test_retry_is_a_noop_when_nothing_failed(tmp_path, monkeypatch):
    posts = [_post(4, 2)]
    for image in posts[0]["images"]:
        image["downloadStatus"] = "downloaded"
        image["ocr"] = {"status": "ok"}
    boom = pytest.fail

    def forbidden(*a, **kw):
        boom("没有源站瞬时故障的图时不该有任何下载 / 识别")

    monkeypatch.setattr(scraper, "download_images", forbidden)
    monkeypatch.setattr(scraper, "ocr_post_images", forbidden)

    result = scraper.retry_transient_images(
        posts, tmp_path, tmp_path / ".cache", 346, workers=2, delay=0.0,
    )
    assert result == {"urls": 0, "rescued": 0, "images": [], "ocrSeconds": 0.0, "ocr": {}}


def test_retry_leaves_still_failing_image_as_error(tmp_path, monkeypatch):
    """补了还是 503：保持 error 与原因，交防线2 分类；不识别、不吞。"""
    posts = [_post(5, 1)]
    bad = posts[0]["images"][0]
    bad.update(downloadStatus="error", downloadError=SRC_503)
    monkeypatch.setattr(
        scraper, "download_images",
        lambda posts_, out_dir, workers, delay, referer=None, **kw: None,
    )
    forbidden = pytest.fail
    monkeypatch.setattr(
        scraper, "ocr_post_images",
        lambda *a, **kw: forbidden("没补回来的图不能送去识别"),
    )

    result = scraper.retry_transient_images(
        posts, tmp_path, tmp_path / ".cache", 346, workers=2, delay=0.0,
    )
    assert result["urls"] == 1 and result["rescued"] == 0
    assert bad["downloadStatus"] == "error" and bad["downloadError"] == SRC_503


# ---------------------------------------------------------------- forum.process_media（dahkg / aocai）
def _wire(monkeypatch, first_pass):
    """主流程的下载用 first_pass；收尾补下的下载 / 识别走 scraper 命名空间，单独记账。"""
    rescue_dl: list[set[str]] = []
    rescue_ocr_seen: list[set[int]] = []

    def fake_ocr(posts_, *a, **kw):
        for post in posts_:
            for image in post.get("images") or []:
                image["ocr"] = {"status": "ok", "cacheHit": True}
        return {"cache_hit": len(posts_), "cache_miss": 0}

    def rescue_download(posts_, out_dir, workers, delay, referer=None, *a, **kw):
        only = set(kw["only_urls"])
        rescue_dl.append(only)
        for post in posts_:
            for image in post.get("images") or []:
                if image.get("url") in only:
                    image.update(downloadStatus="downloaded", localPath="images/rescued.png")

    def rescue_ocr(posts_, out_dir, cache_dir, period, enabled, force, max_images=0, **kw):
        only = set(kw["only_images"])
        rescue_ocr_seen.append(only)
        for post in posts_:
            for image in post.get("images") or []:
                if id(image) in only:
                    image["ocr"] = {"status": "ok", "cacheHit": False}
        return {"cache_hit": 0, "cache_miss": 1}

    monkeypatch.setattr(forum, "download_images", first_pass)
    monkeypatch.setattr(forum, "ocr_post_images", fake_ocr)
    monkeypatch.setattr(scraper, "download_images", rescue_download)
    monkeypatch.setattr(scraper, "ocr_post_images", rescue_ocr)
    return rescue_dl, rescue_ocr_seen


def test_forum_process_media_rescues_at_the_end_and_fixes_stats(tmp_path, monkeypatch, media_env):
    monkeypatch.setenv("HUB_MEDIA_STARTED_AT", str(time.time()))
    posts = [_post(i, 1) for i in range(3)]
    bad = posts[1]["images"][0]

    def first_pass(chunk, out_dir, workers, delay, referer=None, *a, **kw):
        for post in chunk:
            for image in post.get("images") or []:
                if image is bad:
                    # run 48873184845 实况：主下载 + 三轮重试全落在源站 503 的坏窗口里
                    image.update(downloadStatus="error", downloadError=SRC_503)
                else:
                    image.update(downloadStatus="downloaded", localPath="images/ok.png")
        failed = 1 if any(post is posts[1] for post in chunk) else 0
        return {"unique": len(chunk), "downloaded": len(chunk) - failed, "skipped": 0, "failed": failed}

    rescue_dl, rescue_ocr_seen = _wire(monkeypatch, first_pass)

    stats = forum.process_media(
        posts, tmp_path, tmp_path / ".cache", 346,
        download_workers=2, delay=0.0, referer=None,
        download_enabled=True, ocr_enabled=True, force_ocr=False, chunk_images=1,
    )

    assert rescue_dl == [{bad["url"]}], "收尾补下只应重下 503 那一张"
    assert rescue_ocr_seen == [{id(bad)}], "只应识别补回来的那一张"
    assert bad["downloadStatus"] == "downloaded" and bad["ocr"]["status"] == "ok"
    assert stats["images"] == {"unique": 3, "downloaded": 3, "skipped": 0, "failed": 0}, (
        f"统计必须反映补回来的图：{stats['images']}"
    )
    # 补回来的那张算一次真实的新识别；其余图原先的命中数不能丢
    assert stats["ocr"]["cache_hit"] == 3 and stats["ocr"]["cache_miss"] == 1


def test_forum_process_media_does_not_rescue_when_a_batch_was_skipped(tmp_path, monkeypatch, media_env):
    """批次被预算跳过 / 超时放弃：分片已判不通过，且那个下载线程可能还在写文件 → 不补。"""
    src = Path(forum.__file__).read_text(encoding="utf-8")
    body = src[src.index("def process_media("):src.index("def apply_media_stages(")]
    assert 'if _skipped_batches\n            else retry_transient_images(' in body, (
        "收尾补下前必须判断 _skipped_batches 为空"
    )
    tuku = Path(scraper.__file__).read_text(encoding="utf-8")
    body = tuku[tuku.index("def process_media("):tuku.index("def ocr_selftest(")]
    assert "if _timed_out\n            else retry_transient_images(" in body, (
        "tuku 的 process_media：有批次下载超时（线程仍在后台）时不补"
    )


# ---------------------------------------------------------------- scraper.process_media（tuku）
def test_tuku_process_media_rescues_at_the_end(tmp_path, monkeypatch, media_env):
    posts = [_post(i, 1) for i in range(2)]
    bad = posts[0]["images"][0]
    rescue_dl: list[set[str]] = []

    def fake_download(chunk, out_dir, workers, delay, referer=None, *a, **kw):
        only = kw.get("only_urls")
        if only:
            rescue_dl.append(set(only))
        for post in chunk:
            for image in post.get("images") or []:
                if only:
                    if image.get("url") in only:
                        image.update(downloadStatus="downloaded", localPath="images/rescued.png")
                elif image is bad:
                    image.update(downloadStatus="error", downloadError=SRC_503)
                else:
                    image.update(downloadStatus="downloaded", localPath="images/ok.png")
        failed = sum(1 for post in chunk for im in post["images"] if im.get("downloadStatus") == "error")
        return {"unique": len(chunk), "downloaded": len(chunk) - failed, "skipped": 0, "failed": failed,
                "linked": 0, "retried": 0}

    def fake_ocr(posts_, *a, **kw):
        for post in posts_:
            for image in post.get("images") or []:
                image["ocr"] = {"status": "ok"}
        return {"cache_hit": len(posts_), "cache_miss": 0}

    monkeypatch.setattr(scraper, "download_images", fake_download)
    monkeypatch.setattr(scraper, "ocr_post_images", fake_ocr)

    stats = scraper.process_media(
        posts, tmp_path, tmp_path / ".cache", 346,
        download_workers=2, delay=0.0, force_ocr=False, chunk_images=1,
    )

    assert rescue_dl == [{bad["url"]}]
    assert bad["downloadStatus"] == "downloaded" and bad["ocr"]["status"] == "ok"
    assert stats["images"]["failed"] == 0 and stats["images"]["downloaded"] == 2
