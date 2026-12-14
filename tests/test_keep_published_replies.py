"""锁住「同一期回复只增不减：本轮抓到的评论比上一版少时，用上一版补回」。

## 根因（2026-12-14 348 期图库 20:35 档实测）

16 帖的 `commentsAll` 从 19:50 退回 18:00 的旧值，且 `commentsComplete=True`：

    43193731: 19:50 cc=8/all=8 → 20:35 cc=9/all=2
    43190467: 19:50 cc=14/all=14 → 20:35 cc=19/all=12

直连源站 2026-12-15 实测：43193731 有 10 条、43190467 有 24 条，一条没删。
分片原始产物本身就是短的（`cc=19/all=12/complete=True`），所以是抓取层短抓被当完整。

帖子级「只增不减」早已有 `_carry_published_posts`（帖还在、本轮抓不到就原样保留），
但**评论级**一直是空的 —— 帖在、回复变少时没有任何兜底：
- 防线1 只核对帖子 id 在不在；
- 防线2 只核对图片；
- 防线3 的单调性比全期回复总数，20:35 新增 153 帖把 16 帖的倒退盖住了；
- `_check_reply_counts` 算出了缺口却把 `passed` 写死 True。

## 这些测试锁住什么

- 本轮评论条数少于上一版 → 用上一版的整份补回（含楼中楼与图片），并如实上报帖数。
- 本轮更多或相等 → 一个字都不改（不许拿旧数据覆盖新数据）。
- 上一版没有这帖、或本轮帖不在了 → 不碰。
- 补回的 `commentsAll` 是上一版那份对象，`commentsComplete` 跟随上一版。
"""
from __future__ import annotations

import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))
sys.path.append(str(_REPO / "cloud"))

from cloud import runner  # noqa: E402


def _comment(cid: int, *, nested: int = 0) -> dict:
    return {
        "commentId": cid,
        "id": cid,
        "userId": 900 + cid,
        "content": f"评论 {cid}",
        "images": [{"url": f"https://img.example/c{cid}.jpg", "downloadStatus": "downloaded"}],
        "secondLevelCount": nested,
        "secondLevelComments": [
            {"id": cid * 100 + i, "userId": 1, "content": f"楼中楼 {i}", "images": []}
            for i in range(nested)
        ],
    }


def _post(aid: int, comments: list[dict], *, replies: list[dict] | None = None,
          complete: bool = True) -> dict:
    return {
        "articleId": aid,
        "comments": len(comments),
        "commentsAll": comments,
        "replies": replies if replies is not None else [],
        "commentsComplete": complete,
    }


def _logs() -> tuple[list[str], callable]:
    lines: list[str] = []
    return lines, (lambda msg: lines.append(str(msg)))


def test_fewer_comments_restored_from_previous():
    """本轮少抓 → 用上一版整份补回，楼中楼与图片一并回来。"""
    prev = [_post(1, [_comment(11, nested=2), _comment(12), _comment(13)])]
    merged = [_post(1, [_comment(11, nested=2)])]
    lines, log = _logs()

    restored = runner._keep_published_replies(merged, prev, log)

    assert restored == 1
    assert len(merged[0]["commentsAll"]) == 3, "应补回上一版的 3 条"
    assert merged[0]["commentsAll"][0]["secondLevelComments"], "楼中楼要一起回来"
    assert any("回复只增不减" in ln and "1 帖" in ln for ln in lines), lines


def test_more_comments_untouched():
    """本轮更多 → 一个字都不改。"""
    prev = [_post(2, [_comment(21)])]
    merged = [_post(2, [_comment(21), _comment(22), _comment(23)])]
    before = list(merged[0]["commentsAll"])
    lines, log = _logs()

    restored = runner._keep_published_replies(merged, prev, log)

    assert restored == 0
    assert merged[0]["commentsAll"] == before, "本轮更多时不许拿旧数据覆盖新数据"
    assert any("0 帖需要补回" in ln for ln in lines), lines


def test_equal_comments_untouched():
    """相等 → 不改（避免无谓替换）。"""
    prev = [_post(3, [_comment(31), _comment(32)])]
    merged = [_post(3, [_comment(31), _comment(32)])]
    original = merged[0]["commentsAll"]
    _, log = _logs()

    assert runner._keep_published_replies(merged, prev, log) == 0
    assert merged[0]["commentsAll"] is original


def test_post_only_in_merged_untouched():
    """本轮新帖（上一版没有）→ 不碰。"""
    prev = [_post(4, [_comment(41)])]
    merged = [_post(5, [])]
    _, log = _logs()

    assert runner._keep_published_replies(merged, prev, log) == 0
    assert merged[0]["commentsAll"] == []


def test_post_only_in_previous_untouched():
    """上一版有、本轮没有（已被 _carry 处理）→ 这里不重复加。"""
    prev = [_post(6, [_comment(61), _comment(62)])]
    merged = [_post(7, [_comment(71)])]
    _, log = _logs()

    assert runner._keep_published_replies(merged, prev, log) == 0
    assert [p["articleId"] for p in merged] == [7]


def test_no_previous_publish_returns_zero():
    """这一期还没发布过 → 直接返回 0。"""
    _, log = _logs()
    assert runner._keep_published_replies([_post(8, [_comment(81)])], None, log) == 0


def test_replies_also_restored_when_fewer():
    """replies（作者回复）本轮更少时，同步用上一版补回。"""
    prev = [_post(9, [_comment(91), _comment(92)], replies=[_comment(91), _comment(92)])]
    merged = [_post(9, [_comment(91)], replies=[_comment(91)])]
    _, log = _logs()

    assert runner._keep_published_replies(merged, prev, log) == 1
    assert len(merged[0]["replies"]) == 2


def test_restored_flag_follows_previous():
    """补回后 commentsComplete 跟随上一版（上一版是完整数据）。"""
    prev = [_post(10, [_comment(101), _comment(102)], complete=True)]
    merged = [_post(10, [], complete=False)]
    _, log = _logs()

    runner._keep_published_replies(merged, prev, log)
    assert merged[0]["commentsComplete"] is True


def test_duplicate_ids_in_previous_keep_first():
    """上一版同一个 id 出现多次 → 只用第一条，不重复计数。"""
    prev = [_post(11, [_comment(111)]), _post(11, [_comment(111), _comment(112)])]
    merged = [_post(11, [])]
    _, log = _logs()

    restored = runner._keep_published_replies(merged, prev, log)
    assert restored == 1
    assert len(merged[0]["commentsAll"]) == 1, "应按第一次出现的条目补回"


# ---------------------------------------------------------------- 补回后的缺图
def _tmpdir():
    """不用 pytest 的 tmp_path：本机 Windows 上它建符号链接要 35 秒。"""
    import tempfile

    return Path(tempfile.mkdtemp(prefix="keepreplies-"))


def test_restored_images_are_redownloaded_when_work_given(monkeypatch):
    """传了 work 时，补回来的旧评论缺图要用 retry_transient_images 重下一次。"""
    calls: list[dict] = []

    def fake_retry(posts, out_dir, cache_dir, period, **kw):
        calls.append({"count": len(posts), "period": period, "workers": kw.get("workers")})
        return {"urls": 4, "rescued": 3}

    from core import scraper as _scraper

    monkeypatch.setattr(_scraper, "retry_transient_images", fake_retry)
    work = _tmpdir()

    prev = [_post(20, [_comment(201, nested=1), _comment(202)])]
    merged = [_post(20, [])]
    log_lines: list[str] = []

    restored = runner._keep_published_replies(
        merged, prev, log_lines.append, work=work, ocr_rows={}, source="tuku", period=348
    )

    assert restored == 1
    assert calls and calls[0]["count"] == 1, "补回的帖要送去重新下载"
    assert calls[0]["period"] == 348
    assert any("重新下载 4 张" in ln and "补回并识别 3 张" in ln for ln in log_lines), log_lines


def test_redownload_failure_keeps_reply_text(monkeypatch):
    """补下抛异常时，回复文本仍要保留（不许因为图片失败丢掉已补回的内容）。"""
    from core import scraper as _scraper

    def boom(*a, **kw):
        raise RuntimeError("网络不可用")

    monkeypatch.setattr(_scraper, "retry_transient_images", boom)
    work = _tmpdir()

    prev = [_post(21, [_comment(211), _comment(212)])]
    merged = [_post(21, [])]
    log_lines: list[str] = []

    assert runner._keep_published_replies(
        merged, prev, log_lines.append, work=work, ocr_rows={}, source="tuku", period=348
    ) == 1
    assert len(merged[0]["commentsAll"]) == 2, "回复文本必须保留"
    assert any("缺图补下失败" in ln for ln in log_lines), log_lines


def test_no_work_means_no_download(monkeypatch):
    """不传 work（单测/无网环境）→ 不碰网络，只补文本。"""
    from core import scraper as _scraper

    called: list[int] = []
    monkeypatch.setattr(_scraper, "retry_transient_images",
                        lambda *a, **kw: called.append(1) or {"urls": 0, "rescued": 0})

    prev = [_post(22, [_comment(221), _comment(222)])]
    merged = [_post(22, [])]
    runner._keep_published_replies(merged, prev, lambda m: None)
    assert not called, "没传 work 就不该发起下载"
