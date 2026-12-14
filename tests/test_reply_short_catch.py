"""锁住「回复抓取的短返回不许被当成完整结果」。

## 根因（2026-12-14 348 期 20:35 档实测）

图库 16 帖的回复在 20:35 档退回上一档（18:00）的旧值，`commentsComplete` 仍是 `True`：

    43193731: 18:00 cc=2/all=2 → 19:50 cc=8/all=8 → 20:35 cc=9/all=2  ← 退回 18:00 的两条
    43190467: 18:00 cc=12/all=12 → 19:50 cc=14/all=14 → 20:35 cc=19/all=12
    43189378: 四档全部 cc=1/all=0/complete=True（源站有 1 条）

直连源站实测（2026-12-15）：
- 43193731 此刻 commentCount=10，连抓 6 轮第一页稳定 10 条 —— 源站没删评论；
- 20:35 分片原始产物本身就是 `cc=9/all=2/complete=True`（不是合并阶段退化的）；
- 分片缓存包里没有 `replies.json`（`--exclude` 生效），所以不是缓存串档。

两条互相放大的缺陷：

1. `fetch_post_comments` 用 `len(first)` 当"满页"标准。首屏被站点截断成 2 条时，
   `len(last) >= 2` 恒成立 → 自洽地认为"已经到底"，返回 2 条。
2. 写缓存时 `commentCount` 记的是**声明条数**（9），不是实际抓到的条数（2）。
   下一档 `cached.commentCount(9) == post["comments"](9)` 判定缓存有效
   → 之后每一档都原样复用这 2 条，`commentsComplete` 一直为 True。

## 这些测试锁住什么

- 首屏返回条数少于声明数时，必须继续往后翻（不能拿首屏条数当满页标准）。
- 缓存里的 `commentCount` 必须是**实际抓到的条数**，这样短抓在下一次会被判失效重抓。
- 声明条数 == 实抓条数时，`commentCount` 与 `declaredCount` 一致（不误报失效）。
- 只增加抓取：翻页次数与抓取条数都不许比原实现更少。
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


def _comment(cid: int) -> dict:
    return {
        "id": cid,
        "userId": 100,
        "content": f"评论 {cid}",
        "createTime": 1797000000000 + cid,
        "pictureList": [],
    }


class _FakeSite:
    """按页码返回评论；记录真实被请求过哪些页。"""

    def __init__(self, total: int, first_page: int, page_size: int = 10):
        self.total = total
        self.first_page = first_page
        self.page_size = page_size
        self.requested: list[int] = []
        self._ids = [_comment(1000 + i) for i in range(total)]

    def page(self, post: dict, page: int, delay: float) -> list[dict]:
        self.requested.append(page)
        if page == 1:
            return self._ids[: self.first_page]
        start = self.first_page + (page - 2) * self.page_size
        return self._ids[start : start + self.page_size]


def _install(monkeypatch, site: _FakeSite) -> None:
    monkeypatch.setattr(scraper, "_comment_page", site.page)


def test_truncated_first_page_keeps_paging(monkeypatch):
    """首屏只给 2 条、声明 9 条：必须继续翻页取满，不能把 2 条当完整。"""
    site = _FakeSite(total=9, first_page=2)
    _install(monkeypatch, site)
    post = {"articleId": 1, "comments": 9, "lotteryType": 2}

    got = scraper.fetch_post_comments(post, 0.0)

    assert len(got) == 9, f"首屏被截断成 2 条后应继续翻页取满，实际 {len(got)} 条"
    assert max(site.requested) > 1, "必须真的请求过第 2 页及以后"


def test_normal_first_page_still_stops_at_the_end(monkeypatch):
    """正常情况（首页 10 条、共 25 条）：取满 25 条后不再空转发请求。"""
    site = _FakeSite(total=25, first_page=10)
    _install(monkeypatch, site)
    post = {"articleId": 2, "comments": 25, "lotteryType": 2}

    got = scraper.fetch_post_comments(post, 0.0)

    assert len(got) == 25
    assert max(site.requested) <= 5, f"不该空翻到很后面的页，实际请求到第 {max(site.requested)} 页"


def test_cache_records_fetched_count_not_declared(monkeypatch):
    """缓存里的 commentCount 必须是实际抓到的条数（短抓才能在下一次被判失效）。"""
    site = _FakeSite(total=2, first_page=2)  # 源站此刻只给 2 条，声明 9 条
    _install(monkeypatch, site)
    post = {"articleId": 3, "comments": 9, "lotteryType": 2, "userId": 100}
    cache = {"version": scraper.REPLY_CACHE_VERSION, "posts": {}}

    results, stats = scraper.fetch_replies(
        [post], cache, workers=1, delay=0.0, refresh=False, enabled=True, progress_interval=999
    )

    entry = cache["posts"]["3"]
    assert entry["commentCount"] == len(results["3"]) == 2, (
        f"commentCount 应记实际抓到条数 2，实际 {entry['commentCount']}"
    )
    assert entry["declaredCount"] == 9, "声明条数要单独留一份，便于对账"
    assert stats["fetched"] == 1


def test_short_cache_is_refetched_next_round(monkeypatch):
    """上一档短抓留下的缓存（commentCount=2）遇到声明 9 条时必须重抓，不许复用。"""
    site = _FakeSite(total=9, first_page=10)  # 这一档源站恢复正常
    _install(monkeypatch, site)
    post = {"articleId": 4, "comments": 9, "lotteryType": 2, "userId": 100, "updateTime": 123}
    cache = {
        "version": scraper.REPLY_CACHE_VERSION,
        "posts": {
            "4": {
                "commentCount": 2,  # 上一档短抓留下的
                "fetchedAt": "2026-12-14 12:44:37",
                "comments": [_comment_response(2000), _comment_response(2001)],
                "updateTime": 123,
                "nestedSignature": "",
            }
        },
    }

    results, stats = scraper.fetch_replies(
        [post], cache, workers=1, delay=0.0, refresh=False, enabled=True, progress_interval=999
    )

    assert stats["fetched"] == 1, f"短缓存必须重抓，实际 cached={stats['cached']} fetched={stats['fetched']}"
    assert len(results["4"]) == 9, f"重抓后应有 9 条，实际 {len(results['4'])}"


def _comment_response(cid: int) -> dict:
    """缓存里存的形态（已 normalize 过）。"""
    return {
        "commentId": cid,
        "id": cid,
        "userId": 100,
        "content": f"评论 {cid}",
        "images": [],
        "secondLevelCount": 0,
    }


def test_full_cache_is_still_reused(monkeypatch):
    """缓存条数等于声明条数、且没有变化信号时，仍然复用（不许退化成全部重抓）。"""
    site = _FakeSite(total=9, first_page=10)
    _install(monkeypatch, site)
    post = {"articleId": 5, "comments": 9, "lotteryType": 2, "userId": 100, "updateTime": 456}
    cached_comments = [_comment_response(3000 + i) for i in range(9)]
    cache = {
        "version": scraper.REPLY_CACHE_VERSION,
        "posts": {
            "5": {
                "commentCount": 9,
                "declaredCount": 9,
                "fetchedAt": "2026-12-14 12:44:37",
                "comments": cached_comments,
                "updateTime": 456,
                "nestedSignature": scraper._nested_signature(cached_comments),
            }
        },
    }

    results, stats = scraper.fetch_replies(
        [post], cache, workers=1, delay=0.0, refresh=False, enabled=True, progress_interval=999
    )

    assert stats["cached"] == 1 and stats["fetched"] == 0, (
        f"完整缓存应复用，实际 cached={stats['cached']} fetched={stats['fetched']}"
    )
    assert results["5"] == cached_comments


def test_poisoned_empty_cache_is_refetched(monkeypatch):
    """旧缓存里「commentCount=声明数、comments=空」的毒条目必须重抓，不许复用空列表。

    实测 43189378：四档 comments=1 / commentsAll=0，源站现在能抓到 1 条。
    旧代码写缓存时 commentCount 记的是声明数（1），comments 是短抓的 []；
    只加「写入记实际条数」还不够 —— 这条毒缓存仍满足 commentCount==post["comments"]
    且 updateTime 没变，会被一直复用。所以读取侧也必须校验：缓存条数不得少于声明数。
    """
    site = _FakeSite(total=1, first_page=1)
    _install(monkeypatch, site)
    post = {"articleId": 6, "comments": 1, "lotteryType": 2, "userId": 100, "updateTime": 777}
    cache = {
        "version": scraper.REPLY_CACHE_VERSION,
        "posts": {
            "6": {
                "commentCount": 1,          # 旧代码记的声明数
                "fetchedAt": "2026-12-14 12:44:37",
                "comments": [],             # 短抓的空列表
                "updateTime": 777,
                "nestedSignature": "",
            }
        },
    }

    results, stats = scraper.fetch_replies(
        [post], cache, workers=1, delay=0.0, refresh=False, enabled=True, progress_interval=999
    )

    assert stats["fetched"] == 1, f"毒缓存必须重抓，实际 cached={stats['cached']} fetched={stats['fetched']}"
    assert len(results["6"]) == 1, f"重抓后应有 1 条，实际 {len(results['6'])}"


def test_cache_shorter_than_declared_is_refetched(monkeypatch):
    """缓存条数 < commentCount（短抓残留）同样要重抓。"""
    site = _FakeSite(total=9, first_page=10)
    _install(monkeypatch, site)
    post = {"articleId": 7, "comments": 9, "lotteryType": 2, "userId": 100, "updateTime": 888}
    cache = {
        "version": scraper.REPLY_CACHE_VERSION,
        "posts": {
            "7": {
                "commentCount": 9,
                "fetchedAt": "2026-12-14 12:44:37",
                "comments": [_comment_response(7000), _comment_response(7001)],  # 只有 2 条
                "updateTime": 888,
                "nestedSignature": "",
            }
        },
    }

    results, stats = scraper.fetch_replies(
        [post], cache, workers=1, delay=0.0, refresh=False, enabled=True, progress_interval=999
    )

    assert stats["fetched"] == 1, f"条数不足的缓存必须重抓，实际 cached={stats['cached']}"
    assert len(results["7"]) == 9
