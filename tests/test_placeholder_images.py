"""锁住「源站占位图凑数」不被判成漏图。

## 背景（2026-12-07 12:00 档实测失败）
```
[防线2] 图片对账：声明 1561 张 / 实际 1342 张 / 不符帖子 22 /
        能下到却没下 0 / 源站404或空 0  ← 不通过
```
→ 合并 dahkg failure → publish skipped → **整档数据未入库**。

逐帖核对源站原始数据后确认：那 22 帖**全部**是同一形态 ——
列表行 `imgTotal=9`，但详情 `img` 字段里是同一个 `.../404.png` 重复 9 次：

    img = ".../404.png,.../404.png,.../404.png"  (×9)

采集侧 `core/scraper.py::add_image` 按 URL 去重 → 只留 1 张；
该占位图本身 HTTP 200 + image/png，**下载成功**。
所以：我们没有漏图、没有下错，只是源站声明数与真实图数不符。

## 本测试防什么回归
1. `_only_placeholder_images` 的判据必须保守 —— 多张**不同**图绝不豁免，
   否则真漏图会被静默放过（那比误杀更危险）。
2. `reconcile_images` 端到端：占位图帖计入 `placeholderPostsCount`，
   且 `passed` 仍为 True。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
# 仓库路径必须在最前：否则 `cloud` 会被工作区旧副本占用（sys.modules 缓存）
sys.path.insert(0, str(_REPO))

from cloud import _reconcile as rec  # noqa: E402


def test_loaded_from_repo_not_workspace_copy():
    """守住「测试必须测仓库代码」这条底线。"""
    loaded = Path(rec.__file__).resolve()
    assert loaded == (_REPO / "cloud" / "_reconcile.py").resolve(), (
        f"加载的是 {loaded}，应为仓库版 {(_REPO / 'cloud' / '_reconcile.py')}"
    )


# ---------------------------------------------------------------- 判据单测
@pytest.mark.parametrize(
    "urls,expected,why",
    [
        (["https://x/404.png"], True, "单张占位图"),
        (["https://x/404.png", "https://x/404.png"], True, "同一占位图重复"),
        (["https://x/placeholder.png"], True, "文件名含 placeholder"),
        (["https://x/default.png"], True, "文件名含 default"),
        (["https://x/a.png"], False, "单张正常图 —— 不豁免"),
        (["https://x/a.png", "https://x/b.png"], False, "两张不同图 —— 不豁免"),
        (["https://x/404.png", "https://x/a.png"], False, "占位图+真图 —— 不豁免"),
        ([], False, "无图 —— 不豁免"),
    ],
)
def test_only_placeholder_images(urls, expected, why):
    body = [{"url": u} for u in urls]
    assert rec._only_placeholder_images(body) is expected, why


def test_placeholder_check_ignores_blank_urls():
    """空 URL 不应被算成「一张图」，否则单张占位图会被误判成多图。"""
    body = [{"url": "https://x/404.png"}, {"url": ""}, {}]
    assert rec._only_placeholder_images(body) is True


# ---------------------------------------------------------------- 端到端
def _post(aid, imgs, text="正文"):
    return {
        "articleId": aid,
        "text": text,
        "images": [{"url": u, "downloadStatus": "downloaded"} for u in imgs],
        "replies": [],
    }


def test_placeholder_post_does_not_fail_reconcile():
    """占位图帖（声明 9 / 实际 1）必须计入 placeholder，且整轮通过。"""
    posts = [_post(1001, ["https://x/404.png"] * 1)]
    scan = {"unionMeta": {"1001": {"imgTotal": 9}}}
    res = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=False)
    assert res["placeholderPostsCount"] == 1, res.get("placeholderPosts")
    assert res["mismatchPosts"] == 0
    assert res["passed"] is True, res


def test_real_missing_images_still_fail():
    """真漏图（声明 9 / 实际 1，但那张是真图）必须仍然判失败。"""
    posts = [_post(1002, ["https://x/real.png"])]
    scan = {"unionMeta": {"1002": {"imgTotal": 9}}}
    res = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=False)
    assert res["placeholderPostsCount"] == 0
    assert res["mismatchPosts"] == 1, "真漏图不能被占位图豁免放过"
    assert res["passed"] is False


def test_mixed_posts_only_placeholder_ones_exempt():
    """同一批里：占位图帖豁免、真漏图帖判失败 —— 不能整批放过。"""
    posts = [
        _post(2001, ["https://x/404.png"]),
        _post(2002, ["https://x/real.png"]),
    ]
    scan = {"unionMeta": {"2001": {"imgTotal": 9}, "2002": {"imgTotal": 9}}}
    res = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=False)
    assert res["placeholderPostsCount"] == 1
    assert res["mismatchPosts"] == 1
    assert res["passed"] is False
