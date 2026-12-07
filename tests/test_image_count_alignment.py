"""锁住 `_full_image_count` 与 `process_detail` 的口径一致性。

## 背景（2026-12-05 今天 19:50 档实测失败）
`[防线2] 图片对账：声明 398 张 / 实际 428 张 / 不符帖子 1 / 能下到却没下 0 ← 不通过`
→ publish skipped，整档数据没入库。

根因：对账侧 `_full_image_count` 与采集侧 `core/scraper.py::process_detail`
数图片的**图源不一致**。process_detail 有四个图源：

    ① raw["pictureList"]  → detail.pictureList
    ② raw["picture"]      → detail.picture          ← 对账侧曾完全漏读
    ③ item["pictureList"] → list.pictureList        ← 仅当 ①② 都没图时才用
    ④ description HTML    → description.html

而旧实现对账侧只读 ①④，且读了一个**根本不存在的字段** `detailPictureList`。

实测复现（旧实现）：构造 5 张 pictureList + 1 张 picture + 2 张 HTML，
采集侧 = 8 张，对账侧 = 7 张 → 每帖恒差 1 张，多帖累积后某帖超阈值 → 整轮失败。

## 本测试怎么防回归
直接**调用两侧真实实现**做对拍（不是断言某个魔法数字）：
  `len(process_detail(item, raw)["images"])` 必须 == `_full_image_count(raw, item)`
覆盖四个图源的启用条件组合，包括「详情有图时忽略列表行」这个守卫。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
# ⚠ 顺序很关键：仓库路径必须插在**最前**，且工作区只能用于 `core`（仓库无 core 源码）。
#   踩过的坑：先插工作区再插仓库 → `cloud` 包已被工作区副本占用（sys.modules 缓存）
#   → 测到的是旧代码（工作区 cloud/_reconcile.py 比仓库旧一天）。
#   所以：仓库路径 insert(0) 在最前；工作区路径 insert 到**末尾**（只作为 core 的兜底）。
sys.path.insert(0, str(_REPO))


def _find_workspace_src() -> Path:
    """向上找含 core/ 源码的目录（仓库里只有 cloud/core/*.pyc）。

    不用数层级：测试既可能在仓库内跑，也可能在工作区里跑，
    固定 parents[N] 在两种布局下必有一个算错。
    """
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "dahkg.py").is_file():
            return parent
    return Path(__file__).resolve().parents[1]

_WORKSPACE_SRC = _find_workspace_src()
if (_WORKSPACE_SRC / "core" / "scraper.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/scraper.py 源码（口径对拍需要）", allow_module_level=True)

from cloud._reconcile import _full_image_count  # noqa: E402
from core import scraper as sc  # noqa: E402


def test_loaded_from_repo_not_workspace_copy():
    """守住「测试必须测仓库代码」这条底线（否则改完等于没验证）。"""
    import cloud._reconcile as _rc

    loaded = Path(_rc.__file__).resolve()
    assert loaded == (_REPO / "cloud" / "_reconcile.py").resolve(), (
        f"加载的是 {loaded}，应为仓库版 {(_REPO / 'cloud' / '_reconcile.py')}"
    )
    import inspect

    assert "item" in inspect.signature(_full_image_count).parameters, (
        "_full_image_count 必须接受 item 参数（仓库版新签名）"
    )


def _pics(prefix: str, n: int):
    return [{"pictureUrl": f"/{prefix}{i}.png"} for i in range(n)]


#: (用例名, raw(详情), item(列表行))
CASES = [
    (
        "四个图源全有",
        {
            "description": '<img src="/h1.png"><img src="/h2.png">',
            "pictureList": _pics("p", 5),
            "picture": {"pictureUrl": "/single.png"},
        },
        {"pictureList": _pics("l", 3)},
    ),
    ("详情有 pictureList 无 picture", {"pictureList": _pics("p", 4)}, {}),
    ("详情只有 picture 单张", {"picture": {"pictureUrl": "/one.png"}}, {}),
    ("详情全空 → 用列表行", {}, {"pictureList": _pics("l", 3)}),
    ("详情有图 → 忽略列表行（守卫）", {"pictureList": _pics("d", 1)}, {"pictureList": _pics("l", 3)}),
    ("只有 description HTML", {"description": '<img src="/h1.png"><img src="/h2.png">'}, {}),
    ("description 在 item 上", {}, {"description": '<img src="/ih.png">'}),
    ("全空", {}, {}),
    ("pictureList 含非 dict（脏数据）", {"pictureList": [None, "x", {"pictureUrl": "/ok.png"}]}, {}),
    ("picture 非 dict（脏数据）", {"picture": "not-a-dict"}, {}),
]


@pytest.mark.parametrize("name,raw,item", CASES, ids=[c[0] for c in CASES])
def test_full_image_count_matches_process_detail(name, raw, item):
    """对账侧的声明数必须等于采集侧实际产出的正文图数。"""
    proc = sc.process_detail(item, raw)
    got = len(proc["images"])
    declared = _full_image_count(raw, item=item)
    assert declared == got, (
        f"[{name}] 口径不一致：采集侧 {got} 张，对账侧声明 {declared} 张\n"
        f"  采集侧图源={[(i.get('source'), i.get('url')) for i in proc['images']]}"
    )


def test_single_picture_source_is_counted():
    """`raw["picture"]` 单张必须被计入（旧实现完全漏读，是本轮失败主因）。"""
    raw = {"picture": {"pictureUrl": "/only.png"}}
    assert _full_image_count(raw, item={}) == 1, "raw['picture'] 单张必须计入"


def test_item_picture_list_ignored_when_detail_has_images():
    """详情已有图时，列表行的 pictureList 不得再计入（否则声明数偏大）。

    采集侧 `process_detail` 有 `if not images:` 守卫，对账侧必须一致。
    """
    raw = {"pictureList": _pics("d", 2)}
    item = {"pictureList": _pics("l", 5)}
    assert _full_image_count(raw, item=item) == 2, (
        "详情有 2 张时应为 2，不能把列表行 5 张也算进去"
    )
