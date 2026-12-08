"""锁住「URL→sha 索引命中则跳过下载，且 OCR 结果不变」。

## 背景（2026-12-08 用户质问「五个时间段每次都有缓存，为什么还超 30 分钟」）

`sh0.log`（18:00 档 dahkg#0）实测：

    [diag] 本片总耗时 579.6s = OCR 0.0s（0 次新识别 = 全部命中缓存）
           + 下载 0.0s + 其他 579.6s
    [媒体] 下载批次完成 448.1s        ← 真实下载耗时被 diag 记成 0.0s

OCR 缓存 **100% 命中**，慢的是下载。根因：OCR 缓存的 key 是**图片内容 sha256**
（`core/ocr.py::_cache_path`），要算 sha 必须先把图下载下来 →
5 档累积的 OCR 缓存只省 OCR，**完全不省下载**。

修法：用 URL→sha256 索引在下载前判断「这张图的 OCR 结果是否已可复用」，
命中就跳过网络请求。

## 本测试怎么防回归

三件事必须同时成立，缺一就是数据风险：

1. **命中索引的图不发网络请求**（否则修法无效）；
2. **OCR 结果与「下载后识别」逐字一致**（否则数据变了）；
3. **判据保守**：会触发 highres/variant 复核的图**不得**跳过
   （那两类复核要打开本地文件，跳过会丢结果）。
"""
from __future__ import annotations

import json
import sys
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
if (_WORKSPACE_SRC / "core" / "ocr.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/ocr.py 源码", allow_module_level=True)

from core import ocr, scraper  # noqa: E402


def _write_cache(cache_dir: Path, sha: str, rows: list[dict]) -> None:
    """写一份主缓存（格式与 `run_ocr` 写出的完全一致）。"""
    folder = cache_dir / "ocr"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{sha}.json").write_text(
        json.dumps(
            {
                "cacheVersion": ocr.CACHE_VERSION,
                "gridVersion": ocr._GRID_RECOVERY_VERSION,
                "circleVersion": ocr._CIRCLED_CELL_VERSION,
                "ballRowVersion": ocr._BALL_ROW_VERSION,
                "colorRowVersion": ocr._COLOR_ROW_VERSION,
                "numberRowVersion": ocr._NUMBER_ROW_REPAIR_VERSION,
                "image": f"imgs/{sha}.img",
                "sha256": sha,
                "createdAt": "2026-12-08 00:00:00",
                "elapsed": 1.0,
                "items": [],
                "rows": rows,
                "cacheHit": False,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )


#: 明确不需要复核的 rows（no_target：状态不在 {explicit,inherited,inferred_row}）
_ROWS_NO_TARGET = [{"box": [0, 0, 10, 10], "text": "随便一段与本期无关的文字", "score": 0.9}]

#: 会解析出声明的 rows（有 claims → `not claims` 不成立 → 不进复核分支）
_ROWS_WITH_CLAIM = [
    {"box": [0, 0, 10, 10], "text": "342期 杀二肖 猴鸡", "score": 0.9}
]


def test_index_roundtrip(tmp_path):
    """索引能写能读，且只接受 URL→sha 的字符串映射。"""
    mapping = {"https://a/1.png": "aaa", "https://a/2.png": "bbb"}
    assert ocr.save_url_index(tmp_path, mapping) == 2
    assert ocr.load_url_index(tmp_path) == mapping
    # 损坏 / 不存在一律返回空（等价于「无索引」，照常下载）
    assert ocr.load_url_index(tmp_path / "不存在") == {}
    (tmp_path / "ocr" / ocr.URL_INDEX_NAME).write_text("{ 不是 json", encoding="utf-8")
    assert ocr.load_url_index(tmp_path) == {}


def test_index_lives_inside_ocr_dir(tmp_path):
    """索引必须在 `ocr/` 目录内 —— workflow 只 `cp work/ocr-cache/ocr/*.json`。"""
    path = ocr.url_index_path(tmp_path)
    assert path.parent.name == "ocr", (
        f"索引必须放在 ocr/ 目录内（否则 workflow 的 cp 铺回会漏掉它），"
        f"实际在 {path}"
    )


def test_ready_true_for_no_target_rows(tmp_path):
    """no_target 的图可以安全跳过下载。"""
    sha = "a" * 64
    _write_cache(tmp_path, sha, _ROWS_NO_TARGET)
    assert ocr.ocr_cache_ready(tmp_path, sha, 342) is True


def test_ready_true_when_claims_exist(tmp_path):
    """能解析出声明的图不进复核分支 → 可跳过。"""
    sha = "b" * 64
    _write_cache(tmp_path, sha, _ROWS_WITH_CLAIM)
    assert ocr.ocr_cache_ready(tmp_path, sha, 342) is True


def test_ready_false_without_cache(tmp_path):
    """没有缓存一律不跳过（否则会把这张图当已识别 = 数据错误）。"""
    assert ocr.ocr_cache_ready(tmp_path, "c" * 64, 342) is False


def test_ready_false_for_unknown_sha(tmp_path):
    """空 sha 不跳过。"""
    assert ocr.ocr_cache_ready(tmp_path, "", 342) is False


def test_ready_false_when_review_would_trigger(tmp_path):
    """会触发 highres/variant 复核的图**不得**跳过。

    复核要打开本地图片；跳过下载后没文件 → 复核返回 error → 丢结果。
    这类图必须照常下载。
    """
    sha = "d" * 64
    # explicit 状态 + 解析不出声明 → `not claims` 成立 → 会进复核分支
    _write_cache(
        tmp_path,
        sha,
        [{"box": [0, 0, 10, 10], "text": "342期 平特 肖", "score": 0.9}],
    )
    # 复核缓存缺失 → 不跳过
    assert ocr.ocr_cache_ready(tmp_path, sha, 342) is False


def test_download_skips_indexed_url(tmp_path, monkeypatch):
    """命中索引的图不发网络请求，且标记为 cached。"""
    cache_dir = tmp_path / ".cache"
    sha = "e" * 64
    _write_cache(cache_dir, sha, _ROWS_NO_TARGET)
    ocr.save_url_index(cache_dir, {"https://img/x.png": sha})

    fetched: list[str] = []

    def fake_download_image(url, destination, delay, referer=None, **kw):
        fetched.append(url)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(b"\x89PNG")
        return "downloaded"

    monkeypatch.setattr(scraper, "download_image", fake_download_image)

    posts = [
        {
            "articleId": 1,
            "userId": 2,
            "username": "u",
            "title": "t",
            "images": [
                {"url": "https://img/x.png"},      # 命中索引
                {"url": "https://img/y.png"},      # 未命中
            ],
            "replies": [],
            "commentsAll": [],
        }
    ]
    stats = scraper.download_images(
        posts,
        tmp_path,
        workers=2,
        delay=0.0,
        cache_dir=cache_dir,
        target_period=342,
    )
    assert fetched == ["https://img/y.png"], (
        f"命中索引的图不应发网络请求，实际请求了 {fetched}"
    )
    hit, miss = posts[0]["images"]
    assert hit["downloadStatus"] == "cached", (
        f"命中索引的图应标 cached（防线2 的 _OK_STATUS 已含该状态），"
        f"实际 {hit['downloadStatus']}"
    )
    assert hit.get("ocrSha") == sha, "必须带上 sha 供 OCR 侧读缓存"
    assert hit.get("localPath") is None, "跳过的图确实没有本地文件，不能伪造 localPath"
    assert miss["downloadStatus"] == "downloaded"
    assert stats is not None


def test_cached_image_ocr_matches_direct_cache_read(tmp_path):
    """跳过下载的图，OCR 结果必须与「直接读缓存」逐字一致。

    这是数据完整性的底线：跳过下载不能改变任何识别结果。
    """
    cache_dir = tmp_path / ".cache"
    sha = "f" * 64
    _write_cache(cache_dir, sha, _ROWS_WITH_CLAIM)

    result = ocr.analyze_image(
        "",                      # 没有本地文件
        342,
        cache_dir,
        inherited=True,
        context_title="",
        source="正文图片",
        known_sha=sha,
    )
    assert result.get("status") != "error", (
        f"跳过下载的图必须能出结果，实际 {result.get('error')}"
    )
    assert result.get("cacheHit") is True
    assert result.get("sha256") == sha
    # 与「有文件时读同一份缓存」的结果逐字一致：
    # analyze_image 的返回结构里 OCR 行叫 evidenceRows（不是 rows）。
    direct = ocr._read_cache(ocr._cache_path(cache_dir, sha))
    assert direct is not None
    cached_rows = direct.get("rows")
    evidence = result.get("evidenceRows")
    assert evidence is not None, "必须带出 OCR 行，否则下游文字版会缺内容"
    assert [row.get("text") for row in evidence] == [
        row.get("text") for row in cached_rows
    ], "跳过下载不得改变任何一行 OCR 结果"
    assert result.get("fullText") == "\n".join(
        row.get("text") or "" for row in cached_rows
    )
