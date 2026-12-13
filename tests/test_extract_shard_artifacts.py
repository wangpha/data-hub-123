"""合并阶段读分片包（`runner._extract_shard_artifacts`）的结果必须与读法无关（2026-12-14）。

## 背景
20:35 档合并 dahkg 里「读 13 个分片包 + 建 OCR 索引」实测 108 秒。
原因：`getnames()` 之后逐个 `extractfile(name)`，按名字取成员在 tarfile 内部是把全部成员
从头线性找一遍 —— 一片 1.1 万个 OCR 文件，每片上亿次比较。
改成 `for member in t` 顺序读一遍后，按真实规模合成复测 63.1s → 12.0s。

## 这些测试锁住什么
读出来的东西必须和原来一样：每片帖子、每片元数据、OCR 行索引（键 = 路径里 `/images/` 之后的部分）、
列表原始位置、图片成员；空产物包要告警并跳过；坏 JSON、非字典 OCR 文件、非数字帖号都要跳过；
一个产物包都没有时必须直接判失败。
"""
from __future__ import annotations

import io
import json
import sys
import tarfile
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import runner  # noqa: E402


def _tar(path: Path, members: list[tuple[str, object]]) -> Path:
    """members: (成员名, 内容)。内容为 None 表示目录项。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "w:gz") as t:
        for name, body in members:
            if body is None:
                ti = tarfile.TarInfo(name)
                ti.type = tarfile.DIRTYPE
                t.addfile(ti)
                continue
            data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode("utf-8")
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            t.addfile(ti, io.BytesIO(data))
    return path


def _products(shard: int, posts, with_posts: bool = True, with_meta: bool = True) -> list[tuple[str, object]]:
    members = [("out/run_meta.json", {"shard": shard})] if with_meta else []
    members.append(("out/posts.json", {"posts": posts}) if with_posts else ("out/other.json", {"x": 1}))
    return members


def _cache(shard: int, ocr: dict[str, object], list_rows=None, images=("data/images/", "data/images/p.jpg")) -> list[tuple[str, object]]:
    members: list[tuple[str, object]] = [(f"cache-{shard}/.cache/ocr/url-index.json", {"url": "sha"})]
    members += [(f"cache-{shard}/.cache/ocr/{name}", body) for name, body in ocr.items()]
    members += [(f"cache-{shard}/{name}", None if name.endswith("/") else b"\xff\xd8jpeg") for name in images]
    if list_rows is not None:
        members.append((f"cache-{shard}/.cache/list.json", list_rows))
    return members


def test_reads_everything_from_shard_packs(tmp_path):
    work = tmp_path / "work"
    inc = work / "incoming-cache"
    tars = {
        "products_dahkg_0": _tar(inc / "cache-dahkg-0-1" / "cacheout" / "products_dahkg_0.tar.gz",
                                 _products(0, [{"id": 11}, {"id": 12}])),
        "cache_dahkg_0": _tar(inc / "cache-dahkg-0-1" / "cacheout" / "cache_dahkg_0.tar.gz",
                              _cache(0, {
                                  "a.json": {"image": "x/images/a.jpg", "rows": [{"text": "甲"}]},
                                  "bad.json": b"{not json",
                                  "list.json": [1, 2],
                                  "noimg.json": {"rows": [{"text": "没有 image 字段"}]},
                              }, list_rows=[{"articleId": 5}, {"articleId": "x"}, {"id": 7}])),
        "products_dahkg_1": _tar(inc / "cache-dahkg-1-1" / "cacheout" / "products_dahkg_1.tar.gz",
                                 _products(1, [{"id": 21}])),
        "cache_dahkg_1": _tar(inc / "cache-dahkg-1-1" / "cacheout" / "cache_dahkg_1.tar.gz",
                              _cache(1, {"c.json": {"image": "images/c.jpg", "rows": []}},
                                     images=("data/images/", "data/images/q.jpg", ".cache/images/skip.jpg"))),
    }
    logs: list[str] = []
    shard_posts, shard_metas, ocr_rows, list_order, image_members = runner._extract_shard_artifacts(work, "dahkg", logs.append)

    assert shard_posts == [[{"id": 11}, {"id": 12}], [{"id": 21}]]
    assert shard_metas == [{"shard": 0}, {"shard": 1}]
    assert ocr_rows == {"a.jpg": [{"text": "甲"}], "images/c.jpg": []}, (
        "键 = 路径按 /images/ 切开后的一段（路径里没有 /images/ 时就是整个路径）；坏 JSON、非字典、没 image 的都跳过"
    )
    assert list_order == {5: 0, 7: 2}, "列表原始位置按行号；非数字帖号跳过"
    assert image_members == [
        (tars["cache_dahkg_0"], "cache-0/data/images/p.jpg"),
        (tars["cache_dahkg_1"], "cache-1/data/images/q.jpg"),
    ], "目录项与 .cache 下的成员不算图片成员"
    assert any("OCR rows 索引 2 条 / list 原始位置 2 条 / 图片成员 2 个" in line for line in logs)
    assert not any("没有 posts.json" in line for line in logs)


def test_other_source_and_stray_files_are_ignored(tmp_path):
    work = tmp_path / "work"
    inc = work / "incoming-cache"
    _tar(inc / "cache-aocai-0-1" / "cacheout" / "products_aocai_0.tar.gz", _products(0, [{"id": 1}]))
    _tar(inc / "cache-dahkg-0-1" / "cacheout" / "products_dahkg_0.tar.gz", _products(0, [{"id": 99}]))
    (inc / "cache-dahkg-0-1" / "cacheout" / "products_dahkg_0.txt").write_text("not a tar", encoding="utf-8")
    _tar(inc / "cache-dahkg-9-1" / "cacheout" / "cache_dahkg_0.tar.gz",
         _cache(0, {"only.json": {"image": "images/only.jpg", "rows": [{"text": "乙"}]}}, images=()))

    shard_posts, shard_metas, ocr_rows, list_order, image_members = runner._extract_shard_artifacts(work, "dahkg", lambda _m: None)
    assert shard_posts == [[{"id": 99}]] and ocr_rows == {"images/only.jpg": [{"text": "乙"}]}
    assert list_order == {} and image_members == []


def test_products_pack_without_posts_is_reported_and_skipped(tmp_path):
    work = tmp_path / "work"
    inc = work / "incoming-cache"
    _tar(inc / "cache-dahkg-0-1" / "cacheout" / "products_dahkg_0.tar.gz", _products(0, None, with_posts=False))
    _tar(inc / "cache-dahkg-1-1" / "cacheout" / "products_dahkg_1.tar.gz", _products(1, [{"id": 21}], with_meta=False))
    logs: list[str] = []
    shard_posts, shard_metas, *_ = runner._extract_shard_artifacts(work, "dahkg", logs.append)
    assert shard_posts == [[{"id": 21}]], "被 timeout kill 的空产物包跳过，由缺帖逻辑处理"
    assert shard_metas == []
    assert any("products_dahkg_0.tar.gz 里没有 posts.json" in line for line in logs)
    assert any("跳过的空产物包 1 个" in line for line in logs)


def test_no_usable_products_pack_fails_the_merge(tmp_path):
    work = tmp_path / "work"
    inc = work / "incoming-cache"
    _tar(inc / "cache-dahkg-0-1" / "cacheout" / "products_dahkg_0.tar.gz", _products(0, None, with_posts=False))
    with pytest.raises(SystemExit, match="没找到任何分片产物包"):
        runner._extract_shard_artifacts(work, "dahkg", lambda _m: None)


def test_pack_members_are_read_in_one_sequential_pass():
    """读法不许退回「按名字取」：那是把全部成员从头找一遍，一万多个文件时就是上亿次比较。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    start = src.index("def _extract_shard_artifacts(")
    end = src.index("\ndef ", start + 1)
    body = src[start:end]
    assert body.count("for member in t:") == 2, "产物包、缓存包都必须顺序读一遍"
    code = body.split("结果逐条相同。", 1)[1]          # 注释之后才是代码
    assert "getnames()" not in code and "extractfile(name)" not in code
