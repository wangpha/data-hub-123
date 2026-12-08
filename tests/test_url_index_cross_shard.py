"""锁住「URL→sha 索引必须跨分片取并集，不能被同名文件覆盖」。

## 背景（2026-12-08 实测 69 张已识别的图被重新识别）

两个缺陷叠加：

1. **`cloud/merge_caches.py` 覆盖索引**：`url-index.json` 在 `ocr/` 目录里，
   而该函数对 `ocr/*` 一律「`if not dst.exists()` 就复制」→ **同名文件只有
   第一份进得来**，其余 13 个分片的 URL→sha 映射全部丢失。

2. **索引按分片隔离**：它只存在 `ocr-pool-<源>-sh<片>` 里。但 plan 的
   「按用户分组」**跨轮不稳定**（实测分片作者数从 9 变 23、11 变 20），
   同一批帖子换片后拿不到索引 → 重新下载 + 重新 OCR。

实测后果：第二轮 1026 张图里有 69 张是第一轮已识别的，**结果与第一轮逐字相同**
（纯性能损失，不是数据错误），但违背「已识别的不重复识别」。

## 本测试怎么防回归
直接调用真实 `merge_caches` / `_merge_url_index`，构造多份分片索引，
断言合并后是**并集**而不是「第一份」。
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _merge_url_index, merge_caches  # noqa: E402


def _shard(root: Path, urls: dict[str, str]) -> Path:
    """造一份分片缓存：`<root>/澳门_2026_343期/.cache/ocr/url-index.json`。

    ⚠ 目录层级必须与真实分片一致：`merge_caches` 用
    `cache_dir.parent.relative_to(root)` 算相对路径（`cache_dir` 是 `.cache`），
    多套一层会导致目标路径不同。
    """
    ocr = root / "澳门_2026_343期" / ".cache" / "ocr"
    ocr.mkdir(parents=True, exist_ok=True)
    (ocr / merge_caches.URL_INDEX_NAME).write_text(
        json.dumps({"urls": urls}, ensure_ascii=False), encoding="utf-8"
    )
    # 顺带放一个普通 OCR 缓存文件，确认没被索引逻辑影响
    (ocr / "deadbeef.json").write_text("{}", encoding="utf-8")
    return ocr


def test_merge_caches_unions_url_index(tmp_path):
    """多份分片索引必须取并集（原来只保留第一份）。"""
    s1 = tmp_path / "s1"
    s2 = tmp_path / "s2"
    _shard(s1, {"https://a/1.png": "shaA", "https://a/2.png": "shaB"})
    _shard(s2, {"https://b/1.png": "shaC"})

    target = tmp_path / "tgt"
    merge_caches.merge_caches(target, [s1, s2])

    out = (
        target / "澳门_2026_343期" / ".cache" / "ocr" / merge_caches.URL_INDEX_NAME
    )
    assert out.is_file(), "合并后必须有 url-index.json"
    urls = json.loads(out.read_text(encoding="utf-8"))["urls"]
    assert len(urls) == 3, f"必须是 3 条并集，实际 {len(urls)}：{urls}"
    assert urls["https://a/1.png"] == "shaA"
    assert urls["https://a/2.png"] == "shaB"
    assert urls["https://b/1.png"] == "shaC", "第二份分片的索引不得丢失"


def test_merge_caches_keeps_ocr_files(tmp_path):
    """索引并集不能影响普通 OCR 缓存文件的复制。"""
    s1 = tmp_path / "s1"
    s2 = tmp_path / "s2"
    _shard(s1, {"https://a/1.png": "shaA"})
    _shard(s2, {"https://b/1.png": "shaC"})
    # 两片各有一个不同名的 OCR 缓存
    (s1 / "澳门_2026_343期" / ".cache" / "ocr" / "aaa.json").write_text(
        "{}", encoding="utf-8"
    )
    (s2 / "澳门_2026_343期" / ".cache" / "ocr" / "bbb.json").write_text(
        "{}", encoding="utf-8"
    )

    target = tmp_path / "tgt"
    merge_caches.merge_caches(target, [s1, s2])
    ocr = target / "澳门_2026_343期" / ".cache" / "ocr"
    assert (ocr / "aaa.json").is_file()
    assert (ocr / "bbb.json").is_file()


def test_merge_caches_ignores_corrupt_index(tmp_path):
    """损坏的索引不得让整个合并失败。"""
    s1 = tmp_path / "s1"
    s2 = tmp_path / "s2"
    _shard(s1, {"https://a/1.png": "shaA"})
    bad = s2 / "澳门_2026_343期" / ".cache" / "ocr"
    bad.mkdir(parents=True, exist_ok=True)
    (bad / merge_caches.URL_INDEX_NAME).write_text("{ 不是 json", encoding="utf-8")

    target = tmp_path / "tgt"
    merge_caches.merge_caches(target, [s1, s2])
    out = (
        target / "澳门_2026_343期" / ".cache" / "ocr" / merge_caches.URL_INDEX_NAME
    )
    urls = json.loads(out.read_text(encoding="utf-8"))["urls"]
    assert urls == {"https://a/1.png": "shaA"}, "坏的那份被跳过，好的保留"


def test_merge_url_index_prefers_own(tmp_path):
    """分片并入跨片索引时，本片条目优先（本片的 sha 是本轮实测的）。"""
    dst = tmp_path / "ocr"
    dst.mkdir()
    (dst / "url-index.json").write_text(
        json.dumps({"urls": {"https://a/1.png": "shaOwn", "https://c/1.png": "shaC"}}),
        encoding="utf-8",
    )
    shared = tmp_path / "shared.json"
    shared.write_text(
        json.dumps({"urls": {"https://a/1.png": "shaShared", "https://a/2.png": "shaB"}}),
        encoding="utf-8",
    )

    own, shr, merged = _merge_url_index.merge_index(dst, shared)
    assert (own, shr, merged) == (2, 2, 3)
    urls = json.loads((dst / "url-index.json").read_text(encoding="utf-8"))["urls"]
    assert urls["https://a/1.png"] == "shaOwn", "冲突时本片优先"
    assert urls["https://a/2.png"] == "shaB", "跨片条目必须补进来"
    assert urls["https://c/1.png"] == "shaC", "本片条目必须保留"


def test_merge_url_index_without_shared(tmp_path):
    """没有跨片索引时不动本片（首档场景）。"""
    dst = tmp_path / "ocr"
    dst.mkdir()
    (dst / "url-index.json").write_text(
        json.dumps({"urls": {"https://a/1.png": "shaA"}}), encoding="utf-8"
    )
    own, shr, merged = _merge_url_index.merge_index(dst, tmp_path / "不存在.json")
    assert (own, shr, merged) == (1, 0, 1)


def test_merge_url_index_both_empty(tmp_path):
    """两边都空时不写文件、不报错。"""
    dst = tmp_path / "ocr"
    dst.mkdir()
    own, shr, merged = _merge_url_index.merge_index(dst, tmp_path / "不存在.json")
    assert (own, shr, merged) == (0, 0, 0)
    assert not (dst / "url-index.json").exists()


def test_workflow_has_cross_shard_index_steps():
    """workflow 必须有「merge 保存 + 分片恢复」两端的跨片索引步骤。

    只改 merge_caches 不够：分片下一档 restore 的仍是自己那片的索引，
    必须有独立的、不按片隔离的缓存层。
    """
    import yaml

    wf = yaml.safe_load(
        (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    )
    shard_steps = " ".join(
        str(s.get("name") or "")
        for s in wf["jobs"]["shard_dahkg"].get("steps") or []
    )
    merge_steps = " ".join(
        str(s.get("name") or "")
        for s in wf["jobs"]["merge_dahkg"].get("steps") or []
    )
    assert "恢复跨片共享的 URL→sha 索引" in shard_steps, (
        "分片必须恢复跨片索引，否则换片后仍会重复识别"
    )
    assert "把跨片索引并入本片缓存池" in shard_steps
    assert "保存跨片共享的 URL→sha 索引" in merge_steps, (
        "merge 必须把全量索引存成不按片隔离的缓存层"
    )
    assert "写回跨片索引缓存" in merge_steps
