"""锁住流程分工：分片没做完就是分片失败，merge 不接手、不补抓、不推下一档。

## 为什么（用户 2026-12-12 明确的流程）

指挥官分配用户 → 分片负责扫描/下载/OCR/产出缓存 → merge 只整合分片产出。
把分片没完成的交给 merge 是越权；失败就查原因、解决原因。

## 此前的实际行为（有日志实证）

- run 48784529254（12-11 20:40）dahkg：分片截断 32 帖 → merge「开始按 id 补抓」→
  补出无图的壳 → 防线2「能下到却没下 150」→ 整轮 failure。
- run 48759413034（12-11 18:00）aocai：分片截断 328 帖 → merge 没补出带图的帖 →
  防线1/2 都没查出来 → 整轮标 success 但缺 328 帖。
- 341 期：同样的补抓路径产出 189 帖空壳（无评论、无图内文字）。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))


def _runner() -> str:
    return (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")


def test_merge_has_no_refetch_of_shard_leftovers():
    src = _runner()
    assert "开始按 id 补抓" not in src, "merge 不得替分片补抓它没做完的帖"
    assert "def _refetch_full_post" not in src, (
        "_refetch_full_post 是 merge 替分片抓详情+回复的函数，已整段删除，不得恢复"
    )


def test_unfinished_from_shards_fails_the_slot():
    src = _runner()
    i = src.index("_unfinished_ids = _collect_unfinished(work, source, log)")
    block = src[i:i + 3000]
    j = block.index("if _unfinished_ids:")
    assert "本档判不通过；merge 只整合，不接手分片的采集" in block[j:j + 3000], (
        "分片留下未完成清单时，merge 必须直接把本档判不通过"
    )
    assert "passed = False" in block[j:j + 3000]
    # 源站已删帖（详情接口无有效响应，任何分片都采不到、重采也采不到）不得把整档假判失败
    # （run 49105962144 实测：19:50 档 aocai 2 帖被源站删除 → unfinished → 整档不发布）。
    # 豁免必须用数量断言段已 probe_details 求证的 _gone_deleted_ids，且发生在判死之前。
    assert "_gone_deleted_ids" in block[j:j + 3000]
    assert block.index("_gone_deleted_ids", j) < block.index("passed = False", j), (
        "先剔除已求证删帖，再对真未完成的判不通过"
    )


def test_shard_still_reports_what_it_left():
    """分片自己必须如实写出未完成清单（供 merge 判不通过、供人查原因）。"""
    src = _runner()
    assert '"unfinished" / f"unfinished_{source}_{shard_index}.json"' in src
    assert "因容量截断未处理" in src
