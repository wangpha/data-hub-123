"""锁住 2026-12-20 19:50 档 aocai#0 失败的两处根因修复。

## 根因（12-20 实测，run 50621291542 / 50624136910）

1. 分片把图片标成 `not_processed / budget_skipped` 后照旧宣称「本片无遗漏」并删掉预写 unfinished；
   2026-12-21 8c6ddae 加了 `_collect_budget_skipped_posts` 检测，但取帖号只读
   `id/postId/tid` —— 真实产物（三源）的主键是 `articleId`，检测结果恒为空集（形同虚设）。
2. OCR 缓存池铺回/回收用 `cp ... ocr/*.json` 通配：目录里 ~3.27 万个 json 时参数展开超
   ARG_MAX（约 4MB），bash 子进程的报错又被 `2>/dev/null` 吞掉 → 静默 0 拷贝。
   aocai#0 的池子从 12:00 起一直停在 31645（回收 +0/+3），每档都要重认约 1000 张图；
   19:50 撞上慢 CPU（Xeon 8573C 约 1.1 秒/图）→ 预算 1500s 截断 424 张 → 合并失败。
3. 并发上限 20 = 分片 + 1 Watchdog + 1 闹钟 → 分片总数必须保持 18；
   8c6ddae 的 aocai:5 会让总数变 20 片，挤占 Watchdog/闹钟并发位。
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import yaml

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import runner  # noqa: E402

_WORKFLOW = _REPO / ".github" / "workflows" / "crawl.yml"


def _write_posts(root: Path, posts: list[dict]) -> None:
    d = root / "澳彩交流" / "澳门_2026_354期"
    d.mkdir(parents=True, exist_ok=True)
    (d / "posts.json").write_text(
        json.dumps({"meta": {"period": 2026354}, "posts": posts}, ensure_ascii=False),
        encoding="utf-8",
    )


def test_collect_budget_skipped_posts_reads_real_article_id(tmp_path):
    """真实产物主键是 articleId；图片/回复/楼中楼的 ocr.status 命中都必须被检出。"""
    _write_posts(tmp_path, [
        {"articleId": 101, "images": [
            {"url": "u1", "ocr": {"status": "not_processed", "error": "budget_skipped"}},
        ]},
        {"articleId": 102, "images": [{"url": "u2", "ocr": {"status": "explicit", "fullText": "x"}}]},
        {"articleId": 103, "replies": [
            {"images": [{"ocr": {"status": "budget_skipped"}}]},
        ]},
        {"articleId": 104, "commentsAll": [
            {"secondLevelComments": [{"images": [{"ocr": {"status": "not_processed"}}]}]},
        ]},
    ])
    assert runner._collect_budget_skipped_posts(tmp_path) == {101, 103, 104}


def test_collect_budget_skipped_posts_clean_product_is_empty(tmp_path):
    _write_posts(tmp_path, [
        {"articleId": 201, "images": [{"ocr": {"status": "explicit", "fullText": "01 02"}}]},
        {"articleId": 202, "images": [{"ocr": {"status": "no_text"}}]},
        {"articleId": 203, "images": [{"ocr": {}}]},  # 空 ocr 不是预算跳过（另有防线）
    ])
    assert runner._collect_budget_skipped_posts(tmp_path) == set()


def test_do_shard_reports_skipped_ocr_posts_as_unfinished():
    """do_shard 必须把未处理图片的帖并进 _miss（写 unfinished），且发生在「删除预写 unfinished」之前。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    call = src.index("_ocr_incomplete = _collect_budget_skipped_posts(out_root)")
    merge = src.index("_ocr_incomplete", call)  # 占位防误删
    assert "_miss = sorted(set(int(x) for x in _miss) | {int(x) for x in _ocr_incomplete})" in src[call:call + 900]
    unfinished = src.index('unfinished_{source}_{shard_index}.json', call)
    delete_pre = src.index("if _pre_unfinished.exists():", call)
    assert merge < unfinished < delete_pre, "未处理图片必须在写 unfinished 与删预写之前并入 _miss"
    assert "if _miss:" in src[call:unfinished], "有 _miss 时不能走删除预写 unfinished 的分支"


def _wf_jobs_with_step(step_name: str) -> dict[str, str]:
    doc = yaml.safe_load(_WORKFLOW.read_text(encoding="utf-8"))
    out = {}
    for job_name, job in (doc.get("jobs") or {}).items():
        for s in job.get("steps") or []:
            if s.get("name") == step_name:
                out[job_name] = s.get("run") or ""
    return out


def test_cache_restore_uses_find_exec_not_glob():
    """池子 >30k 文件后 `cp ... *.json` 会超 ARG_MAX 且错误被吞；必须改用 find -exec + 分批。"""
    for job_name, body in _wf_jobs_with_step("把两层缓存铺回各 .cache 目录").items():
        assert "cp -n work/ocr-cache/ocr/*.json" not in body, f"{job_name}: 仍用通配拷贝（超 ARG_MAX 会静默 0 拷贝）"
        assert 'find work/ocr-cache/ocr -maxdepth 1 -type f -name \'*.json\' -exec cp -n -t "$d/ocr/" {} +' in body, job_name


def test_cache_collect_uses_find_exec_not_glob():
    for job_name, body in _wf_jobs_with_step("收集两层缓存（meta 按期 / OCR 跨期）").items():
        assert 'cp -f "$d"/ocr/*.json' not in body, f"{job_name}: 仍用通配拷贝（超 ARG_MAX 会静默丢结果）"
        assert 'find "$d/ocr" -maxdepth 1 -type f -name \'*.json\' -exec cp -f -t work/ocr-cache/ocr/ {} +' in body, job_name


def test_shard_map_keeps_total_at_18_for_20_job_cap():
    """并发上限 20 = 分片 + Watchdog + 闹钟；分片总数必须 18，aocai 至少 4 片留冷启动余量。"""
    doc = yaml.safe_load(_WORKFLOW.read_text(encoding="utf-8"))
    raw = doc["env"]["SHARD_MAP"]
    m = {k.strip(): int(v) for k, _, v in (p.partition(":") for p in raw.split(","))}
    assert sum(m.values()) == 18, f"分片总数必须 18（当前 {m}），否则挤占 Watchdog/闹钟并发位"
    assert m.get("aocai", 0) >= 4 and m.get("dahkg", 0) >= 1 and m.get("tuku", 0) >= 2, m
    text = _WORKFLOW.read_text(encoding="utf-8")
    assert 'for src, default in (("dahkg", 12), ("aocai", 4), ("tuku", 2)):' in text, "JobP 兜底默认值要与 SHARD_MAP 一致"
