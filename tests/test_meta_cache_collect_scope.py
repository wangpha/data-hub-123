"""锁住「收集 meta 缓存只从本轮真实产物目录，不让历史回采副本反向覆盖」。

## 根因（2026-12-15 核查）

分片启动时「把两层缓存铺回各 .cache」会预建**两个** `.cache`：
  ① 本轮真实产物根（如 `work/out/澳门_2026_348期/.cache`、`work/out/大港澳/...`）
  ② 历史回采前缀副本（如 `work/out/49图库/澳门_2026_348期/.cache`）
两边灌的是同一份 `details.json` / `replies.json`。采集模块只更新其中一个，
另一个停在上一档的旧版本。

收集阶段原来 `find work/out -type d -name .cache` 无差别 `cp -f`，
于是**旧的那份会盖掉刚写好的** → 下一档 restore 拿到上一档甚至更早的回复/详情缓存。
同一期一天五档，先后顺序不确定，等于随机回退。

实测 348 期 20:35 分片缓存包里只剩 list.json（没把坏数据带出去），
但这颗雷一直埋着。

## 这些测试锁住什么

三个源的分片作业里，「收集两层缓存」步骤的 find 必须排除历史回采目录；
且步骤名字与 OCR 收集都不能丢。
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml

_REPO = Path(__file__).resolve().parents[1]
WORKFLOW = _REPO / ".github" / "workflows" / "crawl.yml"
STEP_NAME = "收集两层缓存（meta 按期 / OCR 跨期）"


def _steps() -> list[tuple[str, list[dict]]]:
    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    out = []
    for job_name, job in (doc.get("jobs") or {}).items():
        steps = [s for s in (job.get("steps") or []) if s.get("name") == STEP_NAME]
        if steps:
            out.append((job_name, steps))
    return out


def test_three_sources_have_the_collect_step():
    found = _steps()
    names = {j for j, _ in found}
    assert names == {"shard_dahkg", "shard_aocai", "shard_tuku"}, f"三个源都要有，实际 {sorted(names)}"
    assert all(len(s) == 1 for _, s in found), "每个作业只应有一个该步骤"


def test_find_excludes_history_backfill_dirs():
    for job, steps in _steps():
        body = steps[0]["run"]
        # 只取真正执行的 for/find 命令，跳过注释里的说明文字
        find_line = next(
            (ln for ln in body.splitlines()
             if "-name .cache" in ln and not ln.lstrip().startswith("#")),
            "",
        )
        assert find_line, f"{job}: 找不到 find .cache 那一行"
        assert "历史回采" in find_line, f"{job}: find 必须排除历史回采目录（旧副本会盖掉新数据）"
        assert "grep -v" in find_line, f"{job}: 排除要用 grep -v 实现"


def test_ocr_collection_still_present():
    for job, steps in _steps():
        body = steps[0]["run"]
        assert "work/ocr-cache/ocr" in body, f"{job}: OCR 缓存收集不能丢"
        assert "work/meta-cache/$PERIOD" in body, f"{job}: meta 缓存收集不能丢"


def test_layer1_excludes_details_and_replies_from_artifact():
    """分片 artifact 的打包命令仍要排除 details.json / replies.json（跨档不带进度缓存）。"""
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "--exclude='*details.json'" in text
    assert "--exclude='*replies.json'" in text
