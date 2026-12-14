"""锁住「产物保留期数 = 27」这个线上口径（2026-12-15 从 30 调下来）。

## 为什么改成 27

数据仓 git 历史按「每档重写当期 3 个包」累积：单期三源合计从 320~342 期平均
61.6 MiB 涨到 343~348 平均 114.3 MiB，历史日增约 0.57 GiB。
仓库 2026-12-15 已 10.43 GiB（超 GitHub 建议的 10 GB），其中当前树只占 2.08 GiB，
其余 8.35 GiB 是历史里被覆盖的旧版包。保留期数缩到 27 只是缩短窗口，
不动发布/合并/防线/桌面同步任何逻辑。

## 这些测试锁住什么

- `crawl.yml` 传给 cleanup 的是 `--keep-periods 27`（不是 30）。
- `runner.py` 的 argparse 默认值也是 27（避免两套口径）。
- 用真实布局（29 期，dahkg 缺 330）跑轮转：各源剩 27 期，只删最旧的 320/321。
- 桌面同步的 `diff_missing` 只算「远端有、本地缺」，远端减少期数不会删本地。
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _cleanup  # noqa: E402

WORKFLOW = _REPO / ".github" / "workflows" / "crawl.yml"
KEEP = 27


def _cleanup_step_run() -> str:
    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = doc["jobs"]["cleanup"]["steps"]
    for st in steps:
        if "清理轮转" in str(st.get("name") or ""):
            return str(st.get("run") or "")
    raise AssertionError("crawl.yml 里找不到 cleanup 的「清理轮转」步骤")


def test_workflow_passes_27():
    run = _cleanup_step_run()
    assert f"--keep-periods {KEEP}" in run, f"cleanup 必须传 --keep-periods {KEEP}，实际：{run!r}"
    assert "--keep-periods 30" not in run, "不许残留 30 的口径"
    assert "--keep-days 2" in run, "图片 2 天轮转不许一起改"


def test_workflow_step_name_reflects_27():
    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    names = [str(s.get("name") or "") for s in doc["jobs"]["cleanup"]["steps"]]
    assert any(f"产物 {KEEP} 期" in n for n in names), f"步骤名要与实际一致，实际 {names}"


def test_runner_default_is_27():
    """argparse 默认值必须同口径，否则本地 --cleanup 不带参时按 30 删。"""
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert f'parser.add_argument("--keep-periods", type=int, default={KEEP})' in src


def test_rotation_keeps_27_and_drops_only_oldest(tmp_path):
    """真实布局（320~348，dahkg 缺 330）：各源剩 27 期，只删最旧的两期。"""
    data = tmp_path / "data"
    for src in ("dahkg", "aocai", "tuku"):
        d = data / src
        d.mkdir(parents=True)
        for n in range(320, 349):
            if src == "dahkg" and n == 330:
                continue
            (d / f"澳门_2026_{n}期.tar.gz").write_bytes(b"x")

    res = _cleanup.rotate_periods(data, keep=KEEP)

    removed = sorted(res["removed"])
    assert removed == [
        "aocai/澳门_2026_320期.tar.gz",
        "aocai/澳门_2026_321期.tar.gz",
        "dahkg/澳门_2026_320期.tar.gz",
        "tuku/澳门_2026_320期.tar.gz",
        "tuku/澳门_2026_321期.tar.gz",
    ], f"只该删最旧的两期（dahkg 缺 330 所以少删一期），实际 {removed}"

    for src in ("dahkg", "aocai", "tuku"):
        left = sorted(p.name for p in (data / src).iterdir())
        assert len(left) == KEEP, f"{src} 应剩 {KEEP} 期，实际 {len(left)}"
        assert f"澳门_2026_348期.tar.gz" in left, f"{src} 最新一期被误删"


def test_rotation_does_not_touch_newest(tmp_path):
    """轮转后最新期（今天的期）必须还在——发布完立刻被删是致命错误。"""
    data = tmp_path / "data"
    d = data / "tuku"
    d.mkdir(parents=True)
    for n in range(320, 349):
        (d / f"澳门_2026_{n}期.tar.gz").write_bytes(b"x")

    _cleanup.rotate_periods(data, keep=KEEP)

    left = sorted(p.name for p in d.iterdir())
    assert left[-1] == "澳门_2026_348期.tar.gz", f"最新期必须保留，实际最后一个是 {left[-1]}"
    assert left[0] == "澳门_2026_322期.tar.gz", f"保留窗口起点应为 322 期，实际 {left[0]}"


def test_desktop_sync_never_deletes_local_when_remote_shrinks():
    """桌面同步只补「远端有、本地缺」；远端少几期不会删本地、不会报错。"""
    pytest = __import__("pytest")
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "cloud_sync.py").is_file():
            sys.path.append(str(parent))
            break
    else:
        pytest.skip("找不到 core/cloud_sync.py 源码", allow_module_level=False)

    from core import cloud_sync as cs

    remote = {
        "tuku": [{"period": 348, "name": "澳门_2026_348期.tar.gz", "sha": "a", "size": 1}],
    }
    local = {
        "tuku": {
            322: {"ok": True, "note": ""},
            348: {"ok": False, "note": "缺 posts.json"},
        }
    }
    missing = cs.diff_missing(remote, local)
    assert [m["period"] for m in missing["tuku"]] == [348], "只应补远端有的残缺期"
    # 本地有、远端没有的 322 期不出现在 missing 里 = 不会被删
    assert 322 not in [m["period"] for m in missing["tuku"]]
