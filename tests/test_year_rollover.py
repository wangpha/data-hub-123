"""跨年（12-31 → 01-01）不能让采集停摆或把新期删掉。

## 背景（2026-12-13 审计实测）

dahkg / tuku 的列表口径是**短期号**（346），而且期号 = 年内第几天。
2027-01-01 第 1 页变成 001 之后，所有「只拿数字比大小」的地方都会出错：

  1. `detect_period_safe`：001 < 365 → 抛 PeriodAbort「源站期号回退」→ 每档都中止
  2. `_cleanup._period_sort_key`：001 排在最前 → 「保留最近 30 期」把新期当最旧删掉
  3. `publish_store._period_no`：manifest 的期列表在 1 月乱序

aocai 用整期号（2026365 → 2027001），数字本身单调，不受影响。
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _cleanup, _period, publish_store  # noqa: E402

BJ = timezone(timedelta(hours=8))


def _at(month: int, day: int, hour: int = 12, minute: int = 3, year: int = 2027) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=BJ)


def _ledger(tmp_path: Path, period: int) -> Path:
    p = tmp_path / "current_period_dahkg.json"
    p.write_text('{"period": %d, "source": "dahkg"}' % period, encoding="utf-8")
    return p


def _rows(*periods):
    return [{"periods": p} for p in periods]


# ---------------------------------------------------------------- 1. 期号回退判定
@pytest.mark.parametrize("ledger,page,now", [
    (365, _rows(1, 1), _at(1, 1)),                  # 元旦当天
    (366, _rows(1), _at(1, 1, year=2029)),          # 闰年（2028 有 366 天）
    (365, _rows(3), _at(1, 3)),                     # 元旦前两天整段停摆，第 3 天恢复
    (274, _rows(2), _at(1, 2)),                     # 从 10 月初一直停到 1 月
    (365, _rows(365, 1, 365), _at(1, 1)),           # 第 1 页新旧混期：新年的帖子已经在最前面
    (365, _rows(1), _at(12, 31, hour=21, minute=40, year=2026)),  # 21:35 换期后补跑
])
def test_new_year_is_a_switch_not_a_regression(tmp_path, ledger, page, now):
    got = _period.detect_period_safe("dahkg", _ledger(tmp_path, ledger), log=lambda m: None,
                                     first_page_rows=page, now=now)
    assert got["period"] == min(int(r["periods"]) for r in page)
    assert "跨年" in got["evidence"]["reason"]


@pytest.mark.parametrize("ledger,page,now", [
    (322, _rows(321), _at(12, 13, year=2026)),      # 平时的真回退
    (346, _rows(5), _at(12, 20, year=2026)),        # 12 月里页面冒出 1 月的期号
    (10, _rows(5), _at(1, 12)),                     # 1 月里的真回退（台账也是 1 月的）
    (365, _rows(9), _at(1, 3)),                     # 1 月初页面期号比今天还新（源站矛盾）
    (365, _rows(20), _at(1, 1)),                    # 同上，差得更远
    (365, _rows(5), _at(12, 28, year=2026)),        # 12 月底但还没到换期那天（真实换期在 12-31 21:35）
])
def test_real_regressions_still_abort(tmp_path, ledger, page, now):
    with pytest.raises(_period.PeriodAbort) as ei:
        _period.detect_period_safe("dahkg", _ledger(tmp_path, ledger), log=lambda m: None,
                                   first_page_rows=page, now=now)
    assert "回退" in str(ei.value)


def test_full_caliber_is_untouched(tmp_path):
    """aocai 的台账与页面都是整期号：2027001 > 2026365，本来就走「换期」分支。"""
    ledger = tmp_path / "current_period_aocai.json"
    ledger.write_text('{"period": 2026365, "source": "aocai"}', encoding="utf-8")
    got = _period.detect_period_safe("aocai", ledger, log=lambda m: None,
                                     first_page_rows=_rows(2027001), now=_at(1, 1))
    assert got["period"] == 2027001 and "换期" in got["evidence"]["reason"]


def test_rollover_check_needs_calendar_agreement():
    """判据本身：台账是往年的期（≥ 32），页面是今年 1 月已到过的那一天（或 12 月底的新年首期）。"""
    yes = _period._is_year_rollover
    assert yes(365, 1, _at(1, 1))
    assert yes(365, 1, _at(12, 31, hour=21, minute=40, year=2026))
    assert not yes(365, 1, _at(12, 28, year=2026))   # 12-25 起就算跨年的旧口径比真实换期早 6 天
    assert not yes(365, 2, _at(1, 1))       # 明天才到的期号
    assert not yes(31, 1, _at(1, 1))        # 台账也是 1 月的
    assert not yes(365, 1, _at(6, 15))


# ---------------------------------------------------------------- 2. 轮转排序：新期不能被当成最旧
def _touch(root: Path, rel: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x")


def test_rotation_keeps_the_new_year_period(tmp_path):
    """2027-01-02：去年 337~365 期 + 今年 001、002 期，共 31 期，保留 30 期。
    按数字排序时 001 最小 → 被当成最旧的一期删掉（等于每天发布完就把新期删了）。"""
    data = tmp_path / "data"
    for n in range(337, 366):
        _touch(data, f"dahkg/澳门_2026_{n:03d}期.tar.gz")
    for n in (1, 2):
        _touch(data, f"dahkg/澳门_2027_{n:03d}期.tar.gz")
    res = _cleanup.rotate_periods(data, keep=30)
    removed = [r.split("/", 1)[1] for r in res["removed"]]
    assert removed == ["澳门_2026_337期.tar.gz"], f"只该删去年最旧的一期，实际删了 {removed}"
    assert (data / "dahkg/澳门_2027_001期.tar.gz").exists()
    assert (data / "dahkg/澳门_2027_002期.tar.gz").exists()


def test_rotation_order_within_one_year_is_unchanged(tmp_path):
    data = tmp_path / "data"
    for n in (365, 341, 350):
        _touch(data, f"tuku/澳门_2026_{n:03d}期.tar.gz")
    res = _cleanup.rotate_periods(data, keep=2)
    removed = [r.split("/", 1)[1] for r in res["removed"]]
    assert removed == ["澳门_2026_341期.tar.gz"]


def test_sort_key_is_year_aware():
    key = _cleanup._period_sort_key
    assert key("澳门_2026_365期") < key("澳门_2027_001期")
    assert key("澳门_2026_341期") < key("澳门_2026_365期")
    assert key("澳门_2026_365期.tar.gz") < key("澳门_2027_001期.tar.gz")
    assert key("not_a_period") == (0, "not_a_period")


# ---------------------------------------------------------------- 3. manifest 的期列表按时间排
def test_manifest_period_order_crosses_the_year():
    names = ["澳门_2027_001期", "澳门_2026_365期", "澳门_2026_341期", "澳门_2027_002期"]
    assert sorted(names, key=publish_store._period_no) == [
        "澳门_2026_341期", "澳门_2026_365期", "澳门_2027_001期", "澳门_2027_002期",
    ]


def test_publish_store_runs_the_way_production_starts_it():
    """线上是 `python cloud/publish_store.py`（按路径启动，没有父包）。

    2026-12-13 真机 run 49012739331：`_period_no` 里写了相对导入，
    以包方式 import 的单测全过，线上 publish 每一档都 ImportError。
    这里按线上的启动方式和环境变量真跑一遍自带自检。
    """
    import os
    import subprocess

    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    r = subprocess.run(
        [sys.executable, "cloud/publish_store.py", "--selftest"],
        cwd=_REPO, capture_output=True, text=True, timeout=300,
        encoding="utf-8", errors="replace", env=env,
    )
    assert r.returncode == 0, f"publish_store.py 按路径启动失败：\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}"
    assert "自检通过" in r.stdout, r.stdout[-500:]


def test_path_started_scripts_have_no_relative_imports():
    """workflow 里按路径启动的脚本（`python cloud/x.py`，不是 `-m`）不能有相对导入。

    上一条的通用形态：以后再往这类文件里写 `from .x import` 就在这里拦住。
    """
    import re

    invoked = set()
    pat = re.compile(r"python3?\s+(?:-\S+\s+)*((?:cloud/)?[A-Za-z0-9_]+\.py)\b")
    for wf in sorted((_REPO / ".github" / "workflows").glob("*.yml")):
        for m in pat.finditer(wf.read_text(encoding="utf-8")):
            if (_REPO / m.group(1)).is_file():
                invoked.add(m.group(1))
    assert "cloud/publish_store.py" in invoked, invoked
    for rel in sorted(invoked):
        bad = [
            ln.strip() for ln in (_REPO / rel).read_text(encoding="utf-8").splitlines()
            if re.match(r"\s*(from\s+\.|import\s+\.)", ln)
        ]
        assert not bad, f"{rel} 按路径启动，不能有相对导入：{bad}"


# ---------------------------------------------------------------- 4. 计划里带上年份（给 workflow 建目录用）
def test_plan_json_carries_period_year():
    """workflow 的目录名 `澳门_<年>_<期>期` 必须用计划里的年份，不能再写死 2026。"""
    import inspect

    src = inspect.getsource(_period)
    assert "def beijing_year(" in src
    assert "def plan_period_year(" in src


@pytest.mark.parametrize("period,now_year", [
    (2027001, None),   # 整期号：年份就在期号里
    (1, 2027),         # 短期号：按北京日历取年份
    (365, 2026),
])
def test_plan_period_year(period, now_year):
    got = _period.plan_period_year(period, now=datetime(now_year or period // 1000, 1, 1, tzinfo=BJ))
    assert got == (period // 1000 if period >= 1_000_000 else now_year)


# ---------------------------------------------------------------- 5. workflow 不能写死年份
@pytest.mark.parametrize("wf", ["crawl.yml", "alarm.yml", "_alarm_selftest.yml"])
def test_workflows_do_not_hard_code_the_year(wf):
    """代码行里出现 2026 就是跨年隐患（注释里的日期不算）。"""
    lines = (_REPO / ".github" / "workflows" / wf).read_text(encoding="utf-8").splitlines()
    bad = [n for n, line in enumerate(lines, 1) if "2026" in line and not line.lstrip().startswith("#")]
    assert bad == [], f"{wf} 这些代码行写死了 2026：{bad}"


def test_workflow_builds_period_dir_from_the_plan():
    """分片预建期目录 `澳门_<年>_<期>期` 用的年份和展示期号必须来自 plan，与 core 建目录的值同源。

    原来写死 2026，并用 sed 从整期号里截掉 "2026" 当展示期号：跨年后 2027001 → "001"，
    而 core 建的是 `澳门_2027_1期`（int 转字符串不补零）→ 预铺的 OCR 缓存目录对不上 → 全量冷识别。
    """
    src = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    code = "\n".join(ln for ln in src.splitlines() if not ln.lstrip().startswith("#"))
    assert src.count('print("period_year=" + str(year))') == 3, "三源各有一段「读取本片期号」"
    assert code.count('PDIR="澳门_${P_YEAR}_${P3}期"') == 3
    assert "澳门_2026_" not in code
    assert "sed 's/^2026//'" not in code


# ---------------------------------------------------------------- 6. 状态文件名不能只带短期号
def test_state_files_use_the_full_period():
    """snapshot/hashsnapshot 以前叫 snapshot_dahkg_320.json：明年 320 期会读到今年的旧快照，
    防线3 把今年那一期的帖全算成「丢失」。"""
    key = _period.state_period_key
    assert key(346, now=_at(12, 13, year=2026)) == 2026346
    assert key(1, now=_at(1, 1)) == 2027001
    assert key(2026346) == 2026346, "aocai 本来就是整期号，键不变"
    assert key(320, now=_at(11, 16, year=2026)) != key(320, now=_at(11, 16, year=2028))


def test_plan_and_merge_build_state_files_with_the_key():
    import inspect

    from cloud import runner

    for fn in (runner.do_plan, runner.do_merge_summary):
        body = inspect.getsource(fn)
        assert "_period.state_period_key(period)" in body, fn.__name__
        assert "_{period}.json" not in body, f"{fn.__name__} 里还有只带短期号的状态文件名"
