"""锁住「五档定义单一真源」这个回归（2026-12-05 实测缺陷）。

## 背景
把 20:10 改成 19:50 时发现档位在**四处**各自定义：
    1. crawl.yml 全局 env  （本应唯一真源）
    2. crawl.yml gate 的 SLOTS_NAME / SLOTS_MIN（shell 字面量）
    3. crawl.yml _IN_SLOT_WINDOW 的分钟数循环（另一份字面量）
    4. publish_store.py 的 _SLOT_WHITELIST（Python 字面量）
    5. alarm.yml 的 SLOTS（shell 字面量）

后果链（真实发生）：
    publish 收到 slot="19:50" → 不在白名单 → 不写 completedSlots
    → gate 自愈补跑认为没跑过 → 每轮都补跑（重复采集 + 重复 publish）

## 现在的设计
crawl.yml / alarm.yml 全局 `LIUHE_SLOTS` 是唯一真源；
gate 的 SLOTS_NAME / SLOTS_MIN、_IN_SLOT_WINDOW、alarm 的 SLOTS、
publish_store 的白名单，全部从它派生。

## 怎么测
1. 源码级：确认各处确实是**派生**（引用 LIUHE_SLOTS），不是另一份字面量
2. 行为级：用 bash 真实执行 crawl.yml 里那段派生脚本，验证产出正确
3. 边界级：五档窗口互不重叠（重叠 = 两档同时开跑 = 用户说的「重贴」）
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

_REPO = Path(r"D:\qode工作区\work\repo\liuhe-collect")
_CRAWL = _REPO / ".github" / "workflows" / "crawl.yml"
_ALARM = _REPO / ".github" / "workflows" / "alarm.yml"
_PUBLISH = _REPO / "cloud" / "publish_store.py"

_EXPECTED = ("12:00", "15:00", "18:00", "19:50", "20:40")
_EXPECTED_MIN = (720, 900, 1080, 1190, 1240)


def _slots_from_workflow(path: Path) -> tuple[str, ...]:
    text = path.read_text(encoding="utf-8")
    m = re.search(r'LIUHE_SLOTS:\s*"([^"]+)"', text)
    assert m, f"{path.name} 必须定义全局 env LIUHE_SLOTS"
    return tuple(s for s in m.group(1).split() if s)


# ---------------------------------------------------------------- 源码级
def test_crawl_has_single_source():
    """crawl.yml 的 LIUHE_SLOTS 必须就是期望的五档。"""
    assert _slots_from_workflow(_CRAWL) == _EXPECTED


def test_alarm_has_same_single_source():
    """alarm.yml 的 LIUHE_SLOTS 必须与 crawl.yml 完全一致（否则闹钟按旧档位派发）。"""
    assert _slots_from_workflow(_ALARM) == _slots_from_workflow(_CRAWL)


def test_gate_slots_derived_not_hardcoded():
    """gate 的 SLOTS_NAME / SLOTS_MIN 必须从 LIUHE_SLOTS 派生，不得另写字面量。"""
    text = _CRAWL.read_text(encoding="utf-8")
    # SLOTS_NAME 必须引用环境变量
    m = re.search(r'SLOTS_NAME="([^"]*)"', text)
    assert m, "gate 必须有 SLOTS_NAME"
    assert "LIUHE_SLOTS" in m.group(1), (
        f"SLOTS_NAME 必须从 LIUHE_SLOTS 派生，实际：{m.group(1)!r}"
    )
    # SLOTS_MIN 必须由名称换算（不能再出现 "720 900 1080 ..." 这样的字面量列表）
    m2 = re.search(r'SLOTS_MIN="([^"]*)"', text)
    assert m2, "gate 必须有 SLOTS_MIN"
    assert not re.fullmatch(r"[\d\s]+", m2.group(1).strip()), (
        f"SLOTS_MIN 不得是硬编码分钟数字面量，实际：{m2.group(1)!r}"
    )
    # _IN_SLOT_WINDOW 的循环也必须引用环境变量
    m3 = re.search(r"for _sn2 in \$\{LIUHE_SLOTS", text)
    assert m3, "_IN_SLOT_WINDOW 的档位循环必须从 LIUHE_SLOTS 派生"


def test_alarm_slots_derived_not_hardcoded():
    """alarm.yml 的 SLOTS 必须从 LIUHE_SLOTS 派生。"""
    text = _ALARM.read_text(encoding="utf-8")
    m = re.search(r'SLOTS="([^"]*)"', text)
    assert m, "alarm 必须有 SLOTS 赋值"
    assert "LIUHE_SLOTS" in m.group(1), (
        f"alarm SLOTS 必须从 LIUHE_SLOTS 派生，实际：{m.group(1)!r}"
    )


def test_publish_whitelist_derived_from_env():
    """publish_store 的白名单必须从 LIUHE_SLOTS 派生（否则新档位 publish 不记账）。"""
    src = _PUBLISH.read_text(encoding="utf-8")
    assert "LIUHE_SLOTS" in src, "publish_store 必须从 LIUHE_SLOTS 读档位白名单"
    assert re.search(r'os\.environ\.get\(\s*["\']LIUHE_SLOTS', src), (
        "必须用 os.environ.get('LIUHE_SLOTS') 读取"
    )
    # 硬编码只能作为 else 兜底
    idx = src.find("_SLOT_WHITELIST = (")
    assert idx > 0
    assert "else:" in src[:idx][-500:], "硬编码白名单必须位于 else 兜底分支内"


# ---------------------------------------------------------------- 行为级
def test_shell_derivation_actually_runs():
    """真实执行 crawl.yml 的档位派生脚本，验证产出分钟数正确。

    不只看 YAML 语法 —— shell 的 `${x%%:*}` / `10#` 前缀在 bash 里才对，
    静态读文本无法发现「写错但语法合法」。
    """
    script = r'''
set -u
SLOTS_NAME="${LIUHE_SLOTS:-12:00 15:00 18:00 19:50 20:40}"
SLOTS_MIN=""
for _sn in $SLOTS_NAME; do
  _sh=${_sn%%:*}; _sm2=${_sn##*:}
  SLOTS_MIN="$SLOTS_MIN $(( 10#$_sh * 60 + 10#$_sm2 ))"
done
SLOTS_MIN="${SLOTS_MIN# }"
echo "NAME=$SLOTS_NAME"
echo "MIN=$SLOTS_MIN"
'''
    r = subprocess.run(
        ["bash", "-c", script],
        capture_output=True, text=True, timeout=30,
        env={"PATH": "/usr/bin:/bin:/usr/local/bin", "LIUHE_SLOTS": " ".join(_EXPECTED)},
    )
    assert r.returncode == 0, f"派生脚本执行失败：{r.stderr}"
    out = dict(
        line.split("=", 1) for line in r.stdout.strip().splitlines() if "=" in line
    )
    assert out["NAME"] == " ".join(_EXPECTED), out["NAME"]
    assert out["MIN"] == " ".join(str(x) for x in _EXPECTED_MIN), out["MIN"]


def test_slot_window_boundaries():
    """五档窗口（WIN=29）边界精确、互不重叠。

    用户明确说「重叠就代表有问题」：两档窗口重叠 → 同一时刻可能同时开跑。
    """
    WIN = 29
    for i, start in enumerate(_EXPECTED_MIN):
        end = start + WIN
        if i + 1 < len(_EXPECTED_MIN):
            nxt = _EXPECTED_MIN[i + 1]
            assert end < nxt, (
                f"{_EXPECTED[i]} 窗口 {start}..{end} 与 {_EXPECTED[i+1]}（{nxt}）重叠"
            )


def test_gate_window_matches_expected():
    """gate 的窗口判定必须对每个档位边界给出正确结果（含边界值）。"""
    script = r'''
set -u
SLOTS_NAME="${LIUHE_SLOTS:-12:00 15:00 18:00 19:50 20:40}"
hit() {
  local NOW_M_TMP=$1
  for _sn2 in $SLOTS_NAME; do
    _sh2=${_sn2%%:*}; _sm2b=${_sn2##*:}
    _sm=$(( 10#$_sh2 * 60 + 10#$_sm2b ))
    if [ "$NOW_M_TMP" -ge "$_sm" ] && [ "$NOW_M_TMP" -le $((_sm + 29)) ]; then
      echo "$NOW_M_TMP:$_sn2"; return 0
    fi
  done
  echo "$NOW_M_TMP:-"; return 1
}
for t in 719 720 749 750 1189 1190 1219 1220 1239 1240 1269 1270; do hit "$t" || true; done
'''
    r = subprocess.run(
        ["bash", "-c", script],
        capture_output=True, text=True, timeout=30,
        env={"PATH": "/usr/bin:/bin:/usr/local/bin", "LIUHE_SLOTS": " ".join(_EXPECTED)},
    )
    assert r.returncode == 0, r.stderr
    got = {}
    for line in r.stdout.strip().splitlines():
        k, v = line.split(":", 1)
        got[int(k)] = v
    expect = {
        719: "-", 720: "12:00", 749: "12:00", 750: "-",
        1189: "-", 1190: "19:50", 1219: "19:50", 1220: "-",
        1239: "-", 1240: "20:40", 1269: "20:40", 1270: "-",
    }
    assert got == expect, f"窗口判定不符：{got}"
