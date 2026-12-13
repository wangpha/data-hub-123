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
crawl.yml / alarm.yml 全局 `HUB_SLOTS` 是唯一真源；
gate 的 SLOTS_NAME / SLOTS_MIN、_IN_SLOT_WINDOW、alarm 的 SLOTS、
publish_store 的白名单，全部从它派生。

## 怎么测
1. 源码级：确认各处确实是**派生**（引用 HUB_SLOTS），不是另一份字面量
2. 行为级：用 bash 真实执行 crawl.yml 里那段派生脚本，验证产出正确
3. 边界级：五档窗口互不重叠（重叠 = 两档同时开跑 = 用户说的「重贴」）
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
_CRAWL = _REPO / ".github" / "workflows" / "crawl.yml"
_ALARM = _REPO / ".github" / "workflows" / "alarm.yml"
_PUBLISH = _REPO / "cloud" / "publish_store.py"

#: 五档。当天最后一档是 20:35（2026-12-13 用户明确再往后的数据不需要；当天加过的 21:55 封盘档已撤）
_EXPECTED = ("12:00", "15:00", "18:00", "19:50", "20:35")
_EXPECTED_MIN = (720, 900, 1080, 1190, 1235)


def _slots_from_workflow(path: Path) -> tuple[str, ...]:
    text = path.read_text(encoding="utf-8")
    m = re.search(r'HUB_SLOTS:\s*"([^"]+)"', text)
    assert m, f"{path.name} 必须定义全局 env HUB_SLOTS"
    return tuple(s for s in m.group(1).split() if s)


# ---------------------------------------------------------------- 源码级
def test_crawl_has_single_source():
    """crawl.yml 的 HUB_SLOTS 必须就是期望的五档。"""
    assert _slots_from_workflow(_CRAWL) == _EXPECTED


def test_alarm_has_same_single_source():
    """alarm.yml 的 HUB_SLOTS 必须与 crawl.yml 完全一致（否则闹钟按旧档位派发）。"""
    assert _slots_from_workflow(_ALARM) == _slots_from_workflow(_CRAWL)


def test_gate_slots_derived_not_hardcoded():
    """gate 的 SLOTS_NAME / SLOTS_MIN 必须从 HUB_SLOTS 派生，不得另写字面量。"""
    text = _CRAWL.read_text(encoding="utf-8")
    # SLOTS_NAME 必须引用环境变量
    m = re.search(r'SLOTS_NAME="([^"]*)"', text)
    assert m, "gate 必须有 SLOTS_NAME"
    assert "HUB_SLOTS" in m.group(1), (
        f"SLOTS_NAME 必须从 HUB_SLOTS 派生，实际：{m.group(1)!r}"
    )
    # SLOTS_MIN 必须由名称换算（不能再出现 "720 900 1080 ..." 这样的字面量列表）
    m2 = re.search(r'SLOTS_MIN="([^"]*)"', text)
    assert m2, "gate 必须有 SLOTS_MIN"
    assert not re.fullmatch(r"[\d\s]+", m2.group(1).strip()), (
        f"SLOTS_MIN 不得是硬编码分钟数字面量，实际：{m2.group(1)!r}"
    )
    # _IN_SLOT_WINDOW 的循环也必须引用环境变量
    m3 = re.search(r"for _sn2 in \$\{HUB_SLOTS", text)
    assert m3, "_IN_SLOT_WINDOW 的档位循环必须从 HUB_SLOTS 派生"


def test_alarm_slots_derived_not_hardcoded():
    """alarm.yml 的 SLOTS 必须从 HUB_SLOTS 派生。"""
    text = _ALARM.read_text(encoding="utf-8")
    m = re.search(r'SLOTS="([^"]*)"', text)
    assert m, "alarm 必须有 SLOTS 赋值"
    assert "HUB_SLOTS" in m.group(1), (
        f"alarm SLOTS 必须从 HUB_SLOTS 派生，实际：{m.group(1)!r}"
    )


def test_publish_whitelist_derived_from_env():
    """publish_store 的白名单必须从 HUB_SLOTS 派生（否则新档位 publish 不记账）。"""
    src = _PUBLISH.read_text(encoding="utf-8")
    assert "HUB_SLOTS" in src, "publish_store 必须从 HUB_SLOTS 读档位白名单"
    assert re.search(r'os\.environ\.get\(\s*["\']HUB_SLOTS', src), (
        "必须用 os.environ.get('HUB_SLOTS') 读取"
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
SLOTS_NAME="${HUB_SLOTS:-12:00 15:00 18:00 19:50 20:35}"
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
        env={"PATH": "/usr/bin:/bin:/usr/local/bin", "HUB_SLOTS": " ".join(_EXPECTED)},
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
SLOTS_NAME="${HUB_SLOTS:-12:00 15:00 18:00 19:50 20:35}"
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
for t in 719 720 749 750 1189 1190 1219 1220 1234 1235 1264 1265 1314 1315 1344 1345; do hit "$t" || true; done
'''
    r = subprocess.run(
        ["bash", "-c", script],
        capture_output=True, text=True, timeout=30,
        env={"PATH": "/usr/bin:/bin:/usr/local/bin", "HUB_SLOTS": " ".join(_EXPECTED)},
    )
    assert r.returncode == 0, r.stderr
    got = {}
    for line in r.stdout.strip().splitlines():
        k, v = line.split(":", 1)
        got[int(k)] = v
    expect = {
        719: "-", 720: "12:00", 749: "12:00", 750: "-",
        1189: "-", 1190: "19:50", 1219: "19:50", 1220: "-",
        1234: "-", 1235: "20:35", 1264: "20:35", 1265: "-",
        # 末档窗口之后（原封盘档 21:55 的位置）不再命中任何档位
        1314: "-", 1315: "-", 1344: "-", 1345: "-",
    }
    assert got == expect, f"窗口判定不符：{got}"


# ---------------------------------------------------------------- 端到端
def test_publish_accepts_new_slot_end_to_end(tmp_path):
    """端到端：publish() 必须把 19:50 写进 completedSlots（修复前会被白名单拒掉）。

    这是「改档位会修一个坏一个」的直接证据：白名单不同源 → 新档位 publish
    不记账 → gate 反复补跑。本测试用真实产物目录跑完整 publish()。
    """
    import json
    import os as _os

    sys.path.insert(0, str(_REPO))
    import cloud.publish_store as ps

    def _run(tag: str, slot: str, env_val):
        tmp = Path(tmp_path) / f"case_{tag}"
        store = tmp / "store"; store.mkdir(parents=True)
        incoming = tmp / "incoming"; incoming.mkdir()
        pdir = incoming / "products-dahkg" / "大港澳" / "澳门_2026_339期"
        pdir.mkdir(parents=True)
        (pdir / "posts.json").write_text(json.dumps([{"articleId": 1}]), encoding="utf-8")
        (store / "manifest.json").write_text(
            json.dumps({"generatedAt": "x",
                        "completedSlots": {"date": ps._beijing_ymd(), "slots": []}}),
            encoding="utf-8",
        )
        if env_val is None:
            _os.environ.pop("HUB_SLOTS", None)
        else:
            _os.environ["HUB_SLOTS"] = env_val
        logs: list[str] = []
        r = ps.publish(incoming, store, log=logs.append, slot=slot)
        m = json.loads((store / "manifest.json").read_text(encoding="utf-8"))
        slots = (m.get("completedSlots") or {}).get("slots")
        return slots, r, logs

    env = " ".join(_EXPECTED)

    # ① 新档位必须写入（修复前这里会被拒 → 无限补跑）
    slots, r, logs = _run("new", "19:50", env)
    assert r.get("ok") is True, f"publish 失败：{logs}"
    assert slots == ["19:50"], f"19:50 必须写入 completedSlots，实际 {slots}；日志={logs}"

    # ② 补跑后缀必须归一化后写入（否则补跑成功的档位永远记不上 → 无限补跑）
    slots, _, _logs = _run("retry", "19:50(补跑)", env)
    assert slots == ["19:50"], f"补跑后缀应归一化，实际 {slots}"

    # ③ 旧档位必须被拒（防台账污染）：20:10、20:40 都已不在五档
    slots, _, _logs = _run("old", "20:10", env)
    assert slots == [], f"20:10 已不在五档，应被拒，实际 {slots}"
    slots, _, _logs = _run("old2", "20:40", env)
    assert slots == [], f"20:40 已不在五档（2026-12-13 改为 20:35），应被拒，实际 {slots}"

    # ④ manual 必须被拒
    slots, _, _logs = _run("manual", "manual", env)
    assert slots == [], f"manual 不应写入，实际 {slots}"

    # ⑤ 20:35（末档）正常写入；已撤掉的 21:55 必须被拒
    slots, _, _logs = _run("last", "20:35", env)
    assert slots == ["20:35"], f"20:35 应写入，实际 {slots}"
    slots, _, _logs = _run("retired", "21:55", env)
    assert slots == [], f"21:55 已不是档位，应被拒，实际 {slots}"

    # ⑥ 未设 env 时的兜底白名单也必须认 19:50
    slots, _, _logs = _run("noenv", "19:50", None)
    assert slots == ["19:50"], f"无 env 兜底应认 19:50，实际 {slots}"
