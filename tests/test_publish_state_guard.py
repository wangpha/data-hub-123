"""publish 只在真实档位回写 state（档位表之外的运行不碰标定）。

## 背景（2026-12-13 实测）
03:17 用 slot=verify 跑了一轮非 dry 的验证。它照常 publish，也把本轮 state 回写了数据仓：
dahkg 每图成本被写成凌晨小数据量下测到的 0.08（正午一档实测约 0.3），
下一档的计划拿它算分片容量；还把当时 469 帖的快照当成防线3 的上一轮基线。

修法：publish 里加一步 keep_state —— 档位名在 HUB_SLOTS 里（含「(补跑)」）才回写 state。
这里把那一步的脚本原样抽出来真跑。
"""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

_REPO = Path(__file__).resolve().parents[1]
_CRAWL = _REPO / ".github" / "workflows" / "crawl.yml"


def _doc():
    return yaml.safe_load(_CRAWL.read_text(encoding="utf-8"))


def _publish_steps():
    jobs = _doc()["jobs"]
    job = next(v for v in jobs.values() if str(v.get("name", "")).startswith("Job13 publish"))
    return job["steps"]


def _step(prefix: str) -> dict:
    return next(s for s in _publish_steps() if str(s.get("name", "")).startswith(prefix))


def _today_as_the_script_sees_it() -> str:
    """脚本用 `TZ=Asia/Shanghai date` 取今天；测试按同一个命令取期望值
    （Windows 的 Git Bash 里这个 TZ 不生效，按 UTC 算，与北京时间可以差一天）。"""
    r = subprocess.run(["bash", "-c", "TZ=Asia/Shanghai date '+%Y-%m-%d'"],
                       capture_output=True, text=True, timeout=30)
    return r.stdout.strip()


def _yesterday_as_the_script_sees_it() -> str:
    r = subprocess.run(["bash", "-c", "TZ=Asia/Shanghai date -d 'yesterday' '+%Y-%m-%d'"],
                       capture_output=True, text=True, timeout=30)
    return r.stdout.strip()


def _run_guard(tmp_path: Path, slot: str, slot_date: str = "") -> tuple[str, str]:
    """按线上的方式执行 keep_state 那一步，返回 (keep_state 输出, 打印的那一行)。

    `slot_date` 是 gate 给的档位日；空串 = 没给（本地/旧 workflow）。
    """
    out = tmp_path / "github_output.txt"
    slots = _doc()["env"]["HUB_SLOTS"]
    r = subprocess.run(
        ["bash", "-c", _step("判断是否回写 state")["run"]],
        capture_output=True, text=True, timeout=30, encoding="utf-8", errors="replace",
        env={
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "GITHUB_OUTPUT": str(out),
            "SLOT_NAME": slot,
            "SLOT_LIST": slots,
            "SLOT_DATE": slot_date,
        },
    )
    assert r.returncode == 0, r.stderr
    written = out.read_text(encoding="utf-8").strip().splitlines()
    return (written[0].split("=", 1)[1] if written else ""), r.stdout.strip()


@pytest.mark.parametrize("slot,keep", [
    ("12:00", "1"),
    ("20:35", "1"),          # 末档（当天最后一档）
    ("19:50", "1"),
    ("12:00(补跑)", "1"),     # gate 自愈补跑带后缀
    ("20:35(补跑)", "1"),
    (" 20:35 ", "1"),        # 手填带空格：归一化口径与 publish_store / lock_policy 一致
    ("21:55", "0"),          # 已撤掉的封盘档：不再回写
    ("verify", "0"),         # 手动验证
    ("manual", "0"),
    ("busy", "0"),
    ("none", "0"),
    ("", "0"),
    ("   ", "0"),
    ("*", "0"),              # 档位名来自手动输入，不能被当成通配符
    ("12:005", "0"),
])
def test_guard_decision(tmp_path, slot, keep):
    got, line = _run_guard(tmp_path, slot)
    assert got == keep, line


def test_slot_that_belongs_to_another_day_never_writes_state(tmp_path):
    """到点前手动跑 slot=20:35 补的是昨天那一档：测到的不是今晚末档的数据，不回写。"""
    other = _yesterday_as_the_script_sees_it()
    assert other != _today_as_the_script_sees_it()
    got, line = _run_guard(tmp_path, "20:35", slot_date=other)
    assert got == "0" and other in line, line


def test_slot_dated_today_writes_state(tmp_path):
    got, line = _run_guard(tmp_path, "20:35", slot_date=_today_as_the_script_sees_it())
    assert got == "1", line


def test_state_steps_are_gated():
    """回写 state 的两步都挂在 keep_state 上，档位表之外整步不执行。"""
    for prefix in ("下载各源跨轮状态", "合并各源 state"):
        cond = str(_step(prefix).get("if", ""))
        assert cond == "always() && steps.keep_state.outputs.keep_state == '1'", (prefix, cond)


def test_guard_reads_the_slot_table_not_a_literal_list():
    step = _step("判断是否回写 state")
    assert step["env"]["SLOT_LIST"] == "${{ env.HUB_SLOTS }}"
    assert step["env"]["SLOT_NAME"] == "${{ needs.gate.outputs.slot }}"
    assert step["env"]["SLOT_DATE"] == "${{ needs.gate.outputs.slot_date }}"
    assert "12:00" not in step["run"]
