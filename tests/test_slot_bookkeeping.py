"""档位记账的口径（2026-12-13 复查，独立审查发现的四处冲突）。

这里把 gate 与「失败后补触发」两段脚本从 workflow 里原样抽出来，配上桩（curl / date /
python3）真跑 —— 时间由桩给定，所以断言不依赖跑测试的时刻。

1. 手动触发且 slot 留空 → 一律记 manual。
   原来 gate 会标成「最接近的已过档位」：keep_state 回写 state、publish 记进 completedSlots，
   非常规时点的手动运行就绕过了「只有真实档位才记账」；21:35~21:54 之间还是把台账
   推到新一期的入口。
2. gate 输出档位属于哪一天（slot_date）：到点之后是今天，到点之前触发的（只能是手动跑）
   是昨天。publish 据此记账、keep_state 据此决定回不回写。
3. 非末档的自愈补跑必须在末档前 WIN 分钟启动：源站 21:35 换期，之后才起跑的补跑
   会把台账推到新一期。
4. 一轮里有作业失败 → 同一档位以「(补跑)」再触发一次，带原轮输入；补跑自身不连锁。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

_REPO = Path(__file__).resolve().parents[1]
_CRAWL = _REPO / ".github" / "workflows" / "crawl.yml"
BJ = timezone(timedelta(hours=8))

# 时间桩：只实现 gate 用到的几种调用（+FORMAT / -d @epoch / %-H %-M / %s），
# 北京时间固定按 UTC+8 算（与 gate 的 TZ=Asia/Shanghai 一致）。
_DATE_STUB = """\
import os, sys, time
from datetime import datetime, timezone, timedelta
BJ = timezone(timedelta(hours=8))
args = sys.argv[1:]
epoch = int(os.environ.get("STUB_NOW_EPOCH") or time.time())
fmt = next((a[1:] for a in reversed(args) if a.startswith("+")), None)
if "-d" in args:
    op = args[args.index("-d") + 1]
    epoch = int(op[1:]) if op.startswith("@") else int(datetime.fromisoformat(op.replace("Z", "+00:00")).timestamp())
tz = BJ if os.environ.get("TZ") == "Asia/Shanghai" else datetime.now().astimezone().tzinfo
now = datetime.fromtimestamp(epoch, tz)
if fmt is None:
    print(now.strftime("%a %b %d %H:%M:%S %Y"))
else:
    out = fmt.replace("%s", str(epoch)).replace("%-H", str(now.hour)).replace("%-M", str(now.minute))
    print(now.strftime(out))
"""

_CURL_STUB = """\
#!/bin/sh
# 测试桩：记下收到的参数；只回答 manifest.json 这一个请求；带 -w 时打印状态码
printf '%s\\n' "$@" > "${STUB_CURL_LOG:-/dev/null}"
case "$*" in
  *contents/manifest.json*) printf '%s' "${STUB_MANIFEST:-}" ;;
esac
case "$*" in
  *-w*) printf '%s' "${STUB_HTTP:-204}" ;;
esac
exit 0
"""

_INPUT_ENV = ("IN_SOURCE", "IN_LIMIT", "IN_CACHE_BUSTER", "IN_PERIOD", "IN_MERGE_MODE",
              "IN_DRY_PUBLISH", "IN_NO_OCR", "IN_NO_IMAGES", "IN_REBUILD_CACHE", "IN_NO_SHARD")


def _doc():
    return yaml.safe_load(_CRAWL.read_text(encoding="utf-8"))


def _job(name_prefix: str) -> dict:
    jobs = _doc()["jobs"]
    return next(v for k, v in jobs.items() if k == name_prefix or str(v.get("name", "")).startswith(name_prefix))


def _slots() -> list[str]:
    return _doc()["env"]["HUB_SLOTS"].split()


def _gate_script(slot_input: str, event: str) -> str:
    gate = next(v for v in _doc()["jobs"].values()
                if any("判断是否命中" in str(s.get("name", "")) for s in v.get("steps", [])))
    step = next(s for s in gate["steps"] if "判断是否命中" in str(s.get("name", "")))
    return (
        step["run"]
        .replace("${{ github.event.inputs.slot || '' }}", slot_input)
        .replace("${{ github.event_name }}", event)
    )


def _to_posix(path: Path) -> str:
    r = subprocess.run(["bash", "-c", 'cygpath -u "$1" 2>/dev/null || echo "$1"', "_", str(path)],
                       capture_output=True, text=True, timeout=30)
    return r.stdout.strip()


def _stubs(tmp_path: Path) -> str:
    """建桩目录（curl / date / python3），返回能直接放进 PATH 的写法。"""
    bin_dir = tmp_path / "stubbin"
    bin_dir.mkdir(exist_ok=True)
    python = _to_posix(Path(sys.executable))
    files = {
        "curl": _CURL_STUB,
        "date": f"#!{python}\n" + _DATE_STUB,
        "python3": f'#!/bin/sh\nexec "{python}" "$@"\n',
    }
    for name, text in files.items():
        target = bin_dir / name
        target.write_text(text, encoding="utf-8", newline="\n")
        target.chmod(0o755)
    return f"{_to_posix(bin_dir)}:/usr/bin:/bin:/usr/local/bin"


def _base_env(tmp_path: Path, now: datetime) -> dict:
    return {
        "PATH": _stubs(tmp_path),
        "GITHUB_RUN_ID": "1",
        "GITHUB_TOKEN": "t",
        "DATA_TOKEN": "t",
        "GITHUB_REPOSITORY": "o/r",
        "STUB_NOW_EPOCH": str(int(now.timestamp())),
        "STUB_CURL_LOG": str(tmp_path / "curl.log"),
    }


def _outputs(path: Path) -> dict:
    out = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                out[key] = value
    return out


def _at(hour: int, minute: int, day: int = 13) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=BJ)


def _run_gate(tmp_path: Path, slot_input: str, event: str, now: datetime,
              completed: list[str] | None = None) -> tuple[dict, str]:
    out = tmp_path / "github_output.txt"
    manifest = ""
    if completed is not None:
        manifest = json.dumps({
            "generatedAt": "2026-12-13T13:00:00Z",
            "completedSlots": {"date": now.strftime("%Y-%m-%d"), "slots": completed},
        })
    # 脚本走 stdin：gate 脚本比 Windows 命令行上限（32767 字符）还长，走参数会被截断
    r = subprocess.run(
        ["bash", "-s"],
        input=_gate_script(slot_input, event),
        capture_output=True, text=True, timeout=120, encoding="utf-8", errors="replace",
        env={**_base_env(tmp_path, now), "GITHUB_OUTPUT": str(out), "STUB_MANIFEST": manifest},
    )
    assert r.returncode == 0, r.stdout + r.stderr
    return _outputs(out), r.stdout


# ---------------------------------------------------------------- 1/2. 手动触发：slot 名与档位日
def test_manual_trigger_without_slot_is_manual(tmp_path):
    got, log = _run_gate(tmp_path, "", "workflow_dispatch", _at(16, 0))
    assert got == {"should_run": "1", "slot": "manual", "slot_date": "2026-12-13"}, log


def test_manual_trigger_before_the_slot_time_belongs_to_yesterday(tmp_path):
    """白天手动跑 slot=21:55 补的是昨天那一档 → 档位日记在昨天，今晚真正的封盘档不受影响。"""
    got, log = _run_gate(tmp_path, "21:55", "workflow_dispatch", _at(4, 0))
    assert got == {"should_run": "1", "slot": "21:55", "slot_date": "2026-12-12"}, log


def test_manual_trigger_after_the_slot_time_belongs_to_today(tmp_path):
    got, _ = _run_gate(tmp_path, "21:55", "workflow_dispatch", _at(22, 0))
    assert got == {"should_run": "1", "slot": "21:55", "slot_date": "2026-12-13"}


def test_manual_rerun_after_midnight_belongs_to_the_previous_day(tmp_path):
    got, _ = _run_gate(tmp_path, "21:55(补跑)", "workflow_dispatch", _at(0, 30))
    assert got["slot"] == "21:55(补跑)" and got["slot_date"] == "2026-12-12"


@pytest.mark.parametrize("slot", ["verify", "manual", "   "])
def test_non_slot_names_belong_to_today(tmp_path, slot):
    got, log = _run_gate(tmp_path, slot, "workflow_dispatch", _at(4, 0))
    assert got["should_run"] == "1" and got["slot_date"] == "2026-12-13", log


def test_slot_name_with_spaces_is_trimmed(tmp_path):
    got, log = _run_gate(tmp_path, " 21:55 ", "workflow_dispatch", _at(4, 0))
    assert got == {"should_run": "1", "slot": "21:55", "slot_date": "2026-12-12"}, log


def test_time_shaped_name_outside_the_table_is_dated_by_its_clock_time(tmp_path):
    """闹钟自测用的 test_slot=09:32：到点前算昨天、到点后算今天；它不在档位表里，不影响记账。"""
    before, _ = _run_gate(tmp_path, "09:32", "workflow_dispatch", _at(4, 0))
    after, _ = _run_gate(tmp_path, "09:32", "workflow_dispatch", _at(10, 0))
    assert (before["slot_date"], after["slot_date"]) == ("2026-12-12", "2026-12-13")


# ---------------------------------------------------------------- 3. 自愈补跑的截止与末档
def test_rerun_of_earlier_slots_stops_before_the_closing_slot(tmp_path):
    """21:40：18:00 / 19:50 / 20:35 都没跑，但已过补跑截止（21:26）→ 不补，也不抢封盘档。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(21, 40), completed=["12:00", "15:00"])
    assert got == {"should_run": "0", "slot": "none"}, log
    assert "已过补跑截止" in log


def test_rerun_before_the_cutoff_takes_the_earliest_unfinished_slot(tmp_path):
    got, log = _run_gate(tmp_path, "", "schedule", _at(21, 10), completed=["12:00", "15:00"])
    assert got == {"should_run": "1", "slot": "18:00(补跑)", "slot_date": "2026-12-13"}, log


def test_gate_reads_completed_slots_instead_of_the_publish_time(tmp_path):
    """回归：completedSlots 解析那一行曾因多一个右括号一直失败（报错被吞），
    gate 实际在按「最后一次发布时间」倒推 —— 15:00 / 18:00 / 19:50 失败、20:35 成功发布后，
    前三档全被判成「跑过」。现在必须按清单补最早的 15:00。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(21, 10), completed=["12:00", "20:35"])
    assert got == {"should_run": "1", "slot": "15:00(补跑)", "slot_date": "2026-12-13"}, log
    assert "manifest.completedSlots = date=2026-12-13" in log and "退回时间推导" not in log, log


def test_closing_slot_is_rerun_after_its_window(tmp_path):
    got, log = _run_gate(tmp_path, "", "schedule", _at(22, 40), completed=_slots()[:-1])
    assert got == {"should_run": "1", "slot": "21:55(补跑)", "slot_date": "2026-12-13"}, log


def test_nothing_to_do_when_every_slot_is_done(tmp_path):
    got, log = _run_gate(tmp_path, "", "schedule", _at(22, 40), completed=_slots())
    assert got == {"should_run": "0", "slot": "none"}, log


def test_window_hit_runs_the_slot_and_dates_it_today(tmp_path):
    got, _ = _run_gate(tmp_path, "", "schedule", _at(12, 10), completed=[])
    assert got == {"should_run": "1", "slot": "12:00", "slot_date": "2026-12-13"}


def test_gate_emits_a_date_on_every_run_path():
    script = _gate_script("", "schedule")
    assert script.count('echo "slot_date=') == 3, "三条放行路径（命中窗口 / 手动 / 自愈补跑）都必须给出版位日"


# ---------------------------------------------------------------- 4. 失败后补触发一次
def _retry_script() -> str:
    return _job("retry")["steps"][0]["run"]


def _run_retry(tmp_path: Path, **overrides) -> tuple[dict | None, str]:
    """返回 (dispatch 的 payload 或 None, 日志)。"""
    log = tmp_path / "curl.log"
    if log.exists():
        log.unlink()
    env = {**_base_env(tmp_path, _at(21, 0)), "GH_TOKEN": "t",
           "SLOT": "20:35", "SLOT_DATE": "2026-12-13", "SLOT_LIST": " ".join(_slots())}
    env.update({key: "" for key in _INPUT_ENV})
    env.update(overrides)
    r = subprocess.run(["bash", "-s"], input=_retry_script(), capture_output=True, text=True, timeout=60,
                       encoding="utf-8", errors="replace", env=env)
    assert r.returncode == 0, r.stdout + r.stderr
    if not log.exists():
        return None, r.stdout
    return json.loads(log.read_text(encoding="utf-8").splitlines()[-1]), r.stdout


def test_retry_job_only_runs_after_a_failure_and_can_dispatch():
    job = _job("retry")
    assert job["if"] == "always() && !cancelled() && contains(needs.*.result, 'failure')"
    assert "publish" in job["needs"] and "gate" in job["needs"]
    assert job["permissions"]["actions"] == "write", "触发 workflow_dispatch 需要 actions:write"
    assert len(job["steps"]) == 1, "触发必须是这个作业的最后一个动作（否则新轮的 gate 会把父 run 当并发）"


def test_failed_on_time_slot_is_redispatched_once_with_the_same_inputs(tmp_path):
    payload, log = _run_retry(tmp_path, IN_DRY_PUBLISH="true", IN_SOURCE="all")
    assert payload == {"ref": "main", "inputs": {"source": "all", "slot": "20:35(补跑)", "dry_publish": True}}, log


def test_retry_of_a_scheduled_run_dispatches_all_sources(tmp_path):
    """schedule / 闹钟起的准点轮没有 source 输入，而这个输入的默认值是 tuku。"""
    payload, log = _run_retry(tmp_path)
    assert payload["inputs"] == {"source": "all", "slot": "20:35(补跑)"}, log


def test_retry_carries_text_inputs(tmp_path):
    payload, _ = _run_retry(tmp_path, IN_LIMIT="5", IN_PERIOD="0", IN_MERGE_MODE="summary")
    assert payload["inputs"] == {"source": "all", "slot": "20:35(补跑)", "limit": "5", "period": "0",
                                 "merge_mode": "summary"}


@pytest.mark.parametrize("overrides", [
    {"SLOT": "20:35(补跑)"},                       # 补跑自身不连锁
    {"SLOT": "verify"},
    {"SLOT": "manual"},
    {"SLOT": ""},
    {"SLOT": "09:32"},
    {"SLOT": " 20:35"},
    {"SLOT": "21:55", "SLOT_DATE": "2026-12-12"},  # 到点前手动跑的，补的是昨天那一档
])
def test_retry_does_not_chain(tmp_path, overrides):
    payload, log = _run_retry(tmp_path, **overrides)
    assert payload is None, log
    assert "不补触发" in log


def test_publish_passes_the_gate_date_to_publish_store():
    publish = _job("Job13 publish")
    step = next(s for s in publish["steps"] if "publish_store.py" in str(s.get("run", "")))
    assert 'export HUB_SLOT_DATE="${{ needs.gate.outputs.slot_date }}"' in step["run"]


def test_every_gate_output_used_downstream_is_declared_on_the_job():
    """回归：步骤里写了 `slot_date=…` 但作业的 outputs: 没声明 → needs.gate.outputs.slot_date 恒为空，
    下游的「不属于今天不记账 / 不补触发」全部失效（真机 run 49043900739 实测）。"""
    declared = set(_doc()["jobs"]["gate"]["outputs"])
    used = set(re.findall(r"needs\.gate\.outputs\.([A-Za-z_][A-Za-z0-9_]*)", _CRAWL.read_text(encoding="utf-8")))
    assert used <= declared, f"gate 作业没声明、却被下游引用的输出：{sorted(used - declared)}"
    assert {"should_run", "slot", "slot_date"} <= declared
    assert _doc()["jobs"]["gate"]["outputs"]["slot_date"] == "${{ steps.gate.outputs.slot_date }}"


# ---------------------------------------------------------------- publish_store：档位日记在哪一天
def _publish_once(tmp_path: Path, tag: str, slot: str, slot_date: str | None, previous: dict) -> tuple[dict, list]:
    sys.path.insert(0, str(_REPO))
    import cloud.publish_store as ps

    tmp = tmp_path / f"pub_{tag}"
    store = tmp / "store"
    incoming = tmp / "incoming"
    pdir = incoming / "products-dahkg" / "大港澳" / "澳门_2026_347期"
    pdir.mkdir(parents=True)
    store.mkdir(parents=True)
    (pdir / "posts.json").write_text(json.dumps([{"articleId": 1}]), encoding="utf-8")
    (store / "manifest.json").write_text(
        json.dumps({"generatedAt": "x", "completedSlots": previous}), encoding="utf-8")
    os.environ["HUB_SLOTS"] = " ".join(_slots())
    if slot_date is None:
        os.environ.pop("HUB_SLOT_DATE", None)
    else:
        os.environ["HUB_SLOT_DATE"] = slot_date
    try:
        logs: list = []
        ps.publish(incoming, store, log=logs.append, slot=slot)
    finally:
        os.environ.pop("HUB_SLOT_DATE", None)
    manifest = json.loads((store / "manifest.json").read_text(encoding="utf-8"))
    return manifest.get("completedSlots") or {}, logs


_OTHER_DAY = "2000-01-01"


def test_publish_records_a_slot_dated_today(tmp_path):
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "today", "21:55", today, {"date": today, "slots": ["12:00"]})
    assert done == {"date": today, "slots": ["12:00", "21:55"]}, logs


def test_publish_without_a_date_behaves_as_before(tmp_path):
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "nodate", "21:55", None, {"date": today, "slots": []})
    assert done == {"date": today, "slots": ["21:55"]}, logs


def test_slot_from_another_day_leaves_todays_ledger_untouched(tmp_path):
    """到点前手动跑的 21:55 发布了数据，也不能让今晚真正的封盘档变成「已跑过」。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "other", "21:55", _OTHER_DAY, {"date": today, "slots": ["12:00"]})
    assert done == {"date": today, "slots": ["12:00"]}, logs
    assert any("不写入今天的 completedSlots" in line for line in logs), logs


def test_rerun_published_after_midnight_is_not_credited_to_the_new_day(tmp_path):
    """23:3x 起跑的补跑、零点后才发布：档位属于昨天 → 新一天的同档不算已完成，失败还能补。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, _ = _publish_once(tmp_path, "midnight", "20:35(补跑)", _OTHER_DAY,
                            {"date": _OTHER_DAY, "slots": ["12:00", "15:00"]})
    assert done == {"date": today, "slots": []}
