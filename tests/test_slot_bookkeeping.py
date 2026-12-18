"""档位记账的口径（2026-12-13 复查，独立审查发现的四处冲突）。

这里把 gate 与「失败后补触发」两段脚本从 workflow 里原样抽出来，配上桩（curl / date /
python3）真跑 —— 时间由桩给定，所以断言不依赖跑测试的时刻。

1. 手动触发且 slot 留空 → 一律记 manual。
   原来 gate 会标成「最接近的已过档位」：keep_state 回写 state、publish 记进 completedSlots，
   非常规时点的手动运行就绕过了「只有真实档位才记账」。
2. gate 输出档位属于哪一天（slot_date）：到点之后是今天，到点之前触发的（只能是手动跑）
   是昨天。publish 据此记账、keep_state 据此决定回不回写。
3. 非末档的自愈补跑最晚在下一档开始前 RERUN_LEAD 分钟启动：再晚起跑，分片会压到下一档的
   准点轮上。末档（20:35，当天最后一档）之后没有档位，不限。
4. 一轮里有作业失败 → 同一档位以「(补跑)」再触发一次，带原轮输入；补跑自身不连锁；
   只补属于本轮启动日的档位（按启动日比，跨零点失败的末档仍补）；非末档过了截止不补。
5. 带「(补跑)」的触发（Job14 补触发出来的那一轮）不把「只剩 Watchdog / Job14 没退」的 run 算在跑
   （父 run 走到补触发时业务早已结束）；其它触发的判据不变。带「(补跑)」的触发在窗口内也保留原名
   （防连锁标记不能被闸门改掉）。

⚠ 2026-12-13 晚：当天曾加过 21:55 封盘档，用户明确 20:35 是当天最后一档、再往后的数据不需要 → 撤掉。
    下面凡是以「末档」为主角的用例，档位名都是 20:35。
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
# 测试桩：记下收到的参数；只回答 gate 用到的三个请求；带 -w 时打印状态码
printf '%s\\n' "$@" > "${STUB_CURL_LOG:-/dev/null}"
case "$*" in
  *contents/manifest.json*) printf '%s' "${STUB_MANIFEST:-}" ;;
  *status=in_progress*) printf '%s' "${STUB_RUNS:-}" ;;
  *actions/runs/*/jobs*) printf '%s' "${STUB_JOBS:-}" ;;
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
              completed: list[str] | None = None,
              running: list[tuple[str, str, list[tuple[str, str]]]] | None = None) -> tuple[dict, str]:
    """running：除自己外在跑的 run，每项是 (run id, created_at, [(job 名, status), ...])。"""
    out = tmp_path / "github_output.txt"
    manifest = ""
    if completed is not None:
        manifest = json.dumps({
            "generatedAt": "2026-12-13T13:00:00Z",
            "completedSlots": {"date": now.strftime("%Y-%m-%d"), "slots": completed},
        })
    env = {**_base_env(tmp_path, now), "GITHUB_OUTPUT": str(out), "STUB_MANIFEST": manifest}
    if running is not None:
        env["STUB_RUNS"] = json.dumps({"workflow_runs": [{"id": rid, "created_at": created} for rid, created, _ in running]})
        env["STUB_JOBS"] = json.dumps({"jobs": [{"name": name, "status": status} for name, status in running[0][2]]})
    # 脚本走 stdin：gate 脚本比 Windows 命令行上限（32767 字符）还长，走参数会被截断
    r = subprocess.run(
        ["bash", "-s"],
        input=_gate_script(slot_input, event),
        capture_output=True, text=True, timeout=120, encoding="utf-8", errors="replace",
        env=env,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    return _outputs(out), r.stdout


# ---------------------------------------------------------------- 1/2. 手动触发：slot 名与档位日
def test_manual_trigger_without_slot_is_manual(tmp_path):
    got, log = _run_gate(tmp_path, "", "workflow_dispatch", _at(16, 0))
    assert got == {"should_run": "1", "slot": "manual", "slot_date": "2026-12-13"}, log


def test_manual_trigger_before_the_slot_time_belongs_to_yesterday(tmp_path):
    """白天手动跑 slot=20:35 补的是昨天那一档 → 档位日记在昨天，今晚真正的末档不受影响。"""
    got, log = _run_gate(tmp_path, "20:35", "workflow_dispatch", _at(4, 0))
    assert got == {"should_run": "1", "slot": "20:35", "slot_date": "2026-12-12"}, log


def test_manual_trigger_after_the_slot_time_belongs_to_today(tmp_path):
    got, _ = _run_gate(tmp_path, "20:35", "workflow_dispatch", _at(22, 0))
    assert got == {"should_run": "1", "slot": "20:35", "slot_date": "2026-12-13"}


def test_manual_rerun_after_midnight_belongs_to_the_previous_day(tmp_path):
    got, _ = _run_gate(tmp_path, "20:35(补跑)", "workflow_dispatch", _at(0, 30))
    assert got["slot"] == "20:35(补跑)" and got["slot_date"] == "2026-12-12"


@pytest.mark.parametrize("slot", ["verify", "manual", "   "])
def test_non_slot_names_belong_to_today(tmp_path, slot):
    got, log = _run_gate(tmp_path, slot, "workflow_dispatch", _at(4, 0))
    assert got["should_run"] == "1" and got["slot_date"] == "2026-12-13", log


def test_slot_name_with_spaces_is_trimmed(tmp_path):
    got, log = _run_gate(tmp_path, " 20:35 ", "workflow_dispatch", _at(4, 0))
    assert got == {"should_run": "1", "slot": "20:35", "slot_date": "2026-12-12"}, log


def test_time_shaped_name_outside_the_table_is_dated_by_its_clock_time(tmp_path):
    """闹钟自测用的 test_slot=09:32：到点前算昨天、到点后算今天；它不在档位表里，不影响记账。"""
    before, _ = _run_gate(tmp_path, "09:32", "workflow_dispatch", _at(4, 0))
    after, _ = _run_gate(tmp_path, "09:32", "workflow_dispatch", _at(10, 0))
    assert (before["slot_date"], after["slot_date"]) == ("2026-12-12", "2026-12-13")


# ---------------------------------------------------------------- 3. 自愈补跑的截止与末档
def test_rerun_of_earlier_slots_stops_before_the_next_slot(tmp_path):
    """20:30：18:00 / 19:50 都没跑，但都已过各自的补跑截止（19:40 / 20:25）→ 不补，也不抢 20:35 档。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(20, 30), completed=["12:00", "15:00"])
    assert got == {"should_run": "0", "slot": "none"}, log
    assert "已过补跑截止" in log


def test_1950_is_still_rerun_right_after_its_window(tmp_path):
    """19:50 档 20:21 自愈检查：离下一档 20:35 还有 14 分钟（计划 3.5 分 + 分片 10 分够用）→ 照补。

    ⚠ 原规则是「末档前 WIN 分钟」（末档还是 21:55 时 = 21:26）；末档改回 20:35 后照搬会变成
    20:06 —— 19:50 档 20:07 才失败就永远补不了（12-13 实测准点轮 19:50:18 起跑、20:09:45 失败）。
    """
    got, log = _run_gate(tmp_path, "", "schedule", _at(20, 21), completed=["12:00", "15:00", "18:00"])
    assert got == {"should_run": "1", "slot": "19:50(补跑)", "slot_date": "2026-12-13"}, log


def test_rerun_before_the_cutoff_takes_the_earliest_unfinished_slot(tmp_path):
    got, log = _run_gate(tmp_path, "", "schedule", _at(19, 30), completed=["12:00", "15:00"])
    assert got == {"should_run": "1", "slot": "18:00(补跑)", "slot_date": "2026-12-13"}, log


def test_gate_reads_completed_slots_instead_of_the_publish_time(tmp_path):
    """回归：completedSlots 解析那一行曾因多一个右括号一直失败（报错被吞），
    gate 实际在按「最后一次发布时间」倒推 —— 15:00 失败、之后发布过，15:00 就被判成「跑过」。
    现在必须按清单补 15:00。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(16, 10), completed=["12:00"])
    assert got == {"should_run": "1", "slot": "15:00(补跑)", "slot_date": "2026-12-13"}, log
    assert "manifest.completedSlots = date=2026-12-13" in log and "退回时间推导" not in log, log


def test_last_slot_is_rerun_after_its_window(tmp_path):
    """末档（20:35）之后没有档位 → 没有补跑截止：窗口过了、当晚任何时候触发都补。"""
    for hour, minute in ((21, 10), (22, 40), (23, 33)):
        got, log = _run_gate(tmp_path, "", "schedule", _at(hour, minute), completed=_slots()[:-1])
        assert got == {"should_run": "1", "slot": "20:35(补跑)", "slot_date": "2026-12-13"}, log


def test_nothing_to_do_when_every_slot_is_done(tmp_path):
    got, log = _run_gate(tmp_path, "", "schedule", _at(22, 40), completed=_slots())
    assert got == {"should_run": "0", "slot": "none"}, log


def test_window_hit_runs_the_slot_and_dates_it_today(tmp_path):
    got, _ = _run_gate(tmp_path, "", "schedule", _at(12, 10), completed=[])
    assert got == {"should_run": "1", "slot": "12:00", "slot_date": "2026-12-13"}


def test_schedule_window_hit_skips_when_the_slot_is_already_completed_today(tmp_path):
    """12-18 实测：20:19 延迟的 schedule 命中 19:50 窗口，19:50 档 20:03 已发布完成
    → 不得再跑一整轮（会与 20:35 准点轮重叠抢并发位）。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(20, 19),
                         completed=["12:00", "15:00", "18:00", "19:50"])
    assert got == {"should_run": "0", "slot": "already-done"}, log
    assert "19:50 档今天已完成" in log, log


def test_schedule_window_hit_still_runs_when_the_slot_is_not_completed_today(tmp_path):
    """同一窗口内若该档还没完成（闹钟漏触发/失败）→ 照旧放行，不会漏档。"""
    got, log = _run_gate(tmp_path, "", "schedule", _at(20, 19),
                         completed=["12:00", "15:00", "18:00"])
    assert got == {"should_run": "1", "slot": "19:50", "slot_date": "2026-12-13"}, log


def test_manual_window_trigger_is_not_skipped_by_completed_slots(tmp_path):
    """已完成的档位仍允许手动/闹钟在窗口内补采；跳过只针对 schedule 自动兜底。"""
    got, log = _run_gate(tmp_path, "19:50", "workflow_dispatch", _at(20, 19),
                         completed=["12:00", "15:00", "18:00", "19:50"])
    assert got == {"should_run": "1", "slot": "19:50", "slot_date": "2026-12-13"}, log


def test_gate_emits_a_date_on_every_run_path():
    script = _gate_script("", "schedule")
    assert script.count('echo "slot_date=') == 3, "三条放行路径（命中窗口 / 手动 / 自愈补跑）都必须给出版位日"


# ------------------------- 5. 补跑轮不被「只剩收尾类 job」的父 run 拦下；补跑标记过闸门不变
# 准点轮失败后走到 Job14 时，业务 job 全部 completed，没完成的只剩这两个收尾类 job。
# （接口里失败的 job 是 status=completed + conclusion=failure，闸门只看 status。）
_FINISHED_PARENT = [
    ("合并 aocai", "completed"),
    ("Job13 publish 推数据仓", "completed"),
    ("Job14 失败后补触发一次", "in_progress"),
    ("Watchdog 整轮 100 分钟上限", "in_progress"),
]


@pytest.mark.parametrize("minute", [50, 40], ids=["窗口内失败", "窗口外失败"])
def test_retry_run_is_not_blocked_by_its_finished_parent(tmp_path, minute):
    """真机 run 49044928422：Job14 补触发的 run 被自己父 run 49043900739 拦下
    （父 run 只剩 Watchdog 没退，被数成「在跑」），全部 job skipped。"""
    hour = 20 if minute == 50 else 22
    parent = ("99", "2026-12-13T12:55:05Z", _FINISHED_PARENT)
    got, log = _run_gate(tmp_path, "20:35(补跑)", "workflow_dispatch", _at(hour, minute), running=[parent])
    assert "未完成 job 数（计入并发）= 0" in log
    assert got == {"should_run": "1", "slot": "20:35(补跑)", "slot_date": "2026-12-13"}, log


@pytest.mark.parametrize("unfinished", [
    [("分片 dahkg#3", "in_progress")],
    [("合并 aocai", "in_progress")],
    [("Job13 publish 推数据仓", "in_progress")],
    [("JobP 计划", "queued")],
])
def test_run_still_on_a_collection_job_is_still_busy(tmp_path, unfinished):
    other = ("98", "2026-12-13T12:55:05Z", unfinished + _FINISHED_PARENT)
    got, log = _run_gate(tmp_path, "20:35(补跑)", "workflow_dispatch", _at(20, 50), running=[other])
    assert "未完成 job 数（计入并发）= 1" in log
    assert got == {"should_run": "0", "slot": "same-slot-running"}, log


def test_run_that_started_later_blocks_an_out_of_window_retry(tmp_path):
    other = ("98", "2026-12-13T14:30:00Z", [("分片 tuku#0", "in_progress")])
    got, log = _run_gate(tmp_path, "20:35(补跑)", "workflow_dispatch", _at(22, 40), running=[other])
    assert got == {"should_run": "0", "slot": "busy"}, log


def test_other_triggers_still_treat_a_run_in_its_tail_as_busy(tmp_path):
    """放宽只给补跑轮：定时 / 闹钟触发的判据不变。准点轮收尾的那几十秒（发布已结束、Watchdog 没退）
    里来的触发照旧被去重，不会重复跑一整轮。"""
    tailing = ("97", "2026-12-13T04:00:05Z",
               [("合并 aocai", "completed"), ("Watchdog 整轮 100 分钟上限", "in_progress")])
    got, log = _run_gate(tmp_path, "", "schedule", _at(12, 5), running=[tailing])
    assert "未完成 job 数（计入并发）= 1" in log
    assert got == {"should_run": "0", "slot": "same-slot-running"}, log


def test_tail_job_prefixes_in_the_gate_match_real_job_names():
    """gate 按作业名的前缀识别收尾类 job。作业改名而这里没跟上，排除就失效（补跑轮又被父 run 拦下）。"""
    prefixes = re.search(r'_TAIL_JOBS="([^"]+)"', _gate_script("", "schedule")).group(1).split()
    names = [str(v.get("name", "")) for v in _doc()["jobs"].values()]
    assert prefixes
    for prefix in prefixes:
        assert sum(n.startswith(prefix + " ") for n in names) == 1, f"{prefix}: 应当恰好对应一个作业"


def test_window_hit_keeps_the_rerun_marker(tmp_path):
    """窗口内闸门原来把 12:00(补跑) 改写成 12:00：补跑轮再失败时它的 Job14 会把自己当成准点轮，
    「一档最多补触发一次」在窗口内就不成立。"""
    got, log = _run_gate(tmp_path, " 12:00(补跑) ", "workflow_dispatch", _at(12, 10))
    assert got == {"should_run": "1", "slot": "12:00(补跑)", "slot_date": "2026-12-13"}, log


def test_window_hit_still_names_the_slot_for_other_manual_triggers(tmp_path):
    got, _ = _run_gate(tmp_path, "verify", "workflow_dispatch", _at(12, 10))
    assert got == {"should_run": "1", "slot": "12:00", "slot_date": "2026-12-13"}


# ---------------------------------------------------------------- 4. 失败后补触发一次
def _retry_script() -> str:
    return _job("retry")["steps"][0]["run"]


def _run_retry(tmp_path: Path, **overrides) -> tuple[dict | None, str]:
    """返回 (dispatch 的 payload 或 None, 日志)。"""
    log = tmp_path / "curl.log"
    if log.exists():
        log.unlink()
    env = {**_base_env(tmp_path, _at(21, 0)), "GH_TOKEN": "t",
           "SLOT": "20:35", "SLOT_DATE": "2026-12-13", "RUN_STARTED_AT": "2026-12-13T13:00:00Z",
           "SLOT_LIST": " ".join(_slots())}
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
    {"SLOT": "20:35", "SLOT_DATE": "2026-12-12"},  # 到点前手动跑的，补的是昨天那一档
])
def test_retry_does_not_chain(tmp_path, overrides):
    payload, log = _run_retry(tmp_path, **overrides)
    assert payload is None, log
    assert "不补触发" in log


def test_retry_is_not_dispatched_after_the_cutoff_of_an_earlier_slot(tmp_path):
    """与 gate 的自愈补跑同一条规则：非末档最晚在下一档开始前 RERUN_LEAD 分钟（19:50 档 → 20:25）。
    再晚起跑，分片会压到下一档的准点轮上。"""
    payload, log = _run_retry(tmp_path, SLOT="19:50", STUB_NOW_EPOCH=str(int(_at(20, 25).timestamp())))
    assert payload is None, log
    assert "已过补跑截止" in log and "下一档 20:35 前" in log, log
    payload, log = _run_retry(tmp_path, SLOT="19:50", STUB_NOW_EPOCH=str(int(_at(20, 24).timestamp())))
    assert payload and payload["inputs"]["slot"] == "19:50(补跑)", log


def test_last_slot_has_no_cutoff(tmp_path):
    """末档（20:35）之后没有档位 → 没有补跑截止；换期之后也不采错期（计划阶段按档位所属日锁定期号）。"""
    for hour, minute in ((20, 56), (21, 26), (22, 41), (23, 50)):
        payload, log = _run_retry(tmp_path, SLOT="20:35", STUB_NOW_EPOCH=str(int(_at(hour, minute).timestamp())))
        assert payload and payload["inputs"]["slot"] == "20:35(补跑)", (hour, minute, log)


def test_last_slot_that_fails_after_midnight_is_still_redispatched(tmp_path):
    """按本轮启动日比、不按「今天」比：末档的轮次跨过零点才失败，仍然要补。"""
    payload, log = _run_retry(tmp_path, SLOT="20:35", SLOT_DATE="2026-12-13",
                              RUN_STARTED_AT="2026-12-13T12:36:00Z",
                              STUB_NOW_EPOCH=str(int(_at(0, 10, day=14).timestamp())))
    assert payload and payload["inputs"]["slot"] == "20:35(补跑)", log


def test_retry_and_gate_use_the_same_cutoff_window():
    gate_lead = re.search(r"^\s*RERUN_LEAD=(\d+)\s*$", _gate_script("", "schedule"), re.M).group(1)
    retry_lead = re.search(r"^\s*RERUN_LEAD=(\d+)\s*$", _retry_script(), re.M).group(1)
    assert gate_lead == retry_lead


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
    done, logs = _publish_once(tmp_path, "today", "20:35", today, {"date": today, "slots": ["12:00"]})
    assert done == {"date": today, "slots": ["12:00", "20:35"]}, logs


def test_rerun_dated_today_is_credited_to_the_slot(tmp_path):
    """Job14 补触发出来的那一轮发布成功：档位名带「(补跑)」，记进 completedSlots 的是档位本身。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "rerun", "20:35(补跑)", today, {"date": today, "slots": ["12:00"]})
    assert done == {"date": today, "slots": ["12:00", "20:35"]}, logs


def test_publish_without_a_date_behaves_as_before(tmp_path):
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "nodate", "20:35", None, {"date": today, "slots": []})
    assert done == {"date": today, "slots": ["20:35"]}, logs


def test_slot_from_another_day_leaves_todays_ledger_untouched(tmp_path):
    """到点前手动跑的 20:35 发布了数据，也不能让今晚真正的末档变成「已跑过」。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "other", "20:35", _OTHER_DAY, {"date": today, "slots": ["12:00"]})
    assert done == {"date": today, "slots": ["12:00"]}, logs
    assert any("不写入今天的 completedSlots" in line for line in logs), logs


def test_retired_slot_name_is_not_recorded_and_is_cleaned_from_the_ledger(tmp_path):
    """21:55 已不是档位：发布时不记，台账里残留的也要清掉（gate 的自愈补跑按清单逐个查档位名）。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, logs = _publish_once(tmp_path, "retired", "21:55(补跑)", today,
                               {"date": today, "slots": ["12:00", "21:55"]})
    assert done == {"date": today, "slots": ["12:00"]}, logs


def test_rerun_published_after_midnight_is_not_credited_to_the_new_day(tmp_path):
    """23:3x 起跑的补跑、零点后才发布：档位属于昨天 → 新一天的同档不算已完成，失败还能补。"""
    from datetime import datetime

    today = datetime.now(BJ).strftime("%Y-%m-%d")
    done, _ = _publish_once(tmp_path, "midnight", "20:35(补跑)", _OTHER_DAY,
                            {"date": _OTHER_DAY, "slots": ["12:00", "15:00"]})
    assert done == {"date": today, "slots": []}
