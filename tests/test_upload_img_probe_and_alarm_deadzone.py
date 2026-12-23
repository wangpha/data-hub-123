"""2026-12-23 根因回归测试：
1. 澳彩源站上传图床 IP 节点（接口 imgs 原样下发的 IP:8080/UpLoadPic/...）必须在求证白名单内，
   源站回 404 时应判 absent（源站已无此图），而不是被白名单拦截成 unknown 卡死全档发布。
2. safe_probe_url 的协议 / 白名单 / 公网 IP 三重校验对新增 IP 同样生效，SSRF 不放宽。
3. alarm.yml 准点触发不再漏掉档位分钟 :20~:59（12-23 19:50 档 19:51:01 才触发的根因），
   且按 20 秒墙钟对齐、同一档在同一实例内只触发一次。
"""
from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from cloud import _reconcile as rec  # noqa: E402

U1 = "http://154.91.180.121:8080/UpLoadPic/upload/head/1798013654789_0678adc9bb9e4c5ca11c90a7304032c5.jpg"
U2 = "http://154.91.180.121:8080/UpLoadPic/upload/head/1798013660145_60f2a391475c45758d3c9af3cc62ea1c.jpg"
TOMCAT_404 = (
    b'<!DOCTYPE html>\n<html lang="en">\n<head><title>HTTP Status 404</title></head>\n'
    b"<body>Not Found</body>\n</html>\n"
) + b"x" * 700


@pytest.mark.parametrize("host", ["154.91.180.121", "198.16.61.58", "120.26.6.73", "103.44.246.72"])
def test_aocai_upload_image_ip_nodes_are_whitelisted(host):
    assert rec._probe_host_allowed(host) is True


@pytest.mark.parametrize(
    "host",
    ["169.254.169.254", "127.0.0.1", "192.168.1.10", "10.0.0.1", "172.16.0.1", "0.0.0.0", "8.8.8.8", "1.2.3.4"],
)
def test_non_source_ips_still_refused_by_whitelist(host):
    assert rec._probe_host_allowed(host) is False


def test_safe_probe_url_still_rejects_non_public_resolution(monkeypatch):
    import socket

    def fake_getaddrinfo(host, port, proto=0):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    ok, why = rec.safe_probe_url("http://154.91.180.121:8080/x.jpg")
    assert ok is False and "非公网地址" in why


def test_safe_probe_url_rejects_non_http_scheme():
    assert rec.safe_probe_url("ftp://154.91.180.121:8080/x.jpg")[0] is False
    assert rec.safe_probe_url("file:///etc/passwd")[0] is False


class _FakeResp:
    def __init__(self, status_code: int, body: bytes = b"", location: str | None = None):
        self.status_code = status_code
        self._body = body
        self.headers = {"Location": location} if location else {}

    def iter_content(self, chunk_size: int = 1024):
        yield self._body

    def close(self):
        pass


def test_real_404_on_upload_ip_is_absent_and_passes_final_slot(monkeypatch):
    calls: list[str] = []

    def fake_get(url, **kw):
        calls.append(url)
        assert url in (U1, U2)
        assert kw.get("allow_redirects") is False
        return _FakeResp(404, TOMCAT_404)

    monkeypatch.setattr("requests.get", fake_get)

    posts = [{
        "articleId": 3270893,
        "images": [],
        "replies": [{
            "commentId": 33685289,
            "images": [
                {"url": U1, "downloadStatus": "error", "localPath": None,
                 "downloadError": f"404 Client Error:  for url: {U1}"},
                {"url": U2, "downloadStatus": "error", "localPath": None,
                 "downloadError": f"404 Client Error:  for url: {U2}"},
            ],
        }],
    }]
    out = rec.reconcile_images(posts, {}, probe_bad_images=True, final_slot=True)
    assert set(calls) == {U1, U2}, "必须真的向源站发起求证请求"
    assert out["unknownImages"] == 0
    assert out["unrecoverableImages"] == 2
    assert out["retryableImages"] == 0
    assert out["transientImages"] == 0
    assert out["passed"] is True, out


def test_true_network_failure_on_upload_ip_still_fails(monkeypatch):
    def fake_get(url, **kw):
        raise ConnectionError("mock network down")

    monkeypatch.setattr("requests.get", fake_get)
    monkeypatch.setattr("time.sleep", lambda _s: None)
    out = rec.probe_image_urls([U1], attempts=1)
    assert out[U1]["kind"] == "unknown"


def _extract_for_block() -> str:
    doc = yaml.safe_load((REPO / ".github" / "workflows" / "alarm.yml").read_text(encoding="utf-8"))
    main_step = next(s for s in doc["jobs"]["alarm"]["steps"] if "闹钟主循环" in s["name"])
    script = main_step["run"]
    assert "20 - _now_s % 20" in script, "alarm.yml 必须按 20 秒墙钟边界对齐 sleep"
    f_start = script.index("for S in $SLOTS; do")
    f_end = script.index("# 每 30 轮（10 分钟）打一次心跳", f_start)
    return textwrap.dedent(script[f_start:f_end])


def _run_alarm_simulation(tmp_path: Path, start_hms: str, work_seconds: int, max_rounds: int = 6) -> list[tuple[str, str]]:
    """喂模拟时间序列进原样的 for S 脚本块（curl 用 bash 函数覆写并写文件，避开脚本自带 2>/dev/null）。"""
    for_block = _extract_for_block()
    h, m, s = (int(x) for x in start_hms.split(":"))
    start_sec = h * 3600 + m * 60 + s
    rec_file = tmp_path / "fired.txt"
    harness = f"""
SLOTS="12:00 15:00 18:00 19:50 20:35"
GRACE_MIN=5
FIRED=""
LATE_FIRED=""
REPO_SLUG="wangpha/data-hub-123"
GH_TOKEN="dummy"
OUT="{rec_file.as_posix()}"
VIRT_SEC={start_sec}
date() {{
  local fmt="${{1:-+%s}}"
  local d=$(( VIRT_SEC % 86400 )) hh mm ss
  hh=$(( d / 3600 )); mm=$(( (d % 3600) / 60 )); ss=$(( d % 60 ))
  case "$fmt" in
    +%s) echo "$VIRT_SEC" ;;
    +%H:%M:%S) printf "%02d:%02d:%02d\\n" "$hh" "$mm" "$ss" ;;
    +%H:%M) printf "%02d:%02d\\n" "$hh" "$mm" ;;
    +%S) printf "%02d\\n" "$ss" ;;
    +%Y-%m-%d) echo "2026-12-23" ;;
    *) echo "$VIRT_SEC" ;;
  esac
}}
curl() {{
  printf "%s|%s\\n" "$(date '+%H:%M:%S')" "$*" >> "$OUT"
  printf "204"
}}
now_min() {{ echo $(( (VIRT_SEC % 86400) / 60 )); }}
slot_min() {{ local hh=${{1%%:*}} mm=${{1##*:}}; echo $(( 10#$hh * 60 + 10#$mm )); }}

for (( _r=0; _r<{max_rounds}; _r++ )); do
  BJ=$(date '+%H:%M')
  BJS=$(date '+%S')
  BJYMD="2026-12-23"
  BJM=$(now_min)
{textwrap.indent(for_block, "  ")}
  _next=$(( ( (VIRT_SEC + {work_seconds}) / 20 + 1 ) * 20 ))
  VIRT_SEC=$_next
done
"""
    proc = subprocess.run(["bash", "-c", harness], capture_output=True, text=True, timeout=15)
    assert proc.returncode == 0, f"bash 模拟失败：{proc.stderr}\n{harness}"
    if not rec_file.exists():
        return []
    import re as _re

    rows = []
    for ln in rec_file.read_text(encoding="utf-8").splitlines():
        if "|" in ln:
            t, payload = ln.split("|", 1)
            m = _re.search(r'"slot":"([^"]+)"', payload)
            if m:
                rows.append((t, m.group(1)))
    return rows


@pytest.mark.parametrize("start_hms", ["19:49:57", "19:50:00", "19:50:19", "19:50:23", "19:50:55"])
def test_alarm_loop_fires_in_exact_slot_minute_once(tmp_path, start_hms):
    disp = _run_alarm_simulation(tmp_path, start_hms, work_seconds=3, max_rounds=6)
    slots = [s for _, s in disp]
    assert slots.count("19:50") == 1, f"{start_hms} 起 19:50 应恰好触发一次，实际 {disp}"
    t = [t for t, s in disp if s == "19:50"][0]
    assert t[:5] == "19:50", f"应在 19:50 这一分钟内触发（绝不落入 :20~:59 死区拖到 19:51），实际 {t}"


def test_alarm_script_under_github_21000_byte_limit():
    doc = yaml.safe_load((REPO / ".github" / "workflows" / "alarm.yml").read_text(encoding="utf-8"))
    for st in doc["jobs"]["alarm"]["steps"]:
        if st.get("run"):
            assert len(st["run"].encode("utf-8")) < 21000
