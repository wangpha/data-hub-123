"""2026-12-24 20:35 档与 20:56 补跑失败（run 51586129834 / 51589508023）根因回归测试。

事故还原（真实日志 + 实测证据）：
- 合并 dahkg 失败、publish skipped，exit code 40：
  - 日志先打 `[求证图片] unknown -> 拒绝求证（非源站域名：tuku20261215.53040tt.com），本档不通过`，
    汇总行却写 `无法确认 0 / 源站波动交下一档 1`（计数自相矛盾）；
  - 该图分片 `downloadError` 是 `500 Server Error: Internal Server Error`，
    但 `core/scraper.py::_transient_image_error` 的瞬时白名单有 502/503/504 却漏了 500，
    导致分片的二次重试与收尾补下（`retry_transient_images`）根本不补 HTTP 500；
  - `tuku20261215.53040tt.com`（`53040tt.com`）是大港澳主图床域名（358 期有上万张图从该域成功下载），
    与已白名单的 `53040qq.com` 同源，却不在 `_PROBE_ALLOWED_HOST_SUFFIXES`；
  - 被 `safe_probe_url` 拒证后 `probe_image_urls` 根本没发 HTTP 请求（返回 `kind="unknown"`），
    `reconcile_images` 又凭历史分片错误含 500 把 `unknown` 覆写成 `transient`，
    在 `final_slot=True` 判死全档发布。实测该 URL 此刻在源站返回 HTTP 206 真实存在。

根治原则（不放宽任何阈值、不改 merge 分工、不加超时跳过）：
1. 分片瞬时错误集合与防线2 `_5XX_TOKENS` 对齐：HTTP 500 属于源站瞬时故障，分片自己收尾补下救回；
2. 求证白名单补 `53040tt.com`，并对「本批已成功下载/缓存命中图片所在的 host」动态放行
   （仍强制 http/https + getaddrinfo 全部公网 IP 校验，SSRF 边界一分不松）；
3. 被拒证（未发请求）的结果打 `refused=True`，不得被 `shard_error_is_transient` 覆写成 `transient` 掩盖，
   如实计入 `unknownImages` 并按原有 `unknown_total == 0` 规则判不通过。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))


def _workspace_src() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "scraper.py").is_file():
            return parent
    raise RuntimeError("找不到 core/scraper.py 源码")


if str(_workspace_src()) not in sys.path:
    sys.path.append(str(_workspace_src()))

from cloud import _reconcile as rec  # noqa: E402
from core import scraper  # noqa: E402

URL_53040TT = (
    "https://tuku20261215.53040tt.com/posts_singapore_reply/14712045/1798109529487_969_1130_.jpg"
)


# ---------------------------------------------------------------- 1. 分片收尾补下必须覆盖 HTTP 500
@pytest.mark.parametrize(
    "err,expected",
    [
        ("500 Server Error: Internal Server Error for url: https://x/a.jpg", True),
        ("502 Bad Gateway", True),
        ("503 Server Error: Service Unavailable", True),
        ("404 Client Error: Not Found for url: https://x/a.jpg", False),
        ("403 Forbidden", False),
        ("源站限流 HTTP 429", False),
    ],
)
def test_http_500_is_transient_for_shard_rescue(err, expected):
    assert scraper._transient_image_error(err) is expected, err


def test_shipped_cloud_pyc_also_treats_500_as_transient(tmp_path):
    """在隔离子进程里按线上方式加载 cloud/core/scraper.pyc（不走本地 core/*.py 源码）。"""
    import json
    import os
    import subprocess

    pyc = _REPO / "cloud" / "core" / "scraper.pyc"
    assert pyc.is_file(), "cloud/core/scraper.pyc 不存在"
    code = (
        "import sys, json; "
        f"sys.path.insert(0, {str(_REPO / 'cloud')!r}); "
        "from core import scraper as m; "
        "print(json.dumps({'file': m.__file__, "
        "'e500': m._transient_image_error('500 Server Error: Internal Server Error'), "
        "'e404': m._transient_image_error('404 Client Error: Not Found')}, ensure_ascii=False))"
    )
    env = {
        "PATH": os.environ.get("PATH", ""),
        "SYSTEMROOT": os.environ.get("SYSTEMROOT", ""),
        "TEMP": str(tmp_path),
        "TMP": str(tmp_path),
        "QODE_OCR_DML": "0",
        "QODE_NO_GPU_LEASE": "1",
        "PYTHONIOENCODING": "utf-8",
    }
    proc = subprocess.run(
        [sys.executable, "-c", code], cwd=str(tmp_path), env=env,
        capture_output=True, text=True, encoding="utf-8", timeout=90,
    )
    assert proc.returncode == 0, f"云端 scraper.pyc 导入失败：{proc.stderr[-800:]}"
    last = [ln for ln in proc.stdout.splitlines() if ln.strip().startswith("{")][-1]
    info = json.loads(last)
    assert str(info["file"]).replace("\\", "/").endswith("cloud/core/scraper.pyc"), info
    assert info["e500"] is True and info["e404"] is False, info


def test_retry_transient_images_rescues_500_but_not_404(tmp_path, monkeypatch):
    posts = [{
        "articleId": 1584683,
        "replies": [{
            "commentId": 1,
            "images": [
                {"url": URL_53040TT, "downloadStatus": "error",
                 "downloadError": "500 Server Error: Internal Server Error"},
                {"url": "https://tuku20261215.53040tt.com/posts_singapore_reply/x.jpg",
                 "downloadStatus": "error",
                 "downloadError": "404 Client Error: Not Found"},
            ],
        }],
        "images": [],
        "commentsAll": [],
    }]
    asked: list[str] = []

    def fake_dl(posts_, out_dir, workers, delay, referer=None, **kw):
        for u in (kw.get("only_urls") or set()):
            asked.append(u)

    monkeypatch.setattr(scraper, "download_images", fake_dl)
    monkeypatch.setattr(scraper, "ocr_post_images", lambda *a, **kw: {})
    res = scraper.retry_transient_images(posts, tmp_path, tmp_path / ".cache", 358, workers=2, delay=0.0)
    assert asked == [URL_53040TT], f"HTTP 500 必须进收尾补下队列，404 不进：{asked}"
    assert res["urls"] == 1


# ---------------------------------------------------------------- 2. 求证白名单与公网 IP 边界
def test_53040tt_domain_is_whitelisted():
    assert rec._probe_host_allowed("tuku20261215.53040tt.com") is True
    assert rec._probe_host_allowed("53040tt.com") is True


def test_extra_allowed_batch_hosts_probed_but_private_ip_still_refused(monkeypatch):
    import socket as _socket

    class _R:
        status_code = 206
        headers = {}

        def iter_content(self, n):
            yield b"\xff\xd8\xff" + b"x" * 3000

        def close(self):
            pass

    calls = []
    monkeypatch.setattr("requests.get", lambda u, **kw: (calls.append(u) or _R()))
    real_gai = _socket.getaddrinfo

    def fake_gai(host, port, *a, **kw):
        if host == "brand-new-cdn.example.net":
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("104.21.41.59", port))]
        if host == "rebind.internal-test.example":
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port))]
        return real_gai(host, port, *a, **kw)

    import socket
    monkeypatch.setattr(socket, "getaddrinfo", fake_gai)
    u = "https://brand-new-cdn.example.net/posts_singapore_reply/1.jpg"
    r = rec.probe_image_urls([u], attempts=1, extra_allowed_hosts={"brand-new-cdn.example.net"})
    assert calls == [u], "本批已成功下载过的图床 host 必须真的发起求证"
    assert r[u]["kind"] == "recoverable"

    # 即使把 host 塞进 extra_allowed_hosts，一旦 DNS 解析到云元数据/内网 IP 仍必须拦截、绝不发请求
    calls.clear()
    bad = rec.probe_image_urls(
        ["http://rebind.internal-test.example/latest/meta-data/"], attempts=1,
        extra_allowed_hosts={"rebind.internal-test.example"},
    )
    assert calls == [], "DNS 解析到非公网地址即使命中 extra_allowed_hosts 也不得发出请求"
    assert bad["http://rebind.internal-test.example/latest/meta-data/"]["kind"] == "unknown"


# ---------------------------------------------------------------- 3. 拒证结果不得被伪装成源站波动
def test_refused_probe_not_masked_as_transient(monkeypatch):
    monkeypatch.setattr(
        rec, "probe_image_urls",
        lambda urls, log=None, **kw: {
            u: {"kind": "unknown", "refused": True, "error": "拒绝求证：非源站域名：evil.example"}
            for u in urls
        },
    )
    posts = [{
        "articleId": 1584084, "text": "正文", "images": [],
        "replies": [{"images": [{
            "url": "https://evil.example/a.jpg", "downloadStatus": "error",
            "downloadError": "500 Server Error: Internal Server Error",
        }]}],
    }]
    # 非末档：以前会被覆写成 transient 静默交下一档（passed=True）
    r = rec.reconcile_images(posts, {}, probe_bad_images=True, final_slot=False)
    assert r["unknownImages"] == 1 and r["transientImages"] == 0, r
    assert r["passed"] is False, "未发起求证的拒证 URL 必须如实计入无法确认，不得伪装成源站波动"


# ---------------------------------------------------------------- 4. 端到端：真实源站在线时末档可过
def test_shard_rescue_downloads_500_image_then_gate_passes_for_real(tmp_path, monkeypatch):
    """真机实测闭环：真实源站 URL（20:35 日志里那张 HTTP 500 未下到的回复图）经分片
    `retry_transient_images` 收尾补下真下载落盘，再过防线2（不 mock 任何网络）验证末档通过。
    """
    posts = [{
        "articleId": 1584683, "username": "实测用户", "userId": 990001, "text": "正文",
        "images": [],
        "replies": [{"images": [{
            "url": URL_53040TT, "downloadStatus": "error",
            "downloadError": "500 Server Error: Internal Server Error",
        }]}],
        "commentsAll": [],
    }]
    monkeypatch.setenv("QODE_OCR_DML", "0")
    monkeypatch.setenv("QODE_NO_GPU_LEASE", "1")
    # 走 100% 真实 retry_transient_images → download_images → download_image（不 mock 下载），
    # ocr_enabled=False 只跳过重型 ONNX 模型加载；随后跑真实防线2 校验。
    res = scraper.retry_transient_images(
        posts, tmp_path, tmp_path / ".cache", 358, workers=2, delay=0.0, ocr_enabled=False
    )
    assert res["urls"] == 1 and res["rescued"] == 1, f"分片收尾补下应救回该 500 图：{res} / {posts}"
    assert posts[0]["replies"][0]["images"][0]["downloadStatus"] == "downloaded"
    r = rec.reconcile_images(posts, {}, probe_bad_images=True, final_slot=True)
    assert r["passed"] is True, r
