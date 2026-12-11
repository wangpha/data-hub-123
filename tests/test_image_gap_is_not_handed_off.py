"""锁住「图片没下到就是本档不通过，不放宽、不交给下一档」。

## 用户 2026-12-12 的流程

分片负责下载；merge 只整合。不能把没完成的任务交给别的；失败就查原因、解决原因。

## 此前的实际行为（有日志实证）

run 48873184845（2026-12-12 04:51 全量干跑）aocai：
- 分片 aocai#0 下载时撞上图床 api.mnvtp.com 返回 503，3 轮重试后仍有 3 张没下到；
- merge 防线2 向源站求证：这 3 张图回 302（跳到阿里云 OSS 签名直链），
  `probe_image_urls` 用 allow_redirects=False，把 302 记成 `unknown`（不阻塞）；
- 防线2 打印「能下到却没下 0 ← 通过」，3 帖写进跨档待补台账「待下档继续」；
- 整档标 success。直连源站实证：3 张图都在（302 → 200 image/jpeg）。

同一处还有两道放宽（都是把失败往后排）：
- 分片把失败原因记成「源站瞬时故障」的图，求证为 recoverable 也降级成 unavailable 不阻塞；
- 容忍 ≤2 张「能下到却没下」。

## 现在的规则

没下到的图，只有「源站确认已无此图」（404/403/410/空文件、corrupt）才不判失败。
图在源站 / 源站此刻 5xx / 求证超时或连接错误 —— 一律本档不通过。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _reconcile as rec  # noqa: E402


def test_loaded_from_repo_not_workspace_copy():
    loaded = Path(rec.__file__).resolve()
    assert loaded == (_REPO / "cloud" / "_reconcile.py").resolve(), f"加载的是 {loaded}"


# ---------------------------------------------------------------- 求证：跟随 302
class _Resp:
    def __init__(self, code, body: bytes = b"", location: str | None = None):
        self.status_code = code
        self._body = body
        self.headers = {"Location": location} if location else {}
        self.closed = False

    def iter_content(self, _n):
        for i in range(0, len(self._body), 1024):
            yield self._body[i:i + 1024]

    def close(self):
        self.closed = True


def _install(monkeypatch, handler, allow_all=True):
    calls: list[tuple[str, dict]] = []

    def fake_get(url, **kw):
        calls.append((url, kw))
        return handler(url)

    monkeypatch.setattr("requests.get", fake_get)
    if allow_all:
        monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, ""))
    return calls


IMG = "https://img.example.com/IMService/forumimg/v27-a.jpg"
OSS = "https://bucket.oss-cn-beijing.aliyuncs.com/pic/im-delivery-v1/a.jpg?x-oss-signature=abc"


def test_probe_follows_redirect_to_real_image(monkeypatch):
    """图床 302 → OSS 200：图在源站，必须判 recoverable（能下到却没下）。"""
    calls = _install(monkeypatch, lambda u: _Resp(302, location=OSS) if u == IMG else _Resp(206, b"x" * 4096))
    r = rec.probe_image_urls([IMG], attempts=1)
    assert r[IMG]["kind"] == "recoverable", r
    assert r[IMG]["httpStatus"] == 206 and r[IMG]["bytes"] >= 2048
    assert [u for u, _ in calls] == [IMG, OSS], "必须真的打到跳转目标"
    assert all(kw.get("allow_redirects") is False for _, kw in calls), (
        "不能让 requests 自动跟随 —— 那会绕过逐跳域名校验"
    )


def test_probe_resolves_relative_location(monkeypatch):
    calls = _install(monkeypatch, lambda u: _Resp(302, location="b.jpg") if u.endswith("/a.jpg") else _Resp(200, b"y" * 10))
    r = rec.probe_image_urls(["https://img.example.com/dir/a.jpg"], attempts=1)
    assert r["https://img.example.com/dir/a.jpg"]["kind"] == "recoverable"
    assert calls[1][0] == "https://img.example.com/dir/b.jpg"


def test_probe_refuses_redirect_to_non_source_host(monkeypatch):
    """Location 指向非源站域名（SSRF）→ 不请求、如实记 unknown。"""
    calls = _install(monkeypatch, lambda u: _Resp(302, location="http://169.254.169.254/latest/meta-data/"))
    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, "") if u == IMG else (False, "非源站域名"))
    r = rec.probe_image_urls([IMG], attempts=1)
    assert r[IMG]["kind"] == "unknown"
    assert "拒绝跟随重定向" in r[IMG]["error"]
    assert len(calls) == 1, "被拒的那一跳不得发出请求"


def test_probe_stops_on_redirect_loop(monkeypatch):
    calls = _install(monkeypatch, lambda u: _Resp(302, location=IMG))
    r = rec.probe_image_urls([IMG], attempts=1)
    assert r[IMG]["kind"] == "unknown"
    assert len(calls) == rec._PROBE_MAX_REDIRECTS + 1


def test_probe_source_gone_is_absent(monkeypatch):
    _install(monkeypatch, lambda u: _Resp(404))
    r = rec.probe_image_urls([IMG], attempts=1)
    assert r[IMG]["kind"] == "absent"


def test_probe_source_5xx_is_unavailable(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    _install(monkeypatch, lambda u: _Resp(503))
    r = rec.probe_image_urls([IMG], attempts=3)
    assert r[IMG]["kind"] == "unavailable"


# ---------------------------------------------------------------- 求证：域名白名单必须覆盖真实图床
@pytest.mark.parametrize("host", [
    "www43fdsafe3e32fdsafdsaf.53040qq.com",   # dahkg 主图床
    "20281023vv.0ltx3a.com",                   # dahkg 第二图床（run 48882497820 因它漏了而误判不通过）
    "lhzs-tk2.oss-cn-beijing.aliyuncs.com",    # aocai OSS
    "api.mnvtp.com",                           # aocai 跳转层
    "jmz.jlidesign.com",                       # tuku（端口 4949，hostname 不含端口）
    "amo.jlidesign.com",                       # tuku 备用
])
def test_probe_whitelist_covers_every_real_image_host(host):
    """白名单漏域名 = 这家源站的图永远「无法确认」= 本档误判不通过。

    名单来自三源 346 期产物里实际出现过的全部图片域名（逐个统计过）。
    """
    assert rec._probe_host_allowed(host) is True, f"{host} 必须允许求证"


@pytest.mark.parametrize("host", ["example.com", "169.254.169.254", "localhost", "internal.corp"])
def test_probe_whitelist_still_refuses_non_source_hosts(host):
    assert rec._probe_host_allowed(host) is False


def test_refused_probe_is_logged_with_reason(monkeypatch):
    """被拒的图必须打出原因（否则汇总行全是 0 却写不通过，无从查起）。"""
    said: list[str] = []
    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (False, "非源站域名：evil.example"))
    r = rec.probe_image_urls([IMG], attempts=1, log=said.append)
    assert r[IMG]["kind"] == "unknown"
    assert any("拒绝求证（非源站域名：evil.example）" in s for s in said), said


# ---------------------------------------------------------------- 防线2：只认事实
def _post(aid, images):
    return {"articleId": aid, "text": "正文", "images": images, "replies": []}


def _img(url, err=None):
    d = {"url": url, "downloadStatus": "error"}
    if err:
        d["downloadError"] = err
    return d


def _patch_probe(monkeypatch, kind_by_url):
    monkeypatch.setattr(
        rec, "probe_image_urls",
        lambda urls, log=None, **kw: {u: {"kind": kind_by_url(u), "status": 200} for u in urls},
    )


def test_one_recoverable_image_fails_the_slot(monkeypatch):
    """一张图在源站却没下到 → 不通过（不再容忍 ≤2 张）。"""
    _patch_probe(monkeypatch, lambda u: "recoverable")
    posts = [_post(5001, [_img("https://x/1.png")])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=True)
    assert r["passed"] is False
    assert r["retryableImages"] == 1


@pytest.mark.parametrize(
    "shard_error",
    [
        "503 Server Error: Service Unavailable for url: https://api.mnvtp.com/x.jpg",
        "522 Server Error: <none> for url: https://x/1.png",
        "abandoned: hard cap reached",
        "下载超过 60 秒仍未完成（服务端滴流）",
        "源站限流 HTTP 429（已停止重试，避免加剧限流）",
    ],
)
def test_shard_transient_error_does_not_excuse_missing_image(monkeypatch, shard_error):
    """分片当时记的是源站瞬时故障，但图在源站 → 仍是没下到 → 不通过（不再降级放行）。"""
    _patch_probe(monkeypatch, lambda u: "recoverable")
    posts = [_post(5002, [_img("https://x/1.png", shard_error)])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=True)
    assert r["passed"] is False, r
    assert r["retryableImages"] == 1
    assert r["unavailableImages"] == 0


@pytest.mark.parametrize("kind", ["unavailable", "unknown"])
def test_unverifiable_missing_image_fails_the_slot(monkeypatch, kind):
    """求证时源站 5xx / 超时：图同样没下到 → 不通过（不再「记清单不阻塞」交下一档）。"""
    _patch_probe(monkeypatch, lambda u: kind)
    posts = [_post(5003, [_img("https://x/1.png", "503 Server Error")])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=True)
    assert r["passed"] is False, r


def test_source_confirmed_gone_does_not_fail(monkeypatch):
    _patch_probe(monkeypatch, lambda u: "absent")
    posts = [_post(6001, [_img("https://x/gone.png", "404 Not Found")])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=True)
    assert r["passed"] is True
    assert r["unrecoverableImages"] == 1


def test_without_probe_bad_images_count_as_missing():
    """没有向源站求证 → 无从确认是不是源站已删，按没下到计（限流也不例外）。"""
    posts = [_post(7001, [_img("https://x/1.png", "源站限流 HTTP 429（已停止重试，避免加剧限流）")])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=False)
    assert r["passed"] is False, r
    assert r["retryableImages"] == 1
    assert r["rateLimitedImages"] == 1


def test_reply_image_missing_fails_too():
    posts = [_post(8001, [{"url": "https://x/ok.png", "downloadStatus": "downloaded"}])]
    posts[0]["replies"] = [{"images": [_img("https://x/r.png", "503 Server Error")]}]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=False)
    assert r["passed"] is False
    assert r["retryableImages"] == 1


# ---------------------------------------------------------------- 不许交接、不许放宽
def test_no_tolerance_and_no_downgrade_left():
    src = (_REPO / "cloud" / "_reconcile.py").read_text(encoding="utf-8")
    assert "_TOLERABLE_RETRYABLE" not in src, "「能下到却没下」不得再设容忍上限"
    assert "_TRANSIENT_TOKENS" not in src, "不得再按分片记录的瞬时错误把 recoverable 降级放行"


def test_merge_does_not_hand_missing_images_to_next_slot():
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert "image_failed" not in src, "图片没下到的帖不得写进跨档台账交下一档"
    assert "写入待补台账" not in src, "merge 不得再把任何没做完的帖写进待补台账"
    assert "待下档补" not in src


def test_shard_keeps_working_longer_than_source_bad_window():
    """下载器多轮重试的轮数必须覆盖实测的源站坏窗口（run 48873184845：503 持续 ≥21 秒）。

    下载器每轮退避 2/4/8/16/32 秒，第 5 轮在首次失败 30 秒之后、第 6 轮在 62 秒之后。
    """
    yml = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    m = __import__("re").search(r'HUB_IMG_RETRY_ROUNDS:\s*"(\d+)"', yml)
    assert m, "crawl.yml 必须显式设置 HUB_IMG_RETRY_ROUNDS"
    rounds = int(m.group(1))
    assert 5 <= rounds <= 6, f"轮数 {rounds}：≥5 才能越过 21 秒坏窗口，下载器代码封顶 6"
