"""锁住「图片没下到时，按原因是谁的来处置」（用户 2026-12-12 裁决）。

## 用户原话

「既然他 503 就查为什么 503 …… 查清楚再动手修复；如果只是偶尔一两张、正常波动就不用管，
交给下一档，但是要确保最后的数据的完整性！」

## 查清的事实（2026-12-12）

- 503 只出现在 aocai 图床 api.mnvtp.com：nginx 返回 503 + Retry-After: 10，是**过载保护**。
- runner 上实测：并发 36 时 0.44%（4/900，挤在 0.2 秒内），并发 12 及以下 3300 次为 0。
- 实际采集每档 0~19 张，占 aocai 下载量 0~1.4%；dahkg / tuku 图床从未出现。
- 「交给下一档」真实有效：run 48873184845 遗留的 3 张 503 图，下一轮产物里全部 downloaded。
  下一档本来就会全量重新下载没下到的图，不需要台账。

## 规则（三类）

| 没下到的图，原因是谁的 | 非最后一档 | 最后一档 |
|---|---|---|
| 源站确认已删（404/410/空文件）、corrupt | 不算缺失 | 不算缺失 |
| 源站瞬时故障（分片记录的是 5xx/52x/超时/限流，或求证时源站取不到） | 交下一档，不判不通过 | 判不通过 |
| 我方原因（分片没记录源站故障，图却在源站）或无法确认 | 判不通过 | 判不通过 |
"""
from __future__ import annotations

import re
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
    """图床 302 → OSS 200：图在源站。求证必须跟到跳转目标，不能把 302 记成「无法确认」。"""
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
    assert rec.probe_image_urls([IMG], attempts=1)[IMG]["kind"] == "absent"


def test_probe_source_5xx_is_unavailable(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    _install(monkeypatch, lambda u: _Resp(503))
    assert rec.probe_image_urls([IMG], attempts=3)[IMG]["kind"] == "unavailable"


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
    """白名单漏域名 = 这家源站的图永远「无法确认」= 本档误判不通过。"""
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


# ---------------------------------------------------------------- 分片记录的原因：是不是源站瞬时故障
@pytest.mark.parametrize("err,transient,why", [
    ("503 Server Error: Service Unavailable for url: https://api.mnvtp.com/IMService/forumimg/v27-a.jpg", True, "图床过载保护"),
    ("503 Server Error: Service Unavailable for url: https://api.mnvtp.com/IMService/forumimg/v27-b0fd086c1f403a2a8379b397e66675c4.jpg",
     True, "地址哈希里含 403，不能当成状态码"),
    ("HTTPSConnectionPool(host='api.mnvtp.com', port=443): Read timed out. (read timeout=70)", True, "超时"),
    ("522 Server Error: <none> for url: https://x/1.png", True, "Cloudflare 522"),
    ("abandoned: hard cap reached", True, "到硬上限被放弃"),
    ("下载超过 60 秒仍未完成（服务端滴流）: https://x/pic/1797006664104.jpg", True, "滴流"),
    ("源站限流 HTTP 429（已停止重试，避免加剧限流）: https://x/a.jpg", True, "限流是源站侧"),
    ("404 Client Error: Not Found for url: https://x/a.jpg", False, "源站已删不是瞬时故障"),
    ("403 Client Error: Forbidden for url: https://x/a.jpg", False, "永久错误"),
    ("", False, "分片没记录原因 = 我方问题"),
])
def test_shard_error_is_transient(err, transient, why):
    assert rec.shard_error_is_transient(err) is transient, why


# ---------------------------------------------------------------- 防线2：三类处置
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


def _check(monkeypatch, posts, kind, final_slot=False):
    _patch_probe(monkeypatch, lambda u: kind)
    return rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None,
                                probe_bad_images=True, final_slot=final_slot)


SRC_503 = "503 Server Error: Service Unavailable for url: https://api.mnvtp.com/IMService/forumimg/v27-17b2184bdf3cc3e1a3d2a447cfdc134a.jpg"


@pytest.mark.parametrize("probe_kind", ["recoverable", "unavailable", "unknown"])
def test_source_transient_error_goes_to_next_slot(monkeypatch, probe_kind):
    """分片记录的是源站瞬时故障：不管求证结果如何（除已删），都交下一档，不判不通过。"""
    r = _check(monkeypatch, [_post(5001, [_img("https://x/1.png", SRC_503)])], probe_kind)
    assert r["passed"] is True, r
    assert r["transientImages"] == 1
    assert r["retryableImages"] == 0 and r["unavailableImages"] == 0 and r["unknownImages"] == 0
    assert r["transient"][0]["shardError"].startswith("503 Server Error")


@pytest.mark.parametrize("probe_kind", ["recoverable", "unavailable", "unknown"])
def test_source_transient_error_fails_on_final_slot(monkeypatch, probe_kind):
    """最后一档没有下一档：源站波动遗留的图必须判不通过，不能悄悄放过去。"""
    r = _check(monkeypatch, [_post(5002, [_img("https://x/1.png", SRC_503)])], probe_kind, final_slot=True)
    assert r["passed"] is False, r
    assert r["transientImages"] == 1


def test_our_own_missing_image_fails(monkeypatch):
    """分片没记录源站故障、图却在源站 → 我方缺陷 → 判不通过（一张都不容忍）。"""
    r = _check(monkeypatch, [_post(5003, [_img("https://x/1.png")])], "recoverable")
    assert r["passed"] is False
    assert r["retryableImages"] == 1


def test_permanent_error_but_image_exists_fails(monkeypatch):
    """分片记的是 404，求证却图在 → 不是源站波动，判不通过。"""
    r = _check(monkeypatch, [_post(5004, [_img("https://x/1.png", "404 Client Error: Not Found for url: https://x/1.png")])],
               "recoverable")
    assert r["passed"] is False
    assert r["retryableImages"] == 1


@pytest.mark.parametrize("kind", ["unavailable", "unknown"])
def test_unverifiable_without_source_error_fails(monkeypatch, kind):
    """求证时源站取不到 / 无法确认，而分片也没记录源站故障 → 不能放过。"""
    r = _check(monkeypatch, [_post(5005, [_img("https://x/1.png")])], kind)
    assert r["passed"] is False, r


def test_source_confirmed_gone_does_not_fail(monkeypatch):
    """源站确认已删（404）：不算缺失，哪一档都不判失败。"""
    for final in (False, True):
        r = _check(monkeypatch, [_post(6001, [_img("https://x/gone.png", "404 Client Error: Not Found for url: https://x/gone.png")])],
                   "absent", final_slot=final)
        assert r["passed"] is True
        assert r["unrecoverableImages"] == 1


def test_without_probe_bad_images_count_as_missing():
    """没有向源站求证 → 无从确认是不是源站已删，按没下到计（限流也不例外）。"""
    posts = [_post(7001, [_img("https://x/1.png", "源站限流 HTTP 429（已停止重试，避免加剧限流）: https://x/1.png")])]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=False)
    assert r["passed"] is False, r
    assert r["retryableImages"] == 1
    assert r["rateLimitedImages"] == 1


def test_reply_image_missing_fails_too():
    posts = [_post(8001, [{"url": "https://x/ok.png", "downloadStatus": "downloaded"}])]
    posts[0]["replies"] = [{"images": [_img("https://x/r.png", SRC_503)]}]
    r = rec.reconcile_images(posts, {"unionMeta": {}}, require_files=None, probe_bad_images=False)
    assert r["passed"] is False
    assert r["retryableImages"] == 1


# ---------------------------------------------------------------- 不许放宽、不许加重试
def test_no_tolerance_for_our_own_missing_images():
    src = (_REPO / "cloud" / "_reconcile.py").read_text(encoding="utf-8")
    assert "_TOLERABLE_RETRYABLE" not in src, "我方原因没下到的图不得设容忍上限"


def test_merge_writes_no_ledger_for_missing_images():
    """交下一档靠的是下一档全量重新下载，不靠台账；merge 不接手、不写台账。"""
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert "image_failed" not in src
    assert "写入待补台账" not in src
    assert "待下档补" not in src
    assert "开始按 id 补抓" not in src and "def _refetch_full_post" not in src


def test_merge_passes_final_slot_flag():
    """merge 必须把「是不是最后一档」传给防线2，档位来自 plan。"""
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert "final_slot=_is_final_slot" in src
    assert 'plan["slot"] = str(getattr(args, "slot", "") or "")[:5]' in src


def test_no_extra_retry_rounds():
    """用户裁决：偶发 503 是正常波动，不用管，交下一档 —— 不加重试轮数。"""
    yml = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    assert not re.search(r"HUB_IMG_RETRY_ROUNDS", yml), "不得设置 HUB_IMG_RETRY_ROUNDS（保持下载器默认 3 轮）"
