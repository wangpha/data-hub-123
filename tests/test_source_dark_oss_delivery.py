"""锁住「源站侧持续不交付」与「源站瞬时波动」的区分（2026-12-13 实证）。

## 为什么必须分开

2026-12-13 全天六档，aocai 每档都有 104 张回复图下不到：

- 图 URL 形如 `https://api.mnvtp.com/IMService/forumimg/v27-<32hex>.jpg`
- 明文 80 直连源站 198.16.61.58 → **404**（Tomcat 本地没有这个文件）
- HTTPS api.mnvtp.com → **503 + X-Forum-Delivery: oss-only + Retry-After: 10**
- 对应的 OSS 对象 `lhzs-tk2/pic/im-delivery-v1/<hash>.jpg` → **403 AccessDenied**（存在但私有），
  伪造 hash → **404 NoSuchKey**（说明可以用 403/404 区分存在性）
- 12-12 同一通道还是 302 → OSS 签名直链（能下到）

结论：源站把 12-13 凌晨起新上传的回复图只放进 OSS 私有区，签名交付服务返回 503。
我方无凭据、无授权、无备用通道；下一档同样取不到 —— 这不是「波动」。
若把它当 transient，末档零容忍会让**一整天最终包都发不出去**（源站可交付的数据也一起丢弃）。

处置：单列 `source_dark`，如实记账（日志 + reconcile 结果），不进任何失败项，也不许静默。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _reconcile as rec  # noqa: E402

HASH = "3d1284971b440e842025acda4d75a46d"
V27 = f"https://api.mnvtp.com/IMService/forumimg/v27-{HASH}.jpg"
OSS = f"https://lhzs-tk2.oss-cn-beijing.aliyuncs.com/pic/im-delivery-v1/{HASH}.jpg"


class _Resp:
    def __init__(self, code, body: bytes = b"", location: str | None = None):
        self.status_code = code
        self._body = body
        self.headers = {"Location": location} if location else {}

    def iter_content(self, _n):
        for i in range(0, len(self._body), 1024):
            yield self._body[i:i + 1024]

    def close(self):
        pass


@pytest.fixture(autouse=True)
def _reset_baseline(monkeypatch):
    monkeypatch.setattr(rec, "_oss_probe_discriminates", None)
    monkeypatch.setattr(rec, "_oss_target_allowed", None)
    monkeypatch.setattr("time.sleep", lambda s: None)
    # 单测不碰网络：host 校验默认放行（需要「被拒」场景的测试自己覆盖）
    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, ""))
    yield


def test_v27_url_maps_to_private_oss_object():
    assert rec._V27_IMG_RE.match(V27).group(1) == HASH
    assert rec._V27_IMG_RE.match("https://api.mnvtp.com/IMService/forumimg/v27-a.jpg") is None


def test_oss_state_403_is_exists_and_404_is_missing(monkeypatch):
    seen: list[str] = []

    def fake_head(url, **kw):
        seen.append(url)
        return _Resp(403 if HASH in url else 404)

    monkeypatch.setattr("requests.head", fake_head)
    assert rec._oss_delivery_state(V27) == "exists"
    assert seen[0] == OSS, "必须按实测映射到 pic/im-delivery-v1/<hash>.jpg，不能带 v27- 前缀"
    # 非 aocai 旧图床 URL 不发请求
    assert rec._oss_delivery_state("https://x.53040qq.com/a.jpg") == "n/a"


def test_baseline_discriminates_when_unknown_key_is_404(monkeypatch):
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(404))
    assert rec._oss_state_is_discriminative() is True


def test_baseline_opaque_when_even_fake_key_is_403(monkeypatch):
    """桶整体私有 → 403 不能证明对象存在 → 保守返回 False，一切保持 unavailable。"""
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(403))
    assert rec._oss_state_is_discriminative() is False


def _patch_probe(monkeypatch, head_code: int, get_code: int = 503):
    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, ""))
    monkeypatch.setattr("requests.get", lambda url, **kw: _Resp(get_code))
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(head_code))


def test_oss_probe_host_goes_through_safe_probe_url(monkeypatch):
    """OSS 探测与逐张求证走同一套 host 校验：host 不允许 → 不发任何请求、不判别。"""
    seen: list[str] = []
    heads = []

    def fake_head(url, **kw):
        heads.append(url)
        return _Resp(404)

    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (seen.append(u) or (False, "非源站域名")))
    monkeypatch.setattr("requests.head", fake_head)
    assert rec._oss_state_is_discriminative() is False
    assert rec._oss_delivery_state(V27) == "opaque"
    assert heads == [], "host 被拒时不得向 OSS 发请求"
    assert seen and all(u.startswith(rec._OSS_DELIVERY_BASE) for u in seen)
    assert len(seen) == 1, "host 校验只做一次并缓存"


def test_oss_probe_host_checked_once_when_allowed(monkeypatch):
    checks: list[str] = []
    heads: list[str] = []

    def fake_head(url, **kw):
        heads.append(url)
        return _Resp(403) if HASH in url else _Resp(404)

    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (checks.append(u) or (True, "")))
    monkeypatch.setattr("requests.head", fake_head)
    assert rec._oss_state_is_discriminative() is True
    assert rec._oss_delivery_state(V27) == "exists"
    assert checks == [f"{rec._OSS_DELIVERY_BASE}/"], "只校验固定 host 一次，不逐张解析 DNS"
    assert len(heads) == 2, "对照一次 + 这张图一次"


def test_probe_5xx_with_existing_oss_object_is_source_dark(monkeypatch):
    """源站 503 + OSS 对象存在（403）+ 对照 404 → source_dark（不是 transient）。"""
    calls = {"n": 0}

    def fake_head(url, **kw):
        calls["n"] += 1
        return _Resp(403) if HASH in url else _Resp(404)

    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, ""))
    monkeypatch.setattr("requests.get", lambda url, **kw: _Resp(503))
    monkeypatch.setattr("requests.head", fake_head)
    r = rec.probe_image_urls([V27], attempts=1)
    assert r[V27]["kind"] == "source_dark", r
    assert r[V27]["httpStatus"] == 503


def _patch_timeout(monkeypatch):
    import requests as _rq

    def boom(url, **kw):
        raise _rq.exceptions.ConnectTimeout(
            f"HTTPSConnectionPool(host='api.mnvtp.com', port=443): Max retries exceeded with url: {url}"
        )

    monkeypatch.setattr(rec, "safe_probe_url", lambda u: (True, ""))
    monkeypatch.setattr("requests.get", boom)


def _oss_head(monkeypatch, exists: bool = True):
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(403 if (HASH in url) == exists else 404))


def test_probe_timeout_with_shard_5xx_and_existing_oss_object_is_source_dark(monkeypatch):
    """⚠ 2026-12-13 真机 run 49126307011：同一批源站不交付的图，图床这次没回 503 而是连接超时（×3），
    被记 unknown → 归成「源站瞬时波动」→ 末档零容忍把整档判死（2 张）。
    判「持续不交付」的证据是「对象只在 OSS 私有区」，不依赖图床这次回不回 503：
    分片当时记下了 5xx 就照样查 OSS，对象存在 → source_dark。"""
    _patch_timeout(monkeypatch)
    _oss_head(monkeypatch)
    r = rec.probe_image_urls([V27], attempts=3, shard_errors={V27: "503 Server Error:  for url: " + V27})
    assert r[V27]["kind"] == "source_dark", r
    assert "ConnectTimeout" in r[V27]["error"] and r[V27]["attempts"] == 3, "证据要留着：求证时图床没回应"


@pytest.mark.parametrize("err", ["ReadTimeout: read timed out", "ConnectionResetError: 10054", ""])
def test_probe_timeout_without_a_shard_5xx_stays_unknown(monkeypatch, err):
    """分片没记下图床回 5xx（超时 / 断开 / 没记录）→ 证据不够，照旧记 unknown（防线2 判不通过）。"""
    _patch_timeout(monkeypatch)
    _oss_head(monkeypatch)
    r = rec.probe_image_urls([V27], attempts=1, shard_errors={V27: err})
    assert r[V27]["kind"] == "unknown", (err, r)


def test_probe_timeout_with_shard_5xx_but_missing_oss_object_stays_unknown(monkeypatch):
    _patch_timeout(monkeypatch)
    _oss_head(monkeypatch, exists=False)
    r = rec.probe_image_urls([V27], attempts=1, shard_errors={V27: "503 Server Error"})
    assert r[V27]["kind"] == "unknown", r


def test_shard_server_error_means_a_real_5xx_reply_not_a_dropped_connection():
    """只有「源站明确回了 5xx」才算；超时 / 断开这类没拿到回应的不算。地址哈希里的 503 也不算。"""
    is5xx = rec.shard_error_is_server_error
    assert is5xx("503 Server Error:  for url: https://x/a.jpg")
    assert is5xx("HTTPSConnectionPool(host='x', port=443): 524 <html>_origin timeout</html>")
    assert not is5xx("ReadTimeout: for url: https://api.mnvtp.com/IMService/forumimg/v27-503aaaa503bbbb503cccc503dddd503eeee.jpg")
    for err in ("ReadTimeout: read timed out", "ConnectionResetError: 10054 远程主机强迫关闭", "429 Too Many Requests", ""):
        assert not is5xx(err), err
    assert rec.shard_error_is_transient("429 Too Many Requests"), "瞬时故障的口径不变（限流仍算瞬时）"


def test_probe_5xx_with_missing_oss_object_is_absent(monkeypatch):
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(404))
    _patch_probe(monkeypatch, head_code=404)
    r = rec.probe_image_urls([V27], attempts=1)
    assert r[V27]["kind"] == "absent", r


def test_probe_5xx_stays_unavailable_when_bucket_is_opaque(monkeypatch):
    """对照也 403（无法区分存在性）→ 不许猜，保持 unavailable（末档仍判失败）。"""
    monkeypatch.setattr("requests.head", lambda url, **kw: _Resp(403))
    _patch_probe(monkeypatch, head_code=403)
    r = rec.probe_image_urls([V27], attempts=1)
    assert r[V27]["kind"] == "unavailable", r


def test_probe_non_v27_5xx_never_touches_oss(monkeypatch):
    hits = []
    monkeypatch.setattr("requests.head", lambda url, **kw: hits.append(url) or _Resp(404))
    _patch_probe(monkeypatch, head_code=404)
    u = "https://www43fdsafe3e32fdsafdsaf.53040qq.com/a.jpg"
    r = rec.probe_image_urls([u], attempts=1)
    assert r[u]["kind"] == "unavailable"
    assert hits == [], "非 aocai 旧图床不得触发 OSS 探测"


def test_source_dark_is_counted_but_does_not_block():
    """source_dark 必须单独计数、不进 passed 的任何失败项，但必须出现在返回值里可上报。"""
    src = (_REPO / "cloud" / "_reconcile.py").read_text(encoding="utf-8")
    i = src.index("for _u, _info in probe.items():")
    block = src[i:i + 2600]
    j = block.index('elif kind == "source_dark":')
    k = block.index("elif shard_error_is_transient(_err):", j)
    assert j < k, "source_dark 必须先于 transient 判：分片记录的一定是 503，会被覆盖"
    assert "source_dark_total += 1" in block[j:k]
    p0 = src.index('"passed": (', src.index("def reconcile_images"))
    passed = src[p0:src.index("\n        ),", p0)]
    assert "transient_total == 0" in passed, "切片必须真的落在 passed 的条件式上"
    assert "source_dark" not in passed, "source_dark 不得进入任何失败项（否则末档永远发不出包）"
    assert '"sourceDarkImages": source_dark_total' in src, "必须回传数字供日志上报"


def test_runner_reports_source_dark_explicitly():
    """不许静默：线上 merge 走的是**摘要模式**那一处防线2 日志，张数和明细必须打在那里。

    ⚠ 2026-12-13 真机 run 49119871540：103 张全判 source_dark，但那次改动只改了 legacy do_run
    那一处日志，摘要模式的汇总行是「…源站波动交下一档 0 ← 通过」，看上去全绿。
    """
    runner = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    # 摘要模式：reconcile_images(... final_slot=_is_final_slot) 之后的那一处
    i = runner.index("final_slot=_is_final_slot,")
    block = runner[i:i + 6000]
    j = block.index("[防线2] 图片对账：声明")
    head = block[j:j + 900]
    assert "源站持续不交付(OSS私有区)" in head and "_image_check.get('sourceDarkImages', 0)" in head
    assert "张图**源站持续不交付**" in block, "必须有带涉及帖的明细行"
    assert "pending_dark.json" in block, "明细行要指明去向（publish 登记、恢复后补采重发）"
    # legacy do_run 那一处同样带着
    k = runner.index("def do_run(") if "def do_run(" in runner else 0
    assert "源站持续不交付(OSS私有区)" in runner[k:][runner[k:].index("[防线2] 图片对账：声明"):][:900]
    assert '"源站持续不交付（只在 OSS 私有区、签名交付 503）", "sourceDark"' in runner


def test_workflow_passes_merge_audits_to_publish():
    """登记簿的数字来自合并审计：publish 必须拿到 run-* artifact 的下载目录，否则永远不登记。"""
    wf = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    i = wf.index("python cloud/publish_store.py --incoming work/incoming --store work/store")
    assert "--incoming-logs work/incoming-logs" in wf[i:i + 300]
