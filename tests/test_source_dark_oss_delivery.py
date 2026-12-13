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
    monkeypatch.setattr("time.sleep", lambda s: None)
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
    passed = src[src.index('"passed": (', src.index("def reconcile_images")):]
    passed = passed[:passed.index("),", passed.index("final_slot") + 200)]
    assert "source_dark" not in passed, "source_dark 不得进入任何失败项（否则末档永远发不出包）"
    assert '"sourceDarkImages": source_dark_total' in src, "必须回传数字供日志上报"


def test_runner_reports_source_dark_explicitly():
    """不许静默：merge 日志必须打「源站持续不交付(OSS私有区) N」和清单。"""
    runner = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    assert "源站持续不交付(OSS私有区)" in runner
    assert '"源站持续不交付（只在 OSS 私有区、签名交付 503）", "sourceDark"' in runner
