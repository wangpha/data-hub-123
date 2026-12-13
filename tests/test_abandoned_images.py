"""锁住「源站无响应被放弃的图」不被判成我方漏图。

## 背景（2026-12-07 19:50 档实测失败）
```
[防线2] 图片对账：声明 2296 张 / 实际 1546 张 / 不符帖子 0 /
        能下到却没下 401 / 源站404或空 0  ← 不通过
→ 合并 dahkg failure → publish skipped → 整档数据未入库
```

分片日志（同一档）：
```
[图片] ⚠ 本批 43 张因超过硬上限被放弃（记为失败，源站无响应）
[图片]    abandoned: 43 张（host: www43fdsafe3e32fdsafdsaf.53040qq.com）
[图片]    下载超过 60 秒仍未完成（服务端滴流）: 19 张
```

根因链：
1. `run_bounded` 到硬上限时把卡住的连接记为 `abandoned: hard cap reached`
2. `core/scraper.py::_transient_image_error` 白名单**没有 "abandoned"**
   → 这批图不进二次重试队列 → 直接判死
3. `cloud/_reconcile.py` 的 `_TRANSIENT_TOKENS` **也没有 "abandoned"**
   → merge 求证时源站已恢复（200）→ 判 recoverable（「能下到却没下」）→ 整档误杀

实测证据：分片 20:00 图床滴流，merge 20:34 求证时 402 张全部返回 200。

## 本测试防什么回归
1. `_transient_image_error` 必须认 `abandoned` / `hard cap`（与 timeout 同档）
2. 但 404/403 仍判永久错误、429 限流仍不重试 —— **不能放宽**
3. `reconcile_images`（2026-12-12 改）：分片记了 abandoned 的图，只要源站求证说图在，
   就是没下到 → **判不通过**。原来把它降级成 unavailable 放行、再写台账交下一档，
   那是把没完成的往后排（用户明确禁止），详见 test_image_gap_is_not_handed_off.py。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))


def _find_workspace_src() -> Path:
    """向上找含 core/ 源码的目录（仓库里只有 cloud/core/*.pyc）。"""
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "scraper.py").is_file():
            return parent
    return Path(__file__).resolve().parents[1]


_WORKSPACE = _find_workspace_src()
if not (_WORKSPACE / "core" / "scraper.py").exists():
    pytest.skip("找不到 core/scraper.py 源码", allow_module_level=True)
sys.path.append(str(_WORKSPACE))

from cloud import _reconcile as rec  # noqa: E402
from core.scraper import _transient_image_error  # noqa: E402


def test_loaded_from_repo_not_workspace_copy():
    """守住「测试必须测仓库代码」。"""
    loaded = Path(rec.__file__).resolve()
    assert loaded == (_REPO / "cloud" / "_reconcile.py").resolve(), f"加载的是 {loaded}"


# ---------------------------------------------------------------- 单测：瞬时错误白名单
@pytest.mark.parametrize(
    "error,expected,why",
    [
        ("abandoned: hard cap reached", True, "硬上限放弃 = 源站无响应"),
        ("abandoned", True, "纯 abandoned"),
        ("Read timed out", True, "普通超时"),
        ("HTTP 522", True, "Cloudflare 522"),
        ("Connection aborted", True, "连接中断"),
        ("404 Not Found", False, "404 永久错误 —— 不能重试"),
        ("403 Forbidden", False, "403 永久错误"),
        ("源站限流 HTTP 429", False, "限流不重试（会加剧）"),
        # ⚠ 2026-12-12（run 48873184845 实测：这张图源站回 503，却一次重试机会都没有）：
        #   图片 URL 带 32 位十六进制哈希 / 时间戳，aocai 346 期实测 2.0% 的 URL 路径里
        #   恰好含「401/403/404/410」字样 → 整段报错文本里找状态码会把它判成永久错误。
        ("503 Server Error: Service Unavailable for url: https://api.mnvtp.com/IMService/forumimg/v27-b0fd086c1f403a2a8379b397e66675c4.jpg",
         True, "URL 哈希含 403 的 503 —— 必须按 503 判可重试"),
        ("下载超过 60 秒仍未完成（服务端滴流）: https://x/pic/1797006664104.jpg",
         True, "URL 时间戳含 410 的滴流超时"),
        ("", False, "空错误"),
    ],
)
def test_transient_image_error(error, expected, why):
    assert _transient_image_error(error) is expected, why


# ---------------------------------------------------------------- 端到端：判定
def _post(aid, images):
    return {"articleId": aid, "text": "正文", "images": images, "replies": []}


def _img(url, err=None):
    d = {"url": url, "downloadStatus": "error"}
    if err:
        d["downloadError"] = err
    return d


def _patch_probe(monkeypatch, kind="recoverable"):
    monkeypatch.setattr(
        rec, "probe_image_urls",
        lambda urls, log=None, attempts=2, timeout=10, workers=24, **kw:
            {u: {"kind": kind, "status": 200} for u in urls},
    )


def test_abandoned_images_go_to_next_slot(monkeypatch):
    """分片记 abandoned + probe 说 200 → 图在源站、原因是源站瞬时故障 → 交下一档。

    用户 2026-12-12 裁决：源站偶发波动没下到的图不用管，交下一档；最后一档判不通过。
    详见 test_image_gap_is_not_handed_off.py。
    """
    _patch_probe(monkeypatch)
    posts = [_post(5001, [_img(f"https://x/{i}.png", "abandoned: hard cap reached")
                          for i in range(3)])]
    scan = {"unionMeta": {"5001": {"imgTotal": 3}}}
    r = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=True)
    assert r["passed"] is True, r
    assert r["transientImages"] == 3, "源站瞬时故障 → 归入交下一档"
    assert r["retryableImages"] == 0
    r_final = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=True, final_slot=True)
    assert r_final["passed"] is False, "最后一档没有下一档，必须判不通过"


def test_real_missing_images_still_fail(monkeypatch):
    """分片**没记错误** + probe 说 200 → 真漏图，必须失败。"""
    _patch_probe(monkeypatch)
    posts = [_post(4001, [_img(f"https://x/{i}.png") for i in range(3)])]
    scan = {"unionMeta": {"4001": {"imgTotal": 3}}}
    r = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=True)
    assert r["passed"] is False, "真漏图不能放过"
    assert r["retryableImages"] == 3


def test_permanent_errors_do_not_fail(monkeypatch):
    """404 是源站已删，归 unrecoverable，不判失败。"""
    _patch_probe(monkeypatch, kind="absent")
    posts = [_post(6001, [_img("https://x/gone.png", "404 Not Found")])]
    scan = {"unionMeta": {"6001": {"imgTotal": 1}}}
    r = rec.reconcile_images(posts, scan, require_files=None, probe_bad_images=True)
    assert r["passed"] is True
    assert r["unrecoverableImages"] == 1
    assert r["unavailableImages"] == 0
