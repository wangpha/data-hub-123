"""锁住「prefetch 轻量重试」的边界：只影响 prefetch，其他路径零影响。

## 背景（2026-12-05 今天 20:40 档实测）
`计划 dahkg` 花 10 分 28 秒，其中 prefetch 1240 帖占 **252 秒**（203ms/帖）。
同一时刻 tuku 2011 帖只花 28 秒 → 排除 runner/网络，是 dahkg 源站尾部延迟。

本机实测 20 帖：P50=0.88s / P90=16.7s / P100=33.4s，
**20% 的慢帖吃掉 80% 总耗时**。

根因：`_api_post` 默认「2 线路 × 5 次 × 读超时 15s + 退避 0.5/1/1.5/2s」，
单请求最坏可阻塞 80~160 秒。这对**采集**是对的（宁可慢不能漏），
但 prefetch 只是估算工作量，抓不到有完整兜底，不值得为单帖等 40 秒。

## 修法
`core/dahkg.py` 新增 `light_retry_mode()` 上下文：
  · 只作用于**当前线程**（threading.local）
  · 只在 with 块内生效，退出即恢复
  · 轻量参数：timeout (2,8) / retries 2 / backoff 0.2
  · 单帖最坏从 ~40s 降到 ~16s

## 本测试守住的边界（用户要求「对别的任何功能零影响」）
1. 默认参数完全不变（5 次 / 15s / 0.5）
2. 轻量模式只在 with 内生效，退出恢复
3. **线程隔离**：一个线程进入轻量，另一个线程仍是默认
4. 嵌套/异常退出都能正确恢复
5. prefetch 代码确实只包住了抓取调用（源码级断言，防未来误扩大到全函数）
"""
from __future__ import annotations

import inspect
import re
import sys
import threading
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))
# core/ 源码只在工作区（仓库只有 cloud/core/*.pyc）
def _find_workspace_src() -> Path:
    """向上找含 core/ 源码的目录（仓库里只有 cloud/core/*.pyc）。

    不用数层级：测试既可能在仓库内跑，也可能在工作区里跑，
    固定 parents[N] 在两种布局下必有一个算错。
    """
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "dahkg.py").is_file():
            return parent
    return Path(__file__).resolve().parents[1]

_WORKSPACE_SRC = _find_workspace_src()
if (_WORKSPACE_SRC / "core" / "dahkg.py").exists():
    sys.path.append(str(_WORKSPACE_SRC))
else:
    pytest.skip("找不到 core/dahkg.py 源码", allow_module_level=True)

from core import dahkg  # noqa: E402

_DEFAULT = (dahkg.TIMEOUT, dahkg.API_RETRIES, dahkg.API_RETRY_BACKOFF)
_LIGHT = (dahkg.LIGHT_TIMEOUT, dahkg.LIGHT_RETRIES, dahkg.LIGHT_RETRY_BACKOFF)


def test_default_params_unchanged():
    """默认重试参数必须保持采集用的强度（5 次 / 读超时 15s / 退避 0.5）。

    这是「对其他功能零影响」的第一条：采集/分片/merge/本地工具都走默认值。
    """
    assert dahkg.TIMEOUT == (2, 15), f"默认读超时应为 15s，实际 {dahkg.TIMEOUT}"
    assert dahkg.API_RETRIES == 5, f"默认重试应为 5 次，实际 {dahkg.API_RETRIES}"
    assert dahkg.API_RETRY_BACKOFF == 0.5
    assert dahkg._retry_params() == _DEFAULT


def test_light_mode_inside_and_after():
    """轻量模式只在 with 内生效，退出后恢复默认。"""
    assert dahkg._retry_params() == _DEFAULT
    with dahkg.light_retry_mode():
        assert dahkg._retry_params() == _LIGHT
    assert dahkg._retry_params() == _DEFAULT, "退出 with 后必须恢复默认"


def test_light_mode_restores_on_exception():
    """with 块内抛异常也要恢复（不能污染后续调用）。"""
    with pytest.raises(ValueError):
        with dahkg.light_retry_mode():
            assert dahkg._retry_params() == _LIGHT
            raise ValueError("boom")
    assert dahkg._retry_params() == _DEFAULT, "异常退出后必须恢复默认"


def test_light_mode_nested():
    """嵌套使用：内层退出后回到外层状态，全部退出后回默认。"""
    with dahkg.light_retry_mode():
        assert dahkg._retry_params() == _LIGHT
        with dahkg.light_retry_mode():
            assert dahkg._retry_params() == _LIGHT
        assert dahkg._retry_params() == _LIGHT, "内层退出不应关掉外层"
    assert dahkg._retry_params() == _DEFAULT


def test_thread_isolation():
    """线程隔离：一个线程进轻量，另一个线程必须仍是默认。

    这是最关键的一条 —— prefetch 用 16 个 worker 线程，
    如果轻量模式泄漏到别的线程，会影响同进程的采集/分片。
    """
    results: dict[str, tuple] = {}
    barrier = threading.Barrier(2)

    def light_worker():
        with dahkg.light_retry_mode():
            barrier.wait(timeout=10)      # 与 normal_worker 同步，确保时间重叠
            results["light"] = dahkg._retry_params()

    def normal_worker():
        barrier.wait(timeout=10)
        results["normal"] = dahkg._retry_params()

    t1 = threading.Thread(target=light_worker)
    t2 = threading.Thread(target=normal_worker)
    t1.start(); t2.start(); t1.join(15); t2.join(15)

    assert results.get("light") == _LIGHT, f"轻量线程应为 {_LIGHT}，实际 {results.get('light')}"
    assert results.get("normal") == _DEFAULT, (
        f"普通线程必须仍是默认 {_DEFAULT}，实际 {results.get('normal')} —— 轻量模式泄漏了！"
    )
    assert dahkg._retry_params() == _DEFAULT, "主线程不受影响"


def test_light_params_are_stricter_than_default():
    """轻量参数必须**更严格**（不是更宽松）—— 否则等于加重试，违反用户红线。"""
    assert dahkg.LIGHT_RETRIES < dahkg.API_RETRIES, "轻量重试次数必须少于默认"
    assert dahkg.LIGHT_TIMEOUT[1] < dahkg.TIMEOUT[1], "轻量读超时必须短于默认"
    assert dahkg.LIGHT_RETRY_BACKOFF <= dahkg.API_RETRY_BACKOFF, "轻量退避不得更长"


def test_api_post_uses_retry_params():
    """`_api_post` / `_api_get` 必须真的读 `_retry_params()`，不是硬编码常量。"""
    for fn in (dahkg._api_post, dahkg._api_get):
        src = inspect.getsource(fn)
        assert "_retry_params()" in src, f"{fn.__name__} 必须调用 _retry_params()"
        # 不得再出现裸的 API_RETRIES / TIMEOUT（那会绕过轻量模式）
        assert not re.search(r"timeout=TIMEOUT\b", src), (
            f"{fn.__name__} 仍硬编码 timeout=TIMEOUT，轻量模式不生效"
        )
        assert not re.search(r"range\(max\(1, API_RETRIES\)\)", src), (
            f"{fn.__name__} 仍硬编码 API_RETRIES，轻量模式不生效"
        )


def test_prefetch_only_wraps_fetch_calls():
    """prefetch 里轻量模式必须**只包住抓取调用**，不能包住整段逻辑。

    若未来有人把 `with dahkg.light_retry_mode():` 提到函数开头，
    会连 `_post_content_hashes` 等非网络逻辑也纳入（虽无害但语义模糊），
    更重要的是容易误扩大到其他源的分支。
    """
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    m = re.search(r"def _prefetch_post_costs", src)
    assert m, "必须能定位 _prefetch_post_costs"
    body = src[m.start():]
    # 找到 with 块
    wm = re.search(r"with dahkg\.light_retry_mode\(\):\n(.*?)\n\s{16}\S", body, re.S)
    assert wm, "prefetch 必须使用 dahkg.light_retry_mode()"
    block = wm.group(1)
    assert "fetch_detail" in block, "with 块内必须包含 fetch_detail"
    assert "fetch_all_replies" in block, "with 块内必须包含 fetch_all_replies"
    # 不应把权重计算/指纹等非抓取逻辑包进来
    for forbidden in ("_post_content_hashes", "_det_input_area", "return aid,"):
        assert forbidden not in block, (
            f"with 块内不应包含 {forbidden}（只包抓取调用）"
        )
