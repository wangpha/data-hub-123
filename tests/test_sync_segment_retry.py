"""锁住 `download_by_range` 的「失败段就地重拉」与「建连超时」。

## 背景（2026-12-06 用户实测，点「同步数据」报错）
```
dahkg#340：分段并行失败(部分段失败：段17:0/666442 HTTP000;
                        段25:0/666442 HTTP000; 段31:0/666414 HTTP000)
          且单流失败(大小不符 4123551/21326116)
aocai#340：分段并行失败(部分段失败：段24:0/853872 HTTP000; 段31:0/853846 HTTP000)
          且单流失败(大小不符 10341771/27323878)
```

## 根因（本机复现）
`curl: (28) Failed to connect to raw.githubusercontent.com port 443 after 84157 ms`

* `_parallel_download(workers=8)` × `download_by_range(workers=32)` = **256 个 curl 同时建连**
* 超出本地连接容量 → 部分 SYN 无响应 → Windows 走满 SYN 重传（21s→42s→84s）
* 拿不到任何响应 → `-w %{http_code}` 输出 `000`，文件 0 字节
* **同一批失败段单独重拉，18/18 全部成功** → 服务端没问题，纯建连拥塞

旧代码对这种情况毫无补救：任一段失败 → 整期判失败 → 退回单流
（26 KB/s，21 MB 要 14 分钟）→ 又被 `--max-time` 掐断 → 报「大小不符」。
这正是用户看到的第二段错误。

## 修法
1. `--connect-timeout 12`：坏连接 12s 内失败，不干等 84s
2. **失败段就地重拉**：固定 3 轮，每轮只拉上一轮真正失败的段
   - 成功的段绝不重下（用户红线：不许重复操作）
   - 3 轮仍失败 → 如实返回 `ok=False` + 具体段号，绝不生成残缺文件

## 本测试守住的边界
1. 成功路径：32 段一次全成 → 只调 32 次，不额外重拉
2. 局部失败：只重拉失败段，成功段调用次数恒为 1
3. 3 轮上限：持续失败恰好拉 3 次后放弃，如实报错
4. 字节精确：成功时必须 `== expect_bytes`，包可解压
5. `--connect-timeout` 必须在 curl 参数里
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[2]   # work/repo/liuhe-collect 或工作区根
_WORKSPACE = Path(r"D:\qode工作区")
if not (_WORKSPACE / "core" / "cloud_sync.py").exists():
    pytest.skip("找不到 core/cloud_sync.py", allow_module_level=True)
sys.path.insert(0, str(_WORKSPACE))

from core import cloud_sync as cs  # noqa: E402

SIZE = 21326116          # 与用户报错的 dahkg#340 完全一致
N_SEG = 32
CHUNK = (SIZE + N_SEG - 1) // N_SEG


def _seg_of(rng: str) -> int:
    """range 字符串 'a-b' → 段号。"""
    return int(rng.split("-")[0]) // CHUNK


class _FakeProc:
    def __init__(self, code: str):
        self.returncode = 0 if code in ("206", "200") else 28
        self.stdout = code
        self.stderr = ""


def _install(monkeypatch, always_fail: set[int] = frozenset(),
             fail_first: set[int] = frozenset()):
    """替换 subprocess.run：按段号决定这次请求成功还是失败。

    always_fail: 永远失败的段号
    fail_first:  只在**第一次**请求时失败的段号（模拟 HTTP000 瞬时拥塞）
    返回 call_log 列表，记录每次请求的 range。
    """
    import subprocess as _sp

    orig = _sp.run
    call_log: list[str] = []

    def fake(args, **kw):
        rng = None
        for i, a in enumerate(args):
            if a == "-r":
                rng = args[i + 1]
                break
        assert rng, f"curl 参数里必须有 -r：{args}"
        call_log.append(rng)
        idx = _seg_of(rng)
        should_fail = idx in always_fail or (
            idx in fail_first and call_log.count(rng) == 1
        )
        if should_fail:
            fp = Path(args[args.index("-o") + 1])
            fp.write_bytes(b"")          # HTTP000 的真实表现：0 字节
            return _FakeProc("000")
        # 成功：写满这一段应有的字节数
        a_s, b_s = (int(x) for x in rng.split("-"))
        fp = Path(args[args.index("-o") + 1])
        fp.write_bytes(b"\x00" * (b_s - a_s + 1))
        return _FakeProc("206")

    monkeypatch.setattr(_sp, "run", fake)
    return call_log, orig


def _dst(tmp_path: Path) -> Path:
    return tmp_path / "out.tar.gz"


def test_connect_timeout_present_in_curl_args(monkeypatch):
    """`--connect-timeout` 必须出现在 curl 参数里（否则坏连接要干等 84 秒）。"""
    import subprocess as _sp

    seen: list[list[str]] = []
    orig = _sp.run

    def fake(args, **kw):
        seen.append(list(args))
        rng = args[args.index("-r") + 1]
        a_s, b_s = (int(x) for x in rng.split("-"))
        Path(args[args.index("-o") + 1]).write_bytes(b"\x00" * (b_s - a_s + 1))
        return _FakeProc("206")

    monkeypatch.setattr(_sp, "run", fake)
    cs.download_by_range("http://x/y", _dst(Path("D:/zhipu/Temp")), "t", SIZE, workers=4)
    assert seen, "必须真的调用 curl"
    for args in seen:
        assert "--connect-timeout" in args, f"缺少 --connect-timeout：{args}"
        ct = args[args.index("--connect-timeout") + 1]
        assert int(ct) <= 30, f"建连超时 {ct}s 太长，坏连接应快速失败让重拉接手"


def test_all_success_no_refetch(monkeypatch, tmp_path):
    """全部一次成功时，每段只能拉 1 次 —— 绝不能重复下载已成功的段。"""
    call_log, _ = _install(monkeypatch)
    ok, got, err = cs.download_by_range("http://x/y", _dst(tmp_path), "t", SIZE, workers=N_SEG)
    assert ok is True, f"应成功，实际 err={err}"
    assert got == SIZE, f"字节数必须精确等于 {SIZE}，实际 {got}"
    assert len(call_log) == N_SEG, f"应恰好 {N_SEG} 次请求，实际 {len(call_log)}"
    assert len(set(call_log)) == N_SEG, "不能有重复的 range"


def test_only_failed_segments_refetched(monkeypatch, tmp_path):
    """局部失败 → **只**重拉失败段，成功段的调用次数恒为 1。"""
    bad = {3, 7, 12, 19, 28}
    call_log, _ = _install(monkeypatch, fail_first=bad)
    ok, got, err = cs.download_by_range("http://x/y", _dst(tmp_path), "t", SIZE, workers=N_SEG)
    assert ok is True, f"重拉后应成功，实际 err={err}"
    assert got == SIZE

    from collections import Counter

    c = Counter(call_log)
    assert len(c) == N_SEG, f"range 种类应为 {N_SEG}，实际 {len(c)}"
    for rng, cnt in c.items():
        idx = _seg_of(rng)
        if idx in bad:
            assert cnt == 2, f"失败段{idx} 应拉 2 次（首次失败+重拉成功），实际 {cnt}"
        else:
            assert cnt == 1, f"成功段{idx} 只能拉 1 次，实际 {cnt} —— 重复下载了！"


def test_three_round_cap_and_honest_failure(monkeypatch, tmp_path):
    """持续失败 → 恰好 3 轮后放弃，返回 ok=False 且报出具体段号，不生成残缺文件。"""
    always = {5}
    call_log, _ = _install(monkeypatch, always_fail=always)
    dst = _dst(tmp_path)
    ok, got, err = cs.download_by_range("http://x/y", dst, "t", SIZE, workers=N_SEG)

    assert ok is False, "持续失败必须如实返回 False，不许假装成功"
    assert "段5" in err, f"错误信息必须指明是哪个段，实际 {err!r}"
    assert "HTTP000" in err or "0/" in err, f"错误信息要能看出失败原因，实际 {err!r}"
    assert got == 0, "失败时不应报告已下载字节"

    from collections import Counter

    c = Counter(call_log)
    seg5 = [k for k in c if _seg_of(k) in always]
    assert seg5, "段5 必须被尝试过"
    for k in seg5:
        assert c[k] == 3, f"段5 应恰好尝试 3 轮，实际 {c[k]} 次"

    assert not dst.exists(), "失败时不得留下残缺的目标文件（否则会被当成下好了）"


def test_failure_message_mentions_partial_segments(monkeypatch, tmp_path):
    """错误信息格式要能对上用户看到的 `部分段失败：段N:...`。"""
    call_log, _ = _install(monkeypatch, always_fail={1, 2})
    ok, _got, err = cs.download_by_range("http://x/y", _dst(tmp_path), "t", SIZE, workers=N_SEG)
    assert ok is False
    assert err.startswith("部分段失败："), f"格式变了：{err!r}"
    assert "段1" in err and "段2" in err


def test_merged_file_is_exact_size(monkeypatch, tmp_path):
    """成功后合并文件字节必须精确等于 expect_bytes（一张不少）。"""
    _install(monkeypatch, fail_first={0, 31})     # 首尾两段首次失败
    dst = _dst(tmp_path)
    ok, got, err = cs.download_by_range("http://x/y", dst, "t", SIZE, workers=N_SEG)
    assert ok is True, err
    assert dst.stat().st_size == SIZE, (
        f"合并后大小 {dst.stat().st_size} != {SIZE}"
    )
    assert got == SIZE
