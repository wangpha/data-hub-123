"""锁住「求证失败(unknown) 不等于 源站已删」以及 aocai 已删帖文本可识别。

## 根因（2026-12-15 12:00 档 run 49459504144 实测）

aocai 3260345 在分片详情抓取失败（/getbbsreply 返回纯文本「-未找到该帖子。可能已被删除」），
产物里少 1 帖（plan 488 → 487）。合并段：

1. `probe_details` 对 unknown 也写 `exists[aid]=False`（与函数文档契约相反）；
2. runner `_gone` 只看 exists → 把「无法确认（RuntimeError，记为待复核）」
   当成「源站已删/隐藏（不算漏帖）」并移除 missing；日志自相矛盾；
3. `forum.post_form` 把 json.loads 失败压成 "Expecting value"，响应正文丢失
   → `_classify_probe_error` 认不出「未找到该帖子」，真删帖也被归成 unknown。

若某帖只是临时求证失败（unknown），会被静默当删帖放行 → 漏帖。

## 这些测试锁住什么

- 已删帖文本 → absent；空 body / Expecting value → unknown。
- `probe_details` 对 unknown 不写 exists=False（exists 只表达明确结论）。
- runner 的 missing 求证块与 do_run 单调性求证块都必须排除 unknown。
- `forum.post_form` 非 JSON 响应要把正文带进异常（否则上层无法区分已删/接口异常）。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _reconcile  # noqa: E402
from cloud import runner  # noqa: E402


def _find_workspace_src() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "core" / "forum.py").is_file():
            return parent
    return _REPO


def _forum_mod():
    src = _find_workspace_src()
    if not (src / "core" / "forum.py").is_file():
        pytest.skip("找不到 core/forum.py 源码")
    if str(src) not in sys.path:
        sys.path.append(str(src))
    from core import forum as forum_mod

    return forum_mod


_DELETED_MSG = "论坛接口不可用：/getbbsreply（论坛接口返回非 JSON：-未找到该帖子。可能已被删除）"
_EMPTY_MSG = "论坛接口不可用：/getbbsreply（Expecting value: line 1 column 1 (char 0)）"


def test_deleted_thread_text_is_absent():
    exc = RuntimeError(_DELETED_MSG)
    assert _reconcile._classify_probe_error(exc) == "absent"


def test_empty_body_error_stays_unknown():
    exc = RuntimeError(_EMPTY_MSG)
    assert _reconcile._classify_probe_error(exc) == "unknown"


def test_probe_unknown_does_not_write_exists_false(monkeypatch):
    """unknown 只记 unknown，不写 exists=False（exists 只表达来源明确的结论）。"""
    forum_mod = _forum_mod()

    def boom(*_a, **_k):
        raise RuntimeError(_EMPTY_MSG)

    monkeypatch.setattr(forum_mod, "fetch_thread_detail", boom)
    monkeypatch.setattr(forum_mod, "infer_item_period", lambda *_a, **_k: 0)
    pr = _reconcile.probe_details("aocai", [3260345], attempts=1)
    assert pr["unknown"] == {3260345}
    assert 3260345 not in (pr.get("exists") or {}), (
        "unknown 不能写进 exists：写 False 会被调用方当成「源站已删」而放行漏帖"
    )


def test_probe_deleted_thread_is_confirmed_absent(monkeypatch):
    """aocai 返回「未找到该帖子」+ Expecting 文本时，必须判 absent 而不是 unknown。"""
    forum_mod = _forum_mod()

    def gone(*_a, **_k):
        raise RuntimeError(_DELETED_MSG)

    monkeypatch.setattr(forum_mod, "fetch_thread_detail", gone)
    monkeypatch.setattr(forum_mod, "infer_item_period", lambda *_a, **_k: 0)
    pr = _reconcile.probe_details("aocai", [3260345], attempts=1)
    assert pr["unknown"] == set(), f"已删帖不该记 unknown：{pr['unknown']}"
    assert (pr.get("exists") or {}).get(3260345) is False


def test_missing_probe_excludes_unknown_from_gone():
    """runner 数量断言前的 missing 求证：unknown 不能进 _gone 被当源站已删放行。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    body = src[src.index("\ndef do_merge_summary("):src.index("\ndef do_run(")]
    i = body.index("_pr = _reconcile.probe_details(")
    block = body[i:i + 1800]
    assert '_unk = set(_pr.get("unknown") or ())' in block
    skip_at = block.index("if _aid in _unk:")
    gone_at = block.index("_gone.add(int(_aid))")
    assert skip_at < gone_at and "continue" in block[skip_at:gone_at], (
        "必须先跳过 unknown 再收集 _gone"
    )
    assert "不按源站已删处理" in block


def test_do_run_monotonic_treats_unknown_as_alive():
    """do_run 防线3：丢失帖求证 unknown 不算「已从源站消失」，照旧判失败。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    body = src[src.index("\ndef do_run("):]
    i = body.index("pr = _reconcile.probe_details(source, lost_int")
    block = body[i:i + 800]
    assert "_pr_unknown = set(pr.get(\"unknown\") or ())" in block
    assert "a in _pr_unknown" in block
    assert "无法确认" in block


def test_forum_post_form_keeps_response_text_on_non_json(monkeypatch):
    """非 JSON 响应要把正文片段带进异常，上层才能判「源站已删」。"""
    forum_mod = _forum_mod()

    class _Resp:
        text = "-未找到该帖子。可能已被删除"

        def raise_for_status(self):
            pass

    class _Session:
        def post(self, *_a, **_k):
            return _Resp()

    monkeypatch.setattr(forum_mod, "_forum_bases", lambda: ["http://example.invalid"])
    monkeypatch.setattr(forum_mod, "_session", lambda: _Session())
    monkeypatch.setattr(forum_mod, "RETRY_ATTEMPTS", 1)

    with pytest.raises(RuntimeError) as ei:
        forum_mod.post_form("/getbbsreply", {"tid": 3260345})
    msg = str(ei.value)
    assert "未找到该帖子" in msg, f"响应正文必须带进异常：{msg}"
    assert _reconcile._classify_probe_error(ei.value) == "absent"


# ---------------------------------------------------------------- reconcile_posts 口径
def test_missing_post_confirmed_absent_is_disappeared_not_missing():
    """产物缺的帖，详情求证明确已删（exists False 且不在 unknown）→ 源站删帖，不算漏帖。"""
    scan = {"unionIds": [1, 2, 3], "period": 349}
    posts = [{"articleId": 1}, {"articleId": 2}]
    probe = {"exists": {3: False}, "unknown": set(), "periods": {}}
    res = _reconcile.reconcile_posts(posts, scan, probe=probe, plan_ids={1, 2, 3})
    assert res["missingCount"] == 0
    assert res["disappearedCount"] == 1 and res["disappeared"] == [3]
    assert res["passed"] is True


def test_missing_post_probe_unknown_still_fails():
    """产物缺的帖求证无法确认（unknown）→ 仍算漏帖判失败。"""
    scan = {"unionIds": [1, 2, 3], "period": 349}
    posts = [{"articleId": 1}, {"articleId": 2}]
    probe = {"exists": {}, "unknown": {3}, "periods": {}}
    res = _reconcile.reconcile_posts(posts, scan, probe=probe, plan_ids={1, 2, 3})
    assert res["missingCount"] == 1 and res["missing"] == [3]
    assert res["passed"] is False


def test_first_slot_deleted_planned_post_is_disappeared_not_phantom():
    """首档没有上一版包：采集期间被源站删的帖（plan 里的、产物有、扫描没有、求证已删）
    算源站删帖，不算幽灵。"""
    scan = {"unionIds": [1, 2], "period": 349}
    posts = [{"articleId": 1}, {"articleId": 2}, {"articleId": 3}]
    probe = {"exists": {3: False}, "unknown": set(), "periods": {}}
    res = _reconcile.reconcile_posts(posts, scan, probe=probe, plan_ids={1, 2, 3})
    assert res["phantomCount"] == 0, f"plan 里的帖被源站删不该判幽灵：{res}"
    assert res["disappeared"] == [3]
    assert res["passed"] is True


def test_candidate_deleted_not_in_plan_is_still_phantom():
    """产物有、不在 plan、不在上一版、也不在分片实时新帖、求证已删 → 仍是幽灵，判失败。"""
    scan = {"unionIds": [1], "period": 349}
    posts = [{"articleId": 1}, {"articleId": 99}]
    probe = {"exists": {99: False}, "unknown": set(), "periods": {}}
    res = _reconcile.reconcile_posts(posts, scan, probe=probe, plan_ids={1})
    assert res["phantomCount"] == 1 and res["phantom"] == [99]
    assert res["passed"] is False


def test_shard_live_new_post_deleted_mid_slot_is_disappeared_not_phantom():
    """复现 2026-12-16 20:35 档 3262802：plan 后分片实时新采到的帖，在合并前被源站删除
    → 必须归为源站已删（disappeared），不得判幽灵（phantom）。"""
    scan = {"unionIds": [3262786, 3262787], "period": 350}
    posts = [{"articleId": 3262787}, {"articleId": 3262802}]
    probe = {
        "exists": {3262786: False, 3262802: False},
        "unknown": set(),
        "periods": {},
    }
    res = _reconcile.reconcile_posts(
        posts,
        scan,
        previous_ids={3262787},
        probe=probe,
        target_period=350,
        plan_ids={3262786, 3262787},
        live_new_ids={3262802},
    )
    assert res["phantomCount"] == 0, f"分片实时新帖采集后被源站删不该判幽灵：{res}"
    assert res["missingCount"] == 0
    assert res["disappeared"] == [3262786, 3262802]
    assert res["passed"] is True


def test_shard_live_new_post_wrong_period_still_phantom():
    """即使列在 live_new_ids 里，源站仍在但期号不对的帖仍必须判幽灵并失败。"""
    scan = {"unionIds": [1], "period": 350}
    posts = [{"articleId": 1}, {"articleId": 88}]
    probe = {"exists": {88: True}, "unknown": set(), "periods": {88: 349}}
    res = _reconcile.reconcile_posts(
        posts,
        scan,
        probe=probe,
        target_period=350,
        plan_ids={1},
        live_new_ids={88},
    )
    assert res["phantomCount"] == 1 and res["phantom"] == [88]
    assert res["passed"] is False


def test_shard_live_new_post_probe_unknown_stays_unverified():
    """live_new_ids 里的帖求证无法确认（unknown）→ 记待复核，不静默当已删。"""
    scan = {"unionIds": [1], "period": 350}
    posts = [{"articleId": 1}, {"articleId": 89}]
    probe = {"exists": {}, "unknown": {89}, "periods": {}}
    res = _reconcile.reconcile_posts(
        posts,
        scan,
        probe=probe,
        target_period=350,
        plan_ids={1},
        live_new_ids={89},
    )
    assert res["disappearedCount"] == 0
    assert res["phantomCount"] == 0
    assert res["unverified"] == [89]


def test_merge_summary_wires_live_new_ids_into_reconcile_posts():
    """do_merge_summary 必须在 carry 前计算分片实时新帖并传给防线1，且日志打印样本。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    body = src[src.index("\ndef do_merge_summary("):src.index("\ndef do_run(")]
    calc = body.index("_shard_new_ids: set[int] = (")
    carry = body.index("_carry_published_posts(merged, _published")
    assert body.index("raise SystemExit(41)") < calc < carry
    i = body.index("_reconcile.reconcile_posts(")
    call = body[i:body.index(")\n", i)]
    assert "live_new_ids=_shard_new_ids or None" in call
    assert 'if _post_check.get("disappeared"):' in body
    assert 'if _post_check.get("phantom"):' in body


# ---------------------------------------------------------------- 分片漏帖补齐：源站已删 vs 暂不可用
def test_shard_fetch_missing_row_deleted_is_absent(monkeypatch):
    """源站明确返回已删帖文本 → _fetch_missing_row 返回 (None, True)，不再当瞬时故障重试。"""
    forum_mod = _forum_mod()

    def gone(*_a, **_k):
        raise RuntimeError(_DELETED_MSG)

    monkeypatch.setattr(forum_mod, "fetch_thread_detail", gone)
    row, absent = runner._fetch_missing_row("aocai", 3264155, 351)
    assert row is None and absent is True


def test_shard_fetch_missing_row_empty_body_is_not_absent(monkeypatch):
    """接口空 body（unknown）→ (None, False)，仍走重试与 unfinished，不得放行。"""
    forum_mod = _forum_mod()

    def empty(*_a, **_k):
        raise RuntimeError(_EMPTY_MSG)

    monkeypatch.setattr(forum_mod, "fetch_thread_detail", empty)
    row, absent = runner._fetch_missing_row("aocai", 3264155, 351)
    assert row is None and absent is False


def test_fill_missing_items_source_deleted_not_unfinished(monkeypatch):
    """复现 2026-12-17 20:35 档 aocai#2：plan 里 2 帖在分片扫列表前被源站删
    → 按源站删帖处理，不重试、不写 unfinished（failed 为空）。"""
    calls: dict[int, int] = {}

    def fake_fetch(source, aid, period):
        calls[aid] = calls.get(aid, 0) + 1
        return None, aid in (3264155, 3264178)

    monkeypatch.setattr(runner, "_fetch_missing_row", fake_fetch)
    monkeypatch.setattr(runner.time, "sleep", lambda *_a, **_k: None)
    picked = [{"articleId": 1}]
    logs: list[str] = []
    out, failed = runner._fill_missing_items(
        "aocai", picked, {1, 3264155, 3264178}, 351, logs.append
    )
    assert failed == [], f"源站已删帖不得列入 unfinished：{failed}"
    assert [x["articleId"] for x in out] == [1]
    assert calls == {3264155: 1, 3264178: 1}, f"已删帖不该重试：{calls}"
    assert any("源站已删/不存在 2 帖（按源站删帖处理，不计未完成）" in line for line in logs)


def test_fill_missing_items_transient_error_retries_then_unfinished(monkeypatch):
    """接口异常（非已删）仍重试 3 次，仍失败如实进 failed（写 unfinished 判不通过）。"""
    calls: dict[int, int] = {}

    def fake_fetch(source, aid, period):
        calls[aid] = calls.get(aid, 0) + 1
        return None, False

    monkeypatch.setattr(runner, "_fetch_missing_row", fake_fetch)
    monkeypatch.setattr(runner.time, "sleep", lambda *_a, **_k: None)
    logs: list[str] = []
    out, failed = runner._fill_missing_items(
        "aocai", [{"articleId": 1}], {1, 99}, 351, logs.append
    )
    assert failed == [99], f"源站持续不可用必须如实报未完成：{failed}"
    assert [x["articleId"] for x in out] == [1]
    assert calls[99] == 3, f"瞬时故障应重试 3 次：{calls}"
    assert any("连续 3 次失败" in line for line in logs)


def test_merge_count_check_compares_sets_not_just_length():
    """数量相等但集合不同（2 帖已删 + 2 帖新发抵消）时也必须进入求证/分类流程。"""
    src = Path(runner.__file__).read_text(encoding="utf-8")
    body = src[src.index("\ndef do_merge_summary("):src.index("\ndef do_run(")]
    i = body.index("_got_ids_now: set[int] = set()")
    cond = body[i:i + 800]
    assert "len(merged) != target or (planned_set and _got_ids_now != planned_set)" in cond, (
        "计数断言只比帖子数会漏掉集合差异，导致已删帖无法从 _gone_deleted_ids 剔除"
    )

