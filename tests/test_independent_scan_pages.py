"""独立扫描「多页同时在取」必须与原来一页一页取的结果完全一致（2026-12-14）。

## 改了什么、为什么
dahkg / aocai 的独立扫描原来一页取完再取下一页。列表接口按页码直取、没有游标，
单页耗时几乎全是网络往返（runner 上 dahkg 单页约 1.65s、aocai 约 0.78s）：
12-13 20:35 档计划阶段 dahkg 扫了 144s、合并阶段又扫 159s，aocai 两个排序串行共约 106s。
现在同一次扫描里几页同时在取（`SCAN_PAGE_WORKERS`），仍按页码顺序处理。

## 这些测试锁住什么
- `SCAN_PAGE_WORKERS = 1` 就是原来的算法；取 4 时的结果（帖集合、每帖元数据、每个排序停在第几页、
  pageErrors、lateIds）必须与取 1 时逐项相等。
- 停止条件不变：命中过本期后连续 3 页没有本期帖就停；从未命中就一直翻（跨期边界）；空页就停。
- 停止之后多取的页不超过 workers - 1，且多取的页不参与结果。
- 真的在并发（同时在取的页数达到 workers）；退出 with 之后没有遗留线程；取页抛异常照常抛出。
- aocai 两个排序并行后，同一帖的元数据仍以 paixu=1 为准（与原来串行时一致）。

仓库里只有 cloud/core/*.pyc，这里用桩模块替掉 core.dahkg / core.forum，不碰真实接口。
"""
from __future__ import annotations

import sys
import threading
import time
import types
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import _reconcile as rec  # noqa: E402

WANT = 347


# ---------------------------------------------------------------- 桩：dahkg 列表接口
class _FakeDahkg:
    URI_LIST = "fake/list"
    PAGE_SIZE = 20

    def __init__(self, pages: dict, block=None):
        self._pages = pages          # (sortType, page) -> 响应 dict / 待抛的异常
        self._block = block
        self.fetched: list[tuple[int, int]] = []
        self._lock = threading.Lock()
        self.in_flight: dict[int, int] = {1: 0, 3: 0}
        self.max_in_flight: dict[int, int] = {1: 0, 3: 0}

    def _api_post(self, payload):
        key = (payload["sortType"], payload["currentPage"])
        with self._lock:
            self.in_flight[key[0]] += 1
            self.max_in_flight[key[0]] = max(self.max_in_flight[key[0]], self.in_flight[key[0]])
            self.fetched.append(key)
        try:
            if self._block:
                self._block()
            data = self._pages.get(key, {"data": {"list": []}})
            if isinstance(data, Exception):
                raise data
            return data
        finally:
            with self._lock:
                self.in_flight[key[0]] -= 1


# ---------------------------------------------------------------- 桩：aocai 列表接口
class _FakeForum:
    PAGE_SIZE = 20

    def __init__(self, pages: dict):
        self._pages = pages          # (paixu, index) -> 响应 dict / 待抛的异常
        self.fetched: list[tuple[int, int]] = []
        self._lock = threading.Lock()

    def fetch_luntan_page(self, began, delay=0.0, paixu=1, fid=20):
        key = (paixu, began // self.PAGE_SIZE)
        with self._lock:
            self.fetched.append(key)
        data = self._pages.get(key, {"data": []})
        if isinstance(data, Exception):
            raise data
        return data

    @staticmethod
    def parse_list_payload(payload):
        return payload.get("data") if isinstance(payload, dict) else payload

    @staticmethod
    def infer_item_period(raw, target_period):
        return int(raw.get("qs") or 0)

    @staticmethod
    def as_int(value):
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0


def _install(monkeypatch, name: str, obj) -> None:
    pkg = types.ModuleType("core")
    setattr(pkg, name, obj)
    monkeypatch.setitem(sys.modules, "core", pkg)
    monkeypatch.setitem(sys.modules, f"core.{name}", obj)


def _drow(aid: int, period: int = WANT, **kw) -> dict:
    return {
        "singaporeId": aid,
        "periods": period,
        "imgTotal": 3,
        "senderId": f"u{aid}",
        "replyPoint": 1,
        "nicePoint": 2,
        "isCurrPeriods": 1,
        "updateTime": 1796900000000 + aid,
        "createTime": 1796800000000 + aid,
        **kw,
    }


def _arow(tid: int, period: int = WANT, **kw) -> dict:
    return {"tid": tid, "qs": period, "senderId": f"a{tid}", "huifushu": 2, "time": "2026-12-13 18:00", **kw}


def _dpages(spec) -> dict:
    """spec: {page: 本期帖数}，一页 20 行，其余行是下一期（348）。"""
    out = {}
    for page, hits in spec.items():
        rows = [_drow(page * 1000 + i) for i in range(hits)]
        rows += [_drow(page * 1000 + 100 + i, period=348) for i in range(20 - hits)]
        for sort in (1, 3):
            out[(sort, page)] = {"data": {"list": rows}}
    return out


def _apages(spec) -> dict:
    out = {}
    for paixu in (1, 2):
        for page, hits in spec.items():
            rows = [_arow((page + 1) * 1000 + i) for i in range(hits)]
            rows += [_arow((page + 1) * 1000 + 100 + i, period=348) for i in range(20 - hits)]
            out[(paixu, page)] = {"data": rows}
    return out


def _without_elapsed(result: dict) -> dict:
    out = {k: v for k, v in result.items() if k != "perSort"}
    out["perSort"] = {k: {kk: vv for kk, vv in v.items() if kk != "elapsed"} for k, v in result["perSort"].items()}
    return out


def _scan_dahkg(monkeypatch, pages, workers: int, block=None, **kw):
    fake = _FakeDahkg(pages, block=block)
    _install(monkeypatch, "dahkg", fake)
    monkeypatch.setattr(rec, "SCAN_PAGE_WORKERS", workers)
    result = rec.independent_scan_dahkg(WANT, max_pages=200, **kw)
    return result, fake


def _scan_aocai(monkeypatch, pages, workers: int, **kw):
    fake = _FakeForum(pages)
    _install(monkeypatch, "forum", fake)
    monkeypatch.setattr(rec, "SCAN_PAGE_WORKERS", workers)
    result = rec.independent_scan_aocai(WANT, max_pages=200, **kw)
    return result, fake


# ---------------------------------------------------------------- _PageStreamer 本身
def test_streamer_delivers_pages_in_order_and_really_runs_in_parallel():
    started: list[int] = []
    lock = threading.Lock()

    def fetch_one(page):
        with lock:
            started.append(page)
        time.sleep(0.05)            # 模拟网络往返；并发时 8 页的墙钟应接近 2 轮而不是 8 轮
        return page * 10

    t0 = time.perf_counter()
    with rec._PageStreamer(8, fetch_one, workers=4) as next_page:
        got = [next_page(p) for p in range(1, 9)]
    elapsed = time.perf_counter() - t0
    assert got == [p * 10 for p in range(1, 9)], "结果必须按页码顺序交出"
    assert sorted(started) == list(range(1, 9))
    assert elapsed < 8 * 0.05, f"8 页应分 2 轮取完，实测 {elapsed:.2f}s（串行是 0.40s）"


def test_streamer_break_fetches_at_most_workers_minus_one_extra_pages_and_leaves_no_thread():
    fetched: list[int] = []

    def fetch_one(page):
        fetched.append(page)
        return page

    streamer = rec._PageStreamer(200, fetch_one, workers=4)
    with streamer as next_page:
        for page in range(1, 200):
            if next_page(page) == 10:       # 处理到第 10 页就停
                break
    assert sorted(set(fetched)) == list(range(1, 14)), "处理到第 10 页：最多再预取 3 页"
    assert all(f.done() for f in streamer._inflight.values())
    assert not any(t.is_alive() for t in streamer._pool._threads), "退出 with 之后不能留后台线程"


def test_streamer_never_fetches_beyond_max_pages():
    for max_pages, expected in ((3, [1, 2, 3]), (0, []), (1, [1])):
        fetched: list[int] = []

        def fetch_one(page):
            fetched.append(page)
            return page

        with rec._PageStreamer(max_pages, fetch_one, workers=4) as next_page:
            for page in range(1, max_pages + 1):
                assert next_page(page) == page
        assert sorted(set(fetched)) == expected


def test_streamer_reraises_fetch_exception_like_sequential_code():
    def fetch_one(page):
        if page == 3:
            raise RuntimeError("源站挂了")
        return page

    with pytest.raises(RuntimeError, match="源站挂了"):
        with rec._PageStreamer(50, fetch_one, workers=4) as next_page:
            for page in range(1, 51):
                next_page(page)


def test_scan_page_workers_is_capped_to_protect_the_source():
    """两种排序各一路 → 对同一个列表接口的并发 = 2 × SCAN_PAGE_WORKERS，不许超过分片阶段的并发。"""
    assert 1 <= rec.SCAN_PAGE_WORKERS <= 4


def test_one_worker_really_is_one_page_at_a_time(monkeypatch):
    """参照组必须真的是顺序取：workers=1 时每种排序任何时刻只有 1 页在途，且下一页在上一页取完之后才开始。"""
    order: list[tuple[int, int]] = []       # (sortType, 开始=1 / 结束=0, page)
    lock = threading.Lock()

    def block():
        with lock:
            order.append(("tick", 0, 0))
        time.sleep(0.01)

    fake_pages = _dpages({1: 20, 2: 20, 3: 20})
    fake = _FakeDahkg(fake_pages, block=block)
    orig = fake._api_post

    def traced(payload):
        with lock:
            order.append((payload["sortType"], 1, payload["currentPage"]))
        try:
            return orig(payload)
        finally:
            with lock:
                order.append((payload["sortType"], 0, payload["currentPage"]))

    fake._api_post = traced
    _install(monkeypatch, "dahkg", fake)
    monkeypatch.setattr(rec, "SCAN_PAGE_WORKERS", 1)
    rec.independent_scan_dahkg(WANT, max_pages=200)
    assert fake.max_in_flight == {1: 1, 3: 1}, "workers=1 时每种排序只能有 1 页在途"
    for sort in (1, 3):
        seq = [(kind, page) for s, kind, page in order if s == sort]
        # 严格「开始、结束、开始、结束…」且成对同页 = 没有两页同时在途；第 4 页是空页，扫到它才停
        assert all(a[0] == 1 and b[0] == 0 and a[1] == b[1] for a, b in zip(seq[0::2], seq[1::2]))
        assert [page for _, page in seq[0::2]] == [1, 2, 3, 4]


def _no_hits(first: int, last: int) -> dict:
    """第 first..last 页：有行但都不是本期（下一期 348）。"""
    return {p: 0 for p in range(first, last + 1)}


# ---------------------------------------------------------------- dahkg：取 4 页 ≡ 取 1 页（原算法）
# 每个用例给出 (页数据, 应停在第几页, 应有帖数)，两种取法都必须等于它 —— 防止「两边都是空」的假通过
@pytest.mark.parametrize(
    "spec, want_pages, want_count",
    [
        # 命中过本期后连续 3 页没有本期帖 → 停在第 13 页；第 14 页起即使又有本期帖也不算
        ({**{p: 20 for p in range(1, 11)}, **_no_hits(11, 13), 14: 5, 15: 5}, 13, 200),
        # 跨期边界：前 5 页全是下一期，本期从第 6 页才开始（未命中过不许停）
        ({**_no_hits(1, 5), **{p: 7 for p in range(6, 11)}, **_no_hits(11, 13)}, 13, 35),
        # 中间有空档（赞排序常见）：第 4、5 页没有本期帖，第 6 页又有
        ({1: 20, 2: 20, 3: 20, 4: 0, 5: 0, 6: 9, 7: 0, 8: 0, 9: 0, 10: 3, 11: 3}, 9, 69),
    ],
)
def test_dahkg_four_workers_equals_the_sequential_algorithm(monkeypatch, spec, want_pages, want_count):
    seq, _ = _scan_dahkg(monkeypatch, _dpages(spec), workers=1)
    par, fake = _scan_dahkg(monkeypatch, _dpages(spec), workers=4)
    assert _without_elapsed(par) == _without_elapsed(seq)
    for result in (seq, par):
        assert result["countUnion"] == want_count
        assert result["perSort"]["sortType1"]["pages"] == result["perSort"]["sortType3"]["pages"] == want_pages
    assert par["agree"] and par["complete"]
    # 停止之后多取的页不超过 3 页（每种排序各自看）
    for sort in (1, 3):
        top = max(p for s, p in fake.fetched if s == sort)
        assert top - par["perSort"][f"sortType{sort}"]["pages"] <= 3


def test_dahkg_stops_after_three_empty_pages_once_hit(monkeypatch):
    spec = {**{p: 20 for p in range(1, 11)}, **_no_hits(11, 13), 14: 5, 15: 5}
    # 每个请求停 20ms 模拟网络往返：并发时前 4 页必须同时在途
    result, fake = _scan_dahkg(monkeypatch, _dpages(spec), workers=4, block=lambda: time.sleep(0.02))
    assert result["perSort"]["sortType1"]["pages"] == 13
    assert result["countUnion"] == 10 * 20, "第 14 页起的本期帖在停止之后，不参与结果"
    assert sorted(p for s, p in fake.fetched if s == 1)[-1] == 16, "停在第 13 页 → 最多取到第 16 页"
    assert fake.max_in_flight == {1: 4, 3: 4}, "每种排序必须正好 4 页同时在取（两种排序合计 8 路）"


def test_dahkg_failed_page_is_recorded_and_scan_goes_on(monkeypatch):
    pages = _dpages({**{p: 20 for p in range(1, 11)}, **_no_hits(11, 13)})
    pages[(1, 4)] = RuntimeError("502")      # 时间排序的第 4 页始终取不到；赞排序的第 4 页是另一批帖
    pages[(3, 4)] = {"data": {"list": [_drow(5000 + i) for i in range(20)]}}
    monkeypatch.setattr(rec.time, "sleep", lambda _s: None)      # 跳过重试退避
    seq, fake_seq = _scan_dahkg(monkeypatch, pages, workers=1)
    par, fake_par = _scan_dahkg(monkeypatch, pages, workers=4)
    assert _without_elapsed(par) == _without_elapsed(seq)
    assert par["pageErrorCount"] == 1 and par["pageErrors"][0]["page"] == 4
    assert not par["complete"], "有一页始终取不到 → 这轮扫描不完整，对账不能当成通过"
    assert par["perSort"]["sortType1"]["pages"] == 13
    assert 4000 not in par["unionIds"] and 5000 in par["unionIds"]
    for fake in (fake_seq, fake_par):
        assert [p for s, p in fake.fetched if s == 1].count(4) == 4, "重试次数不因并发而变"


def test_dahkg_empty_page_stops_that_sort(monkeypatch):
    pages = _dpages({1: 20, 2: 20, 3: 20, 4: 20})
    for sort in (1, 3):
        pages[(sort, 3)] = {"data": {"list": []}}
    result, _ = _scan_dahkg(monkeypatch, pages, workers=4)
    assert result["perSort"]["sortType1"]["pages"] == 3, "空页本身算处理过的一页（与原实现一致）"
    assert result["countUnion"] == 40, "空页之后的那一页不参与结果"


def test_dahkg_posts_after_collection_start_are_late_not_missing(monkeypatch):
    pages = _dpages({1: 20, 2: 20})
    late_row = _drow(999, createTime=1797000000000)
    pages[(1, 2)] = {"data": {"list": [_drow(2000 + i) for i in range(19)] + [late_row]}}
    seq, _ = _scan_dahkg(monkeypatch, pages, workers=1, created_before=1796900000.0)
    par, _ = _scan_dahkg(monkeypatch, pages, workers=4, created_before=1796900000.0)
    assert _without_elapsed(par) == _without_elapsed(seq)
    assert par["lateIds"] == [999] and par["timeAligned"]
    assert 999 not in par["unionIds"] and par["countUnion"] == 20 + 20


def test_dahkg_two_sorts_are_unioned_and_disagreement_is_reported(monkeypatch):
    pages = _dpages({1: 20, 2: 20})
    pages[(3, 1)] = {"data": {"list": [_drow(3000 + i) for i in range(20)]}}
    result, _ = _scan_dahkg(monkeypatch, pages, workers=4)
    assert result["countByTime"] == 40 and result["countByLike"] == 40
    assert result["countUnion"] == 60 and result["unionIds"] == sorted(
        [1000 + i for i in range(20)] + [2000 + i for i in range(20)] + [3000 + i for i in range(20)]
    )
    assert not result["agree"] and result["onlyByLike"][:1] == [3000] and result["onlyByTime"][:1] == [1000]


# ---------------------------------------------------------------- aocai：取 4 页 ≡ 取 1 页
# aocai 的页从 0 开始计（began = index × 20）；同样给出 (页数据, 应处理页数, 应有帖数)
@pytest.mark.parametrize(
    "spec, want_pages, want_count",
    [
        ({**{p: 20 for p in range(0, 10)}, **_no_hits(10, 12), 13: 5}, 13, 200),
        ({**_no_hits(0, 4), **{p: 7 for p in range(5, 10)}, **_no_hits(10, 12)}, 13, 35),
        ({0: 20, 1: 20, 2: 20, 3: 0, 4: 0, 5: 9, 6: 0, 7: 0, 8: 0, 9: 3}, 9, 69),
    ],
)
def test_aocai_four_workers_equals_the_sequential_algorithm(monkeypatch, spec, want_pages, want_count):
    seq, _ = _scan_aocai(monkeypatch, _apages(spec), workers=1)
    par, fake = _scan_aocai(monkeypatch, _apages(spec), workers=4)
    assert _without_elapsed(par) == _without_elapsed(seq)
    for result in (seq, par):
        assert result["countUnion"] == want_count, "第 0 页（began=0）必须被扫到"
        assert result["perSort"]["paixu1"]["pages"] == result["perSort"]["paixu2"]["pages"] == want_pages
    assert par["complete"]
    assert (1, 0) in fake.fetched and (2, 0) in fake.fetched, "两个排序都必须从 began=0 开始"
    for paixu in (1, 2):
        top = max(p for s, p in fake.fetched if s == paixu)
        assert top - (par["perSort"][f"paixu{paixu}"]["pages"] - 1) <= 3


def test_aocai_metadata_of_a_post_seen_in_both_sorts_comes_from_paixu_1(monkeypatch):
    pages = _apages({0: 3})
    pages[(2, 0)] = {"data": [_arow(1000 + i, huifushu=9) for i in range(3)]}
    result, _ = _scan_aocai(monkeypatch, pages, workers=4)
    assert result["countUnion"] == 3
    assert all(m["huifushu"] == 2 for m in result["unionMeta"].values()), "并行后仍按 paixu=1、2 的顺序合并"


def test_aocai_failed_page_and_late_posts_match_the_sequential_algorithm(monkeypatch):
    pages = _apages({0: 20, 1: 20, 2: 0})
    pages[(2, 0)] = RuntimeError("论坛接口返回空内容")
    late = _arow(888, time="2026-12-13 21:30")
    pages[(1, 1)] = {"data": [_arow(2000 + i) for i in range(19)] + [late]}
    monkeypatch.setattr(rec.time, "sleep", lambda _s: None)
    cutoff = time.mktime(time.strptime("2026-12-13 20:00", "%Y-%m-%d %H:%M"))
    seq, _ = _scan_aocai(monkeypatch, pages, workers=1, created_before=cutoff)
    par, _ = _scan_aocai(monkeypatch, pages, workers=4, created_before=cutoff)
    assert _without_elapsed(par) == _without_elapsed(seq)
    assert par["lateIds"] == [888] and par["timeAligned"]
    assert par["pageErrorCount"] == 1
    assert par["pageErrors"][0]["paixu"] == 2 and par["pageErrors"][0]["began"] == 0
    assert par["perSort"]["paixu1"]["pages"] == 3 and par["perSort"]["paixu2"]["pages"] == 2
