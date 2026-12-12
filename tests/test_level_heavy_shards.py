"""锁住「超载片有界再均衡」：整作者搬，每次搬动都必须让最重片更轻。

## 背景（2026-12-11 18:00 档 dahkg 13 片实测）

    片     帖    图   新识别   墙钟
    #6     47  2015     688  1066s   ← 整轮 25.9 分钟卡在这一片
    #7     48  1761     270   374s
    #12   127  1292     535   773s
    其余       887~1129         369~567s

耗时由新识别张数决定。「老作者留原片、新作者进最轻片」让重片里的老作者永远没人分担。
用户 2026-12-12 裁决：「平均分配的问题怎么合理怎么来，只要用的时间不提升、达标就行。」

## 必须守住的几条

1. 搬的是整个作者；作者集合、每片非空（最重片至少留 1 个作者）
2. 每次搬动都让「最重片的估算负担」至少降 _LEVEL_MIN_GAIN，接收片含冷识别成本也不超过它
   —— 这是「本轮不变慢」的保证：被搬的图在接收片要全部重新识别
3. 停下来时，最重片里已经没有任何一次搬动能满足第 2 条
4. 已经均衡 / 没有图数信息 / 只有 1 片 → 一个都不搬
5. plan 必须在 `_group_by_user` 之后、三条断言之前调用它，并同步 userToShard
"""
from __future__ import annotations

import random
import re
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import runner  # noqa: E402

HIT = 0.80
WARM = 100 - round(HIT * 100)          # 留在原片的图，每张折算的新识别量（1/100 张）


def _loads(groups, images, moved=()):
    return [
        sum((100 if u in moved else WARM) * images.get(u, 0) for u in g)
        for g in groups
    ]


def _heaviest(load):
    return max(range(len(load)), key=lambda k: (load[k], -k))


def _18oclock():
    """按 18:00 档 dahkg 的真实形态缩样：#6 2015 图（4 个老作者占 1506）、#7 1761、#12 1292。"""
    groups = [
        ["a0"], ["a1"], ["a2"], ["a3"], ["a4"], ["a5"],
        ["big1", "big2", "big3", "big4", "s1", "s2", "s3", "s4", "s5", "s6"],
        ["b1", "b2", "b3", "b4", "b5"],
        ["a8"], ["a9"], ["a10"], ["a11"], ["c1", "c2"],
    ]
    images = {
        "big1": 585, "big2": 482, "big3": 293, "big4": 146,
        "s1": 69, "s2": 65, "s3": 56, "s4": 47, "s5": 36, "s6": 31,
        "b1": 554, "b2": 508, "b3": 400, "b4": 200, "b5": 99,
        "c1": 700, "c2": 592,
    }
    for i in (0, 1, 2, 3, 4, 5, 8, 9, 10, 11):
        images[f"a{i}"] = 1000
    return groups, images


# ---------------------------------------------------------------- 基本行为
def test_heavy_shard_gets_lighter_and_authors_are_preserved():
    groups, images = _18oclock()
    before = _loads(groups, images)
    new_groups, moves = runner._level_heavy_shards(groups, images, HIT)

    assert moves, "18:00 档这种形态必须发生搬动"
    after = _loads(new_groups, images, moved={u for u, _, _, _ in moves})
    assert sorted(u for g in new_groups for u in g) == sorted(u for g in groups for u in g), "作者必须一个不少"
    assert len({u for g in new_groups for u in g}) == len(images), "一个作者只能在一片"
    assert all(g for g in new_groups), "不能搬空任何一片"
    assert max(after) < max(before), "最重片的估算负担必须下降"
    # #6（下标 6）必须明显变轻；它那 4 个老作者里只有装得下的才搬
    assert sum(images[u] for u in new_groups[6]) < 1700
    assert "big1" in new_groups[6] and "big2" in new_groups[6], "585 / 482 图的作者放不进任何片，必须留下"
    # 入参不被改动
    assert groups[6] == ["big1", "big2", "big3", "big4", "s1", "s2", "s3", "s4", "s5", "s6"]


def test_stops_only_when_no_move_can_help_the_heaviest_shard():
    groups, images = _18oclock()
    new_groups, moves = runner._level_heavy_shards(groups, images, HIT)
    moved = {u for u, _, _, _ in moves}
    load = _loads(new_groups, images, moved=moved)
    src = _heaviest(load)
    for uid in new_groups[src]:
        lighter = load[src] - (100 if uid in moved else WARM) * images[uid]
        for dst in range(len(new_groups)):
            if dst != src:
                assert max(lighter, load[dst] + 100 * images[uid]) > load[src] - runner._LEVEL_MIN_GAIN, (
                    f"停下时仍有能帮最重片 #{src} 的搬动：{uid} → #{dst}"
                )


def test_every_single_move_lowers_the_heaviest_shard():
    """逐次重放：每次搬动前，(原片, 接收片) 搬完的较大负担必须 ≤ 搬前最重片负担 − 下限。"""
    groups, images = _18oclock()
    _, moves = runner._level_heavy_shards(groups, images, HIT)
    replay = [list(g) for g in groups]
    cost = {u: WARM for g in replay for u in g}
    moved: set[str] = set()
    for uid, src, dst, size in moves:
        load = _loads(replay, images, moved=moved)
        assert load[src] == max(load) and _heaviest(load) == src, "只能从当前最重片往外搬"
        new = max(load[src] - cost[uid] * size, load[dst] + 100 * size)
        assert new <= load[src] - runner._LEVEL_MIN_GAIN, (
            f"{uid} #{src}→#{dst}：搬完较大负担 {new} 没有比搬前 {load[src]} 至少低 {runner._LEVEL_MIN_GAIN}"
        )
        assert load[dst] + 100 * size <= load[src], "接收片（含冷识别成本）不得超过搬前的最重片"
        replay[src].remove(uid)
        replay[dst].append(uid)
        cost[uid] = 100
        moved.add(uid)
    final, _ = runner._level_heavy_shards(groups, images, HIT)
    assert replay == final, "重放结果必须与函数返回一致"


def test_deterministic():
    groups, images = _18oclock()
    a = runner._level_heavy_shards([list(g) for g in groups], dict(images), HIT)
    b = runner._level_heavy_shards([list(g) for g in groups], dict(images), HIT)
    assert a == b


# ---------------------------------------------------------------- 不该搬的一个都不搬
def test_noop_when_already_balanced():
    groups = [["a"], ["b"], ["c"]]
    images = {"a": 1000, "b": 990, "c": 980}
    new_groups, moves = runner._level_heavy_shards(groups, images, HIT)
    assert moves == [] and new_groups == groups


def test_noop_without_image_info_or_with_one_shard():
    assert runner._level_heavy_shards([["a"], ["b"]], {"a": 0, "b": 0}, HIT)[1] == []
    assert runner._level_heavy_shards([["a", "b"]], {"a": 5000, "b": 1}, HIT)[1] == []
    assert runner._level_heavy_shards([], {}, HIT) == ([], [])


def test_single_author_shard_is_never_emptied():
    """最重片只有 1 个作者：搬走就空片（分片会报「没有该期帖子」），必须不搬。"""
    groups = [["only"], ["x"], ["y"]]
    new_groups, moves = runner._level_heavy_shards(groups, {"only": 3000, "x": 100, "y": 100}, HIT)
    assert moves == [] and new_groups[0] == ["only"]


def test_noop_without_measured_hit_rate():
    """没有实测命中率就估不准负担：一个都不搬（不许拿假设值当实测值用）。"""
    groups, images = _18oclock()
    new_groups, moves = runner._level_heavy_shards(groups, images, 0.0)
    assert moves == [] and new_groups == groups


def test_higher_hit_assumption_never_moves_more():
    """现有图命中越高，重片越轻、搬动越不划算（被搬的图要全部冷识别）→ 搬动的图数单调不增。"""
    groups, images = _18oclock()
    moved = [
        sum(m[3] for m in runner._level_heavy_shards([list(g) for g in groups], dict(images), h)[1])
        for h in (0.3, 0.5, 0.8, 0.9, 0.95)
    ]
    assert moved == sorted(moved, reverse=True), moved
    assert moved[0] > moved[-1], "命中率假设必须有实际影响（否则等于写死）"


def test_warm_slot_does_not_ship_cold_images_around():
    """命中率 96% 的档位：重片自己只有几十张要新识别，这时把上百张图冷搬给别人只会更慢。"""
    groups = [["a"], ["b"], ["c"], ["heavy1", "heavy2", "s1", "s2"]]
    images = {"a": 1000, "b": 1000, "c": 1000, "heavy1": 600, "heavy2": 600, "s1": 100, "s2": 100}
    new_groups, moves = runner._level_heavy_shards(groups, images, 0.95)
    real_before = 0.04 * 1400                                   # 重片真实要新识别 56 张
    for i, g in enumerate(new_groups):
        cold = sum(images[u] for u, _, dst, _ in moves if dst == i)
        assert 0.04 * sum(images[u] for u in g) + cold <= real_before, (
            f"接收片 #{i} 冷识别 {cold} 张后比重片原来还慢"
        )


# ---------------------------------------------------------------- 随机场景下的不变量
def test_random_ensembles_keep_invariants():
    rng = random.Random(20261212)
    for _ in range(150):
        n = rng.randint(2, 14)
        authors = [f"u{i}" for i in range(rng.randint(n, 90))]
        rng.shuffle(authors)
        groups: list[list[str]] = [[] for _ in range(n)]
        for i, u in enumerate(authors):
            groups[i % n].append(u)                      # 保证每片非空
        images = {u: rng.choice([0, 5, 20, 60, 120, 300, 700]) for u in authors}
        hit = rng.choice([0.0, 0.3, 0.8, 0.95])
        warm = 100 - round(min(0.95, hit) * 100)

        def model(gs, moved=()):
            return [sum((100 if u in moved else warm) * images[u] for u in g) for g in gs]

        before = model(groups)
        new_groups, moves = runner._level_heavy_shards(groups, dict(images), hit)
        moved = {u for u, _, _, _ in moves}
        after = model(new_groups, moved=moved)
        assert sorted(u for g in new_groups for u in g) == sorted(authors)
        assert all(new_groups), "不能搬空任何一片"
        if moves:
            assert max(after) <= max(before), "最重片的估算负担不能升高"
            src = _heaviest(after)
            for uid in new_groups[src]:
                lighter = after[src] - (100 if uid in moved else warm) * images[uid]
                for dst in range(n):
                    if dst != src:
                        assert not (
                            max(lighter, after[dst] + 100 * images[uid]) <= after[src] - runner._LEVEL_MIN_GAIN
                        ), f"停下时仍有可帮最重片 #{src} 的搬动：{uid} → #{dst}"


# ---------------------------------------------------------------- plan 的接线
def test_plan_levels_right_after_grouping_and_updates_the_ledger():
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    first_call = src.index("user_groups, user_to_shard = _group_by_user(user_weights, shard_n, prev=prev_map)")
    level_at = src.index("_leveled, _moves = _level_heavy_shards(user_groups, user_images, _level_hit)")
    asserts_at = src.index("[plan] ❌ 断言①失败")
    assert first_call < level_at < asserts_at, (
        "再均衡必须在 _group_by_user 之后、三条断言之前 —— 断言要验的是搬完的结果"
    )
    assert "user_to_shard[_u] = _b" in src[level_at:asserts_at], "换了片的作者必须同步进台账 userToShard"
    assert "user_groups = _leveled" in src[level_at:asserts_at]
    assert re.search(r"_save_user_shard\(state_dir, source, user_to_shard, period, shard_n\)", src)
