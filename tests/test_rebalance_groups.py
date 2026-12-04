"""`_rebalance_groups` 单测（修 400 倍失衡的核心算法）。

实测背景（run 44470578706）：
    [shard] 本片   4 图 → 0.1 分钟
    [shard] 本片 1605 图 → 52.7 分钟（上限 15）→ 转移 72% → merge 25.8 分钟
LPT 按用户分组，单个超大用户不可拆 → 必须在这里按**帖**再平衡。
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cloud.runner import _rebalance_groups  # noqa: E402


def _loads(groups, w):
    return [sum(max(1, int(w.get(a, 1))) for a in g) for g in groups]


def test_400x_imbalance_is_fixed():
    """模拟「一片 1605 图、其余极少」的极端失衡 → 再平衡后极差应大幅下降。

    ⚠ 2026-12-05 修正：本测试原来只传 (groups, weights)，但实现在 2026-11-21
    已重写为「**只拆超大用户，绝不搬动普通帖子**」（老用户换片会让缓存全废）。
    新实现要求 `poster_of` + `user_weights` 才能识别超大用户；缺这两个参数时
    保守返回原样 —— 于是旧测试断言「极差下降」必然失败。
    现在按设计意图构造：第 0 片的 53 帖都属于**同一个超大用户**。
    """
    # 20 片：第 0 片有 1605 图的帖（拆成 53 帖 × 30 图），全部属同一用户 u_huge
    groups = [[*range(0, 53)]] + [[*range(100 + i, 100 + i + 1)] for i in range(19)]
    w = {a: 30 for a in range(0, 53)}
    for i in range(19):
        w[100 + i] = 4
    # 超大用户：53×30 = 1590，远超「平均片负载 × split_ratio」
    poster_of = {a: "u_huge" for a in range(0, 53)}
    for i in range(19):
        poster_of[100 + i] = f"u_{i}"
    user_weights = {"u_huge": 1590}
    for i in range(19):
        user_weights[f"u_{i}"] = 4

    before = _loads(groups, w)
    assert max(before) / max(1, min(before)) > 10, "构造的初始状态应是极端失衡"

    out = _rebalance_groups(groups, w, poster_of=poster_of, user_weights=user_weights)
    after = _loads(out, w)

    assert max(after) / max(1, min(after)) < max(before) / max(1, min(before)), "极差必须下降"
    assert sum(len(g) for g in out) == sum(len(g) for g in groups), "帖子总数不能变（不重不漏）"
    flat = [a for g in out for a in g]
    assert len(flat) == len(set(flat)), "同一帖不能出现在两个片"


def test_normal_users_never_moved():
    """普通用户（非超大）的帖子绝不搬动 —— 这是「老用户缓存不失效」的硬约束。

    实现 2026-11-21 重写后的核心设计：只拆超大用户。
    """
    groups = [[1, 2, 3], [4, 5]]
    w = {1: 10, 2: 10, 3: 10, 4: 10, 5: 10}
    poster_of = {1: "a", 2: "b", 3: "c", 4: "d", 5: "e"}
    user_weights = {"a": 10, "b": 10, "c": 10, "d": 10, "e": 10}
    out = _rebalance_groups(groups, w, poster_of=poster_of, user_weights=user_weights)
    assert out == groups, "普通用户不得搬动"


def test_no_poster_info_is_conservative_noop():
    """缺 poster_of/user_weights → 保守不动（宁可失衡也不破坏缓存局部性）。"""
    groups = [[1, 2, 3], [4, 5]]
    w = {1: 100, 2: 1, 3: 1, 4: 1, 5: 1}
    out = _rebalance_groups(groups, w)
    assert out == groups


def test_already_balanced_is_untouched():
    """本来就均衡 → 不应搬动。"""
    groups = [[1, 2], [3, 4], [5, 6]]
    w = {a: 10 for a in range(1, 7)}
    out = _rebalance_groups(groups, w)
    assert out == groups


def test_single_post_shard_stops():
    """某片只有 1 帖（超大帖）→ 搬不动，函数应安全退出（不丢帖、不空片）。"""
    groups = [[999], [1, 2, 3]]
    w = {999: 5000, 1: 1, 2: 1, 3: 1}
    out = _rebalance_groups(groups, w)
    flat = [a for g in out for a in g]
    assert sorted(flat) == sorted([999, 1, 2, 3])


def test_len_below_two_is_noop():
    assert _rebalance_groups([], {}) == []
    assert _rebalance_groups([[1]], {1: 5}) == [[1]]
