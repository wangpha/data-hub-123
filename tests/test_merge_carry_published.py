"""合并阶段并入「上一版已发布、本轮源站列表不再给出」的帖（2026-12-14）。

## 背景
同一期一天发五次，每次都是重采整期再发布，后一档的包直接覆盖前一档的。源站在两档之间删帖之后，
后一档的包就比前一档少帖 —— 已经采到并发布过的内容从数据仓里消失。
实测 347 期 aocai：末档发布 1041 帖，之后源站又删了 12 帖，再采一次只剩 1029 帖。

## 这些测试锁住什么
- `_published_posts`：从数据仓读这一期已发布的包。数据仓是只稀疏检出了 state/ 的 git 仓
  （与线上合并作业的检出方式一致，本地没有包的内容）时按对象号只取这一个包；没发布过返回 None。
- `_carry_published_posts`：上一版有、本轮没有的帖原样加到产物末尾（上一版里重复的只留一条）；
  这些帖里当时没下到的图用分片收尾补下的同一个函数再补一次，补回的图的识别行写进 ocr_rows；
  没有缺图时不调用补下。
- `do_merge_summary` 里确实接上了：并入发生在数量核对之后、排序之前；读上一版的包失败时合并失败；
  防线1 拿上一版的帖子 ID 当「上轮快照」（源站已删归为 disappeared，不是幽灵帖）。
- `build_merged_meta` 的帖数说明把保留下来的帖与「plan 之后的新帖」分开写。
"""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tarfile
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))
sys.path.append(str(_REPO / "cloud"))     # 与线上一致：core 是 cloud/core 下的包（线上由 cloud._compat 放进搜索路径）

from cloud import merge_summary as ms  # noqa: E402
from cloud import runner  # noqa: E402

PERIOD_DIR = "澳门_2026_347期"
GIT_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
    "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
}


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "core.autocrlf=false", *args],
                          cwd=cwd, env=GIT_ENV, capture_output=True, check=True).stdout.decode("utf-8")


def _image(status: str = "downloaded", **kw) -> dict:
    return {"url": f"https://img.example/{status}-{len(kw)}.jpg", "downloadStatus": status, "localPath": None, **kw}


def _post(aid: int, images: list[dict] | None = None) -> dict:
    return {"articleId": aid, "text": f"帖 {aid}", "images": images if images is not None else [_image()],
            "replies": [], "rank": aid}


def _write_archive(path: Path, posts: list[dict], wrapped: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps({"posts": posts} if wrapped else posts, ensure_ascii=False).encode("utf-8")
    with tarfile.open(path, "w:gz") as t:
        info = tarfile.TarInfo(f"{PERIOD_DIR}/posts.json")
        info.size = len(data)
        t.addfile(info, io.BytesIO(data))


# ---------------------------------------------------------------- _published_posts
def test_reads_published_posts_from_a_plain_directory(tmp_path):
    posts = [_post(1), _post(2)]
    store = tmp_path / "store"
    _write_archive(store / "data" / "aocai" / f"{PERIOD_DIR}.tar.gz", posts, wrapped=True)
    assert [p["articleId"] for p in runner._published_posts(store, "aocai", PERIOD_DIR)] == [1, 2]


def test_period_never_published_is_none(tmp_path):
    store = tmp_path / "store"
    _write_archive(store / "data" / "aocai" / "澳门_2026_346期.tar.gz", [_post(1)])
    assert runner._published_posts(store, "aocai", PERIOD_DIR) is None, "别的期的包不算这一期发布过"
    assert runner._published_posts(tmp_path / "no-such-store", "aocai", PERIOD_DIR) is None
    assert runner._published_posts(None, "aocai", PERIOD_DIR) is None


def test_reads_published_posts_from_sparse_blobless_store(tmp_path):
    """与线上合并作业一致：数据仓只检出 state/、按 blob:none 克隆，本地没有包的内容。"""
    seed, bare, store = tmp_path / "seed", tmp_path / "origin.git", tmp_path / "store"
    posts = [_post(11), _post(12), _post(13)]
    _write_archive(seed / "data" / "aocai" / f"{PERIOD_DIR}.tar.gz", posts)
    (seed / "state").mkdir()
    (seed / "state" / "x.json").write_text("{}", encoding="utf-8")
    _git(seed, "init", "-q", "-b", "main")
    _git(seed, "add", "-A")
    _git(seed, "commit", "-q", "-m", "seed")
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], env=GIT_ENV, check=True)
    _git(seed, "push", "-q", str(bare), "main")

    _git(tmp_path, "clone", "-q", "--no-checkout", "--filter=blob:none", bare.as_uri(), str(store))
    _git(store, "sparse-checkout", "set", "--cone", "state")
    _git(store, "checkout", "-q", "main")
    assert not (store / "data").exists(), "前提：本地没有检出任何包"

    got = runner._published_posts(store, "aocai", PERIOD_DIR)
    assert [p["articleId"] for p in got] == [11, 12, 13]
    assert not (store / "data").exists(), "只按对象号取这一个包，不往工作区铺文件"
    assert runner._published_posts(store, "tuku", PERIOD_DIR) is None


def test_git_failure_is_an_error_not_none(tmp_path):
    """读不到与「没发布过」必须分得开：没发布过才返回 None，git 出错要抛出来。"""
    store = tmp_path / "empty.git"
    subprocess.run(["git", "init", "-q", str(store)], env=GIT_ENV, check=True)
    try:
        runner._published_posts(store, "aocai", PERIOD_DIR)
    except RuntimeError as exc:
        assert "git ls-tree 退出码" in str(exc)
    else:
        raise AssertionError("没有任何提交的仓应当报错，而不是当成没发布过")


# ---------------------------------------------------------------- _carry_published_posts
def test_nothing_published_keeps_products_untouched(tmp_path):
    merged = [_post(1)]
    assert runner._carry_published_posts(merged, None, "aocai", 2026347, tmp_path, {}, print) == ([], 0)
    assert [p["articleId"] for p in merged] == [1]


def test_carries_only_what_this_round_is_missing_at_the_end(tmp_path, monkeypatch):
    def forbidden(*a, **kw):
        raise AssertionError("没有缺图时不该调用补下")

    from core import scraper

    monkeypatch.setattr(scraper, "retry_transient_images", forbidden)
    merged = [_post(5), _post(3)]
    published = [_post(1), _post(3), _post(2), _post(2)]      # 上一版里 2 重复
    carried, rescued = runner._carry_published_posts(merged, published, "aocai", 2026347, tmp_path, {}, print)
    assert [p["articleId"] for p in carried] == [1, 2]
    assert [p["articleId"] for p in merged] == [5, 3, 1, 2], "本轮产物在前，保留的帖按上一版顺序接在后面"
    assert rescued == 0


def test_failed_images_are_rescued_with_the_shard_function_and_rows_are_kept(tmp_path, monkeypatch):
    from core import scraper

    calls = []

    def fake_retry(posts, out_dir, cache_dir, period, **kw):
        calls.append((list(map(id, posts)), out_dir, cache_dir, period, kw))
        cache_dir.mkdir(parents=True)
        ocr = cache_dir / "ocr"
        ocr.mkdir()
        img = str(out_dir / "images" / "某作者_1" / "7_reply9_1.jpg")
        if os.name == "nt":
            assert "\\" in img, "本机路径带反斜杠，正好验证合并时按正斜杠取键"
        rows = [{"y0": 1.0, "text": "347期：红蓝", "score": 0.9}]
        for name, body in (("a.blue.json", {"image": img, "rows": [{"y0": 9.0, "text": "变体", "score": 0.1}]}),
                           ("a.json", {"image": img, "rows": rows}),
                           ("url-index.json", {"urls": {}})):
            (ocr / name).write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
        posts[0]["images"][0].update(downloadStatus="downloaded")
        return {"urls": 1, "rescued": 1}

    monkeypatch.setattr(scraper, "retry_transient_images", fake_retry)
    bad = _image("error", downloadError="503 Server Error")
    published = [_post(7, [bad])]
    merged = [_post(8)]
    ocr_rows: dict = {}
    lines: list[str] = []
    carried, rescued = runner._carry_published_posts(merged, published, "aocai", 2026347, tmp_path, ocr_rows, lines.append)

    assert rescued == 1 and [p["articleId"] for p in carried] == [7]
    (ids, out_dir, cache_dir, period, kw), = calls
    assert ids == [id(published[0])] and period == 2026347
    assert out_dir == tmp_path / "carry" / "aocai" and cache_dir == out_dir / ".cache"
    assert kw == {"workers": 8, "delay": 0.0}
    assert ocr_rows == {"某作者_1/7_reply9_1.jpg": [{"y0": 1.0, "text": "347期：红蓝", "score": 0.9}]}, \
        "识别行以主结果为准，不被颜色通道的变体缓存覆盖"
    assert any("补回并识别 1 张" in line for line in lines)
    assert any("原样保留 1 帖 → 共 2 帖" in line for line in lines)


def test_still_missing_images_are_left_for_defense_2(tmp_path, monkeypatch):
    from core import scraper

    monkeypatch.setattr(scraper, "retry_transient_images",
                        lambda *a, **kw: {"urls": 3, "rescued": 0})
    bad = [_image("error", downloadError="503 Server Error") for _ in range(3)]
    merged = [_post(1)]
    carried, rescued = runner._carry_published_posts(merged, [_post(2, bad)], "dahkg", 347, tmp_path, {}, lambda m: None)
    assert rescued == 0 and len(carried) == 1 and len(merged) == 2
    assert all(im["downloadStatus"] == "error" for im in merged[1]["images"]), "没补回的保持 error，交防线2 分类"


# ---------------------------------------------------------------- 接进 do_merge_summary
def test_merge_summary_wires_carry_over_between_count_check_and_ordering():
    src = Path(runner.__file__).read_text(encoding="utf-8")
    body = src[src.index("\ndef do_merge_summary("):src.index("\ndef do_run(")]
    carry = body.index("_carry_published_posts(merged, _published")
    assert body.index("raise SystemExit(41)") < carry < body.index("merged = _ms.order_posts_by_list(merged, list_order)")
    assert "raise SystemExit(f\"[merge-summary] ❌ 读上一版已发布的包失败：" in body, "读不到上一版的包必须让合并失败"
    i = body.index("_reconcile.reconcile_posts(")
    call = body[i:body.index(")\n", i)]
    assert "plan_ids=_plan_ids or None" in call and "previous_ids=_prev_ids or None" in call
    # 保留的帖不逐帖向源站求证（真机 49162959755：16 帖白等 4 分钟）
    assert "_probe_ids = sorted((set(_candidates) | set(_miss_candidates)) - _carried_ids)" in body
    assert "carried_posts=len(_carried)," in body
    assert '_prev_ids = {int(p.get("articleId") or 0) for p in _published if p.get("articleId")}' in body


def test_merge_summary_counts_kept_posts_separately_from_new_posts(capsys):
    plan = {"period": 2026347, "counts": {"expectedPosts": 10}}
    posts = [_post(i) for i in range(1, 15)]           # 14 帖 = 10 帖预期 + 1 新帖 + 3 上一版保留
    ms.build_merged_meta(template={}, shard_metas=[{}], merged_posts=posts, users=[], claims=[], claim_stats={},
                         plan=plan, images_unique=0, timings={}, expected_override=10, carried_posts=3)
    out = capsys.readouterr().out
    assert "汇总 14 帖 = plan 预期 10 帖 + 新帖 1 帖（plan 生成后源站新增，已实时收全；"
    assert "+ 上一版已发布、原样保留 3 帖；帖子 ID 唯一 14 个）" in out


def test_publish_does_not_write_state_back_for_a_period_override_run():
    """补采过去的期：它的实测每图成本 / 命中率 / 作者分片台账不代表当前期，不能覆盖下一档计划要读的状态。"""
    wf = (_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8")
    i = wf.index("name: 合并各源 state（每个源只取自己那份）")
    step = wf[i:wf.index("\n      - name:", i)]
    guard = 'if [ -n "$PERIOD_INPUT" ] && [ "$PERIOD_INPUT" != "0" ]; then'
    assert guard in step and step.index(guard) < step.index("for S in dahkg aocai tuku; do")
    assert "PERIOD_INPUT=\"${{ github.event.inputs.period }}\"" in step


def test_merge_summary_message_is_unchanged_without_kept_posts(capsys):
    plan = {"period": 2026347, "counts": {"expectedPosts": 10}}
    posts = [_post(i) for i in range(1, 12)]
    ms.build_merged_meta(template={}, shard_metas=[{}], merged_posts=posts, users=[], claims=[], claim_stats={},
                         plan=plan, images_unique=0, timings={}, expected_override=10)
    assert capsys.readouterr().out.strip() == (
        "[merge-summary] ✅ 汇总 11 帖 = plan 预期 10 帖 + 新帖 1 帖（plan 生成后源站新增，已实时收全；帖子 ID 唯一 11 个）"
    )
