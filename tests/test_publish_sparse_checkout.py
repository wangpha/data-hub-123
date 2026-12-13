"""publish 只稀疏检出 state/、logs/ 时，发布结果必须与整个数据仓检出来时一模一样（2026-12-14）。

## 背景
发布作业每档都要把整个数据仓检出来（data/ 下 80 多个历史期的包近 2 GB），实测 61~72 秒；
而发布真正要写的只有本轮那几个包。改成只检出 state/、logs/ 和根目录文件（约 4 秒）之后：
  · 期包清单改从 git 树列（`_store_archives`），不再扫磁盘；
  · 历史期的 文件数/解压字节数/sha256 沿用上一版 manifest，字节数对不上或上一版没有就重新实测；
  · 本轮新打的包在稀疏范围之外，提交前要 `git add --sparse`；
  · 提交前检查 data/ 下没有任何暂存的删除（稀疏检出最怕把没检出的文件当成已删除）。

## 这些测试锁住什么
- 同一个数据仓、同一批产物：全量检出发布 与 稀疏检出发布，manifest 的 sources 完全相同，
  暂存出来的整棵树（`git write-tree`）完全相同，历史期的包一个不少、字节不变。
- 沿用上一版只发生在「包名相同且字节数一致」时；对不上、上一版没有的，实测值与全量检出时一致。
- 数据仓不是 git 仓（本地目录、自测）时仍按磁盘列。
- 工作流里发布作业的检出确实只带 state/、logs/，提交步骤带 `git add --sparse` 和「不许删除 data/」的检查。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import yaml

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import publish_store as ps  # noqa: E402

GIT_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
    "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
}
# (源, 期号, 包里每个文件的内容前缀) —— 347 是本轮新发的期，dahkg 346 是本轮重新打包的期
SEED = [("aocai", 344, "aocai-344"), ("aocai", 345, "aocai-345"), ("aocai", 346, "aocai-346"), ("dahkg", 346, "dahkg-346")]


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "core.autocrlf=false", "-c", "core.quotepath=false", *args],
                          cwd=cwd, env=GIT_ENV, capture_output=True, check=True).stdout.decode("utf-8")


def _make_archive(path: Path, prefix: str, n_files: int = 3) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "w:gz", compresslevel=6) as t:
        for i in range(n_files):
            data = f"{prefix}-file-{i}-" + "x" * (200 * (i + 1)) + "\n"
            info = tarfile.TarInfo(f"澳门_2026_{prefix.split('-')[-1]}期/part-{i}.json")
            info.size = len(data.encode())
            info.mtime = 1797000000
            t.addfile(info, __import__("io").BytesIO(data.encode()))


def _name(source: str, period: int) -> str:
    return f"data/{source}/澳门_2026_{period}期.tar.gz"


def _build_store(tmp: Path) -> Path:
    """建一个带历史的 data 仓：三个历史期的包 + 一个没有包的源目录 + state/logs + 上一版 manifest。"""
    seed, bare = tmp / "seed", tmp / "origin.git"
    seed.mkdir()
    for source, period, prefix in SEED:
        _make_archive(seed / _name(source, period), prefix)
    (seed / "data" / "tuku").mkdir(parents=True)
    (seed / "data" / "tuku" / ".gitkeep").write_text("", encoding="utf-8")
    (seed / "state").mkdir()
    (seed / "state" / "user_shard_dahkg.json").write_text('{"n":1}\n', encoding="utf-8")
    (seed / "logs").mkdir()
    (seed / "logs" / "run_1.log").write_text("log\n", encoding="utf-8")
    (seed / "README.md").write_text("readme\n", encoding="utf-8")

    # 上一版 manifest：aocai 346 登记正确（应沿用）；aocai 345 登记的字节数是错的（应重新实测）；
    # aocai 344 没登记（应重新实测）—— 与旧代码每次从磁盘实测后写下的清单同一种格式
    def facts(period: int, prefix: str) -> dict:
        arc = seed / _name("aocai", period)
        files, raw = ps._archive_stats(arc)
        return {"archive": arc.name, "archiveBytes": arc.stat().st_size, "files": files, "rawBytes": raw,
                "sha256": ps._sha256(arc)}

    good, bad = facts(346, "aocai-346"), facts(345, "aocai-345")
    bad["archiveBytes"] += 1
    (seed / "manifest.json").write_text(json.dumps({
        "generatedAt": "2026-12-13T20:54:00+0800", "layout": "one-tar-gz-per-period",
        "completedSlots": {"date": "2026-12-13", "slots": ["12:00"]},
        "sources": {"aocai": {"periods": ["澳门_2026_345期", "澳门_2026_346期"], "count": 2,
                              "entries": {"澳门_2026_345期": bad, "澳门_2026_346期": good}}},
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    _git(seed, "init", "-q", "-b", "main")
    _git(seed, "add", "-A")
    _git(seed, "commit", "-q", "-m", "seed")
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], env=GIT_ENV, check=True)
    _git(seed, "push", "-q", str(bare), "main")
    return bare


def _clone(bare: Path, dest: Path, sparse: bool, blobless: bool = False) -> Path:
    """blobless=True 与线上 actions/checkout 稀疏检出时一样：--filter=blob:none，本地没有文件内容，
    用到哪个 git 才向远端取哪个。"""
    extra = ["--filter=blob:none"] if blobless else []
    _git(tmp_parent(dest), "clone", "-q", "--no-checkout", *extra, bare.as_uri(), str(dest))
    if sparse:
        _git(dest, "sparse-checkout", "set", "--cone", "state", "logs")
    _git(dest, "checkout", "-q", "main")
    return dest


def tmp_parent(p: Path) -> Path:
    p.parent.mkdir(parents=True, exist_ok=True)
    return p.parent


def _incoming(tmp: Path) -> Path:
    """本轮产物：aocai 347（新期）+ dahkg 346（重新打包）。"""
    for art, top, period, tag in (("products-aocai-1", "澳门", 347, "new"), ("products-dahkg-1", "大港澳", 346, "fresh")):
        d = tmp / "incoming" / art / top / f"澳门_2026_{period}期"
        d.mkdir(parents=True)
        (d / "posts.json").write_text(json.dumps({"tag": tag, "n": 5}), encoding="utf-8")
        (d / "users.json").write_text('{"u": 2}\n', encoding="utf-8")
    return tmp / "incoming"


def _tree(cwd: Path, ref: str) -> dict[str, str]:
    """{路径: git 对象号}。"""
    out = {}
    for line in _git(cwd, "ls-tree", "-r", ref).splitlines():
        meta, path = line.split("\t", 1)
        out[path] = meta.split()[2]
    return out


def _stage(store: Path, sparse: bool) -> str:
    """与工作流「提交并推送」一步同样的暂存动作，返回暂存后的树对象号。"""
    if sparse:
        # 顺序与工作流一致：先 --sparse 加新打的包，再 add -A ——
        # data/ 下还有没进索引的文件时 `git add -A` 会以退出码 1 结束，反了发布就失败
        packs = sorted(str(p.relative_to(store)).replace("\\", "/") for p in (store / "data").glob("*/*.tar.gz"))
        assert packs, "本轮新打的包必须写到 data/ 下"
        _git(store, "add", "--sparse", "--", *packs)
    _git(store, "add", "-A")
    gone = _git(store, "diff", "--cached", "--name-only", "--diff-filter=D", "--", "data")
    assert gone.strip() == "", f"发布不许删除 data/ 下的文件：{gone}"
    return _git(store, "write-tree").strip()


def test_sparse_checkout_publish_equals_full_checkout_publish(tmp_path, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: 1797000000.0)      # gzip 头里带当前时间，钉死才能逐字节比对
    bare = _build_store(tmp_path)
    full = _clone(bare, tmp_path / "full", sparse=False)
    sparse = _clone(bare, tmp_path / "sparse", sparse=True)
    assert (full / "data" / "aocai" / "澳门_2026_346期.tar.gz").is_file()
    assert not (sparse / "data").exists(), "稀疏检出不带 data/"

    incoming = _incoming(tmp_path)
    res_full = ps.publish(incoming, full, log=lambda _m: None, slot="12:00")
    logs: list[str] = []
    res_sparse = ps.publish(incoming, sparse, log=logs.append, slot="12:00")

    assert res_full["ok"] and res_sparse["ok"]
    assert res_sparse["manifest"] == res_full["manifest"], "稀疏检出与全量检出写出的 sources 清单必须完全相同"
    aocai = res_sparse["manifest"]["aocai"]
    assert aocai["periods"] == ["澳门_2026_344期", "澳门_2026_345期", "澳门_2026_346期", "澳门_2026_347期"]
    assert res_sparse["manifest"]["tuku"] == {"periods": [], "count": 0, "entries": {}}, "没有包的源目录照旧记 0 期"
    assert res_sparse["manifest"]["dahkg"]["count"] == 1

    # 沿用与实测：aocai 346 沿用；344（上一版没登记）与 345（登记的字节数不对）实测，且与全量检出时一致
    assert any("本轮打包 2 个；历史期沿用上一版 1 个、重新实测 2 个" in line for line in logs), logs
    ent = aocai["entries"]
    for period, prefix in (("澳门_2026_344期", "aocai-344"), ("澳门_2026_345期", "aocai-345")):
        no = int(period.split("_")[-1].rstrip("期"))
        files, raw = ps._archive_stats(full / _name("aocai", no))
        assert ent[period]["files"] == files and ent[period]["rawBytes"] == raw, period
        assert ent[period]["sha256"] == ps._sha256(full / _name("aocai", no)), period
    assert ent["澳门_2026_346期"]["sha256"] == json.loads(
        (full / "manifest.json").read_text(encoding="utf-8"))["sources"]["aocai"]["entries"]["澳门_2026_346期"]["sha256"]

    man_full = json.loads((full / "manifest.json").read_text(encoding="utf-8"))
    man_sparse = json.loads((sparse / "manifest.json").read_text(encoding="utf-8"))
    assert {k: v for k, v in man_sparse.items() if k != "generatedAt"} == {k: v for k, v in man_full.items() if k != "generatedAt"}
    assert man_sparse["completedSlots"] == {"date": ps._beijing_ymd(), "slots": ["12:00"]}

    # 暂存出来的树相同（manifest 里的 generatedAt 是真实时钟，两次发布跨过秒边界会差一个字节，
    # 所以它比内容不比对象号——内容上面已经比过）；旧包一个不少、字节不变
    before = _tree(sparse, "HEAD")
    idx_full = _tree(full, _stage(full, sparse=False))
    after = _tree(sparse, _stage(sparse, sparse=True))
    assert set(idx_full) == set(after), "两边提交的文件集合必须相同"
    for path in idx_full:
        if path != "manifest.json":
            assert after[path] == idx_full[path], f"全量检出与稀疏检出暂存出的对象号不同：{path}"
    for path in ("README.md", "state/user_shard_dahkg.json", "logs/run_1.log", "data/tuku/.gitkeep",
                 _name("aocai", 344), _name("aocai", 345), _name("aocai", 346)):
        assert after[path] == before[path], f"历史文件被改了：{path}"
    assert _name("aocai", 347) in after and _name("aocai", 347) not in before, "新期的包进了提交"
    assert after[_name("dahkg", 346)] != before[_name("dahkg", 346)], "重新打包的期换成了本轮的包"
    assert set(after) - set(before) == {_name("aocai", 347)}, "除了新期的包没有多出别的文件"
    assert not set(before) - set(after), "一个文件都没少"
    # gitBlobs：历史期的对象号 = HEAD 树里的；本轮打包的两个 = 暂存进树里的
    # （发布时是本地用 git hash-object 算的，必须与 git add 存进去的一致，否则下一轮核对会对不上）
    blobs = man_sparse["gitBlobs"]
    assert set(blobs) == {p for p in after if p.startswith("data/") and p.endswith(".tar.gz")}
    for path, blob in blobs.items():
        assert blob == after[path], path


def test_next_round_checks_history_by_blob_id_and_never_fetches_blob_sizes(tmp_path, monkeypatch):
    """第二轮起，历史期靠对象号核对，不再向 git 要字节数（数据仓检出时不带文件内容，
    要字节数 = 把 80 多个包从远端全取回来，真机实测 47 秒）。

    克隆方式与线上一致（--filter=blob:none + 稀疏检出）：第一轮没有对象号可对，
    取字节数核对、取两个没登记的包来实测（git 按需向远端取）；第二轮一个都不用取。
    """
    monkeypatch.setattr(time, "time", lambda: 1797000000.0)
    sparse = _clone(_build_store(tmp_path), tmp_path / "sparse", sparse=True, blobless=True)
    incoming = _incoming(tmp_path)
    ps.publish(incoming, sparse, log=lambda _m: None, slot="12:00")
    _stage(sparse, sparse=True)
    _git(sparse, "commit", "-q", "-m", "round1")            # 上一轮发布提交成 HEAD

    def must_not_fetch(*_a, **_k):
        raise AssertionError("对象号都登记过，不该再向 git 要字节数 / 取包")

    monkeypatch.setattr(ps, "_archive_sizes", must_not_fetch)
    monkeypatch.setattr(ps, "_measure_archive", must_not_fetch)
    logs: list[str] = []
    res = ps.publish(incoming, sparse, log=logs.append, slot="15:00")
    assert any("本轮打包 2 个；历史期沿用上一版 3 个、重新实测 0 个" in line for line in logs), logs
    assert res["manifest"]["aocai"]["count"] == 4 and res["manifest"]["dahkg"]["count"] == 1
    man = json.loads((sparse / "manifest.json").read_text(encoding="utf-8"))
    assert man["gitBlobs"][_name("aocai", 344)] == _tree(sparse, "HEAD")[_name("aocai", 344)]
    assert man["completedSlots"] == {"date": ps._beijing_ymd(), "slots": ["12:00", "15:00"]}


def test_history_archive_that_changed_behind_publishs_back_is_remeasured(tmp_path, monkeypatch):
    """数据仓里一个历史期的包被换掉了（对象号与登记的不同）：这一期必须重新实测，不能沿用旧登记。"""
    monkeypatch.setattr(time, "time", lambda: 1797000000.0)
    sparse = _clone(_build_store(tmp_path), tmp_path / "sparse", sparse=True)
    incoming = _incoming(tmp_path)
    ps.publish(incoming, sparse, log=lambda _m: None, slot="12:00")
    old344 = json.loads((sparse / "manifest.json").read_text(encoding="utf-8"))["sources"]["aocai"]["entries"]["澳门_2026_344期"]
    _make_archive(sparse / _name("aocai", 344), "aocai-344-replaced-with-other-content")
    _stage(sparse, sparse=True)
    _git(sparse, "commit", "-q", "-m", "replaced")

    logs: list[str] = []
    res = ps.publish(incoming, sparse, log=logs.append, slot="15:00")
    assert any("本轮打包 2 个；历史期沿用上一版 2 个、重新实测 1 个" in line for line in logs), logs
    entry = res["manifest"]["aocai"]["entries"]["澳门_2026_344期"]
    files, raw = ps._archive_stats(sparse / _name("aocai", 344))
    assert entry["files"] == files and entry["rawBytes"] == raw
    assert entry["sha256"] == ps._sha256(sparse / _name("aocai", 344)) != old344["sha256"]


def test_relative_store_path_works_like_the_workflow(tmp_path, monkeypatch):
    """线上是 `python cloud/publish_store.py --incoming work/incoming --store work/store`（相对路径）。

    真机 run 49150281322：算本轮新包的对象号时 `git -C <相对的数据仓目录> hash-object <相对路径>`，
    git 先切进数据仓目录再按相对路径找文件 → 找不到 → exit 128 → 发布失败。
    本地测试原来全用绝对路径，测不出来。这里连着两轮都按线上的方式用相对路径调。
    """
    monkeypatch.setattr(time, "time", lambda: 1797000000.0)
    monkeypatch.chdir(tmp_path)
    bare = _build_store(tmp_path)
    _clone(bare, tmp_path / "work" / "store", sparse=True, blobless=True)
    _incoming(tmp_path)
    store, incoming = Path("work/store"), Path("incoming")

    logs: list[str] = []
    res = ps.publish(incoming, store, log=logs.append, slot="12:00")
    man = json.loads((store / "manifest.json").read_text(encoding="utf-8"))
    assert res["manifest"]["aocai"]["count"] == 4
    assert set(man["gitBlobs"]) == {_name("aocai", n) for n in (344, 345, 346, 347)} | {_name("dahkg", 346)}, \
        "对象号按仓库里的路径记（data/<源>/<包>），不能带本机目录前缀"
    _stage(store, sparse=True)
    _git(store, "commit", "-q", "-m", "round1")
    # 提交之后，本轮新包在树里的对象号 = 发布时本地算的（相对路径下也算对了）
    tree = _tree(store, "HEAD")
    for path, blob in man["gitBlobs"].items():
        assert tree[path] == blob, path

    logs.clear()
    ps.publish(incoming, store, log=logs.append, slot="15:00")
    assert any("历史期沿用上一版 3 个、重新实测 0 个" in line for line in logs), logs


def test_plain_directory_store_lists_archives_from_disk(tmp_path):
    store = tmp_path / "store"
    for source, period, prefix in SEED:
        _make_archive(store / _name(source, period), prefix)
    (store / "data" / "tuku").mkdir(parents=True)
    found = ps._store_archives(store, store / "data")
    assert set(found) == {"aocai", "dahkg", "tuku"}
    assert [n for n, _ in found["aocai"]] == ["澳门_2026_344期.tar.gz", "澳门_2026_345期.tar.gz", "澳门_2026_346期.tar.gz"]
    assert all(blob == "" for archives in found.values() for _, blob in archives), "不是 git 仓就没有对象号"
    assert ps._archive_sizes(store, store / "data")[_name("aocai", 344)] == (store / _name("aocai", 344)).stat().st_size


def test_workflow_publish_job_uses_sparse_checkout_and_never_deletes_data():
    wf = yaml.safe_load((_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8"))
    steps = wf["jobs"]["publish"]["steps"]
    checkout = next(s for s in steps if s.get("name") == "检出私有数据仓")
    sparse = checkout["with"]["sparse-checkout"].split()
    assert "state" in sparse and "logs" in sparse and not any(x.startswith("data") for x in sparse)
    commit = next(s for s in steps if s.get("name") == "提交并推送")["run"]
    cmds = "\n".join(ln for ln in commit.splitlines() if ln.strip() and not ln.strip().startswith("#"))
    assert "git add --sparse" in cmds and "data/*/*.tar.gz" in cmds
    assert cmds.index("git add --sparse") < cmds.index("git add -A"), (
        "必须先 --sparse 加新打的包再 add -A：反了 add -A 会以退出码 1 结束"
    )
    assert "--diff-filter=D" in commit and "exit 1" in commit, "data/ 下出现暂存的删除必须让发布失败"
    cleanup = next(s for s in wf["jobs"]["cleanup"]["steps"] if s.get("name") == "检出私有数据仓")
    assert "sparse-checkout" not in cleanup["with"], "cleanup 要按磁盘轮转，仍是整个检出"


def _publish_runs(merge_results: dict[str, str], cleanup_result: str = "success",
                  should_run: str = "1", dry: str = "false") -> bool:
    """按工作流里 publish 的 if 原文求值。只认它用到的这几种写法，出现别的写法直接报错。"""
    wf = yaml.safe_load((_REPO / ".github" / "workflows" / "crawl.yml").read_text(encoding="utf-8"))
    cond = wf["jobs"]["publish"]["if"]
    results = {"cleanup": cleanup_result, **merge_results}

    def atom(text: str) -> bool:
        a = text.strip()
        if a == "!cancelled()":
            return True
        if a == "needs.gate.outputs.should_run == '1'":
            return should_run == "1"
        if a == "github.event.inputs.dry_publish != 'true'":
            return dry != "true"
        m = re.fullmatch(r"!contains\(needs\.\*\.result, '(\w+)'\)", a)
        if m:
            return not any(r == m.group(1) for r in results.values())
        m = re.fullmatch(r"needs\.(\w+)\.result == '(\w+)'", a)
        if m:
            return results.get(m.group(1)) == m.group(2)
        raise AssertionError(f"if 里有没处理的写法：{a}")

    # 条件是若干项用「且」连起来，其中一项是括号里的「或」；逐项求值
    def value(part: str) -> bool:
        p = part.strip()
        if p.startswith("(") and p.endswith(")"):
            return any(atom(x) for x in p[1:-1].split("||"))
        return atom(p)

    return all(value(p) for p in cond.split("&&"))


def test_publish_runs_when_only_one_source_was_collected():
    """补采按 period=<期号> source=<源> 只跑一个源：另外两个源的合并是 skipped，发布必须照常进行。

    2026-12-14 真机 run 49145631190：条件里的 `!contains(needs.*.result, 'skipped')` 让单源运行永远发不出去。
    """
    ok = {"merge_dahkg": "success", "merge_aocai": "success", "merge_tuku": "success"}
    assert _publish_runs(ok)
    assert _publish_runs({"merge_dahkg": "skipped", "merge_aocai": "skipped", "merge_tuku": "success"}), "只采图库"
    assert _publish_runs({"merge_dahkg": "skipped", "merge_aocai": "success", "merge_tuku": "skipped"}), "只采澳彩"
    assert not _publish_runs({"merge_dahkg": "skipped", "merge_aocai": "skipped", "merge_tuku": "skipped"}), "一个源都没合并，没东西可发"
    assert not _publish_runs({**ok, "merge_aocai": "failure"}), "有合并失败不发布"
    assert not _publish_runs(ok, cleanup_result="failure"), "cleanup 失败不发布"
    assert not _publish_runs(ok, should_run="0"), "gate 没放行不发布"
    assert not _publish_runs(ok, dry="true"), "干跑不发布"
