"""publish 把「源站持续不交付」的图按期登记进 state/pending_dark.json，补齐后销账。

## 为什么（2026-12-13 实证）
aocai 旧图床的签名交付从凌晨起 503，图只在源站 OSS 私有区。merge 把这类图单列 source_dark、
不阻塞发布 —— 但封盘档之后当天没有下一档，第二天各档只采新的一期：
不登记的话这一期的这些图永远不会有人补（347 期 103 张就是这种情况）。
源站恢复后按登记补采重发；重发那一轮不再有这类图 → 条目自动销账。
"""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO / "cloud"))

P347, P348 = "澳门_2026_347期", "澳门_2026_348期"
URL_A = "https://api.mnvtp.com/IMService/forumimg/v27-" + "a" * 32 + ".jpg"
URL_B = "https://api.mnvtp.com/IMService/forumimg/v27-" + "b" * 32 + ".jpg"


def _ps():
    spec = importlib.util.spec_from_file_location(
        "publish_store", _REPO / "cloud" / "publish_store.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _audit(count: int, url: str = URL_A) -> dict:
    return {
        "source": "aocai",
        "checks": {"imagesReconcile": {
            "sourceDarkImages": count,
            "sourceDark": [{"url": url, "httpStatus": 503}] if count else [],
        }},
    }


def _write_audit(root: Path, key: str, audit, name: str = "20261213_222708") -> None:
    """按线上的落点摆：run-<源>-<run_id>/audit/audit_<源>_<时间>.json"""
    d = root / "incoming-logs" / f"run-{key}-123" / "audit"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"audit_{key}_{name}.json").write_text(json.dumps(audit), encoding="utf-8")


def _ledger(store: Path) -> dict:
    return json.loads((store / "state" / "pending_dark.json").read_text(encoding="utf-8"))


def test_registers_dark_images_with_sample(tmp_path):
    ps = _ps()
    _write_audit(tmp_path, "aocai", _audit(103))
    out = ps.update_dark_ledger(
        tmp_path / "store", [{"key": "aocai", "period": P347}],
        tmp_path / "incoming-logs", slot="21:55(补跑)", slot_date="2026-12-13",
    )
    e = out["periods"][P347]["aocai"]
    assert e["count"] == 103 and e["sample"] == URL_A
    assert e["samples"] == [URL_A]
    assert e["slot"] == "21:55(补跑)" and e["slotDate"] == "2026-12-13"
    assert _ledger(tmp_path / "store") == out, "必须真的落盘，不能只返回"


def test_registers_many_sample_urls_deduped_and_capped(tmp_path):
    """样例多存几个（最多 30 个，去重、保序、丢空值）：第一个样例所属的帖被源站删掉后，
    恢复探测还要靠其余的样例。"""
    ps = _ps()
    urls = [f"https://api.mnvtp.com/IMService/forumimg/v27-{i:032x}.jpg" for i in range(35)]
    audit = {"source": "aocai", "checks": {"imagesReconcile": {
        "sourceDarkImages": 35,
        "sourceDark": [{"url": u} for u in urls] + [{"url": ""}, {"url": urls[0]}, "junk", {"url": None}],
    }}}
    _write_audit(tmp_path, "aocai", audit)
    out = ps.update_dark_ledger(
        tmp_path / "store", [{"key": "aocai", "period": P347}],
        tmp_path / "incoming-logs", slot="20:35", slot_date="2026-12-14",
    )
    e = out["periods"][P347]["aocai"]
    assert e["count"] == 35 and e["sample"] == urls[0]
    assert e["samples"] == urls[:30]


def test_clears_entry_when_republished_clean(tmp_path):
    ps = _ps()
    store = tmp_path / "store"
    _write_audit(tmp_path, "aocai", _audit(103))
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs")
    _write_audit(tmp_path, "aocai", _audit(0), "20261214_111008")
    logs: list[str] = []
    out = ps.update_dark_ledger(
        store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs",
        slot="21:55(补跑)", slot_date="2026-12-13", log=logs.append,
    )
    assert out["periods"] == {}, "补齐后这一期这一源的条目要销账"
    assert _ledger(store)["periods"] == {}
    assert any("销账" in x for x in logs)


def test_untouched_when_audit_missing(tmp_path):
    """不知道就不动：审计找不到时既不登记也不销账，文件字节不变。"""
    ps = _ps()
    store = tmp_path / "store"
    _write_audit(tmp_path, "aocai", _audit(103))
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs")
    before = (store / "state" / "pending_dark.json").read_bytes()
    logs: list[str] = []
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], None, log=logs.append)
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "nope", log=logs.append)
    assert (store / "state" / "pending_dark.json").read_bytes() == before
    assert sum("不动" in x for x in logs) == 2


def test_untouched_when_audit_unreadable(tmp_path):
    ps = _ps()
    store = tmp_path / "store"
    _write_audit(tmp_path, "aocai", _audit(103))
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs")
    before = (store / "state" / "pending_dark.json").read_bytes()
    bad = tmp_path / "incoming-logs" / "run-aocai-123" / "audit" / "audit_aocai_20261214_111008.json"
    bad.write_text("{not json", encoding="utf-8")
    logs: list[str] = []
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs", log=logs.append)
    assert (store / "state" / "pending_dark.json").read_bytes() == before
    assert any("不动" in x for x in logs)


def test_other_periods_and_sources_are_kept(tmp_path):
    """第二天只采新的一期：登记新期不得动旧期的条目；别的源各记各的。"""
    ps = _ps()
    store = tmp_path / "store"
    _write_audit(tmp_path, "aocai", _audit(103))
    ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs")
    _write_audit(tmp_path, "aocai", _audit(5, URL_B), "20261214_121508")
    _write_audit(tmp_path, "tuku", _audit(0), "20261214_121508")
    out = ps.update_dark_ledger(
        store, [{"key": "aocai", "period": P348}, {"key": "tuku", "period": P348}],
        tmp_path / "incoming-logs",
    )
    assert out["periods"][P347]["aocai"]["count"] == 103
    assert out["periods"][P348]["aocai"]["count"] == 5 and out["periods"][P348]["aocai"]["sample"] == URL_B
    assert "tuku" not in out["periods"][P348]
    assert _ledger(store) == out


def test_cli_writes_ledger_the_way_the_workflow_runs_it(tmp_path):
    """按线上启动方式真跑一遍：脚本入口 + --incoming-logs，登记簿落在数据仓 state/ 下。"""
    period_dir = tmp_path / "incoming" / "products-aocai-123" / "澳彩交流" / P347
    period_dir.mkdir(parents=True)
    (period_dir / "posts.json").write_text(json.dumps({"meta": {}, "posts": []}), encoding="utf-8")
    _write_audit(tmp_path, "aocai", _audit(103))
    r = subprocess.run(
        [sys.executable, "cloud/publish_store.py",
         "--incoming", str(tmp_path / "incoming"), "--store", str(tmp_path / "store"),
         "--incoming-logs", str(tmp_path / "incoming-logs"), "--slot", "21:55(补跑)"],
        cwd=_REPO, capture_output=True, text=True, encoding="utf-8", errors="replace",
        env={**__import__("os").environ, "HUB_SLOT_DATE": "2026-12-13", "PYTHONIOENCODING": "utf-8"},
        timeout=120,
    )
    assert r.returncode == 0, r.stdout[-800:] + r.stderr[-800:]
    e = _ledger(tmp_path / "store")["periods"][P347]["aocai"]
    assert e["count"] == 103 and e["sample"] == URL_A
    assert (tmp_path / "store" / "data" / "aocai" / f"{P347}.tar.gz").exists()
    assert "登记 pending_dark.json" in r.stdout


def test_no_empty_ledger_when_no_audit_at_all(tmp_path):
    """一个审计都没读到 → 不许创建登记簿。

    ⚠ 2026-12-13 真机 run 49123627496：摘要模式当时不落审计，publish 把登记簿写成
    periods:{}，空的等于「无待补」，103 张缺图从此没人补。宁可晚一轮，也不能留下
    「看起来已清零」的假象。
    """
    ps = _ps()
    store = tmp_path / "store"
    logs: list[str] = []
    out = ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], None, log=logs.append)
    assert out.get("untouched") is True
    assert not (store / "state" / "pending_dark.json").exists(), "读不到审计时不得创建空登记簿"
    assert any("不创建" in x for x in logs)


def test_summary_mode_writes_audit_for_publish():
    """摘要模式（线上实际跑的）必须落审计文件：publish 的登记、监控的核查都只认它。"""
    src = (_REPO / "cloud" / "runner.py").read_text(encoding="utf-8")
    i = src.index("\ndef do_merge_summary(")
    nxt = src.find("\ndef ", i + 10)
    block = src[i:nxt if nxt > 0 else len(src)]
    marker = 'work / "audit" / f"audit_{source}_{time.strftime'
    assert marker in block, "摘要模式必须把防线结论写成 audit_<源>_<时间>.json"
    j = block.index(marker)
    assert '"mode": "summary"' in block[j:j + 700]
    assert '"imagesReconcile": _image_check' in block[j:j + 700]


def test_corrupt_ledger_file_is_rebuilt_not_fatal(tmp_path):
    ps = _ps()
    store = tmp_path / "store"
    (store / "state").mkdir(parents=True)
    (store / "state" / "pending_dark.json").write_text("[broken", encoding="utf-8")
    _write_audit(tmp_path, "aocai", _audit(7))
    out = ps.update_dark_ledger(store, [{"key": "aocai", "period": P347}], tmp_path / "incoming-logs")
    assert out["periods"][P347]["aocai"]["count"] == 7
    assert _ledger(store)["periods"][P347]["aocai"]["count"] == 7
