"""把各源产物写进私有数据仓（每期一个 .tar.gz）+ 生成 manifest。

## 为什么不用「每期目录平铺 17 个文件」
2026-11-16 实测：大港澳一期（992 帖）users.json **209 MB**、posts.json **191 MB**，
GitHub 单文件上限 100 MB → push 被 pre-receive hook 拒绝：
    remote: error: File .../users.json is 209.18 MB; exceeds GitHub's file size limit of 100.00 MB
    ! [remote rejected] main -> main (pre-receive hook declined)
文档 3.5 表格里的 "users.json 16.35 MB" 是过时数据（本地 562 帖时已是 90 MB）。

改成每期一个 tar.gz：
  · 实测压缩比 13.6 倍（244 MB → 17.2 MB），既绕开限制又大幅减小仓库增长
  · 解包后与本地产物目录逐字节一致（cloud/pack_period.py 保证，已自检）
  · manifest 记录每期的 sha256 / 文件数 / 压缩后大小，本地 sync 据此校验

用法：
    python cloud/publish_store.py --incoming work/incoming --store work/store
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _cleanup import _PERIOD_NAME_RE  # noqa: E402
from pack_period import pack, unpack  # noqa: E402

# 档位判定统一用北京时间（与 workflow 里 `TZ=Asia/Shanghai date` 完全一致）。
# 不能依赖 runner 的本地时区：GitHub Actions 是 UTC，
# 而 `TZ=Asia/Shanghai` 在 gate 里被显式指定。
_BEIJING_TZ = None
try:
    from datetime import timedelta, timezone as _timezone

    _BEIJING_TZ = _timezone(timedelta(hours=8), name="Asia/Shanghai")
except Exception:  # noqa: BLE001 - 极端情况下退回 time
    _BEIJING_TZ = None


def _beijing_ymd() -> str:
    """今天（北京时区）的 YYYY-MM-DD，与 gate 的 `TZ=Asia/Shanghai date '+%Y-%m-%d'` 对齐。"""
    if _BEIJING_TZ is not None:
        from datetime import datetime

        return datetime.now(_BEIJING_TZ).strftime("%Y-%m-%d")
    # 兜底：老版本 Python 无 tzinfo 支持时用 UTC+8 手工换算
    return time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))

NAME_MAP = {"大港澳": "dahkg", "澳彩交流": "aocai", "tuku": "tuku", "澳门": "tuku"}
ARCHIVE_SUFFIX = ".tar.gz"
#: 「源站持续不交付」的图的登记簿（数据仓 state/ 下）。见 update_dark_ledger。
DARK_LEDGER = "pending_dark.json"


def _latest_audit(incoming_logs: Path | None, key: str) -> dict:
    """本轮该源 merge 落盘的审计（artifact 名带 run_id，目录里只有本轮的）；没有就返回 {}。"""
    if incoming_logs is None:
        return {}
    try:
        files = sorted(Path(incoming_logs).rglob(f"audit_{key}_*.json"))
    except OSError:
        return {}
    if not files:
        return {}
    try:
        data = json.loads(files[-1].read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def update_dark_ledger(
    store: Path,
    published: list[dict],
    incoming_logs: Path | None,
    slot: str = "",
    slot_date: str = "",
    log=print,
) -> dict:
    """把「源站持续不交付」的图按期登记进 state/pending_dark.json，补齐后销账。

    为什么（2026-12-13 实证）：aocai 旧图床 api.mnvtp.com 的签名交付从凌晨起 503，
    图只在源站 OSS 私有区（对象存在、匿名 403）。merge 把这类图单列 source_dark、不阻塞发布 ——
    但末档之后当天没有下一档，明天各档只采新的一期：不登记的话这一期的这些图永远不会有人补。
    源站恢复后按这里的登记补采重发；重发的那一轮若不再有这类图，对应条目自动销账。

    只认本轮合并审计里的数字（checks.imagesReconcile.sourceDarkImages）：
      · >0  → 登记 / 更新该期该源的条目（张数 + 一个样例 URL，供恢复探测用）
      · =0  → 该期该源的条目销账
      · 审计找不到或读不出来 → 不登记也不销账（不知道就不动），并打日志
    """
    state_dir = Path(store) / "state"
    path = state_dir / DARK_LEDGER
    raw = ""
    ledger: dict = {}
    if path.exists():
        try:
            raw = path.read_text(encoding="utf-8")
            ledger = json.loads(raw)
        except (OSError, ValueError):
            ledger = {}
    periods = ledger.get("periods")
    if not isinstance(periods, dict):
        periods = {}
    handled = 0
    for info in published:
        key, period = str(info.get("key") or ""), str(info.get("period") or "")
        audit = _latest_audit(incoming_logs, key)
        if not audit:
            log(f"[publish] {key}/{period}：没找到本轮合并审计 → {DARK_LEDGER} 不动（不登记也不销账）")
            continue
        handled += 1
        try:
            check = ((audit.get("checks") or {}).get("imagesReconcile")) or {}
            count = int(check.get("sourceDarkImages") or 0)
            samples = check.get("sourceDark") or []
        except (AttributeError, TypeError, ValueError):
            log(f"[publish] {key}/{period}：审计里的 imagesReconcile 读不出来 → {DARK_LEDGER} 不动")
            continue
        if count > 0:
            urls: list[str] = []
            for x in samples:
                url = str(x.get("url") or "").strip() if isinstance(x, dict) else ""
                if url and url not in urls:
                    urls.append(url)
            # 样例多存几个：源站封盘后会删帖，只存一个的话它所属的帖一删，恢复探测就永远探不到
            periods.setdefault(period, {})[key] = {
                "count": count,
                "sample": urls[0] if urls else "",
                "samples": urls[:30],
                "slot": slot,
                "slotDate": slot_date,
                "updatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            }
            log(f"[publish] 📌 {key}/{period} 有 {count} 张图源站持续不交付 → 登记 {DARK_LEDGER}（源站恢复后补采重发）")
        elif periods.get(period, {}).pop(key, None) is not None:
            if not periods[period]:
                del periods[period]
            log(f"[publish] {key}/{period} 本轮已无源站持续不交付的图 → 从 {DARK_LEDGER} 销账")
    new = {
        "_note": "源站持续不交付的图（merge 日志「源站持续不交付」）：图只在源站 OSS 私有区、"
                 "签名交付 503，我方取不到。源站恢复后按期号补采重发；重发后对应条目自动销账。",
        "periods": periods,
    }
    if not handled:
        # ⚠ 2026-12-13 真机 run 49123627496：一个审计都没读到（当时摘要模式不落审计）
        #   却把登记簿写成了 periods:{} —— 空的等于「无待补」，缺图从此没人补。
        #   读不到就什么都不做，留给下一轮；宁可晚一轮，也不能留下「看起来已清零」的假象。
        log(f"[publish] ⚠ 本轮一个合并审计都没读到 → 不创建/不改 {DARK_LEDGER}"
            f"（避免空登记簿被当成「无待补」）")
        return {"periods": periods, "untouched": True}
    text = json.dumps(new, ensure_ascii=False, indent=2)
    if text != raw:
        state_dir.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        log(f"[publish] {DARK_LEDGER} 已更新：{ {p: {k: v['count'] for k, v in s.items()} for p, s in periods.items()} }")
    return new


def key_for(artifact_name: str, period_dir: Path) -> str:
    parts = artifact_name.split("-")
    if len(parts) >= 2 and parts[1] in ("dahkg", "aocai", "tuku"):
        return parts[1]
    return NAME_MAP.get(period_dir.parent.name, period_dir.parent.name or "unknown")


def publish(incoming: Path, store: Path, log=print, slot: str = "",
            incoming_logs: Path | None = None) -> dict:
    incoming = Path(incoming)
    store = Path(store)
    data = store / "data"
    data.mkdir(parents=True, exist_ok=True)

    published: list[dict] = []
    for src_root in sorted(p for p in incoming.glob("products-*") if p.is_dir()):
        found = [p for p in src_root.rglob("*期") if p.is_dir() and (p / "posts.json").exists()]
        skipped = [p for p in src_root.rglob("*期") if p.is_dir() and not (p / "posts.json").exists()]
        log(f"{src_root.name}: 正式期目录 {len(found)} 个 -> {[p.name for p in found][:5]}")
        if skipped:
            log(f"{src_root.name}: 跳过非产物目录 {len(skipped)} 个")
        for period_dir in found:
            key = key_for(src_root.name, period_dir)
            dst_dir = data / key
            dst_dir.mkdir(parents=True, exist_ok=True)
            archive = dst_dir / f"{period_dir.name}{ARCHIVE_SUFFIX}"
            info = pack(period_dir, archive)
            # 清掉同期的旧「平铺目录」写法，避免两种形态并存
            legacy = dst_dir / period_dir.name
            if legacy.is_dir():
                shutil.rmtree(legacy)
                log(f"  已删除旧平铺目录：{legacy}")
            log(
                f"  打包 {key}/{period_dir.name}: {info['files']} 文件，"
                f"{info['rawBytes']/1024/1024:.1f} MB -> {info['archiveBytes']/1024/1024:.1f} MB"
                f"（sha256 {info['sha256'][:16]}…）"
            )
            published.append({"key": key, **info})

    if not published:
        log("FATAL: 没有把任何一期的产物写进数据仓")
        return {"published": [], "manifest": {}, "ok": False}

    # 上一版 manifest 先读出来：① completedSlots 要接着记；② 本轮没有重新打包的历史期，
    #   清单沿用上一版（见下面 _store_archives 处的说明）。
    _prev: dict = {}
    _prev_slots: dict = {}
    try:
        _prev_path = store / "manifest.json"
        if _prev_path.exists():
            _prev = json.loads(_prev_path.read_text(encoding="utf-8"))
            if isinstance(_prev.get("completedSlots"), dict):
                _prev_slots = dict(_prev["completedSlots"])
    except Exception:  # noqa: BLE001 - 旧 manifest 读不出来就当空的
        _prev_slots = {}

    # ⚠ 2026-12-14：期包清单改从数据仓的 git 树列（_store_archives），不再扫磁盘。
    #   publish 现在只稀疏检出 state/、logs/ 和根目录文件（data/ 下 80 多个历史期的包近 2 GB，
    #   整个检出实测 61~72 秒），磁盘上没有历史期的包。
    #   历史期的 文件数/解压后字节数/sha256 沿用上一版 manifest —— 那是上一次发布时从同一个包实测的。
    #   「还是同一个包」的判据：包在 git 里的对象号与上一版 manifest.gitBlobs 登记的一致
    #   （对象号相同 = 字节完全相同）。对象号还没登记过的（用这个判据的第一轮），才取字节数核对一次；
    #   上一版没有这一期、或对不上，就从 git 对象里取出来重新实测。本轮重新打包的期一律用本轮实测值。
    #   为什么不直接问 git 每个包多大：数据仓检出时不带文件内容（--filter=blob:none），
    #   问大小 git 就得把包从远端取回来 —— 一句 `ls-tree -l` 把 83 个包全取了（真机实测 47 秒）。
    existing = _store_archives(store, data)
    is_git = (store / ".git").exists()
    prev_sources = _prev.get("sources") if isinstance(_prev.get("sources"), dict) else {}
    old_blobs = _prev.get("gitBlobs") if isinstance(_prev.get("gitBlobs"), dict) else {}
    blobs: dict[str, str] = {str(k): str(v) for k, v in old_blobs.items() if isinstance(k, str) and isinstance(v, str)}
    sizes: dict[str, int] | None = None      # 只有对象号还没登记的包才需要字节数，用到才取
    manifest = {}
    n_carried = n_measured = 0
    for key in sorted(set(existing) | {x["key"] for x in published}):
        entries = {}
        _old_src = prev_sources.get(key)
        old_entries = _old_src.get("entries") if isinstance(_old_src, dict) and isinstance(_old_src.get("entries"), dict) else {}
        fresh = {x["period"]: x for x in published if x["key"] == key}
        for name, blob in existing.get(key, []):
            period = name[: -len(ARCHIVE_SUFFIX)]
            path = f"data/{key}/{name}"
            info = fresh.get(period) or {}
            old = old_entries.get(period) if isinstance(old_entries.get(period), dict) else {}
            # ⚠ 2026-11-22 根因修复（实测数据仓 320-325 期 files=0 rawBytes=0）：
            #   原来对「本轮未重新打包的期」default 成 0，导致 manifest 元数据缺失。
            #   修法：没有本轮 info 时，必须有实测的文件数与解压字节数。
            old_ok = (
                old.get("archive") == name
                and int(old.get("files") or 0) > 0
                and int(old.get("rawBytes") or 0) > 0
                and len(str(old.get("sha256") or "")) == 64
            )
            if info.get("files") and info.get("rawBytes"):
                _files, _raw, _bytes, _sha = int(info["files"]), int(info["rawBytes"]), int(info["archiveBytes"]), info["sha256"]
            else:
                _bytes = None
                if old_ok and blob and blobs.get(path) == blob:
                    _bytes = int(old["archiveBytes"])
                    n_carried += 1
                elif old_ok:
                    if sizes is None:
                        sizes = _archive_sizes(store, data)
                    if sizes.get(path) == int(old.get("archiveBytes") or -1):
                        _bytes = sizes[path]
                        n_carried += 1
                if _bytes is None:
                    facts = _measure_archive(store, key, name, blob)
                    _files, _raw, _bytes, _sha = facts["files"], facts["rawBytes"], facts["archiveBytes"], facts["sha256"]
                    n_measured += 1
                else:
                    _files, _raw, _sha = int(old["files"]), int(old["rawBytes"]), old["sha256"]
                if blob:
                    blobs[path] = blob
            entries[period] = {
                "archive": name,
                "archiveBytes": _bytes,
                "files": _files,
                "rawBytes": _raw,
                "sha256": _sha,
            }
        # 本轮新打的期（数据仓里原来没有这个期的包）
        for period, info in fresh.items():
            if period not in entries:
                entries[period] = {
                    "archive": f"{period}{ARCHIVE_SUFFIX}",
                    "archiveBytes": int(info["archiveBytes"]),
                    "files": int(info["files"]),
                    "rawBytes": int(info["rawBytes"]),
                    "sha256": info["sha256"],
                }
        periods = sorted(entries, key=_period_no)
        manifest[key] = {"periods": periods, "count": len(periods), "entries": entries}
    if is_git:
        # 本轮打包的期：记下它在 git 里的对象号（本地算，不走网络），下一轮发布据此核对「还是同一个包」。
        # ⚠ 路径必须转成绝对的：git -C 会先切到数据仓目录，再按相对路径找文件就找不到
        #   （线上是 --store work/store 相对路径；真机 run 49150281322 就是这样 exit 128 的）。
        for info in published:
            archive = (data / info["key"] / f"{info['period']}{ARCHIVE_SUFFIX}").resolve()
            blobs[f"data/{info['key']}/{archive.name}"] = _git(store, "hash-object", str(archive)).decode("ascii").strip()
    log(f"[publish] 期包清单：本轮打包 {len(published)} 个；历史期沿用上一版 {n_carried} 个、重新实测 {n_measured} 个")

    store.mkdir(parents=True, exist_ok=True)
    # ⚠ 2026-11-24 根因修复（实测：今天五档只完成 1 档，其余 4 档永不补跑）：
    #
    #   门控（JobG）的自愈补跑原来只用「manifest.generatedAt ≥ 该档时间」
    #   判断「该档跑过了」：
    #       if [ "$LAST_MIN_OF_DAY" -ge "$sm" ]; then _ran_this=1; fi
    #   但这个判据是**错的**：
    #       · generatedAt 只是「最后一次 publish 的时间」，不记录「跑过哪几档」
    #       · 实测 23:24 发布后 generatedAt=23:24
    #         → 15:00/18:00/20:10/20:40 四档全被判「跑过了」→ 永远不补跑
    #       · 今天真实结果：五档只完成 12:00 一档，其余四档数据永久缺失
    #
    #   修法：manifest 里新增 `completedSlots`（当天已完成的档位列表），
    #         格式 {"date": "2026-11-24", "slots": ["12:00", ...]}
    #         门控据此做**精确**的「该档跑过没」判断，而不是靠时间推导。
    #   `slot` 参数由 publish job 从 gate.outputs.slot 传进来。
    # ⚠ 2026-11-25 根因修复（时区错配）：gate 用 `TZ=Asia/Shanghai date` 取「北京日期」，
    #   而这里原来用 `time.strftime("%Y-%m-%d")` 取的是 **runner 的本地时区（UTC）**。
    #   → 北京时间 00:00-08:00 期间发布时，UTC 还在前一天，
    #     `completedSlots.date` 会比 gate 的 NOW_YMD 早一天 → 自愈补跑判据永不匹配。
    #   实测：`completedSlots = {"date":"2026-11-24","slots":["20:40"]}`
    #        那次是 UTC 17:30 发布 = 北京 25 日 01:30 → 日期确实错了。
    #   修法：统一用北京时区取日期（与 gate 完全一致）。
    _today = _beijing_ymd()
    _slot_name = str(slot or "").strip()
    # ⚠ 2026-12-13 复查：档位记在哪一天，看 gate 触发时给的日子，不看 publish 时刻。
    #   · 补跑跨过零点才发布（23:3x 起跑的 21:55(补跑)）→ 原来会把档位记到新一天，
    #     新一天的同档从一开始就「已完成」，失败也不再补。
    #   · 白天手动跑 slot=21:55 补的是昨天那一档 → 记进今天就会让今晚的封盘档被跳过。
    #   gate 没给日子（本地/测试）时按今天算。
    _slot_date = (os.environ.get("HUB_SLOT_DATE") or "").strip() or _today
    # 只保留当天；跨天自动清零
    if _prev_slots.get("date") != _today:
        _prev_slots = {"date": _today, "slots": []}
    _slot_list = list(_prev_slots.get("slots") or [])
    # ⚠ 2026-11-27 根因修复：completedSlots 被「非五档」的 slot 污染。
    #
    #   原判据只排除 manual/busy/none 三个字面值，其它任何字符串都会被当成合法档位写进去。
    #   实测：闹钟自测（test_slot=09:32）触发 crawl 时带 slot=09:32，
    #   gate 对「手动/外部触发」直接放行 → publish 把 "09:32" 写进了 completedSlots
    #   → 数据仓台账出现一个根本不存在的档位，且永久留存（跨天才清）。
    #
    #   修法（两层）：
    #     ① 只认五档白名单，不在名单里的 slot 一律不记录（源头堵住）
    #     ② 顺手把台账里已有的非五档条目清掉（治理存量脏数据）
    #   gate 的自愈补跑是「遍历五档、逐个查名字是否在列表里」，
    #   假档位不会被误匹配，但会让「今天跑过哪些档」的记录失真，所以要治。
    # ⚠ 2026-12-05 根因修复（改档位「修一个坏一个」）：
    #   这里原来是**硬编码** ("12:00","15:00","18:00","20:10","20:40")。
    #   把 20:10 改成 19:50 后，publish 会把 slot="19:50" 判为「不在白名单」
    #   → **不写入 completedSlots** → gate 的自愈补跑认为该档没跑过 → 每轮都补跑
    #   （重复采集 + 重复 publish，正是「任务重复操作」）。这是不同源缺陷。
    #   修法：从 workflow 全局 env `HUB_SLOTS`（唯一事实源）派生；
    #   未设置时退回默认值（向后兼容本地/测试）。
    _slots_env = os.environ.get("HUB_SLOTS", "").strip()
    if _slots_env:
        _SLOT_WHITELIST = tuple(s for s in _slots_env.split() if s)
    else:
        _SLOT_WHITELIST = ("12:00", "15:00", "18:00", "19:50", "20:35")
    # ② 治理存量：清掉历史混入的非五档条目
    _before_clean = len(_slot_list)
    _slot_list = [s for s in _slot_list if str(s) in _SLOT_WHITELIST]
    if len(_slot_list) != _before_clean:
        log(f"[publish] 🧹 completedSlots 清掉 {_before_clean - len(_slot_list)} 个非五档条目")
    # ① 源头：只有五档才记录
    #    ⚠ 顺序不能反：先去掉「(补跑)」后缀，再比对白名单。
    #    gate 的自愈补跑传进来的是「12:00(补跑)」，若先比白名单会被整个拒掉
    #    → 补跑成功的档位记不进台账 → 下次又被判没跑 → 再补 → 无穷循环。
    #    （单测 _test_slot_whitelist.py「带(补跑)后缀 归一化」当场抓到的回归）
    _clean = _slot_name.split("(")[0].strip()
    if _clean and _clean in _SLOT_WHITELIST and _slot_date != _today:
        log(f"[publish] slot={_slot_name!r} 属于 {_slot_date}、不是今天（{_today}）→ 不写入今天的 completedSlots")
    elif _clean and _clean in _SLOT_WHITELIST:
        if _clean not in _slot_list:
            _slot_list.append(_clean)
            _slot_list.sort()
    elif _slot_name and _slot_name not in ("manual", "busy", "none"):
        log(f"[publish] ⚠ slot={_slot_name!r} 不在五档白名单 → 不写入 completedSlots")
    _prev_slots["slots"] = _slot_list

    (store / "manifest.json").write_text(
        json.dumps(
            {
                "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "layout": "one-tar-gz-per-period",
                "note": "每期一个 .tar.gz；解包后为 21/22 个产物（不含 images/.cache）。"
                        "用 cloud/pack_period.py unpack 解包并校验 sha256。",
                # ⚠ 当天已完成的档位（门控自愈补跑据此判断，不再用时间推导）
                "completedSlots": _prev_slots,
                "sources": manifest,
                # 每个期包在 git 里的对象号（{data/<源>/<包>: 对象号}）：下一轮发布据此核对历史期的包没变，
                # 不用再把包取回来量字节数
                "gitBlobs": dict(sorted(blobs.items())),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    log(
        f"manifest 已更新：{ {k: v['count'] for k, v in manifest.items()} }"
        f"；今日已完成档位={_slot_list}"
    )
    # 源站持续不交付的图按期登记（源站恢复后补采重发）；出错只打日志，不让 publish 失败
    try:
        update_dark_ledger(
            store, published, incoming_logs, slot=_slot_name, slot_date=_slot_date, log=log
        )
    except Exception as _exc:  # noqa: BLE001
        log(f"[publish] ⚠ 更新 {DARK_LEDGER} 失败（不影响本轮发布）：{type(_exc).__name__}: {_exc}")
    return {"published": published, "manifest": manifest, "ok": True}


def _period_no(name: str) -> int:
    """`澳门_2026_317期` → 2026317（年份 + 期号）。

    ⚠ 2026-12-13：原来只取期号 317，短期号每年从 001 重新开始，
    1 月里 manifest 的期列表会乱序（001 排在 365 前面）。

    ⚠ 2026-12-13：本文件线上是 `python cloud/publish_store.py` 按脚本启动的，
    没有父包，函数里写相对导入会直接 ImportError（真机 run 49012739331 的
    publish 步骤就是这么挂的）。所以 _PERIOD_NAME_RE 在文件顶部按脚本方式导入。
    """
    m = _PERIOD_NAME_RE.search(name)
    if m:
        return int(m.group(1)) * 1000 + int(m.group(2))
    digits = "".join(c for c in name.split("_")[-1] if c.isdigit())
    return int(digits or 0)


def _git(store: Path, *args: str) -> bytes:
    """在数据仓里跑一条只读的 git 命令（列目录、取对象）。参数都是常量或 git 自己列出来的对象号，不经 shell。"""
    import subprocess

    return subprocess.run(["git", "-C", str(store), *args], capture_output=True, check=True).stdout


def _store_archives(store: Path, data: Path) -> dict[str, list[tuple[str, str]]]:
    """数据仓里现有的源目录与期包：{源: [(包文件名, git 对象号)]}，包按文件名排序。

    数据仓是 git 检出时按 HEAD 的树列（`git ls-tree`）：publish 只稀疏检出 state/、logs/ 和根目录文件，
    磁盘上没有历史期的包，但树对象是全的 —— 列目录、看对象号都不用碰磁盘、不用走网络。
    ⚠ 这里不取字节数：检出用的是 --filter=blob:none（不带文件内容），`ls-tree -l` 问大小会让 git
    把每个包都从远端取回来（真机实测 47 秒）。字节数只在对象号还没登记时用 _archive_sizes 取一次。
    `-z` 必须带：不带的话 git 会把中文路径转成八进制转义。
    不是 git 仓（本地目录、自测）就按磁盘列，对象号留空。

    2026-12-14 之前是扫磁盘 `data/<源>/*.tar.gz`，每轮发布都要把整个数据仓检出来（61~72 秒）。
    """
    found: dict[str, list[tuple[str, str]]] = {}
    if (store / ".git").exists():
        import subprocess

        try:
            top = _git(store, "ls-tree", "-z", "HEAD:data")      # data/ 下的一层：各源目录
        except subprocess.CalledProcessError:
            top = b""                                             # HEAD 里还没有 data/（第一次发布）
        for record in top.split(b"\0"):
            meta, _, path = record.partition(b"\t")
            if meta.split()[1:2] == [b"tree"]:
                found.setdefault(path.decode("utf-8"), [])
        for record in _git(store, "ls-tree", "-r", "-z", "HEAD", "--", "data").split(b"\0"):
            if not record:
                continue
            meta, _, path = record.partition(b"\t")
            fields = meta.split()
            if len(fields) != 3 or fields[1] != b"blob":
                continue
            parts = path.decode("utf-8").split("/")
            if len(parts) != 3 or parts[0] != "data" or not parts[2].endswith(ARCHIVE_SUFFIX):
                continue
            found.setdefault(parts[1], []).append((parts[2], fields[2].decode("ascii")))
    else:
        for key_dir in sorted(p for p in data.iterdir() if p.is_dir()):
            found[key_dir.name] = [(a.name, "") for a in key_dir.glob(f"*{ARCHIVE_SUFFIX}")]
    for archives in found.values():
        archives.sort(key=lambda x: x[0])
    return found


def _archive_sizes(store: Path, data: Path) -> dict[str, int]:
    """{data/<源>/<包>: 字节数}。git 仓按树取（git 会把包从远端取回来，所以只在对象号还没登记的那一轮用）；
    不是 git 仓就看磁盘。"""
    if not (store / ".git").exists():
        return {f"data/{p.parent.name}/{p.name}": p.stat().st_size for p in data.glob(f"*/*{ARCHIVE_SUFFIX}")}
    out: dict[str, int] = {}
    for record in _git(store, "ls-tree", "-r", "-l", "-z", "HEAD", "--", "data").split(b"\0"):
        if not record:
            continue
        meta, _, path = record.partition(b"\t")
        fields = meta.split()
        if len(fields) == 4 and fields[1] == b"blob":
            try:
                out[path.decode("utf-8")] = int(fields[3])
            except ValueError:
                continue
    return out


def _measure_archive(store: Path, key: str, name: str, blob: str) -> dict:
    """实测一个本轮没有重新打包的期包：文件数 / 解压后字节数 / sha256 / 字节数。

    只有「上一版清单里查不到这一期，或对不上」才会走到这里。
    磁盘上有这个包就读文件；没有（稀疏检出）就从 git 对象里取到临时目录再读 ——
    取出来的就是数据仓里提交的那一份，字节一致。
    """
    import tempfile

    archive = store / "data" / key / name
    if not archive.is_file() and blob:
        tmp = Path(tempfile.mkdtemp(prefix="pubstore-measure-"))
        archive = tmp / name
        archive.write_bytes(_git(store, "cat-file", "blob", blob))
    if archive.is_file():
        files, raw = _archive_stats(archive)
        return {"archiveBytes": archive.stat().st_size, "files": files, "rawBytes": raw, "sha256": _sha256(archive)}
    return {"archiveBytes": 0, "files": 0, "rawBytes": 0, "sha256": ""}


def _archive_stats(archive: Path) -> tuple[int, int]:
    """从 tar.gz 实测 (文件数, 解压后字节数)。

    ## 为什么需要（2026-11-22 根因修复）
    manifest 每轮只填「本轮重新打包的期」的 files/rawBytes，
    其余期 default 成 0 —— 实测数据仓 320-325 期全部 files=0。
    这里从归档文件本身实测，保证每一期都有真实元数据。
    """
    import tarfile

    files = 0
    raw = 0
    try:
        with tarfile.open(archive, "r:gz") as t:
            for m in t.getmembers():
                if m.isdir():
                    continue
                files += 1
                raw += int(m.size or 0)
    except (OSError, tarfile.TarError):
        return (0, 0)
    return (files, raw)


def _sha256(path: Path) -> str:
    import hashlib

    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def selftest() -> int:
    import tempfile

    tmp = Path(tempfile.mkdtemp(prefix="pubstore-"))
    inc = tmp / "incoming" / "products-dahkg-1"
    pd = inc / "大港澳" / "澳门_2026_320期"
    pd.mkdir(parents=True)
    (pd / "posts.json").write_text('{"x":1}', encoding="utf-8")
    (pd / "users.json").write_text('{"y":2}', encoding="utf-8")
    # 造一个旧的平铺目录，验证会被清掉
    legacy = tmp / "store" / "data" / "dahkg" / "澳门_2026_320期"
    legacy.mkdir(parents=True)
    (legacy / "posts.json").write_text("old", encoding="utf-8")

    res = publish(tmp / "incoming", tmp / "store", log=print)
    ok = True

    def check(cond, msg):
        nonlocal ok
        print(("  ✅ " if cond else "  ❌ ") + msg)
        ok = ok and cond

    arc = tmp / "store" / "data" / "dahkg" / "澳门_2026_320期.tar.gz"
    man = json.loads((tmp / "store" / "manifest.json").read_text(encoding="utf-8"))
    print("\n自检：")
    check(res["ok"], "publish 成功")
    check(arc.is_file(), f"应生成 {arc.name}")
    check(not legacy.exists(), "旧平铺目录应被删除")
    check(man["sources"]["dahkg"]["count"] == 1, "manifest 记 1 期")
    entry = man["sources"]["dahkg"]["entries"]["澳门_2026_320期"]
    check(entry["sha256"] == res["published"][0]["sha256"], "manifest 里的 sha256 与实际一致")
    out = tmp / "restore" / "澳门_2026_320期"
    r = unpack(arc, out, entry["sha256"], 2)
    check(r["passed"] and (out / "posts.json").read_text(encoding="utf-8") == '{"x":1}', "解包可还原原内容")
    shutil.rmtree(tmp, ignore_errors=True)
    print("结论：" + ("自检通过 ✅" if ok else "自检失败 ❌"))
    return 0 if ok else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--incoming", help="下载下来的 products-* 目录")
    ap.add_argument("--store", help="私有数据仓检出目录")
    # ⚠ 2026-11-24：档位名（12:00/15:00/...），写进 manifest.completedSlots
    #   门控的自愈补跑靠它精确判断「该档跑过没」，不再用时间推导。
    ap.add_argument("--slot", default="", help="本次完成的档位名（如 12:00）")
    # ⚠ 2026-12-13：本轮各源 merge 的运行日志与审计（run-* artifact 的下载目录）。
    #   只用来读 audit_<源>_*.json 里的「源站持续不交付」张数，登记 pending_dark.json。
    ap.add_argument("--incoming-logs", default=None,
                    help="下载下来的 run-* 目录（读本轮合并审计用；不传则不登记也不销账）")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args(argv)
    if args.selftest:
        return selftest()
    if not args.incoming or not args.store:
        ap.error("需要 --incoming 与 --store")
    res = publish(
        Path(args.incoming), Path(args.store), slot=args.slot,
        incoming_logs=Path(args.incoming_logs) if args.incoming_logs else None,
    )
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

