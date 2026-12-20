"""123收集 · 云端采集调度入口（GitHub Actions 用）。

四种模式（文档阶段 1.1）：

    python -m cloud.runner --cleanup                      # Job 0：图片 2 天 + 产物 27 期轮转
    python -m cloud.runner --plan    --source dahkg       # Job 1：期号四重校验 + 独立扫描
    python -m cloud.runner --shard 3 --shards 10 --source dahkg   # Job 2~11：分片预热缓存
    python -m cloud.runner --merge   --source dahkg       # Job 12：合并分片后跑完整产物
    python -m cloud.runner --run     --source dahkg       # 一体化（单 job 生产模式）
    python -m cloud.runner --selftest                     # 单元自检（阶段 1 的验收用）

设计约束：
  * 采集本体**只调用现有 core 模块**（同参数、同入口），不重写算法
    —— 这是「云端产物与本地一模一样」的唯一保证；
  * 校验（五道防线）在本模块实现，不达标就把退出码置非 0，绝不让残缺数据进入产物目录；
  * 不改 core 源码（文档第九节第 5 条），平台差异全部由 `_compat` 垫片处理。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import traceback
from pathlib import Path

MODULE_OF = {"dahkg": "core.dahkg", "aocai": "core.forum", "tuku": "core.scraper"}
SOURCE_SUBDIR = {"dahkg": "大港澳", "aocai": "澳彩交流", "tuku": ""}


# ---------------------------------------------------------------------------
# 通用
# ---------------------------------------------------------------------------
def log(message: str) -> None:
    print(message, flush=True)


def _work_dir(explicit: str | None) -> Path:
    root = Path(explicit or os.environ.get("HUB_CLOUD_WORK") or "work").resolve()
    root.mkdir(parents=True, exist_ok=True)
    return root




def _resolve_state_dir(args, work: Path) -> Path:
    if getattr(args, "state", ""):
        return Path(args.state).resolve()
    return work / "state"


def _beijing_now_iso() -> str:
    """当前北京时间，带 +08:00 时区后缀。

    ⚠ 2026-11-28 根因修复：原来各处用 `_beijing_now_iso()`，
    GitHub runner 是 UTC，生成的时间没有时区标记 → 看起来像本地时间，差 8 小时。
    实测：03:38 写入的台账 updatedAt 显示 19:29（前一天的 19:29），
    排查时被误判成「19 小时前的旧数据」，浪费大量时间。
    统一改成带时区的北京时间，与 _pending.py 的写法一致。
    """
    from datetime import datetime, timedelta, timezone as _tz

    return datetime.now(_tz(timedelta(hours=8))).strftime("%Y-%m-%dT%H:%M:%S+08:00")


def _find_period_dir(work: Path, out_root: Path, source: str, period: int = 0) -> Path:
    """产物目录：out 下**真正含产物**的那一期目录。

    实测坑（2026-11-16 Gate1）：49图库除了 `澳门_2026_320期`，还会写一个
    `历史回采/49图库/2026-11-15_第320期` 的中间目录（只有 5 个文件），
    两个目录名解析出来的期号都是 320 —— 只按期号取最大会取错。
    判据：优先 posts.json 存在，其次文件数最多。

    ## period 参数（2026-11-18 阶段 0 修，失败模式 6）
    指定期号时必须**直接选那一期**，否则会出现：
        merge 采完 321 期，却拿 322 期的目录去校验
        → [防线4] 检查 1080 帖、错误 1080 个 → exit 30 → 整轮失败
    （实证：run 44139439359 smoke test）
    """
    sub = SOURCE_SUBDIR[source]
    base = out_root / sub if sub else out_root
    candidates = [p for p in base.glob("*期") if p.is_dir()]
    if not candidates:
        raise SystemExit(f"[错误] 产物目录不存在：{base}/*期")

    if period:
        from core import source as src_mod

        want = str(int(src_mod.display_period(period)))
        for p in candidates:
            if f"_{want}期" in p.name:
                log(f"[产物] 指定期号 {period} → 直接选中 {p.name}")
                return p
        log(
            f"[产物] ⚠ 指定期号 {period} 的目录不存在"
            f"（候选 {[p.name for p in candidates]}），退回自动选择"
        )

    candidates.sort(key=lambda p: (int("".join(c for c in p.name.split("_")[-1] if c.isdigit()) or 0)), reverse=True)
    with_posts = [p for p in candidates if (p / "posts.json").exists()]
    pool = with_posts or candidates
    pool.sort(key=lambda p: (len(list(p.glob("*"))), str(p)), reverse=True)
    chosen = pool[0]
    log(f"[产物] 候选期目录 {[p.name for p in candidates]} → 选中 {chosen.name}")
    return chosen


# ---------------------------------------------------------------------------
# 采集：只调用现有模块 CLI（与本地手工跑完全相同的入口）
# ---------------------------------------------------------------------------
def _patch_dahkg_multisort_union(log) -> list[tuple]:
    """给 `dahkg.scan_period` 打「多排序并集」补丁（只在云端进程内生效，不改 core）。

    ## 为什么必须这么做（2026-11-16 实测漏帖）
    模块的 `scan_period` 只用 `fetch_list_page`（内部把 `sortType` 写死成 3 = 按赞）。
    按赞排序的分页**不稳定**：翻页期间点赞数会变，帖子在页之间移动 → 低赞帖会整条被跳过。
    实测证据：期号 320 一共 1101 帖，模块只扫到 1100，漏掉
    `1534674`（createTime 11-16 01:02，远早于采集窗口；它现在在 **sortType=1 第 10 页**，
    而按赞序列里已经滑出被扫范围）。

    ## 补丁做了什么
    先用原生 `sort_type=3` 扫一轮，再把 `fetch_list_page` 临时换成 `sort_type=1`
    扫第二轮，按 tid 取并集。这样两个口径互为兜底 —— 正是文档防线1 第1道的要求。
    """
    from core import dahkg

    original_scan = dahkg.scan_period
    original_fetch = dahkg.fetch_list_page

    def _fetch_by_time(page: int, page_size: int = dahkg.PAGE_SIZE) -> list[dict]:
        data = dahkg._api_post(
            {
                "uri": dahkg.URI_LIST,
                "currentPage": int(page),
                "pageSize": int(page_size),
                "sortType": 1,          # 1 = 按时间（原生写死的是 3）
                "lastRefreshTime": 0,
            }
        )
        if not data.get("success"):
            return []
        return (data.get("data") or {}).get("list") or []

    def patched_scan_period(target_period: int, *args, **kwargs):
        say = kwargs.get("progress") or (lambda message: None)
        items_like, scan_like = original_scan(target_period, *args, **kwargs)
        dahkg.fetch_list_page = _fetch_by_time
        try:
            items_time, scan_time = original_scan(target_period, *args, **kwargs)
        finally:
            dahkg.fetch_list_page = original_fetch

        seen = {int(it.get("tid") or 0) for it in items_like}
        extra = [it for it in items_time if int(it.get("tid") or 0) not in seen]
        say(
            f"[多排序并集] sortType=3 得 {len(items_like)} 帖；"
            f"sortType=1 补 {len(extra)} 帖（并集 {len(items_like) + len(extra)}）"
        )
        scan = dict(scan_like)
        scan["multiSort"] = {
            "byLike": len(items_like),
            "byTime": len(items_time),
            "extraByTime": [int(it.get("tid") or 0) for it in extra][:50],
            "extraCount": len(extra),
        }
        return items_like + extra, scan

    dahkg.scan_period = patched_scan_period
    log("[merge/dahkg] 已给 scan_period 打「按赞 + 按时间」并集补丁（防按赞分页竞态漏帖）")
    return [(dahkg, "scan_period", original_scan)]


def _collect_argv(out_root: Path, args, period: int = 0) -> list[str]:
    """拼出模块 CLI 参数（subprocess 与进程内调用共用，避免两套参数走偏）。"""
    argv = ["--out", str(Path(out_root).resolve())]
    if period:
        argv += ["--period", str(period)]
    if args.workers:
        argv += ["--workers", str(args.workers)]
    if args.delay is not None:
        argv += ["--delay", str(args.delay)]
    if args.max_pages:
        argv += ["--max-pages", str(args.max_pages)]
    if args.limit:
        argv += ["--limit", str(args.limit)]
    if args.no_images:
        argv.append("--no-images")
    if args.no_ocr:
        argv.append("--no-ocr")
    if args.no_replies:
        argv.append("--no-replies")
    if args.ocr_limit:
        argv += ["--ocr-limit", str(args.ocr_limit)]
    return argv


def collect(module: str, out_root: Path, args, period: int = 0) -> tuple[int, float]:
    # **必须绝对路径**：core/dahkg.py::run_dahkg_report 里用
    # `(out_dir / "论坛原帖.html").as_uri()` 生成 postUrl，
    # 相对路径会抛 `ValueError: relative path can't be expressed as a file URI`
    # （2026-11-16 Gate2 实测：dahkg/aocai 因此退出码 1）。
    out_root = Path(out_root).resolve()
    cmd = [sys.executable, "-m", module] + _collect_argv(out_root, args, period)
    log(f"[采集] 执行：{' '.join(cmd)}")
    t0 = time.time()
    # 子进程必须能 import core：`_compat` 只改了当前进程的 sys.path，
    # `python -m core.xxx` 是**另一个进程**，得靠 PYTHONPATH 传下去。
    env = dict(os.environ)
    core_parent = str(Path(__file__).resolve().parent)
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = core_parent + (os.pathsep + existing if existing else "")
    log(f"[采集] PYTHONPATH={env['PYTHONPATH']}")
    proc = subprocess.run(cmd, cwd=str(Path.cwd()), check=False, env=env)
    elapsed = time.time() - t0
    log(f"[采集] 退出码={proc.returncode} 耗时={elapsed:.1f}s")
    return proc.returncode, elapsed


# ---------------------------------------------------------------------------
# 模式：--cleanup
# ---------------------------------------------------------------------------
def do_cleanup(args) -> int:
    from . import _cleanup, _guard

    work = _work_dir(args.work)
    out_root = Path(args.out or work / "out").resolve()
    log("=" * 70)
    log(f"[cleanup] 开始 {time.strftime('%Y-%m-%d %H:%M:%S')}  输出根={out_root}")
    log("=" * 70)

    image_roots = [p for p in out_root.rglob("images") if p.is_dir()]
    log(f"[cleanup] 发现图片目录 {len(image_roots)} 个（输出根={out_root}）")
    img_stats = _cleanup.cleanup_images(
        image_roots, keep_days=args.keep_days, dry_run=args.dry_run, log=log
    )

    if args.skip_periods:
        log("[cleanup] --skip-periods：跳过产物 27 期轮转（由 publish job 统一处理）")
        rot_stats = {"skipped": True}
    else:
        store_root = Path(args.store or work / "store")
        log_root = store_root / "data"
        rot_stats = _cleanup.rotate_periods(
            log_root, keep=args.keep_periods, dry_run=args.dry_run, log=log
        )

    report = {
        "ts": _beijing_now_iso(),
        "images": img_stats,
        "periods": rot_stats,
    }
    _guard.save_json(work / "audit" / f"cleanup_{time.strftime('%Y%m%d_%H%M%S')}.json", report)
    log("[cleanup] 完成")
    return 0


# ---------------------------------------------------------------------------
# 模式：--plan
# ---------------------------------------------------------------------------


def _load_image_cost(state_dir: Path, source: str) -> dict:
    """读上一轮 merge 落盘的「每帖总图数」（key 是 str(articleId)）。"""
    from . import _guard

    data = _guard.load_json(state_dir / f"imagecost_{source}.json", {})
    if not isinstance(data, dict):
        return {}
    cost = data.get("cost")
    return cost if isinstance(cost, dict) else {}


def _sha256_text(text: str) -> str:
    import hashlib

    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _post_content_hashes(detail: dict, replies: list[dict]) -> dict:
    """算一帖的**内容指纹**（2026-11-17 用户需求：识别"12点发的、20点被改"）。

    ## 为什么必须抓完整详情才算得准
    列表接口只给 `content` 的**前 100 字符摘要**，且**没有 updateTime**（改内容它不变）。
    实测 321 期：帖 1535722 列表 content 长 100、详情 content 长 283 ——
    改动发生在第 101 字符之后时，只比对列表快照完全检测不到。
    而 prepare 的 `_prefetch_post_costs` **本来就抓了完整详情和全部回复**，
    所以这四个 hash 是**零额外请求**。

    返回：titleHash / contentHash / imagesHash / repliesHash + 便于人看的长度与计数。
    """
    title = str((detail or {}).get("title") or "")
    content = str((detail or {}).get("content") or "")
    img_raw = str((detail or {}).get("img") or "")
    urls = [u.strip() for u in img_raw.split(",") if u.strip()]
    # 正文图：用户要求「URL 列表保持原顺序」，所以不排序（排序会让"换图但集合相同"漏判）
    images_hash = _sha256_text("\n".join(urls))

    # 回复：按 (createTime, commentId) 稳定排序后拼 content+senderId+createTime
    # + 每条回复的楼中楼（subList / secondLevelComments）内容
    def _reply_key(r: dict):
        return (str(r.get("createTime") or ""), str(r.get("commentId") or r.get("singaporeReplyId") or ""))

    parts: list[str] = []
    for r in sorted(replies or [], key=_reply_key):
        parts.append(
            "|".join(
                [
                    str(r.get("content") or ""),
                    str(r.get("senderId") or (r.get("user") or {}).get("id") or ""),
                    str(r.get("createTime") or ""),
                ]
            )
        )
        for sub in (r.get("subList") or r.get("secondLevelComments") or []):
            parts.append(
                "  sub:" + "|".join(
                    [
                        str(sub.get("content") or ""),
                        str(sub.get("senderId") or ""),
                        str(sub.get("createTime") or ""),
                    ]
                )
            )
    replies_text = "\n".join(parts)

    return {
        "titleHash": _sha256_text(title),
        "contentHash": _sha256_text(content),
        "imagesHash": images_hash,
        "repliesHash": _sha256_text(replies_text),
        "contentLen": len(content),
        "replyPoint": int((detail or {}).get("replyPoint") or 0),
        "imgTotal": int((detail or {}).get("imgTotal") or 0),
        "replyFetched": len(replies or []),
    }


def _diff_content_hashes(prev: dict, cur: dict) -> dict:
    """比对上一轮快照与本轮 hash，返回变化明细（用户第四节表格要求）。"""
    prev = prev or {}
    cur = cur or {}
    kinds: list[str] = []
    if prev.get("titleHash") != cur.get("titleHash"):
        kinds.append("title")
    if prev.get("contentHash") != cur.get("contentHash"):
        kinds.append("content")
    if prev.get("imagesHash") != cur.get("imagesHash"):
        kinds.append("images")
    if prev.get("repliesHash") != cur.get("repliesHash"):
        kinds.append("replies")
    return {
        "changed": kinds,
        "oldContentLen": prev.get("contentLen"),
        "newContentLen": cur.get("contentLen"),
        "oldReplyPoint": prev.get("replyPoint"),
        "newReplyPoint": cur.get("replyPoint"),
        "oldReplyFetched": prev.get("replyFetched"),
        "newReplyFetched": cur.get("replyFetched"),
    }


def _prefetch_post_costs(
    source: str,
    ids: list[int],
    log,
    workers: int = 16,
    delay: float = 0.02,
) -> dict:
    """**只抓详情 + 回复**（不下载图片、不 OCR），算出每帖的真实图数与 det 面积。

    ## 为什么必须在 prepare 阶段做（v6，2026-11-17 用户设计）
    v4 用「上一轮产物里的每帖图数」当权重，但**新期第一轮没有历史**，
    而第一轮恰恰是最慢的一轮（实测 34.2 分钟）。每天第一次跑就是第一轮，
    所以必须在分片之前就知道真实工作量。

    实测依据（run 43952322314，v3 面积均衡到 1.00 后）：
      #9  274 张 / 1.9 分 = 0.42 秒/张
      #6  613 张 / 8.9 分 = 0.87 秒/张
      #10 841 张 /16.5 分 = 1.18 秒/张
    不仅张数差 3.07 倍，**每张难度也差 2.8 倍** → 必须同时按面积（不是只按张数）均衡。

    只做网络请求：详情 1 次 + 回复分页 N 次；不触发图片下载与 OCR。
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    say = log or (lambda message: None)
    if not ids:
        return {}
    total = len(ids)
    done = 0
    out: dict[int, dict] = {}
    failed = 0

    def fetch_one(aid: int) -> tuple[int, dict | None]:
        try:
            urls: list[str] = []
            if source == "dahkg":
                from core import dahkg

                # ⚠ 2026-12-05：prefetch 走「轻量重试」（2 次 × 读超时 8s），
                #   不是采集用的「5 次 × 15s」。原因：今天 20:40 档实测
                #   `计划 dahkg` 10 分 28 秒、其中 prefetch 1240 帖占 252 秒，
                #   而同期 tuku 2011 帖只花 28 秒 → dahkg 源站尾部延迟。
                #   本机实测 P50=0.88s / P90=16.7s / P100=33.4s，
                #   20% 的慢帖吃掉 80% 时间；16 个 worker 被少数慢帖占满。
                #
                #   prefetch 只是**估算工作量**，抓不到有完整兜底
                #   （postCost → unionMeta.imgTotal → 历史均值 → 保守 8 张），
                #   不值得为单帖等 40 秒。轻量模式下单帖最坏 ~16s。
                #
                #   只包住这两个抓取调用；threading.local 隔离，
                #   采集/分片/merge/其他源的行为完全不变。
                with dahkg.light_retry_mode():
                    detail = dahkg.fetch_detail(aid)
                    urls += [u.strip() for u in str(detail.get("img") or "").split(",") if u.strip()]
                    reps = dahkg.fetch_all_replies(aid)
                body_count = len(urls)
                for rep in reps:
                    urls += [u.strip() for u in str(rep.get("img") or "").split(",") if u.strip()]
                    # #10（2026-11-18 修）：楼中楼 subList 里每条也有 img，必须统计，否则权重偏低
                    for sub in (rep.get("subList") or []):
                        urls += [
                            u.strip()
                            for u in str((sub or {}).get("img") or "").split(",")
                            if u.strip()
                        ]
                _body_urls = [u.strip() for u in str(detail.get("img") or "").split(",") if u.strip()]
                _reply_urls: list[str] = []
                for _r in reps:
                    _reply_urls += [u.strip() for u in str(_r.get("img") or "").split(",") if u.strip()]
                    for _sub in (_r.get("subList") or []):
                        _reply_urls += [
                            u.strip()
                            for u in str((_sub or {}).get("img") or "").split(",")
                            if u.strip()
                        ]
                # ⚠ 2026-12-03 根因修复（run 47081625927 / 18:00 档实测）：
                #   `[plan] ❌ 作者字段缺失：1/957 帖取不到作者（字段名应为 'senderId'）`
                #   → 整轮 957 帖作废。
                #   实测那帖（1556783）：fetch_detail 返回了 senderId='886468'，
                #   但本分支的 return dict **根本没提取 senderId** → prefetch 拿到了作者却丢了。
                #   （上一轮只给 aocai 加了，dahkg/tuku 漏了 —— 同一类坑。）
                _snd_dahkg = ""
                for _k in ("senderId", "userid", "userId", "nickname"):
                    _v = (detail or {}).get(_k)
                    if _v not in (None, "", "None", "null"):
                        _snd_dahkg = str(_v)
                        break
                return aid, {
                    "count": len(urls),
                    "detArea": sum(_det_input_area(u) for u in urls),
                    "bodyCount": body_count,
                    "replyCount": len(reps),
                    # 2026-11-21：真实图 URL（供 _item_image_weight 精确算成本）
                    "bodyUrls": _body_urls,
                    "replyUrls": _reply_urls,
                    "imgCount": len(_body_urls) + len(_reply_urls),
                    # 2026-12-03：作者（详情里有就取，供 plan 回填 union_meta）
                    "senderId": _snd_dahkg,
                    # 【内容指纹】零额外请求：详情和回复都已经抓在手里了（用户第四节）
                    **_post_content_hashes(detail, reps),
                }, ""
            if source == "aocai":
                from core import forum as forum_mod

                detail = forum_mod.fetch_thread_detail(aid, 0, include_replies=True, delay=0.0, max_pages=50)
                tiezi = (detail or {}).get("tiezi") or {}
                # ⚠ 2026-11-24 根因修复（run 45373762964 实测：aocai 分片「本片 711 图」
                #   实际处理 4874 张图，偏差 6.9 倍 → 分片容量估算严重偏低
                #   → 90% 预算用完只处理了部分批次 → 946 张图未下载 → 文字版生成失败）：
                #
                #   实测 `forum_mod.fetch_thread_detail()` 的真实返回结构：
                #     detail keys = ['allComments', 'huitie', 'replyPages', 'tiezi', 'truncated']
                #     → **没有 'replies' 字段**，回复在 'huitie' 里
                #     原代码 `(detail).get("replies")` → 恒为 [] → replyUrls 全空
                #
                #   tiezi 的图片字段实测：
                #     tiezi['imgs']   = '["https://.../1795437869005.jpg/midPic"]'   ← JSON 数组
                #     tiezi['img']    = ''     ← 原代码读这个，永远空
                #   回复行同理：huitie[i]['imgs'] 是 JSON 数组，没有 'img' 字段。
                #
                #   → 修复：读 'huitie' + 'imgs'，并解析 JSON 数组格式。
                reps = (detail or {}).get("huitie") or []

                def _urls_of(row: dict) -> list[str]:
                    """取一行的图片 URL（兼容 JSON 数组 / 逗号分隔 / 各种空值）。

                    ⚠ 2026-11-24 实测 aocai 的真实取值（必须全部排除）：
                        tiezi["imgs"]      = ''          ← 空串
                        tiezi["imgs"]      = '[]'        ← 空 JSON 数组
                        tiezi["imgs"]      = '["https://..."]'  ← 有图
                        huitie[i]["imgs"]  = 'None'      ← **字符串 "None"**（最常见）
                        huitie[i]["imgs"]  = None        ← Python None
                    漏掉字符串 "None" 会让 `"None".split(",")` → `["None"]`
                    → 每帖虚增 1 张图，且 URL 是垃圾值。
                    """
                    import json as _j

                    raw = (row or {}).get("imgs")
                    if raw is None:
                        raw = (row or {}).get("img")
                    if isinstance(raw, list):
                        return [str(x).strip() for x in raw if str(x).strip()]
                    text = str(raw or "").strip()
                    # 所有「看起来是空」的形态一律当无图
                    if text in {"", "None", "null", "[]", "{}", '""', "''"}:
                        return []
                    if text.startswith("["):
                        try:
                            arr = _j.loads(text)
                            if isinstance(arr, list):
                                return [
                                    str(x).strip() for x in arr
                                    if str(x).strip() and str(x).strip() not in {"None", "null"}
                                ]
                        except Exception:  # noqa: BLE001 - 非法 JSON 就退回逗号分隔
                            pass
                    return [
                        u.strip() for u in text.split(",")
                        if u.strip() and u.strip() not in {"None", "null"}
                    ]

                _body_urls = _urls_of(tiezi)
                urls += _body_urls
                body_count = len(_body_urls)
                _reply_urls: list[str] = []
                for _r in reps:
                    _ru = _urls_of(_r)
                    _reply_urls += _ru
                    urls += _ru
                    # #10 同类：楼中楼 subList 的图也要统计
                    for _sub in (_r.get("subList") or []):
                        _su = _urls_of(_sub)
                        _reply_urls += _su
                        urls += _su
                # ⚠ 2026-11-30：把详情里的作者标识一起带出去，
                #   供 plan 补齐「pending 台账并入帖」的 union_meta（原来只有列表行才有作者）
                _snd_aocai = ""
                for _k in ("userid", "userId", "senderId"):
                    _v = (tiezi or {}).get(_k)
                    if _v not in (None, "", 0, "0"):
                        _snd_aocai = str(_v)
                        break
                return aid, {
                    "count": len(urls),
                    "detArea": sum(_det_input_area(u) for u in urls),
                    "bodyCount": body_count,
                    "replyCount": len(reps),
                    "bodyUrls": _body_urls,
                    "replyUrls": _reply_urls,
                    "imgCount": len(_body_urls) + len(_reply_urls),
                    "senderId": _snd_aocai,
                    **_post_content_hashes(tiezi, reps),
                }, ""
            if source == "tuku":
                from core import scraper

                raw = scraper.api_get("/unite49/h5/article/detail", {"articleId": aid}, delay=0)
                # #9（2026-11-18 修）：pictureList 元素字段是 imageUrl/pictureUrl，**没有 url**，
                # 直接取 pic["url"] 会全部为 None → 权重恒为 1（假均衡）。改用 core 的同一函数。
                #
                # ⚠ 2026-11-24 根因修复（run 45382356685 实测：tuku#0 分片
                #   「本片 957 图」但实际 OCR 处理了 **1126 张**，8 批全跑完后
                #   1240s 时第 8 批超时 → SIGTERM → work/out 无产物 → 空包
                #   → merge 只收到 shard1 的 878 帖 → 缺 868 帖 → 整轮失败）：
                #
                #   根因：`core/scraper.py::process_detail` 的 `images` 由**三个来源**合并：
                #     ① raw.pictureList            （source="detail.picture"）
                #     ② item.pictureList           （source="list.pictureList"）
                #     ③ description HTML 内嵌 <img>（source="description.html"）  ← 最多！
                #   而这里只算 ①，漏了 ② ③
                #   → postCost.count 严重偏低（实测 1394 帖里 1267 帖 count=0）
                #   → 分片容量估算偏低 → 预算内跑不完 → SIGTERM → 产物空。
                #
                #   修复：与 process_detail 完全同口径（三来源合并去重）。
                _imgs = scraper.images_from_picture_list((raw or {}).get("pictureList") or [])
                _body_urls = [str(im.get("url") or "") for im in _imgs if im.get("url")]
                # ③ description HTML 内嵌图（process_detail 的 html_to_text 分支）
                try:
                    import re as _re

                    _html_src = str(
                        (raw or {}).get("description")
                        or (raw or {}).get("content")
                        or (raw or {}).get("zhaiyao")
                        or ""
                    )
                    _inline = _re.findall(
                        r"<img[^>]+src=[\"']([^\"']+)[\"']", _html_src, flags=_re.I
                    )
                    for _u in _inline:
                        _u = _u.strip()
                        if _u and _u not in _body_urls:
                            _body_urls.append(_u)
                except Exception:  # noqa: BLE001 - 解析失败就用 pictureList 的值
                    pass
                urls += _body_urls
                # ⚠ 2026-11-24 根因修复（run 45382356685 实测）：tuku 的图片 79%
                #   在**回复图和评论图**里（产物实测：正文 225 / 回复 434 / 评论 438），
                #   而原代码写死 `replyCount=0, replyUrls=[]` → 完全没算 →
                #   postCost 严重偏低 → 分片容量估算偏低 → 预算内跑不完 → SIGTERM
                #   → work/out 无产物 → 空包 → merge 缺 868 帖。
                #
                #   现在：从详情接口读回复数和楼中楼图（不额外发请求，raw 里已有）。
                _reps_raw = (
                    (raw or {}).get("replyList")
                    or (raw or {}).get("replys")
                    or (raw or {}).get("replies")
                    or []
                )
                _reply_urls: list[str] = []
                try:
                    for _r in (_reps_raw if isinstance(_reps_raw, list) else []):
                        for _key in ("img", "imgs", "pictureList"):
                            _v = (_r or {}).get(_key)
                            if not _v:
                                continue
                            _txt = str(_v).strip()
                            if _txt in {"", "None", "null", "[]", "{}"}:
                                continue
                            if _txt.startswith("["):
                                try:
                                    _arr = json.loads(_txt)
                                except Exception:  # noqa: BLE001
                                    _arr = None
                                if isinstance(_arr, list):
                                    for _x in _arr:
                                        _s = str(_x).strip()
                                        if _s and _s not in {"None", "null"}:
                                            _reply_urls.append(_s)
                                    continue
                            for _u in _txt.split(","):
                                _u = _u.strip()
                                if _u and _u not in {"None", "null"}:
                                    _reply_urls.append(_u)
                except Exception:  # noqa: BLE001 - 解析失败就用上面的正文统计
                    pass
                # 回复数：用于估算「详情+回复分页」的网络成本
                _reply_n = max(
                    len(_reps_raw) if isinstance(_reps_raw, list) else 0,
                    int((raw or {}).get("replyPoint") or 0),
                )
                urls += _reply_urls
                # ⚠ 2026-12-03 根因修复：tuku 分支同样没提取作者（与 dahkg 同类坑）。
                #   tuku 的作者可能在 raw 或详情里，按 SOURCE_USER_KEYS["tuku"] 的顺序取。
                # tuku 分支只有 raw（无 detail 变量），所以只从 raw 取。
                _snd_tuku = ""
                for _k in ("userid", "userId", "senderId", "username", "nickname"):
                    _v = (raw or {}).get(_k) if isinstance(raw, dict) else None
                    if _v not in (None, "", "None", "null"):
                        _snd_tuku = str(_v)
                        break
                return aid, {
                    "count": len(urls),
                    "detArea": sum(_det_input_area(u) for u in urls),
                    "bodyCount": len(_body_urls),
                    "replyCount": _reply_n,
                    "bodyUrls": _body_urls,
                    "replyUrls": _reply_urls,
                    "imgCount": len(_body_urls) + len(_reply_urls),
                    "senderId": _snd_tuku,
                    **_post_content_hashes(raw or {}, []),
                }, ""
        except Exception as exc:  # noqa: BLE001 - 预抓失败不算致命，后面有兜底
            # ⚠ 2026-11-30 根因修复：原来 `return aid, None` 把失败原因完全丢弃，
            #   导致 plan 只能看到「失败 2 个」，无法判断是「网络抖动」还是
            #   「源站已删帖」→ 后续把已删帖当成「作者字段缺失」硬失败整轮。
            #   现在把异常类型/消息带出去，供上层分类。
            return aid, None, f"{type(exc).__name__}: {str(exc)[:120]}"
        return aid, None, "详情为空"

    say(f"[prefetch] 开始预抓详情+回复：{total} 帖，并发 {workers}")
    #: 失败帖 → 失败原因（供上层区分「已删帖」与「网络抖动」）
    failed_reasons: dict[int, str] = {}
    #: 成功帖 → 详情里的作者标识（用于补齐 pending 帖的 union_meta）
    sender_from_detail: dict[int, str] = {}
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = {pool.submit(fetch_one, aid): aid for aid in ids}
        for fut in as_completed(futures):
            try:
                aid, info, reason = fut.result()
            except Exception as exc:  # noqa: BLE001 - 线程内异常兜底
                aid = futures[fut]
                info, reason = None, f"Future异常: {type(exc).__name__}"
            done += 1
            if info:
                out[aid] = info
                _snd = str(info.get("senderId") or "")
                if _snd:
                    sender_from_detail[aid] = _snd
            else:
                failed += 1
                failed_reasons[aid] = reason or "未知"
            if done % 100 == 0 or done == total:
                say(f"[prefetch] 进度 {done}/{total}，成功 {len(out)}，失败 {failed}")
            if delay:
                time.sleep(0)

    total_count = sum(v["count"] for v in out.values())
    total_area = sum(v["detArea"] for v in out.values())
    say(
        f"[prefetch] 完成：{len(out)}/{total} 帖成功（失败 {failed}）；"
        f"总图 {total_count} 张，总 det 面积 {total_area/1e8:.2f} 亿像素"
    )
    # ⚠ 2026-11-30：失败帖按原因归类输出，让日志能直接看出「源站已删」还是「网络问题」
    if failed_reasons:
        _deleted_like = [
            a for a, r in failed_reasons.items()
            if "JSON" in r or "不可用" in r or "详情为空" in r
        ]
        if _deleted_like:
            say(
                f"[prefetch] ⚠ {len(_deleted_like)} 帖详情接口返回非 JSON（源站可能已删除/隐藏）："
                f"{sorted(_deleted_like)[:8]}"
            )
        _other = [a for a in failed_reasons if a not in set(_deleted_like)]
        if _other:
            say(f"[prefetch] ⚠ {len(_other)} 帖因其它原因失败：{sorted(_other)[:8]}")
    if out and failed / max(1, total) > 0.2:
        say(f"[prefetch] ⚠ 失败率 {failed/total*100:.0f}% 过高，本轮分片权重退回原模型")
        # 即使退回权重模型，也要把失败原因和作者补全信息带出去
        return {"__failed__": failed_reasons, "__senders__": sender_from_detail}
    if failed_reasons or sender_from_detail:
        out["__failed__"] = failed_reasons      # type: ignore[assignment]
        out["__senders__"] = sender_from_detail  # type: ignore[assignment]
    return out


def do_plan(args) -> int:
    from . import _guard, _period, _reconcile

    work = _work_dir(args.work)
    source = args.source
    log("=" * 70)
    log(f"[plan] source={source}  {time.strftime('%Y-%m-%d %H:%M:%S')}")
    log("=" * 70)

    state = _guard.load_json(_resolve_state_dir(args, work) / f"periods_{source}.json", {})
    last_period = int(state.get("lastPeriod") or 0)
    learned_offset = int(state.get("learnedOffset") or 0)

    # ---- 期号：指定则覆盖，否则三源各用自己的探测方式（见 _period.detect_period 注释）----
    period_override = int(getattr(args, "period", 0) or 0)
    if period_override:
        log(f"[plan] 指定期号 {period_override}，跳过自动探测")
        period = period_override
        display = int(_period.normalize_period(period))
        caliber = "short" if period < 1_000_000 else "full"
        evidence = {"override": True, "requested": period_override, "note": "用户指定期号，跳过四重校验"}
    else:
        # 阶段1 接线（2026-11-18）：期号判定改用「第 1 页唯一性 + 台账锁定」，
        # 替代原来的 detect_period。台账 = state/current_period_<源>.json（随数据仓提交）。
        ledger_path = _resolve_state_dir(args, work) / f"current_period_{source}.json"
        # 档位锁定（_period.lock_policy）：当天最后一档、21:30 之后、档位属于更早一天的运行，
        #   采档位所属日历日的那一期，不换期（其余时刻照常按源站当前期号走）
        slot = str(getattr(args, "slot", "") or "")
        policy = _period.lock_policy(slot)
        lock_ledger = (policy == "keep_ledger")
        if slot:
            log(f"[plan] 档位={slot} 策略={policy}" + ("（本轮锁定台账期号）" if lock_ledger else ""))
        info = _period.detect_period_safe(source, ledger_path, log=log, lock_ledger=lock_ledger, slot=slot)
        period = int(info["period"])
        display = int(info["display"])
        evidence = info["evidence"]
        caliber = info.get("caliber", "short")
        log(
            f"[plan] 期号判定：{evidence.get('reason', '?')}"
            f"（第1页 {evidence.get('firstPage')} / 台账 {evidence.get('ledger')}）"
        )
        # 台账写回（只在自动判定时写；用户指定期号不污染台账）
        try:
            _guard.save_json(
                ledger_path,
                {
                    "period": period,
                    "displayPeriod": display,
                    "caliber": caliber,
                    "source": source,
                    "updatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "evidence": {
                        "firstPagePeriods": evidence.get("firstPage"),
                        "reason": evidence.get("reason"),
                    },
                },
            )
            log(f"[plan] 台账已写：{ledger_path.name}（period={period} / 展示 {display} 期）")
        except Exception as exc:  # noqa: BLE001 - 台账写失败不该阻断本轮，但必须明说
            log(f"[plan] ⚠ 台账写入失败（不影响本轮）：{type(exc).__name__}: {exc}")

    scan = {}
    if source == "dahkg":
        scan = _reconcile.independent_scan_dahkg(display, max_pages=args.max_pages, log=log)
        if not scan["agree"]:
            log(
                f"[plan] 警告：两种排序的帖子集合不一致 —— "
                f"按时间 {scan['countByTime']} 帖 / 按赞 {scan['countByLike']} 帖"
            )
    else:
        scan = _reconcile.independent_scan(source, display, max_pages=args.max_pages, log=log)

    # ⚠ 2026-12-15 根因修复（漏帖隐患）：独立扫描有页失败时清单是残缺的，
    #   但原来直接拿它当计划与「plan 后新发」的基线。分片只采计划里的帖 →
    #   漏掉的整页永远采不到；而合并阶段重扫恢复出这些帖时，
    #   `reconcile_posts` 按 `plan_ids` 判断「计划里没有 = plan 之后新发」→
    #   静默归为 newAfterPlan 并放行（`cloud/_reconcile.py` 的 missing 分类）。
    #   实测今天 18 次计划都没触发，但逻辑漏洞是确凿的：一次源站 502 就会让整页帖
    #   从本期包里消失且五道防线全绿。
    #   修法：扫描不完整就判计划失败（非零退出 → Job14 自动补跑），
    #   绝不把残缺清单下发给分片。只增加失败、不改变正常路径。
    _scan_errors = int(scan.get("pageErrorCount") or 0)
    if not scan.get("complete", True) or _scan_errors:
        _errs = scan.get("pageErrors") or []
        raise SystemExit(
            f"[plan] ❌ 独立扫描不完整（{_scan_errors} 页取页失败），拒绝用残缺清单做计划："
            f"{_errs[:3]}（源站偶发失败，本轮判失败等待补跑）"
        )
    log(f"[plan] 独立扫描完整：{scan.get('countUnion', 0)} 帖 / 0 页取页失败")

    plan = {
        "source": source,
        "module": MODULE_OF[source],
        "period": period,               # 传给该源模块的值（dahkg=短期号，aocai/tuku=整期号）
        "periodDisplay": display,       # 目录/报告用的短期号
        "periodCaliber": caliber,
        # 产物目录名 `澳门_<年>_<期>期` 里的年份：workflow 建目录必须用它，不能写死 2026（2026-12-13）
        "periodYear": _period.plan_period_year(period),
        "createdAt": _beijing_now_iso(),
        "periodEvidence": evidence,
        "scan": {k: v for k, v in scan.items() if k != "unionMeta"},
        "counts": {
            "expectedPosts": scan.get("countUnion", 0),
            "byTime": scan.get("countByTime", 0),
            "byLike": scan.get("countByLike", 0),
        },
    }

    # ---- 分片均衡计划（v6：prepare 预抓详情+回复，按真实 det 面积 LPT 分组）----
    # 权重优先级：
    #   ① prepare 阶段预抓详情+回复算出的「每帖 det 输入面积」（最准，新期第一轮也有效）
    #   ② 上一轮 merge 实测的「每帖总图数」（若没预抓）
    #   ③ det 输入像素面积 + 回复图估计（兜底）
    shard_n = _shard_count_for(source)
    union_ids = [int(x) for x in (scan.get("unionIds") or [])]
    union_meta = scan.get("unionMeta") or {}
    state_dir = _resolve_state_dir(args, work)

    # ⚠ 2026-11-26 根因修复（跨档闭环断开）：
    #
    #   分片因时间预算截断时，会把剩余帖子 id 写进
    #   `work/unfinished/unfinished_<源>_<片>.json`。这个文件只随当前 run 的
    #   artifact 到 merge，**run 一结束就没了**。
    #
    #   后果：merge 只能补抓「列表行」（无正文/无图片/无 OCR → 空壳帖），
    #        下一档 plan 完全不知道这些帖没做完 → 帖子永久残缺。
    #        用户要求的「依次类推到第 5 档、识别过的不重来、数据不遗漏」
    #        在这条链上是断的。
    #
    #   修法：引入跨档待办台账 `state/pending_<源>.json`（cloud/_pending.py）：
    #     · merge 结束时把「本档未完成」写进台账
    #     · 本档 plan 开跑前读回来，**强制并入 union_ids** 一起处理
    #     · 处理完由 merge 从台账里删掉；连续 3 档做不完 → 标 stuck 并如实上报
    #
    #   注意：并入的是「本期」的待办。换期后台账自动作废（新期是新帖）。
    #
    #   ⚠ 2026-12-12：上面「merge 结束时把本档未完成写进台账」已取消 —— 用户规则：
    #     不能把没完成的任务交给别的。merge 现在不往台账新增任何条目；下面保留读取
    #     只为兼容旧数据（并入的帖本来就在本轮全量扫描清单里）。
    _pending_ids: list[int] = []
    _pending_stuck: list[int] = []
    try:
        from . import _pending as _pend

        _cur_period = int(plan.get("period") or 0)
        _pending_ids = _pend.pending_ids(state_dir, source, _cur_period)
        _pending_stuck = _pend.stuck_ids(state_dir, source, _cur_period)
    except Exception as exc:  # noqa: BLE001 - 台账坏了不能拖垮 plan
        log(f"[plan] ⚠ 读待补台账失败（忽略）：{type(exc).__name__}: {exc}")

    if _pending_ids:
        _before = len(union_ids)
        _extra = [a for a in _pending_ids if a not in set(union_ids)]
        if _extra:
            union_ids = list(union_ids) + list(_extra)
            log(
                f"[plan] ⚠ 上档遗留 {len(_pending_ids)} 帖待补"
                f"（其中 {len(_extra)} 帖不在本轮扫描清单里）→ 已并入本档强制处理"
            )
        else:
            log(f"[plan] ⚠ 上档遗留 {len(_pending_ids)} 帖待补 → 已在本轮扫描清单里，本轮处理")
        # ⚠ 2026-11-30 根因修复（**这是今天 4 档全失败的真根因**）：
        #   台账只存 {tid: {reason, tries, firstSeen}}，**不含作者**；
        #   而上面并入时只把 ID 加进 union_ids，没往 union_meta 补条目。
        #   于是 L970 的 `union_meta.get(aid).get("senderId")` 对这些帖恒为 ""，
        #   触发 L974「作者字段缺失」→ raise SystemExit → 整轮 1028 帖全废。
        #   实测证据（run 46420820254 / 20:40 档 aocai）：
        #     独立扫描 1026 帖 → prefetch 处理 1028 帖（多 2 个来自台账）
        #     → 报「作者字段缺失：2/1028，样本 [3240751, 3240970]」
        #     → 而这两个 tid 在源站已删（详情接口返回非 JSON，重试 3 次全失败）。
        #   修法：为台账并入的帖**建立占位条目**，稍后由 prefetch 的作者补全。
        for _aid in union_ids:
            union_meta.setdefault(str(_aid), {})
    if _pending_stuck:
        log(
            f"[plan] ⚠ {len(_pending_stuck)} 帖已连续 3 档未完成 → "
            f"标记 stuck（不再无限重试，但保留在台账里如实上报）：{_pending_stuck[:8]}"
        )

    prefetched: dict = {}
    # ⚠ 2026-11-25 根因修复（run 45564254644 实测：aocai 单分片跑不完）：
    #   原条件 `shard_n > 1` 把**单分片源**排除在预抓之外 →
    #   aocai 的 SHARD_MAP 是 `aocai:1` → 永远不预抓 → 只能走 `det-area-estimated`
    #   （按 det 像素面积估）→ 实测估算严重偏低：
    #       plan 算「每片预计 OCR 9.2 分钟」
    #       分片实跑 854 秒 = 14.2 分钟（偏低 52%）
    #   → 时间预算到点 → 13 批 2215 张图标 not_processed →
    #   merge 防线2 判「能下到却没下 535 张」→ 整轮失败、publish skipped。
    #
    #   这是死循环：1 片 → 不预抓 → 估算偏低 → 判 1 片 → 还是跑不完。
    #
    #   修法：**单分片也要预抓**（预抓本来就抓完整详情+回复，是零额外请求），
    #   拿到真实权重后才能正确判断「是否需要扩容」。
    if union_ids and not getattr(args, "no_prefetch", False):
        # ⚠ 2026-12-08 根因修复（时间预算：用户要求整轮 ≤30 分钟）
        #   原来 plan 的 prefetch 抓了**全部帖的详情+回复**（341 期 1256 帖 / 7.8 分钟），
        #   但从不调 `set_cache_dir` → 抓完就丢，分片马上又全量重抓一遍。
        #   两处重复，白烧 7.8 分钟 + 分片前置 3.6 分钟。
        #
        #   现在：plan 把 prefetch 结果写进 `work/plan-cache/dahkg_threads.json`，
        #   随 plan artifact 一起传给分片；分片 `set_cache_dir` 指过去即可复用。
        #   缓存 key 是帖子 id + TTL 2h，同一轮内必然命中，不会拿到过期内容。
        _plan_cache_dir = None
        if source == "dahkg":
            try:
                from core import dahkg as _dk

                _plan_cache_dir = work / "plan-cache"
                _plan_cache_dir.mkdir(parents=True, exist_ok=True)
                _dk.set_cache_dir(_plan_cache_dir)
                log(f"[prefetch] 详情/回复缓存目录：{_plan_cache_dir}（随 plan artifact 传给分片复用）")
            except Exception as _exc:  # noqa: BLE001 - 缓存只是省时，失败不影响正确性
                log(f"[prefetch] ⚠ 启用缓存失败（不影响正确性，仅重复抓取）：{type(_exc).__name__}: {_exc}")
                _plan_cache_dir = None
        try:
            prefetched = _prefetch_post_costs(
                # ⚠ 2026-12-08（整轮 ≤30 分钟）：prefetch 并发从 16 提到 32。
                #   341 期实测 1256 帖 / 16 并发 / 7.8 分钟（6.4 帖/秒）。
                #   这份缓存现在会传给分片复用（见下方 set_cache_dir），
                #   所以它不再是纯开销，但仍然是流水线上最长的一段固定等待 ——
                #   提到 32 并发后约 4 分钟，且源站限流由 _api_post 内置重试兜底。
                source, union_ids, log, workers=max(16, int(getattr(args, "workers", 0) or 4) * 8)
            )
        except Exception as exc:  # noqa: BLE001 - 预抓炸了不能拖垮 plan
            log(f"[prefetch] 异常，本轮退回原权重模型：{type(exc).__name__}: {exc}")
            prefetched = {}
        finally:
            # 落盘：分片拿到这份缓存后，详情/回复阶段几乎全部命中
            if _plan_cache_dir is not None:
                try:
                    from core import dahkg as _dk2

                    wrote = _dk2.flush_thread_cache()
                    log(f"[prefetch] 缓存落盘：{'已写入' if wrote else '无需写入'} {_plan_cache_dir}")
                    _dk2.set_cache_dir(None)
                except Exception as _exc:  # noqa: BLE001
                    log(f"[prefetch] ⚠ 缓存落盘失败（不影响正确性）：{type(_exc).__name__}: {_exc}")
        # ⚠ 2026-11-30 根因修复：把 prefetch 带出来的「失败原因」和「详情里的作者」
        #   取出来，别混进 postCost 统计（它们是 dict，不是帖子数据）。
        _pf_failed: dict = {}
        _pf_senders: dict = {}
        if isinstance(prefetched, dict):
            _pf_failed = prefetched.pop("__failed__", {}) or {}
            _pf_senders = prefetched.pop("__senders__", {}) or {}
        # ⚠ 2026-11-30 根因修复（**今天 4 档全失败的真根因，第 2 半**）：
        #   「台账并入帖」在 union_meta 里没有条目 → senderId 恒空 → 硬失败整轮。
        #   现在用 prefetch 从详情里取到的作者补进去。
        if _pf_senders:
            _filled = 0
            for _aid, _snd in _pf_senders.items():
                if not _snd:
                    continue
                _row = union_meta.setdefault(str(_aid), {})
                if not (_row or {}).get("senderId"):
                    _row["senderId"] = str(_snd)
                    _filled += 1
            if _filled:
                log(f"[plan] 已用详情补全 {_filled} 帖的作者（台账并入帖/列表缺作者）")
        if _pf_failed:
            plan["prefetchFailed"] = {str(k): str(v) for k, v in _pf_failed.items()}
        if prefetched:
            plan["postCost"] = {
                str(aid): {"count": int(v.get("count") or 0), "detArea": int(v.get("detArea") or 0)}
                for aid, v in prefetched.items()
            }
            # ---- 内容变更识别（用户第四节）：与上一轮快照比对 ----
            hash_fields = ("titleHash", "contentHash", "imagesHash", "repliesHash",
                           "contentLen", "replyPoint", "imgTotal", "replyFetched")
            plan["postHashes"] = {
                str(aid): {k: v.get(k) for k in hash_fields}
                for aid, v in prefetched.items()
            }
            # 阶段2：快照按期分文件（hashsnapshot_<源>_<期>.json），旧的无期号文件只在缺新文件时兜底读一次
            # ⚠ 2026-12-13：文件名里的期号用整期号（_period.state_period_key）。短期号每年重复，
            #   只带短期号的话明年同一期号会读到今年的旧快照。
            _skey = _period.state_period_key(period)
            snap_new = state_dir / f"hashsnapshot_{source}_{_skey}.json"
            snap_old = state_dir / f"hashsnapshot_{source}.json"
            prev = _guard.load_json(snap_new, {}) or (_guard.load_json(snap_old, {}) if snap_old.exists() else {})
            prev_map = (prev or {}).get("hashes") or {}
            prev_period = int((prev or {}).get("period") or 0)
            changed: list[dict] = []
            new_posts = 0
            if prev_map and prev_period in (0, period, display):
                for aid, cur in plan["postHashes"].items():
                    old = prev_map.get(str(aid))
                    if not old:
                        new_posts += 1
                        continue
                    diff = _diff_content_hashes(old, cur)
                    if diff["changed"]:
                        changed.append({"articleId": int(aid), **diff})
            plan["contentChanged"] = changed
            plan["contentChangedCount"] = len(changed)
            _guard.save_json(
                work / "audit" / f"content_changed_{source}.json",
                {
                    "source": source,
                    "period": period,
                    "detectedAt": _beijing_now_iso(),
                    "count": len(changed),
                    "newPosts": new_posts,
                    "comparedAgainst": f"hashsnapshot_{source}_{_skey}.json@prevPeriod={prev_period}",
                    "changes": changed,
                },
            )
            if changed:
                kinds = {}
                for c in changed:
                    for k in c["changed"]:
                        kinds[k] = kinds.get(k, 0) + 1
                log(
                    f"[plan] 内容变更识别：{len(changed)} 帖发生变化（新帖 {new_posts}）"
                    f"；按类型 {kinds}；明细见 work/audit/content_changed_{source}.json"
                )
                for c in changed[:5]:
                    log(
                        f"[plan]   帖 {c['articleId']} 变化={c['changed']} "
                        f"正文长度 {c['oldContentLen']}→{c['newContentLen']} "
                        f"回复 {c['oldReplyPoint']}→{c['newReplyPoint']}"
                    )
            else:
                log(f"[plan] 内容变更识别：本轮无内容变化（比对 {len(prev_map)} 帖快照，新帖 {new_posts}）")

    hist_cost = _load_image_cost(state_dir, source)
    hist_period = int((hist_cost.get("_period") or 0)) if isinstance(hist_cost, dict) else 0
    use_hist = bool(hist_cost) and (hist_period in (0, period, display))
    # 再均衡用的缓存命中率：只有预抓分支能估出来（见下）；取不到就按 0（函数里有保守下限）
    _level_hit = 0.0

    # ⚠ 2026-11-24 根因修复（run 45229710099 实测：tuku 1 片时 merge 缺 3 帖）
    #   原条件 `shard_n > 1` → 1 片时不生成 shardPlan
    #   → 分片 job 的 planned_ids = None（日志「模式=?」）
    #   → _patch_shard 退回 `id % 1 == 0` 全收，但**只是过滤，不改变抓取逻辑**
    #   → 模块原生流程只用单一排序 → 抓到 935 帖
    #   而 plan 的「多排序并集」是 938 帖 → merge 断言缺 3 帖 → 失败
    #
    #   现在：shard_n >= 1 都生成 shardPlan，1 片时 groups = {0: 全部 union_ids}
    #   → 分片能拿到明确的 planned_ids，_patch_shard 走 plan 均衡分组路径，
    #     与 merge 的 groups 并集完全一致。
    if shard_n >= 1 and union_ids:
        if prefetched:
            # ⚠ 2026-11-21 根因修复（消除 2.25-2.55 倍失衡）：
            #   原来用 `detArea`（图片面积和）当权重，漏了「详情/回复的网络成本」
            #   和「图片下载成本」→ 图少但回复多的帖子被严重低估 → 分到太多。
            #   现在把 prefetch 的真实数据（bodyUrls/replyUrls/replyCount/imgCount）
            #   喂进 _item_image_weight，权重 = OCR + 网络 + 下载 全成本。
            #
            # ⚠ 2026-11-24 根因修复（run 45307211275 实测：18 片命中率 25%~68% 差异巨大）：
            #   `_item_image_weight` 对每张图**一律按 1.0 秒**计（假设 100% miss），
            #   但实测命中率 68% 的分片实际耗时只有 25% 分片的一半。
            #   → 权重相同、实际耗时差 2 倍 → 高 miss 的分片 SIGTERM（分片 #3 21.1 分 > 16 分预算）。
            #
            #   修法：按**本机已有 OCR 缓存池**估算「平均命中率」，给 OCR 成本打折：
            #     hit_rate ≈ min(0.95, 缓存池条数 / 本轮全量图数)
            #     OCR 成本 = 图数 × (hit_rate × HIT_COST + (1-hit_rate) × MISS_COST)
            #   这是 plan 阶段唯一能拿到的真实信息（不需要下载图片算 sha）。
            _pool_size = 0
            try:
                from . import budget as _budget

                _cd = _find_ocr_cache_dir(work, out_root)
                _pool_size = int(_budget.count_cached_ocr_unique(
                    [_cd, work / "ocr-cache"] if _cd else [work / "ocr-cache"]
                ))
            except Exception:  # noqa: BLE001 - 拿不到池大小就退回 100% miss
                _pool_size = 0
            _total_imgs_all = sum(
                max(0, int((prefetched.get(a) or {}).get("imgCount") or 0))
                for a in union_ids
            )
            _est_hit = 0.0
            if _pool_size > 0 and _total_imgs_all > 0:
                _est_hit = min(0.95, _pool_size / float(_total_imgs_all))
            # ⚠ 2026-12-10 根因修复（容量误判导致 15:00/18:00 两档失败）：
            #   `_pool_size` 靠 `_find_ocr_cache_dir` 数本机缓存池，但 **prepare job
            #   只恢复 state，不恢复 OCR 缓存**（实测日志恒写「缓存池 0 条」），
            #   所以 `_est_hit` 恒为 0 → 每张图按 100% 新识别算成本。
            #
            #   实测后果（run 48248244577，15:00 档）：
            #     [plan] 权重按缓存命中率打折：缓存池 0 条 / 全量 7284 图 → 估算命中率 0%
            #     [plan] 片数够用：全片预估 460.5 分钟 ÷ 14 片 = 每片 32.9 分钟（预算 22.5 分钟）
            #   每片 32.9 > 预算 22.5，plan 明知装不下却报「片数够用」（因为片数被
            #   SHARD_MAP cap 到 14，加不上去）→ 分片截断：
            #     「1 批因时间预算不足未处理，已把 582 张图标为 not_processed」
            #     859 张图状态 `<empty>`、430 张无缓存、fullText 还原 6240/6670
            #   18:00 档两个分片直接 SIGTERM。
            #
            #   而同一份数据在 20:40 档（run 48303982217）跑完了：
            #     1306 帖 / 16842 图 / 分片最慢 11.4 分 / 整轮 36.1 分 success
            #   差别只在缓存命中率 —— 20:40 是第五档，缓存已积累。
            #
            #   修法：池子数不到时，退回**上一轮 merge 落盘的实测命中率**
            #   （hitrate_<源>.json，2026-12-09 已修成真实值），
            #   而不是直接当 0%。实测命中率才是可信依据。
            _hit_source = "缓存池"
            if _est_hit <= 0.0:
                _hr_path = _resolve_state_dir(args, work) / f"hitrate_{source}.json"
                try:
                    _hr = _guard.load_json(_hr_path, {})
                    if isinstance(_hr, dict) and _hr.get("hitRate") is not None:
                        _est_hit = max(0.0, min(0.95, float(_hr["hitRate"])))
                        _hit_source = f"上轮实测命中率（{_hr_path.name}）"
                    else:
                        # ⚠ 2026-12-10：读不到必须明说，不能静默当 0%。
                        #   静默 0% 会让 plan 按「100% 新识别」估算 → 容量虚高 →
                        #   分片截断（实测 15:00 档 582 张图 not_processed）。
                        _hit_source = (
                            f"⚠ 无实测命中率（{_hr_path} 不存在或无 hitRate 字段）"
                            f" → 按 0% 保守估算，容量会被高估"
                        )
                except Exception as _exc:  # noqa: BLE001 - 读不到就保持 0（保守）
                    _hit_source = f"⚠ 读实测命中率失败（{type(_exc).__name__}）→ 按 0% 保守估算"
            _HIT_COST = 0.05          # 命中缓存的单图成本（实测 ~0.05s）
            _MISS_COST = 1.0          # 未命中的单图成本
            # ⚠ 2026-12-11 根因修复（19:50 / 20:40 两档大量截断）：
            #   plan 已经读到了实测命中率，但**只用来算权重**，没传给分片。
            #   而分片侧的 `_hr_measured` 靠读 `state/hitrate_<源>.json` ——
            #   分片 job **不检出数据仓**（只 `path: repo` 检代码仓），
            #   那个文件根本不存在 → 回退到 `HIT_RATE_HISTORY = 0.35` 常量。
            #
            #   实测后果（run 48784529254 分片 dahkg#10）：
            #     「按假设值命中率 35% → 预计 33.9 分钟 → 容量内只能处理 101 帖」
            #     而本档实测命中率 71.3% → 本该只需 16.4 分钟、不截断。
            #     结果 136 帖被写进 unfinished 交 merge 补抓，
            #     而 merge 强制 NO_IMAGES=true → 这 136 帖的 464 张图全 `<empty>`
            #     → 防线2 判失败 → 整档 failure。
            #
            #   修法：把 plan 读到的实测命中率随 plan json 传给分片（同一份 artifact）。
            plan["measuredHitRate"] = round(float(_est_hit), 4)
            plan["measuredHitRateSource"] = _hit_source
            _level_hit = float(_est_hit)
            # ⚠ 2026-12-11 根因修复（公式估算与实测差 6.7 倍 → 大量截断）：
            #   `estimate_effective_seconds` 在 raw_rate >= hist 时**数学上恒等于 e2e**
            #   （miss_cost 由 hist 反推、effective 又用 hist 加权，同一个 hist 抵消）。
            #   实测 run 48790975642：公式估 0.593 秒/图，实际 0.089 秒/图。
            #   所以 plan 也把上一轮的**实测每图成本**传给分片，分片优先用它。
            try:
                _eff_prev = _guard.load_json(
                    _resolve_state_dir(args, work) / f"effective_{source}.json", {}
                )
                if isinstance(_eff_prev, dict) and _eff_prev.get("effectiveSec") is not None:
                    _eff_v = float(_eff_prev["effectiveSec"])
                    if 0.02 <= _eff_v <= 3.0:
                        plan["measuredEffectiveSec"] = round(_eff_v, 4)
                        log(
                            f"[plan] 实测每图成本（上轮）{_eff_v:.3f} 秒/图"
                            f"（区间 {(_eff_prev.get('range') or ['?','?'])[0]}~"
                            f"{(_eff_prev.get('range') or ['?','?'])[-1]}，"
                            f"{_eff_prev.get('samples')} 片）→ 传给分片用于容量估算"
                        )
            except (TypeError, ValueError, OSError):
                pass
            log(
                f"[plan] 权重按缓存命中率打折：缓存池 {_pool_size} 条 / 全量 {_total_imgs_all} 图"
                f" → 估算命中率 {_est_hit * 100:.0f}%（来源：{_hit_source}）"
                f"（每图 OCR 成本 {_est_hit * _HIT_COST + (1 - _est_hit) * _MISS_COST:.3f} 秒，"
                f"而非原来的 1.0 秒）"
            )
            weights = {}
            for aid in union_ids:
                meta_row = dict(union_meta.get(str(aid)) or {})
                pf = prefetched.get(aid) or {}
                if pf:
                    meta_row["_prefetch"] = pf
                _w_full = _item_image_weight(meta_row)
                # _item_image_weight 里 OCR 部分按 1.0 秒/张计；
                # 这里把「OCR 部分的超额成本」按命中率折算掉。
                # 保守做法：按图数 × 节约比例 扣减
                _n_img = max(0, int(pf.get("imgCount") or 0))
                if _n_img and _est_hit > 0:
                    _save = _n_img * (_MISS_COST - (_est_hit * _HIT_COST + (1 - _est_hit) * _MISS_COST)) * 10
                    _w_full = max(1, int(round(_w_full - _save)))
                weights[aid] = _w_full
            mode = "prefetch-fullcost"
            weight_src = (f"prepare 预抓实测 {len(prefetched)}/{len(union_ids)} 帖"
                          f"（全成本权重，已按估算命中率 {_est_hit * 100:.0f}% 打折）")
        elif use_hist:
            weights = {}
            for aid in union_ids:
                v = hist_cost.get(str(aid))
                if isinstance(v, dict):
                    w = int(v.get("detArea") or 0) or int(v.get("count") or 0)
                else:
                    w = int(v or 0)
                weights[aid] = max(1, w)
            mode = "learned-images"
            weight_src = f"上一轮实测每帖工作量（{sum(1 for a in union_ids if str(a) in hist_cost)}/{len(union_ids)} 帖有历史）"
        else:
            weights = {aid: _item_image_weight(union_meta.get(str(aid)) or {}) for aid in union_ids}
            mode = "det-area-estimated"
            weight_src = "det 输入像素面积 + 回复图估计（无预抓、无历史）"
        # ---- 按**用户**做 LPT 分组（用户 2026-11-17 方案 3）----
        # 为什么改成按用户：按帖子分片时，同一个作者的不同帖子会被分到不同片，
        # 他的详情/回复/图片缓存被切碎、跨轮命中率低，新帖还会让归属漂移。
        # 按用户分片后：一个作者的所有帖子恒在同一片，新帖自动跟随。
        sender_of_aid = {
            aid: str((union_meta.get(str(aid)) or {}).get("senderId") or "") for aid in union_ids
        }
        # 作者字段取不到 → **硬失败**，不许静默归到空用户（2026-11-17 aocai 事故的教训：
        # aocai 真实字段是 `userid`，取错时 409 帖全归空用户 → 其余分片拿到 0 帖 → 空片 → 分片全挂）
        #
        # ⚠ 2026-11-30 根因修复（**今天 15:00/18:00/20:10/20:40 四档全失败的真正原因**）：
        #   上面的「硬失败」保护是对的，但它把**两类完全不同的问题**混在一起判了：
        #
        #   (A) 字段名错了 → 全部/大面积取不到作者 → 必须硬失败（原保护，保留）
        #   (B) 个别帖子**源站已删** → prefetch 详情接口返回非 JSON → 拿不到作者
        #       → 这类帖永远抓不到，若也硬失败，就是「每档必炸」的死循环。
        #
        #   实测证据（run 46420820254，20:40 档 aocai）：
        #     · 独立扫描 1026 帖（列表里全部有 userid，实测 1200 行 0 缺失）
        #     · prefetch 处理 1028 帖（多 2 个来自 pending 台账：3240751 / 3240970）
        #     · 这 2 帖详情接口 /getbbsreply 返回非 JSON，重试 3 次全失败 → 源站已删
        #     · 于是 senderId 为空 → 硬失败 → 整轮 1028 帖作废、分片 skipped、publish 跳过
        #
        #   修法（精准，不是降标准）：
        #     · 先用 prefetch 详情补作者（已在上方做）→ 能补上的照常分组
        #     · 仍缺作者的，若**详情抓取也失败**（=源站已删/隐藏）→ 判为「已删帖」：
        #         从 union_ids 移除、记入 plan["deletedPosts"] 供 merge 上报、
        #         并从 pending 台账移除（不再无限重试）
        #     · 仍缺作者但**详情抓取成功**（=真字段问题）→ 保持硬失败（原保护不削弱）
        no_user = [aid for aid, uid in sender_of_aid.items() if not uid]
        if no_user:
            _failed_map = {int(k): str(v) for k, v in (plan.get("prefetchFailed") or {}).items()}
            _deleted: list[int] = []
            _real_missing: list[int] = []
            for _aid in no_user:
                _why = _failed_map.get(int(_aid), "")
                # 详情抓不到（非 JSON / 接口不可用 / 空）→ 源站已删，不是字段问题
                _is_deleted = bool(_why) and (
                    "JSON" in _why or "不可用" in _why or "详情为空" in _why
                )
                (_deleted if _is_deleted else _real_missing).append(int(_aid))
            if _deleted:
                log(
                    f"[plan] ⚠ {len(_deleted)} 帖源站已删除/隐藏（详情接口无有效响应）"
                    f"→ 不计入本轮分片，也不进漏帖判定：{sorted(_deleted)[:8]}"
                )
                plan["deletedPosts"] = sorted(_deleted)
                _del_set = set(_deleted)
                union_ids = [a for a in union_ids if a not in _del_set]
                for _aid in _deleted:
                    sender_of_aid.pop(_aid, None)
                no_user = _real_missing
            if no_user:
                raise SystemExit(
                    f"[plan] ❌ 作者字段缺失：{len(no_user)}/{len(union_ids)} 帖取不到作者"
                    f"（字段名应为 {SOURCE_USER_KEY.get(source)!r}）。"
                    f"样本 {no_user[:5]}。拒绝按「空用户」分组（会制造空片）。"
                )
        user_weights: dict[str, int] = {}
        aid_by_user: dict[str, list[int]] = {}
        for aid in union_ids:
            uid = sender_of_aid.get(aid) or ""
            user_weights[uid] = user_weights.get(uid, 0) + max(1, weights.get(aid, 1))
            aid_by_user.setdefault(uid, []).append(aid)
        # 每作者的图数（再均衡按图数算：耗时由新识别张数决定，见 _level_heavy_shards）
        aid_images: dict[int, int] = {}
        for aid in union_ids:
            _pf_imgs = ((prefetched or {}).get(aid) or {}).get("imgCount")
            _hist = hist_cost.get(str(aid)) if isinstance(hist_cost, dict) else None
            _raw_imgs = (
                _pf_imgs if _pf_imgs is not None
                else (_hist.get("count") if isinstance(_hist, dict)
                      else (union_meta.get(str(aid)) or {}).get("imgTotal"))
            )
            try:
                aid_images[aid] = max(0, int(_raw_imgs or 0))
            except (TypeError, ValueError):
                aid_images[aid] = 0
        user_images: dict[str, int] = {}
        for aid in union_ids:
            uid = sender_of_aid.get(aid) or ""
            user_images[uid] = user_images.get(uid, 0) + aid_images.get(aid, 0)

        prev_map = _load_user_shard(state_dir, source)
        prev_period = int((_guard.load_json(_user_shard_path(state_dir, source), {}) or {}).get("period") or 0)
        # ⚠ 2026-11-27 根因修复（命中率低的真正原因，实测 run 45818308685）：
        #
        #   原规则：`上轮台账期号 ≠ 本轮 → 按新期重新建台账（prev_map = {}）`
        #   出发点是「换期了帖子和作者都变了，重新分组无所谓」。**这是错的**：
        #   作者不会因为换期而消失，同一作者新一期照常发帖。
        #
        #   实测后果（dahkg，片数 8 → 8 未变，两轮共有作者 168 个）：
        #       仍在原片： 19 个（11.3%）
        #       被挪到别片：149 个（88.7%），方向杂乱（3→6、2→0、4→7…）
        #   而 OCR 缓存池是按片隔离的（ocr-pool-<源>-sh<N>），作者一换片，
        #   它所有的图在新片的池里就找不到 → 只能重识别。
        #   量化：分片 dahkg#6 本片 1684 张图，其中 1187 张路径已在缓存池（之前识别过），
        #         实际只命中 142 张 → 1045 张「明明有缓存却没命中」。
        #   （已排除其它可能：图片内容 sha 两次下载完全相同；铺回目录/文件数正确。）
        #
        #   修法：**换期不再清空台账**。老作者留原片（这正是用户定的规则
        #   「老用户还是在原来那片，新用户再平均分给各分片」），新作者正常分。
        #   期号仍写进台账（供审计/排查），但不再作为清空条件。
        #   片数变化时的越界保护由 _group_by_user 的扩缩容重映射负责，不在这里处理。
        if prev_period not in (0, period, display):
            log(
                f"[plan] 换期（台账期号 {prev_period} → 本轮 {period}）："
                f"**保留**老作者的片号（{len(prev_map)} 条），只把新作者分进去"
                f"—— 缓存池按片隔离，挪老作者会让缓存全部失效"
            )

        # ⚠ 2026-11-23 根因修复（数据完整性专项审计 + 18:00 档实测）：
        #   原代码 `shard_n` 从环境变量 SHARD_MAP 读死值（13），
        #   预抓拿到真实总图数后**没有重算**，导致：
        #     18:00 档 15687 图 / 13 片 = 每片 1207 图 → OCR 需 52.2 分钟
        #     而分片预算只有 20 分钟 → 必然 SIGTERM → 无 posts.json → 数据丢失
        #   日志里 `[plan] 每片预计 OCR 分钟：[52.2 × 13]` 早已算出这个数，但只打印不处理。
        #
        #   现在：预抓之后按「每片耗时预算」重算片数。
        #
        #   ⚠ 2026-11-24 修正（首版实现用了错误的输入）：
        #     `weights[aid]` 的单位是「预估耗时秒数 × 10」（见 _item_image_weight 的
        #     `return max(1, int(round(secs * 10)))`），**不是图数**。
        #     首版把它当图数算，得出「105938 图」（实际 3829），放大了 27.7 倍。
        #     正确的做法：直接用它 —— 它本身就是「全片总耗时估算（秒 × 10）」，
        #     这比「图数 × 单图秒」更准（已含回复分页、下载、面积分档）。
        _total_weight = sum(max(1, weights.get(aid, 1)) for aid in union_ids)
        # ⚠ 2026-11-25 根因修复（run 45564254644 实测：aocai 分片时间预算不足）：
        #   原条件 `shard_n > 1` 把**单分片源**排除在「按耗时重算片数」之外 ——
        #   aocai 的 SHARD_MAP 是 `aocai:1`，永远只有 1 片 → 永远不扩容 →
        #   本轮它 552 帖 / 5513 张图全压在一片里，分片日志实测：
        #       [媒体] ⏱ 时间预算不足（已用 854s / 预算 1000s，本批均值 213s）
        #              → 停止处理剩余 13 批，交 unfinished 下一轮补
        #       [媒体] ⚠ 13 批因时间预算不足未处理，已把 2215 张图标为 not_processed
        #   → merge 的防线2 判「能下到却没下 535 张」→ 整轮失败、publish 被 skip。
        #
        #   修法：**单分片也要能扩容**。条件是 `shard_n >= 1`。
        #   （`_MIN_SELF_SLOTS=6` 仍保证本源最少能拿到 6 个并发位，
        #     `_cap = max(6, 20 - min(其他源, 14))` → aocai 最多可扩到 6 片。）
        if _total_weight > 0 and shard_n >= 1:
            try:
                from . import budget as _budget

                _shard_to, _ = _budget.timeouts_from_env()
                # weights 单位 = 秒 × 10 → 总预估秒数
                _total_secs = _total_weight / 10.0
                # 每片可用秒数：总预算 × 0.75（留 25% 给检出/装依赖/恢复缓存/打包上传）
                _per_shard_s = float(_shard_to) * 0.75
                _need = int(-(-_total_secs // max(1.0, _per_shard_s)))
                _need = max(1, _need)
                # 上限：GitHub Free 单次 **20 个并发 job**，但三个源的分片 job
                # 是**并行**跑的，所以每个源真正能用的上限 ≈ 20 - 其他源分片数。
                #
                # ⚠ 2026-11-24 根因修复（run 45401699704 实测：
                #   「[plan] 片数够用：全片预估 42.0 分钟 ÷ 2 片 = 每片 21.0 分钟
                #     （预算 18.8 分钟）」——21.0 > 18.8 却判「够用」）：
                #   因为 `_cap = max(1, 20 - _others)`，而 `_others` 把
                #   dahkg:18 + aocai:1 = 19 全算进来 → `_cap = 1`
                #   → `_need = min(3, 1) = 1` → 1 < 2 → 走「够用」分支 → 每片 21 分钟必超时。
                #
                #   修正：**当且仅当**其他源的分片数与本源同时占用并发时才扣减；
                #   并且至少给本源留 `_MIN_SELF_SLOTS`（默认 6）个名额，
                #   否则小源永远拿不到足够片数（tuku 2 片 vs 实际需要 3-4 片）。
                _MIN_SELF_SLOTS = 6
                _others = 0
                _raw_map = os.environ.get("SHARD_MAP", "").strip()
                for _part in _raw_map.split(","):
                    if ":" in _part:
                        _k, _, _v = _part.partition(":")
                        if _k.strip() != source:
                            try:
                                _others += max(1, int(_v.strip()))
                            except ValueError:
                                pass
                _cap = max(_MIN_SELF_SLOTS, 20 - min(_others, 20 - _MIN_SELF_SLOTS))
                # ⚠ 2026-11-26 根因修复（同类坑第二次：e6604a5 修过一次「收缩后
                #   shardPlan.n 与 matrix 不一致」，这次是「扩容后同样不一致」）：
                #
                #   matrix 会启动几个分片 job，**只由 SHARD_MAP 决定**（JobP 解析后
                #   传给 --shards）。plan 内部把 shard_n 改大/改小，都改变不了 job 数量。
                #
                #   但这里 `_cap` 只按「20 - 其他源」算，没考虑本源 SHARD_MAP 给多少：
                #     当前 SHARD_MAP = dahkg:8, aocai:5, tuku:4
                #     aocai 的 _cap = max(6, 20 - min(12, 14)) = 8 > 5
                #     → 若 plan 算出需要 8 片，shard_n 变 8 → shardPlan.n = 8
                #     → do_shard 判据 `shardPlan.n == --shards` 不成立（8 ≠ 5）
                #     → 「plan 的分片数 8 与本次 --shards 5 不一致，退回 id 取模」
                #     → 又因没有分组依据被模块拒绝 → **全部分片空转 → merge 0 帖**
                #       （这正是 run 45640139038 踩过的同一个坑）
                #
                #   根治：`_cap` 必须再与 SHARD_MAP 给本源的片数取 min ——
                #   plan 只能在「矩阵实际会启动的片数」以内做均衡，不能超出去。
                _matrix_shard_cap = _shard_count_for(source)
                _cap = min(_cap, _matrix_shard_cap)
                _need = min(_need, _cap)
                if _need > shard_n:
                    log(
                        f"[plan] ⚠ 按耗时预算重算片数：全片预估 {_total_secs / 60:.1f} 分钟"
                        f"（权重 {_total_weight} ÷ 10），每片预算 {_per_shard_s / 60:.1f} 分钟"
                        f" → 需要 {_need} 片"
                        f"（原 {shard_n} 片会每片 {_total_secs / shard_n / 60:.1f} 分钟，超时）"
                    )
                    shard_n = _need
                else:
                    _per_now = _total_secs / max(1, shard_n) / 60.0
                    _budget_min = _per_shard_s / 60.0
                    if _per_now > _budget_min:
                        # ⚠ 2026-12-10 根因修复（plan 谎报「够用」）：
                        #   走到这个分支说明 `_need <= shard_n` —— 但那是因为
                        #   `_need` 被 `_cap = min(_cap, _matrix_shard_cap)` 压住了
                        #   （SHARD_MAP 给本源 14 片就到顶），**不是因为够用**。
                        #
                        #   实测（run 48248244577，15:00 档）原文：
                        #     [plan] 片数够用：全片预估 460.5 分钟 ÷ 14 片
                        #            = 每片 32.9 分钟（预算 22.5 分钟）
                        #   32.9 > 22.5 却写「够用」→ 分片按 22.5 分钟预算跑，
                        #   装不下 32.9 分钟的活 → 截断：
                        #     「1 批因时间预算不足未处理，已把 582 张图标为 not_processed」
                        #     859 张图状态 `<empty>`、430 张无缓存、fullText 还原 6240/6670
                        #   18:00 档两个分片直接 SIGTERM。
                        #
                        #   「够用」这个结论必须如实 —— 装不下就明说，
                        #   否则下游会按「装得下」的前提去做预算分配。
                        log(
                            f"[plan] ❌ 片数不足（权重口径）：全片预估 {_total_secs / 60:.1f} 分钟"
                            f" ÷ {shard_n} 片 = 每片 {_per_now:.1f} 分钟"
                            f" **超过** 预算 {_budget_min:.1f} 分钟"
                            f"（需要 {_need} 片，但被 SHARD_MAP 上限 {shard_n} 片卡住）"
                            # ⚠ 2026-12-11 口径修正：这句话原来断言「分片必然截断」，是错的。
                            #   分片是否截断由 `decide_transfer(本片图数, 实测每图成本)` 决定，
                            #   而这里算的是「全成本权重」（含详情/回复抓取），口径不同。
                            #   实测 aocai 20:40：这里报「每片 32.6 分钟」，分片实际 10 分钟跑完。
                            f" → 这是全成本权重口径的预警；实际是否截断看分片日志"
                            f"「本片 N 图 → 容量内只能处理 X 帖」"
                        )
                    else:
                        log(
                            f"[plan] 片数够用：全片预估 {_total_secs / 60:.1f} 分钟"
                            f" ÷ {shard_n} 片 = 每片 {_per_now:.1f} 分钟"
                            f"（预算 {_budget_min:.1f} 分钟）"
                        )
            except Exception as _exc:  # noqa: BLE001 - 重算失败不能拖垮 plan
                log(f"[plan] ⚠ 片数重算失败（沿用 {shard_n}）：{type(_exc).__name__}: {_exc}")

        user_groups, user_to_shard = _group_by_user(user_weights, shard_n, prev=prev_map)

        # ⚠ 2026-12-12：超载片有界再均衡 —— 「老作者留原片」让重片永远没人分担
        #   （12-11 18:00 档 dahkg#6 2015 图 / 1066s，其余片 369~773s）。
        #   整作者搬，且每次搬动都必须让最重片更轻（含被搬图在接收片的冷识别成本），
        #   详见 _level_heavy_shards。搬完再走下面三条断言。
        _leveled, _moves = _level_heavy_shards(user_groups, user_images, _level_hit)
        if _moves:
            _final: dict[str, tuple[int, int, int]] = {}
            for _u, _a, _b, _x in _moves:
                _start = _final.get(_u)
                _final[_u] = (_start[0] if _start else _a, _b, _x)
            for _u, (_a, _b, _x) in _final.items():
                user_to_shard[_u] = _b

            def _shard_imgs(groups: list[list[str]]) -> list[int]:
                return [sum(int(user_images.get(u, 0)) for u in g) for g in groups]

            _was, _now = _shard_imgs(user_groups), _shard_imgs(_leveled)
            log(
                f"[plan] 超载片再均衡：{len(_final)} 个作者换片（整作者搬，共 "
                f"{sum(v[2] for v in _final.values())} 图；每次搬动都让最重片的估算负担下降，"
                f"估算时现有图按上一档实测命中率 {min(0.95, _level_hit):.0%} 命中缓存算）"
            )
            log(f"[plan]   各片图数 {_was}")
            log(f"[plan]           → {_now}")
            for _u, (_a, _b, _x) in sorted(_final.items(), key=lambda kv: (-kv[1][2], kv[0])):
                log(f"[plan]   作者 {_u}：#{_a} → #{_b}（{_x} 图）")
            user_groups = _leveled

        # 5.1 三条断言（用户 2026-11-17 方案 3 第 5.1 条）——不通过直接失败，不启动 shard
        flat_users = [u for g in user_groups for u in g]
        if set(flat_users) != set(user_weights):
            raise SystemExit(
                f"[plan] ❌ 断言①失败：分组后用户数 {len(set(flat_users))} != 实际 {len(user_weights)}"
            )
        if len(flat_users) != len(set(flat_users)):
            raise SystemExit(f"[plan] ❌ 断言②失败：有用户被分配到多个分片")
        groups = [[aid for uid in g for aid in aid_by_user.get(uid, [])] for g in user_groups]
        # ⚠ 2026-11-21 按用户设计重构（run 44867937884 实测）：
        #   原 _rebalance_groups 会把「重片里最重的帖」搬到轻片 →
        #   搬走的帖在新片没有历史缓存 → hit_rate 骤降 → 分片截断 → 缺 39 帖。
        #   用户的设计：「老用户还是在原来那片，新用户再平均分给各分片」
        #   → 只在「单个超大用户」（权重 > 平均片负载 × 2）时才拆它的帖子。
        _before = [sum(max(1, weights.get(a, 1)) for a in g) for g in groups]
        groups = _rebalance_groups(
            groups, weights,
            poster_of=sender_of_aid,
            user_weights=user_weights,
            split_ratio=2.0,
        )
        # ⚠ 2026-11-22 根因修复（run 44923327016 实测：tuku 各片合计 930 > 上限 928）：
        #   _rebalance_groups 会把「超大用户」的帖子拆到多个片，但它只改 groups（帖子归属），
        #   没有同步 user_groups（plan["shards"]）。
        #   而分片拿 mine_users=shards[i] 做 by-user 切片 →
        #   原片仍认为该用户是自己的 → 收下他**全部**帖子；
        #   目标片又从 planned_ids 拿到搬过去的帖子 → **两边重复计数**。
        #   修法：凡是被拆过的用户，从所有片的 shards 里移除，
        #   让它只能通过 planned_ids（精确的帖子级分配）落位。
        _user_shard_now: dict[str, set[int]] = {}
        for _i, _g in enumerate(groups):
            for _aid in _g:
                _u = sender_of_aid.get(_aid) or ""
                if _u:
                    _user_shard_now.setdefault(_u, set()).add(_i)
        _split_users = {_u for _u, _ss in _user_shard_now.items() if len(_ss) > 1}
        if _split_users:
            user_groups = [
                [u for u in g if str(u) not in _split_users] for g in user_groups
            ]
            log(
                f"[plan] 超大用户被拆分 {len(_split_users)} 个，已从各片 shards 移除"
                f"（改由帖子级 planned_ids 精确落位，避免重复计数）"
            )
        _after = [sum(max(1, weights.get(a, 1)) for a in g) for g in groups]
        if _before != _after:
            print(
                f"[plan] 帖子层面再平衡：权重 {_before} → {_after}"
                f"（极差 {max(_before) / max(1, min(_before)):.2f} → "
                f"{max(_after) / max(1, min(_after)):.2f} 倍）",
                flush=True,
            )
        total_posts_in_groups = sum(len(g) for g in groups)
        if total_posts_in_groups != len(union_ids):
            raise SystemExit(
                f"[plan] ❌ 断言③失败：分组后帖子数 {total_posts_in_groups} != 实际 {len(union_ids)}"
            )
        log(
            f"[plan] ✅ 用户分组三条断言通过：{len(user_weights)} 个作者 → {shard_n} 片，"
            f"{len(union_ids)} 帖全部覆盖、无重复"
        )
        # 断言④：不允许「跨轮稳定分组」产生空片（空片会让模块报「没有该期帖子」→ 分片失败）
        # ⚠ 2026-11-25 根因修复（run 45628896987 实测：换期 329→330 后只有 1 帖 1 作者，
        #   但 SHARD_MAP 固定 10 片 → 断言④直接 SystemExit → 三个源全部 merge 失败 →
        #   publish skipped）：
        #
        #   换期瞬间（新期刚开）源站可能只有 0-2 帖，作者数远小于分片数。
        #   这时「有片是空的」是**物理必然**，不是分组算法出错，
        #   更不该让整轮失败（否则每天换期的第一档都拿不到数据）。
        #
        #   修法：作者数 < 片数时**自动收缩到 作者数 片**（至少 1 片），
        #        并在日志里明说收缩原因。
        #        matrix 仍按 SHARD_MAP 启动 N 个分片 job，
        #        多出来的那些分片会拿到 `planned_ids=空集` →
        #        do_shard 里「本片 0 帖 → 立即成功退出」（2026-11-25 已加）。
        # ⚠ 2026-11-25 二次修正（run 45640139038 实测：收缩到 1 片后
        #   `shardPlan.n=1`，而 matrix 仍按 SHARD_MAP 传 `--shards 10`
        #   → 分片发现「plan 的分片数 1 与本次 --shards 10 不一致」→ 退回 id 取模
        #   → 又因为没有分组依据而被模块拒绝执行
        #   →「[shard] ❌ 没有分片依据…拒绝用『按 ID 取模』兜底」
        #   → 10 个分片全部空转 → merge 0 帖 → 判漏帖 [1545946]）。
        #
        #   关键：`shardPlan.n` **必须等于 matrix 的 --shards（= SHARD_MAP 的值）**，
        #   否则 do_shard 的 `int(shard_plan.get("n")) == shard_total` 判据不成立，
        #   直接退化成 id 取模并拒绝执行。
        #
        #   正确做法：收缩只影响「用户分组」，**不改 shardPlan.n**；
        #   多余分片的 groups 为空列表 → 分片拿到 planned_ids=空集 →
        #   do_shard 的「本片 0 帖 → 立即成功退出」生效。
        # ⚠ 2026-11-26 三次修正：`_matrix_shards` 必须**直接**从 SHARD_MAP 取真值，
        #   不能写 `= shard_n` —— 因为走到这里 shard_n 可能已经被「扩容」逻辑改名
        #   （L1026 `shard_n = _need`）。虽然 L1017 加了 `_cap = min(_cap, SHARD_MAP)`
        #   保证 _need ≤ SHARD_MAP，但 shard_n 仍是「plan 内部想用几片」，
        #   而 _matrix_shards 要的是「matrix 实际会启动几个分片 job」。
        #   两者语义不同，必须分别取源：
        #     · _matrix_shards ← SHARD_MAP（决定 job 数量，也决定 shardPlan.n）
        #     · shard_n        ← plan 内部均衡用的片数（≤ _matrix_shards）
        _matrix_shards = _shard_count_for(source)
        if len(user_weights) < shard_n:
            shard_n = max(1, len(user_weights))
            user_groups, user_to_shard = _group_by_user(user_weights, shard_n, prev=prev_map)
            groups = [[aid for uid in g for aid in aid_by_user.get(uid, [])] for g in user_groups]
            log(
                f"[plan] ⚠ 作者数 {len(user_weights)} < 片数 {_matrix_shards} → "
                f"用户分组收缩到 {shard_n} 片（换期瞬间帖子极少属正常现象）；"
                f"shardPlan.n 仍按 {_matrix_shards}（与 matrix 的 --shards 对齐，"
                f"多余分片会是空片并秒退）"
            )
            # 把 groups 补齐到 _matrix_shards 个（多出来的为空列表）
            while len(groups) < _matrix_shards:
                groups.append([])
            while len(user_groups) < _matrix_shards:
                user_groups.append([])
        # ⚠ 2026-11-25 三次修正（run 45643235540 实测：
        #   补齐到 matrix 片数后，断言④又把「补齐出来的空片」判成失败：
        #   「分片 [1..9] 是空片（0 个作者）。作者数 1 / 片数 1」）
        #
        #   补齐的空片是**设计如此**（它们会在 do_shard 里秒退），
        #   断言④只应检查「收缩后实际使用的那些片」（前 shard_n 片）。
        empty = [i for i, g in enumerate(user_groups[:shard_n]) if not g]
        if empty:
            raise SystemExit(
                f"[plan] ❌ 断言④失败：分片 {empty} 是空片（0 个作者）。"
                f"作者数 {len(user_weights)} / 实际使用片数 {shard_n}"
                f"（自动收缩后仍为空 → 分组算法异常）。"
            )
        # 断言⑤：各片权重极差（>2 倍只告警，不失败 —— 墙钟还受 CPU 型号影响）
        shard_w = [sum(max(1, weights.get(a, 1)) for a in g) for g in groups]
        if shard_w and min(shard_w) > 0:
            ratio = max(shard_w) / min(shard_w)
            (log if ratio > 2.0 else log)(
                f"[plan] 断言⑤ 权重极差：{ratio:.2f} 倍"
                + ("  ← ⚠️ 超过 2 倍，建议检查分组" if ratio > 2.0 else "  ✅")
            )
        _save_user_shard(state_dir, source, user_to_shard, period, shard_n)
        plan["shards"] = user_groups
        plan["userToShard"] = user_to_shard
        # 2026-12-12：档位写进 plan，供 merge 判断「是不是当天最后一档」
        # （最后一档没有下一档，源站波动遗留的图不能再交出去）。
        plan["slot"] = str(getattr(args, "slot", "") or "")[:5]

        # ---- 第 1 道：分片分配不重不漏（帖子维度，保留原有校验）----
        flat = [a for g in groups for a in g]
        dup = len(flat) - len(set(flat))
        missing_ids = sorted(set(union_ids) - set(flat))
        extra_ids = sorted(set(flat) - set(union_ids))
        if dup or missing_ids or extra_ids:
            raise SystemExit(
                f"[plan] ❌ 第1道校验失败：分片分配不重不漏被破坏 —— "
                f"重复 {dup} 个，遗漏 {len(missing_ids)} 个（前5 {missing_ids[:5]}），"
                f"多出 {len(extra_ids)} 个（前5 {extra_ids[:5]}）"
            )
        log(
            f"[plan] ✅ 第1道校验通过：{shard_n} 片并集 {len(set(flat))} 帖 = 清单 {len(set(union_ids))} 帖，无重复无遗漏"
        )
        sizes = [len(g) for g in groups]
        imgs = [sum(max(1, weights.get(a, 0)) for a in g) for g in groups]
        plan["shardPlan"] = {
            # ⚠ 必须是 matrix 的 --shards（SHARD_MAP），不能用收缩后的 shard_n：
            #   do_shard 判据是 `int(shard_plan.get("n")) == shard_total`，
            #   不等就会退化成 id 取模并拒绝执行。
            "n": _matrix_shards,
            "mode": mode,
            "weightSource": weight_src,
            "groups": {str(i): g for i, g in enumerate(groups)},
            "postsPerShard": sizes,
            "weightPerShard": imgs,
            "weightTotal": sum(imgs),
        }
        # 每片「预计 OCR 分钟」= 权重/10（因为权重 = 秒数×10）
        _mins = [round(w / 10 / 60, 1) for w in imgs]
        log(
            f"[plan] 分片均衡（{mode}）：{shard_n} 片，总权重 {sum(imgs)}；每片 {imgs}；每片帖子 {sizes}"
        )
        log(
            f"[plan] 每片预计 OCR 分钟：{_mins}"
            f"（极差 {max(_mins) / max(0.1, min(_mins)):.2f} 倍）"
        )
        log(f"[plan] 权重来源：{weight_src}")
        if imgs and min(imgs) > 0:
            log(f"[plan] 均衡度：最慢/最快 = {max(imgs)/min(imgs):.2f} 倍")
    else:
        log(f"[plan] 不分片（shard_n={shard_n}，帖子 {len(union_ids)}）")

    _guard.save_json(work / "plan" / f"plan_{source}.json", plan)
    log(f"[plan] 完成：传给模块的期号={period}（展示 {display} 期，口径 {caliber}），预期帖子={plan['counts']['expectedPosts']}")
    return 0


def _shard_count_for(source: str) -> int:
    """从环境变量 SHARD_MAP（形如 `dahkg:11,aocai:4,tuku:3`）取本源的片数。

    为什么用环境变量而不是命令行：片数由 workflow 的 plan job 决定，
    prepare 与 shard 两个 job 必须拿到**同一个** N，否则 plan 算出的分组与
    分片 job 的 matrix 下标对不上。workflow 里用一个统一的 env 传下去最简单。
    """
    raw = os.environ.get("SHARD_MAP", "").strip()
    if not raw:
        return 1
    for part in raw.split(","):
        if ":" in part:
            k, _, v = part.partition(":")
            if k.strip() == source:
                try:
                    return max(1, int(v.strip()))
                except ValueError:
                    return 1
    return 1


# ---------------------------------------------------------------------------
# 模式：--shard（三源通用：给模块的列表取数打切片补丁，进程内跑它自己的 CLI）
# ---------------------------------------------------------------------------
def _plan_item_id(item: dict) -> int:
    """列表行的主键（三源字段名不同）。"""
    for key in ("singaporeId", "tid", "articleId"):
        value = item.get(key)
        if value:
            try:
                return int(value)
            except (TypeError, ValueError):
                continue
    return 0



#: 三源列表行里的**作者字段名**（2026-11-17 实测）
#:   dahkg：`senderId`（驼峰）
#:   aocai：`userid`  （全小写！实测字段表只有 userid，没有 senderId/userId）
#:   tuku ：`userid`  （同 aocai 的通行写法；缺失会硬失败，不会静默归 None）
#: 每源的「作者字段候选序列」——按顺序取第一个存在的。
#:   dahkg：`senderId`（驼峰，实测确认）
#:   aocai：`userid`（**全小写**，实测确认；没有 senderId/userId）
#:   tuku ：列行字段尚未实测确认（源站 502），先给多候选，
#:          取不到任何一个仍然**硬失败**（不会静默归到空用户）
SOURCE_USER_KEYS: dict[str, tuple[str, ...]] = {
    "dahkg": ("senderId",),
    "aocai": ("userid",),
    "tuku": ("userid", "userId", "senderId", "username", "nickname"),
}
#: 兼容旧名字（plan 的报错文案会引用）
SOURCE_USER_KEY = {k: v[0] for k, v in SOURCE_USER_KEYS.items()}

#: det 的 limit_side_len（core/scraper.py 里同值）：短边小于它会被放大到它
_DET_SIDE = 736
#: 回复图没有尺寸 → 用回复条数估；实测 2682 张回复图 / 4813 条回复 ≈ 0.56 张/条
_REPLY_IMG_PER_REPLY = 0.56

# 2026-11-21 分片均衡全成本权重常量
# 实测 run 44851897421 极差 dahkg 2.25 / aocai 2.55 倍，原权重只算 OCR 秒数，
# 漏了 ① 每帖固定开销 ② 回复分页请求 ③ 图片下载 → 图少但回复多的帖子被低估。
_BASE_SEC_PER_POST = 1.0
_REPLY_PAGE_SEC = 0.8
_REPLY_PAGE_SIZE = 30
_DOWNLOAD_SEC_PER_IMG = 0.15
#: 回复图中位面积（用户给的实测中位值，单位：det 输入像素）
_MEDIAN_IMG_AREA = 1_920_000
#: 大港澳图片 URL 里的尺寸：`..._<w>_<h>_.png`
_IMG_DIM_RE = re.compile(r"_(\d+)_(\d+)_")


def _det_input_area(url: str) -> int:
    """一张图在 det 输入端的像素数（分片权重的核心量）。

    为什么用这个而不是"图片张数"（2026-11-17 用户指正 + 实测复核）：
      OCR 的 det 会把短边缩放到 `limit_side_len=736` 再推理，
      所以一张 135×2143 的长图，det 输入是 736×11683 ≈ 860 万像素，
      相当于几十张普通图；按"张数"算权重会严重低估长图。
    实测（11 片旧分组）：耗时 vs 权重相关性
      imgTotal 0.026 / 正文图*2+回复 0.603 / **det 输入面积 0.626**
    """
    m = _IMG_DIM_RE.search(url)
    if not m:
        return 0
    w, h = int(m.group(1)), int(m.group(2))
    short, long_ = min(w, h), max(w, h)
    if short <= 0:
        return 0
    if short < _DET_SIDE:
        long_ = round(long_ * _DET_SIDE / short)
        short = _DET_SIDE
    return short * long_


def _ocr_seconds_of_url(url: str) -> float:
    """按 URL 里的尺寸估「这张图 OCR 要多少秒」（分片权重的核心量）。

    ## 为什么用秒数而不是 det 面积（2026-11-19 实测）
    run 44478252994：det 面积权重极差 **1.28 倍**（plan 以为很均衡），
    而实际分片耗时极差 **11.26 倍**（1.9 分 vs 21.4 分）。
    → det 面积不是 OCR 成本的好代理（台账 #13 记录相关 0.626，不够用）。
    原因：det 面积算的是「短边缩放到 736 后的输入像素」，把窄长图放大到荒谬程度
    （135×2143 → 8.6M，而普通 1080×1920 只有 2.1M），但两者 OCR 耗时差不到 4 倍。

    ## 分档依据（本机按**文件体积**分桶实测，2026-11-18/19）
        <100KB（~700px 宽）      0.67 秒
        100-300KB（~1080px 宽）  1.30 秒
        300-600KB（~1080px 宽）  1.37 秒
        600KB-1MB                8.91 秒   ← 跳跃 6.5 倍（跨过 det 缩放临界点）
        >1MB                     7.86 秒
    体积 ≈ 原始像素面积 × 压缩率 → 这里用**原始面积**（w×h）分档。

    ## 额外修正：窄长图（长宽比 > 4）乘 1.5
    实测 135×2143 这类窄长图，文字行密集，rec 阶段比同面积方图慢约 1.5 倍。

    URL 不带尺寸（aocai/tuku 的 `v27-xxx.jpg`）→ 返回 0，由调用方退回按图数计。
    """
    m = _IMG_DIM_RE.search(url or "")
    if not m:
        return 0.0
    try:
        w, h = int(m.group(1)), int(m.group(2))
    except (TypeError, ValueError):
        return 0.0
    if w <= 0 or h <= 0:
        return 0.0

    area = w * h                       # ★ 原始面积，不是 det 缩放后的面积
    if area < 300_000:
        sec = 0.7
    elif area < 1_000_000:
        sec = 1.3
    elif area < 2_500_000:
        sec = 1.5
    elif area < 5_000_000:
        sec = 3.5
    else:
        sec = 8.0

    # 窄长图（长宽比 > 4）：文字行密集，实测慢约 1.5 倍
    ratio = max(w, h) / max(1, min(w, h))
    if ratio > 4:
        sec *= 1.5
    return round(sec, 2)

def _item_image_weight(item: dict) -> int:
    """一条列表行的工作量权重（单位：秒 × 10，用于分片均衡）。

    ## 2026-11-21 重定（消除 2.5 倍失衡）
    实测 run 44851897421 分片极差 dahkg 2.25 / aocai 2.55 / tuku 1.89 倍，
    原权重只算 OCR 秒数，漏了三块真实成本：
      ① 每帖固定开销（详情请求 + 解析）            → _BASE_SEC_PER_POST
      ② 回复分页请求（每 30 条 1 次）              → _REPLY_PAGE_SEC
      ③ 图片下载（每张 0.15 秒，网络+落盘+哈希）   → _DOWNLOAD_SEC_PER_IMG

    ## 优先用 prefetch 的真实数据
    如果 item 里有 `_prefetch`（plan 预抓得到的真实图数/回复数），直接用它；
    否则退回列表行的估算字段。

    ## 返回
    int，单位秒×10（保留一位小数精度）。
    """
    import math as _m

    pf = item.get("_prefetch") or {}

    # ---- 正文图 URL ----
    if pf.get("bodyUrls") is not None:
        body_urls = [str(u) for u in (pf.get("bodyUrls") or []) if u]
    else:
        body_urls = [
            u.strip() for u in str(item.get("img") or "").split(",") if u.strip()
        ]

    # ---- 回复图 URL（prefetch 才有精确值）----
    reply_urls = [str(u) for u in (pf.get("replyUrls") or []) if u]

    # ---- 回复条数 ----
    if pf.get("replyCount") is not None:
        n_replies = max(0, int(pf.get("replyCount") or 0))
    else:
        try:
            n_replies = max(0, int(item.get("replyPoint") or 0))
        except (TypeError, ValueError):
            n_replies = 0

    # ---- 图片总数 ----
    if pf.get("imgCount") is not None:
        n_imgs = max(0, int(pf.get("imgCount") or 0))
    else:
        try:
            n_imgs = max(0, int(item.get("imgTotal") or 0))
        except (TypeError, ValueError):
            n_imgs = 0
        n_imgs = n_imgs or (len(body_urls) + len(reply_urls))

    # ---- 成本累加 ----
    secs = _BASE_SEC_PER_POST
    # 回复分页：每 30 条回复一页
    secs += _REPLY_PAGE_SEC * max(0, _m.ceil(n_replies / max(1, _REPLY_PAGE_SIZE)))
    # OCR：正文图 + 回复图（按面积分档；无尺寸信息则按 1.0 秒/张）
    for u in body_urls:
        secs += _ocr_seconds_of_url(u) or 1.0
    for u in reply_urls:
        secs += _ocr_seconds_of_url(u) or 1.0
    # 如果 reply_urls 为空但有回复数（prefetch 不可用），按回复数 × 中位图数估
    if not reply_urls and n_replies:
        secs += n_replies * _REPLY_IMG_PER_REPLY * 1.0
    # 图片下载成本
    secs += _DOWNLOAD_SEC_PER_IMG * max(0, n_imgs)

    return max(1, int(round(secs * 10)))



def _sender_of(item: dict, source: str | None = None) -> str:
    """列表行里的作者标识（按源取字段，统一成字符串）。

    ⚠️ 2026-11-17 事故：原来用一个「通用 keys 列表」兜底，aocai 的真实字段是
    **`userid`（全小写）**，不在列表里 → 所有 aocai 帖子的作者都取成空串 →
    按用户分组时它们全归到同一个空用户 → 其余分片拿到 0 帖 → 空片 →
    模块报「澳彩交流版块没有 XXX 期的帖子」→ 分片失败。
    现在改成**按源声明字段名**，取不到就返回空串，由调用方硬失败（不静默）。
    """
    if source:
        for key in SOURCE_USER_KEYS.get(source, ()):
            value = (item or {}).get(key)
            if value not in (None, "", 0):
                return str(value)
        return ""
    # 未指定源时（比如通用工具）才退回候选列表
    for key in ("senderId", "userid", "userId", "authorId", "uid"):
        value = (item or {}).get(key)
        if value not in (None, "", 0):
            return str(value)
    return ""


def _rebalance_groups(
    groups: list[list[int]], weights: dict[int, int],
    max_ratio: float = 1.35, max_moves: int = 400,
    poster_of: dict[int, str] | None = None,
    user_weights: dict[str, int] | None = None,
    split_ratio: float = 2.0,
) -> list[list[int]]:
    """分片负载再平衡 —— **只拆超大用户，绝不搬动普通帖子**。

    ## ⚠ 2026-11-21 根因重写（run 44867937884 实测）
    原实现「把重片里最重的那帖搬到最轻片」，导致：
    ```
    [shard] 本片 53 帖 → 容量只够 46 帖 → 截断 7 帖
    [merge-summary] ❌ 汇总后 647 帖 != 可达上限 686 帖（缺 39 帖）
    ```
    搬走的帖子在新分片没有历史缓存 → hit_rate 骤降 → 估算超限 → 截断 →
    summary 模式的 merge 不采集 → 缺帖 → 整轮失败。

    ## 用户的设计（2026-11-21 确认）
    「老用户还是在原来那片，新用户再平均分给各分片」
    → **老用户的帖子绝不能换片**（否则缓存全废）

    ## 新逻辑
    1. 普通用户：整块不动（缓存集中，命中率高）
    2. **超大用户**：权重 > 平均片负载 × `split_ratio` 时，
       把该用户的帖子按权重从大到小，分发到最轻的片
       （只有 1605 图那种极端情况会触发）
    3. 其余情况不做任何搬动

    ## 参数
    poster_of    : {articleId: userId}，用于识别「哪些帖子属于超大用户」
    user_weights : {userId: 权重}，用于判定超大用户
    split_ratio  : 超过「平均片负载 × 该值」即视为超大用户

    ## 为什么这样不影响完整性
    `_slice_items` 是「by-user ∪ planned-ids」：
      · 用户整块在某片 → 按 by-user 拿到全部帖子
      · 用户被拆 → 各片按 planned-ids 拿到分给它的那部分
    两条路都覆盖，且每个 aid 只在一个片里。
    """
    if not groups or len(groups) < 2:
        return groups

    def _load(g: list[int]) -> int:
        return sum(max(1, int(weights.get(a, 1))) for a in g)

    loads = [_load(g) for g in groups]
    total = sum(loads)
    if total <= 0:
        return groups

    # 没有 poster_of / user_weights → 无法识别超大用户 → 不动（保守）
    if not poster_of or not user_weights:
        return groups

    avg_shard = total / len(groups)
    threshold = avg_shard * max(1.0, float(split_ratio))

    # 找超大用户
    huge_users = {u for u, w in user_weights.items() if int(w) > threshold}
    # ⚠ 2026-11-25 诊断：把判定过程写进日志（用户要求「每个流程都要能查」）
    try:
        _lw = [int(w) for w in (loads or [])]
        _sum_lw = sum(_lw)
        print(
            f"[plan] 再平衡判定：{len(groups)} 片，负载 {_lw}"
            f"（合计 {_sum_lw}），平均 {avg_shard:.0f}，阈值 {threshold:.0f}，"
            f"超大用户 {len(huge_users)} 个"
            + (f"：{[{u: user_weights[u]} for u in list(huge_users)[:3]]}" if huge_users else ""),
            flush=True,
        )
    except Exception:  # noqa: BLE001 - 诊断不能影响主流程
        pass
    if not huge_users:
        return groups

    # 把超大用户的帖子按权重从大到小，分发到最轻的片
    moves = 0
    for uid in sorted(huge_users, key=lambda u: -int(user_weights.get(u, 0))):
        # 该用户当前在哪些片、有哪些帖
        aids = [a for a in weights if poster_of.get(a) == uid]
        aids.sort(key=lambda a: -int(weights.get(a, 1)))
        for a in aids:
            if moves >= max_moves:
                break
            # 从原片移除
            src_i = next((k for k, g in enumerate(groups) if a in g), None)
            if src_i is None:
                continue
            lo = min(range(len(groups)), key=lambda k: (loads[k], k))
            if lo == src_i:
                continue
            # 只在「搬过去能显著改善」时才搬
            w = max(1, int(weights.get(a, 1)))
            if loads[src_i] <= loads[lo] * max_ratio:
                break
            groups[src_i].remove(a)
            groups[lo].append(a)
            loads[src_i] -= w
            loads[lo] += w
            moves += 1

    return groups


def _stable_hash_index(uid: str, n: int) -> int:
    """把用户 ID 稳定地映射到 [0, n) —— 同一 uid + 同一 n 永远得到同一个片号。

    用 sha1 而不是 Python 内置 hash（后者对 str 加了随机盐，跨进程不稳定）。
    """
    if n <= 1:
        return 0
    import hashlib

    digest = hashlib.sha1(str(uid).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % n


def _group_by_user(
    user_weights: dict[str, int], n: int, prev: dict[str, int] | None = None,
    split_ratio: float = 2.0,
):
    """按**用户**做 LPT 分组，老用户永不搬动（跨轮稳定 → 缓存命中）。

    ## 用户的设计（2026-11-21 确认）
    「指挥官按用户名把用户平均分给各分片；
      下次分配时老用户还是在原来那片；新用户再平均分给各分片。」

    ## 三步
    1. **老用户就位**：沿用 `prev` 台账的分片号（缓存集中，永不搬）
    2. **新用户分配**：按权重从大到小，塞进最轻的片
    3. **超大用户拆分**：若某用户权重 > `split_ratio × 平均片负载`，
       它的帖子会拆到多片（避免整片超时）。
       判定与拆分在调用方用 `_rebalance_groups` 的「只拆超大用户」模式完成。

    返回 (groups_by_user, user_to_shard)。
    """
    prev = prev or {}
    n = max(1, n)
    groups: list[list[str]] = [[] for _ in range(n)]
    loads = [0] * n
    mapping: dict[str, int] = {}

    # ⚠ 2026-11-25 根因修复（run 45571519993 实测：aocai 扩到 6 片后严重失衡 19.78 倍）：
    #
    #   台账里的分片号是**上一轮**的。上一轮 aocai 只有 1 片（SHARD_MAP=aocai:1），
    #   所以 `prev` 里所有用户的 idx 都是 0。
    #   这一轮扩容到 6 片后，老用户**全部**沿用 idx=0 →
    #       片0 = 53375 权重（89 分钟）
    #       片1-5 = 2715（4.5 分钟）各
    #   → 极差 19.78 倍 → 片0 必然超时 → 数据缺失。
    #
    #   同理「缩容」也有问题：prev 里的 idx 可能 >= n，那些用户会被当成新用户重新分配
    #   （这个行为本身可以接受，但会让缓存全落空）。
    #
    #   修法：**当上一轮的分片数与本轮不同时，老用户的台账号不可直接沿用** ——
    #     ① 缩容（prev_max >= n）：超界的按新用户处理（保持原行为）
    #     ② 扩容（prev_max + 1 < n）：旧号只覆盖了前 prev_max+1 片，
    #        把它**线性映射**到新片号空间，让老用户分散到全部片，
    #        而不是全部堆在片 0。
    #   （只有「片数不变」时才真正「永不搬动」，缓存命中率不受影响。）
    _prev_max = -1
    for _uid, _idx in prev.items():
        if isinstance(_idx, int) and _idx > _prev_max:
            _prev_max = _idx
    _scale = None
    _old_n = 0
    if _prev_max >= 0 and (_prev_max + 1) < n:
        # 扩容：把 [0, _prev_max] 映射到 [0, n-1]
        _old_n = _prev_max + 1
        _scale = n / _old_n

    # ⚠ 2026-12-08 根因修复（342 期实测：改 8→14 片后 6 片空转）
    #   原映射 `idx = int(idx * _scale)` 是纯乘法：
    #     8→14（scale=1.75）时 idx 0..7 → {0,1,3,5,7,8,10,12}
    #     → 新片 #2/#4/#6/#9/#11/#13 **永远分不到老作者**
    #   实测 342 期负载 [16521,17217,788,18579,371,15116,372,11228,16651,378,16384,369,18041,378]
    #   → 极差 50.35 倍，7 片几乎空转，整轮只汇总到 578 帖（源站本期 1200+）
    #
    #   修法：**扩容时按用户稳定哈希全域打散**（不做区间映射）。
    #   为什么不保留「老片→相邻新片」：老片本身作者数就不均（实测 122 vs 64），
    #   任何区间映射都会把这个不均衡放大到新片（实测极差仍有 3.9 倍）。
    #   全域哈希的代价是缓存命中率下降（作者换了片，缓存池按片隔离），
    #   但换来的是**负载均衡**——不均衡会导致某些片超时丢数据，那比命中率严重得多。
    #   只有「片数不变」时才真正「永不搬动」，那时缓存命中率完全不受影响。
    def _spread_index(uid: str, old_idx: int) -> int:
        return _stable_hash_index(uid, n)

    # 1) 老用户先就位（**片数不变时永不搬动** —— 这是缓存能不能命中的关键）
    for uid, w in user_weights.items():
        idx = prev.get(uid)
        if isinstance(idx, int) and 0 <= idx < n:
            if _scale is not None:
                # 扩容：单分片时 idx 全是 0，用「用户稳定哈希」打散到各片；
                # 多分片扩容时按「老片区间 + 区间内稳定哈希」打散（见 _spread_index）。
                if _prev_max == 0:
                    idx = _stable_hash_index(uid, n)
                else:
                    idx = _spread_index(uid, idx)
            groups[idx].append(uid)
            loads[idx] += max(1, int(w))
            mapping[uid] = idx

    # 2) 新用户按权重从大到小，塞进最轻的片（平均分配）
    rest = [(uid, max(1, int(w))) for uid, w in user_weights.items() if uid not in mapping]
    rest.sort(key=lambda x: -x[1])
    for uid, w in rest:
        idx = min(range(n), key=lambda i: (loads[i], i))
        groups[idx].append(uid)
        loads[idx] += w
        mapping[uid] = idx

    return groups, mapping


# 一次搬动至少要让「最慢片的新识别张数估计」降这么多（单位：1/100 张），否则不搬。
_LEVEL_MIN_GAIN = 500


def _level_heavy_shards(
    user_groups: list[list[str]],
    user_images: dict[str, int],
    hit_discount: float,
) -> tuple[list[list[str]], list[tuple[str, int, int, int]]]:
    """超载片有界再均衡：从最重片往外搬**整个作者**，每次搬动都必须让最慢片更轻。

    ## ⚠ 2026-12-12 根因修复（12-11 18:00 档 dahkg 13 片实测）

        片     帖    图   新识别   墙钟
        #6     47  2015     688  1066s   ← 整轮 25.9 分钟就卡在这一片
        #7     48  1761     270   374s
        #12   127  1292     535   773s
        其余       887~1129         369~567s

    耗时由「新识别张数」决定，而新识别张数由图数决定。规则「老作者留原片、新作者进
    最轻片」让重片里的老作者永远没人分担：#6 的 2015 张图里有 1506 张属于 4 个老作者。

    ## 怎么搬（每一步都保证本轮不变慢）

    每张图折成「要新识别的量」（单位 1/100 张）：
      · 留在原片的图  = (1 − 命中率)：只有未命中的那部分要识别
      · 本次被搬的图  = 1：缓存池按片隔离，搬过去在新片全部冷识别
    一片的负担 = 该片所有作者之和。反复做：取负担最重的片，在它的作者和其余各片之间
    找「搬完以后两片的较大负担」最小的一对，**且这个值必须比搬之前最重片的负担
    至少低 _LEVEL_MIN_GAIN**；找不到就停。

    · 每次搬动都让最重片更轻 → 本轮最慢片不会因为再均衡变慢（含被搬图的冷识别成本）
    · 搬的是整个作者 → 台账落盘后它固定在新片，下一档起它的图在新片命中缓存
    · 命中率用**上一档的实测值**（调用方传入）。同一期内缓存只增不减，它不会比本档的
      真实命中率高出多少；而把命中率估低（比如一律按 80% 算）会让重片显得比实际重、
      搬得过多 —— 命中率 96% 的档位里，接收片冷识别被搬的图反而比重片原来更慢。
      没有实测值（≤0）→ 估不准就不搬。
    · 搬不动的（放进去会让接收片超过当前最重片）就留下，不硬搬

    返回 (新分组, 搬动列表[(作者, 原片, 新片, 图数)])。
    """
    n = len(user_groups)
    groups = [list(g) for g in user_groups]
    moves: list[tuple[str, int, int, int]] = []
    hit = min(0.95, float(hit_discount or 0.0))
    if n < 2 or hit <= 0.0 or not any(int(v or 0) > 0 for v in user_images.values()):
        return groups, moves
    warm = 100 - round(hit * 100)        # 留在原片的图，每张折算的新识别量
    images = {u: max(0, int(user_images.get(u, 0))) for g in groups for u in g}
    cost: dict[str, int] = {u: warm for g in groups for u in g}   # 每个作者每张图当前的折算量
    load = [sum(cost[u] * images[u] for u in g) for g in groups]

    while True:
        src = max(range(n), key=lambda k: (load[k], -k))
        if len(groups[src]) < 2:
            break
        best = None
        for uid in groups[src]:
            size = images[uid]
            if size <= 0:
                continue
            lighter = load[src] - cost[uid] * size
            for dst in range(n):
                if dst == src:
                    continue
                new = max(lighter, load[dst] + 100 * size)
                if new <= load[src] - _LEVEL_MIN_GAIN and (
                    best is None or (new, -size, dst) < (best[0], -best[1], best[3])
                ):
                    best = (new, size, uid, dst)
        if best is None:
            break
        _, size, uid, dst = best
        groups[src].remove(uid)
        groups[dst].append(uid)
        load[src] -= cost[uid] * size
        load[dst] += 100 * size
        cost[uid] = 100
        moves.append((uid, src, dst, size))

    return groups, moves


def _user_shard_path(state_dir: Path, source: str) -> Path:
    return Path(state_dir) / f"user_shard_{source}.json"


def _load_user_shard(state_dir: Path, source: str) -> dict:
    """读「用户 → 分片」台账（跨轮稳定的依据）。"""
    from . import _guard

    data = _guard.load_json(_user_shard_path(state_dir, source), {})
    mapping = (data or {}).get("userToShard") or {}
    out: dict[str, int] = {}
    for k, v in mapping.items():
        try:
            out[str(k)] = int(v)
        except (TypeError, ValueError):
            continue
    return out


def _save_user_shard(state_dir: Path, source: str, mapping: dict[str, int], period: int, n: int) -> None:
    """保存「用户 → 分片」台账。"""
    from . import _guard

    _guard.save_json(
        _user_shard_path(state_dir, source),
        {
            "period": period,
            "shards": n,
            "updatedAt": _beijing_now_iso(),
            "_note": "按用户分片：同一作者固定落同一片，跨轮稳定；新用户进入当前最轻的片",
            "userToShard": mapping,
        },
    )


def _slice_items(items, shard: int, total: int, sink: dict, planned_ids: set[int] | None = None,
                 mine_users: set[str] | None = None, source: str | None = None):
    """把 items 切成一片：优先按 plan 里算好的均衡分组，没有就退回 id%N。"""
    if isinstance(items, tuple):
        seq, meta = items[0], items[1:]
    else:
        seq, meta = items, ()
    try:
        seq = list(seq)
    except TypeError:
        return items
    sink["total"] = len(seq)
    sink["imagesTotal"] = sum(_item_image_weight(it) for it in seq)
    if mine_users is not None:
        # 按用户分片（方案 3）：一个作者的所有帖子都进同一片；新帖因作者已在本片而自动跟随。
        #
        # ⚠ 2026-11-19 补丁：并上「本片分到的 id」。
        # 原因：单个超大作者（实测 1605 图）LPT 无法拆分 → 该片估算 52.7 分钟（上限 15）
        # → 转移 72% → merge 全量重采 25.8 分钟 → 整轮 55 分。
        # 现在 plan 会把超大作者拆到多片（splitUsers），这些帖靠 planned_ids 落到正确的片，
        # 所以这里必须做并集（否则被拆的帖会被 by-user 过滤掉）。
        _by_user = [it for it in seq if _sender_of(it, source) in mine_users]
        if planned_ids:
            _ids = {int(x) for x in planned_ids}
            _by_id = [it for it in seq if _plan_item_id(it) in _ids and it not in _by_user]
            if _by_id:
                _by_user.extend(_by_id)
                sink["mode"] = "by-user+split"
        picked = _by_user
        sink["mode"] = sink.get("mode") or "by-user"
        if not picked and seq and planned_ids:
            # 兜底（2026-11-17 事故）：按用户取到空片时，若 plan 里有本片的帖子 id 列表，就退回按 id 取。
            # 否则空列表会让模块直接报「列表里没有 X 期的帖子」并让整个分片 job 失败。
            fallback = [it for it in seq if _plan_item_id(it) in planned_ids]
            if fallback:
                sink["mode"] = "by-user(empty)->planned-ids"
                picked = fallback
                log(
                    f"[shard] ⚠ 按用户切片为空（{len(mine_users)} 个作者都不在列表里），"
                    f"已退回按 plan 的帖子 id 取到 {len(fallback)} 帖，避免空片失败"
                )
    elif planned_ids is not None:
        picked = [it for it in seq if _plan_item_id(it) in planned_ids]
        sink["mode"] = "planned-ids"
    else:
        # 方案 3 cleanup：删掉「按 ID 取模」兜底。
        # 取模会让每次运行的归属漂移（缓存命中率低、无法复现），
        # 而且和 plan 的分组冲突时是**静默**错误 —— 宁可直接失败。
        raise SystemExit(
            "[shard] ❌ 没有分片依据：plan 里既没有按用户分组（shards）也没有分组（shardPlan.groups）。"
            "拒绝用「按 ID 取模」兜底（会静默漂移）。请检查 plan 阶段。"
        )
    # ---- T2：补齐「plan 里有、扫列表没返回」的漏帖（分页抖动）----
    # 依据 T0 实测：按 id 抓详情即可构造出同形状的列表行，不必等 merge。
    if planned_ids:
        period_hint = 0
        for _it in seq:
            period_hint = int((_it or {}).get("period") or (_it or {}).get("qs") or 0)
            if period_hint:
                break
        picked, _failed_ids = _fill_missing_items(
            source or "", picked, planned_ids, period_hint, log
        )
        if _failed_ids:
            # 补不上的交 merge（unfinished 机制），不在这里死磕
            sink["missingIds"] = _failed_ids

    sink["picked"] = len(picked)
    sink["imagesPicked"] = sum(_item_image_weight(it) for it in picked)
    # ⚠ 2026-12-02：本片负责的帖子 ID 清单。
    #   仅用于「日志口径修正」——让 shard 结束行能按 postCost 打印**真实图数**
    #   而不是把 `imagesPicked`（秒×10 权重）冒充成图数（实测差 15.8 倍）。
    try:
        sink["pickedIds"] = [_plan_item_id(it) for it in picked if _plan_item_id(it)]
    except Exception:  # noqa: BLE001 - 纯日志用，失败不影响主流程
        sink["pickedIds"] = []
    return (picked, *meta) if meta else picked


# 补齐漏帖的上限（异常情况保护：漏帖通常 <10，若上百帖说明别处有问题，不在这里死磕）
_MISSING_FIX_MAX = 50


def _row_dahkg(raw: dict, period: int) -> dict:
    """dahkg：顶层 11 字段 + `_raw`（27 字段，T0 实测）。"""
    def ai(v, d=0):
        try:
            return int(v)
        except (TypeError, ValueError):
            return d

    return {
        "tid": ai(raw.get("singaporeId")),
        "userid": ai(raw.get("senderId")),
        "qs": ai(raw.get("periods"), period) or int(period or 0),
        "title": raw.get("title") or "",
        "zhaiyao": raw.get("content") or "",
        "readNum": ai(raw.get("browsePoint")),
        "huifushu": ai(raw.get("replyPoint")),
        "time": "",
        "head": raw.get("headImg") or "",
        "username": raw.get("nickname") or "",
        "_raw": dict(raw),
    }


def _row_aocai(tiezi: dict, period: int) -> dict:
    """aocai：20 字段（`imgs` 是 **str**，不是 list —— T0 实测）。"""
    def ai(v, d=0):
        try:
            return int(v)
        except (TypeError, ValueError):
            return d

    return {
        "tid": ai(tiezi.get("tid")),
        "userid": ai(tiezi.get("userid")),
        "qs": ai(tiezi.get("qs"), period) or int(period or 0),
        "title": tiezi.get("title") or "",
        "imgs": tiezi.get("imgs") if isinstance(tiezi.get("imgs"), str) else "[]",
        "imgurl": tiezi.get("imgurl") or "",
        "zhaiyao": tiezi.get("zhaiyao") or "",
        "readNum": ai(tiezi.get("readNum")),
        "huifushu": ai(tiezi.get("huifushu")),
        "time": tiezi.get("time") or "",
        "head": tiezi.get("head") or "",
        "username": tiezi.get("username") or "",
    }


def _row_tuku(raw: dict, period: int) -> dict:
    """tuku：43 字段全集；`picture`(dict) 必须转成 `pictureList`(list) —— build_post 读后者。"""
    row = dict(raw)
    pic = raw.get("picture")
    row["pictureList"] = [pic] if isinstance(pic, dict) else (raw.get("pictureList") or [])
    if not int(row.get("period") or 0):
        row["period"] = int(period or 0)      # 期号必须有效，否则 main 会当非本期丢掉
    row["periodStr"] = str(row.get("period") or period)
    row.setdefault("isCompete", 0)
    row.setdefault("updateTime", raw.get("createTime") or "")
    row.setdefault("commentCount", raw.get("commentCount") or 0)
    row.setdefault("clickCount", raw.get("clickCount") or 0)
    row.setdefault("top", raw.get("top") or 0)
    row.setdefault("highQuality", raw.get("highQuality") or 0)
    return row


def _fetch_missing_row(source: str, aid: int, period: int) -> tuple[dict | None, bool]:
    """按 id 抓详情，构造一条与 `_patch_shard` 的 items 同形状的列表行。

    返回 `(row, absent)`：
      · row 非空 → 补齐成功
      · row 为 None 且 absent=True → 源站明确说这帖不存在/已删除（按源站删帖处理，不重试、不算未完成）
      · row 为 None 且 absent=False → 网络/接口类失败（调用方有限次重试，仍失败才算未完成）
    """
    try:
        if source == "dahkg":
            from core import dahkg

            raw = dahkg.fetch_detail(int(aid)) or {}
            return (_row_dahkg(raw, period) if raw else None), False

        if source == "aocai":
            from core import forum as _fm

            detail = _fm.fetch_thread_detail(
                int(aid), 0, include_replies=True, delay=0.0, max_pages=50
            ) or {}
            tiezi = detail.get("tiezi") or {}
            return (_row_aocai(tiezi, period) if tiezi else None), False

        from core import scraper as _sm

        raw = _sm.api_get("/unite49/h5/article/detail", {"articleId": int(aid)}) or {}
        for wrapper in ("data", "result", "article"):
            if isinstance(raw.get(wrapper), dict):
                raw = raw[wrapper]
                break
        return (_row_tuku(raw, period) if raw else None), False
    except Exception as exc:  # noqa: BLE001 - 单帖补齐失败不该拖垮分片
        from . import _reconcile as _rec_miss

        absent = _rec_miss._classify_probe_error(exc) == "absent"
        log_line = (
            f"[shard] 📌 补齐 {source}#{aid} 源站明确无此帖（不存在/已删除）：{type(exc).__name__}: {exc}"
            if absent else
            f"[shard] ⚠ 补齐 {source}#{aid} 失败：{type(exc).__name__}: {exc}"
        )
        try:
            print(log_line, flush=True)
        except Exception:  # noqa: BLE001
            pass
        return None, absent


def _fill_missing_items(source: str, picked: list[dict], planned_ids, period: int, log) -> tuple[list[dict], list[int]]:
    """把「planned_ids 里有、picked 里没有」的帖按 id 补齐。返回 (新 items, 补不上的 id 列表)。"""
    if not planned_ids:
        return picked, []

    def _id_of(it: dict) -> int:
        for k in ("articleId", "tid", "singaporeId", "id"):
            v = (it or {}).get(k)
            try:
                if v is not None:
                    return int(v)
            except (TypeError, ValueError):
                continue
        return 0

    got = {_id_of(it) for it in picked}
    missing = sorted(int(x) for x in planned_ids if int(x) not in got)
    if not missing:
        log(f"[shard] ✅ 扫列表 {len(picked)} 帖 = plan 本片 {len(planned_ids)} 帖（无漏帖）")
        return picked, []

    # ⚠ 2026-11-24 根因修复（run 45312401858 实测：tuku 分片 #1 报
    #   `UnboundLocalError: cannot access local variable '_MISSING_FIX_BUDGET'`
    #   → 模块异常 → 本片 0 帖 → merge 缺 517 帖 → 整轮失败）：
    #   上一轮我把 `_MISSING_FIX_BUDGET` 的定义写在了**日志使用之后**，
    #   Python 把它当局部变量 → 首次使用即 UnboundLocalError。
    #   现在把定义提到最前面（在 todo/log 之前）。
    # 补抓的总时间预算（秒）。超时后剩余 ID 如实写 unfinished，不再硬编码条数。
    try:
        _MISSING_FIX_BUDGET = float(os.environ.get("HUB_MISSING_FIX_SEC", "300") or 300)
    except (TypeError, ValueError):
        _MISSING_FIX_BUDGET = 300.0

    # ⚠ 2026-11-23 根因修复（数据完整性专项审计发现）：
    #   原代码 `_MISSING_FIX_MAX = 50` → `todo = missing[:50]`，
    #   且 `failed += missing[50:]` 把这 106 帖**一次详情请求都不发**就判死。
    #   而 unfinished 补抓链本身是断的（raise SystemExit 在收集之前），
    #   → 这些帖永久丢失，且按 ID 升序每轮丢同一批。
    #
    #   现在：不再硬截断，每条 ID 都尝试。
    #   用「已用时间」做软保护（不是硬上限）：补抓累计超过 _MISSING_FIX_BUDGET 秒
    #   才停手，把**剩下的**如实写 unfinished（此时是「时间真不够」，不是「故意不试」）。
    todo = list(missing)
    log(
        f"[shard] ⚠ 扫列表漏 {len(missing)} 帖（分页抖动），按 id 逐个抓详情补齐"
        f"（上限按时间 {_MISSING_FIX_BUDGET:.0f}s，不按条数截断）"
    )

    # ⚠ 2026-11-21 根因修复（run 44913469222 实测缺 1 帖 3230714）：
    #   分片扫列表漏 1 帖后按 id 补抓，但源站 `/getbbsreply` 那一刻返回非 JSON
    #   （Expecting value: line 1 column 1 (char 0)）→ 只试一次就放弃 →
    #   写 unfinished 交 merge → merge 是 summary 模式（MAG 只汇总，不采集）
    #   → 补不了 → 缺 1 帖 → 整轮失败。
    #
    #   这是**源站瞬时故障**（不是我方逻辑错），正确做法是对「同一个已确认失败的
    #   具体帖子」做**有限次**带退避的重试：
    #     · 次数固定 3，不随失败增长
    #     · 只重试失败的那几帖，不重跑整个分片
    #     · 3 次仍失败 → 如实写 unfinished 并明确报错（不静默、不降级）
    #   这不是「靠加重试掩盖结构性问题」，而是消化外部瞬时抖动；
    #   结构性缺口仍有完整的上报与拦截路径。
    _REFILL_TRIES = 3
    _REFILL_BACKOFF = (1.0, 2.0)

    fixed = 0
    failed: list[int] = []
    deleted: list[int] = []
    _fix_t0 = time.time()
    _skipped_by_time: list[int] = []
    for _idx, aid in enumerate(todo):
        # 时间软保护：超过预算就停手，剩下的如实记录（不是静默丢弃）
        if time.time() - _fix_t0 > _MISSING_FIX_BUDGET:
            _skipped_by_time = todo[_idx:]
            log(
                f"[shard] ⚠ 补抓已用 {time.time() - _fix_t0:.0f}s（预算 {_MISSING_FIX_BUDGET:.0f}s），"
                f"剩余 {len(_skipped_by_time)} 帖如实写 unfinished 交后续处理"
            )
            break
        row = None
        absent = False
        for _try in range(_REFILL_TRIES):
            row, absent = _fetch_missing_row(source, aid, period)
            if row or absent:
                break
            if _try < _REFILL_TRIES - 1:
                _wait = _REFILL_BACKOFF[min(_try, len(_REFILL_BACKOFF) - 1)]
                log(f"[shard] 补抓 {source}#{aid} 第 {_try + 1} 次失败，{_wait:.0f}s 后重试（源站瞬时故障）")
                time.sleep(_wait)
        if not row and not absent:
            log(f"[shard] ⚠ 补抓 {source}#{aid} 连续 {_REFILL_TRIES} 次失败（源站持续不可用）")
        if row:
            picked.append(row)
            fixed += 1
        elif absent:
            deleted.append(aid)
        else:
            failed.append(aid)
    # 时间预算用尽而跳过的，也算「未补上」（如实上报，不静默）
    if _skipped_by_time:
        failed += _skipped_by_time
    log(
        f"[shard] ✅ 已补齐 {fixed}/{len(todo)} 帖"
        + (f"；源站已删/不存在 {len(deleted)} 帖（按源站删帖处理，不计未完成）："
           f"{deleted[:8]}" if deleted else "")
        + (f"；未补上 {len(failed)} 帖（含时间预算跳过 {len(_skipped_by_time)} 帖）："
           f"{failed[:8]}" if failed else "")
    )
    return picked, failed


def _patch_shard(source: str, shard: int, total: int, sink: dict, planned_ids: set[int] | None = None,
                 mine_users: set[str] | None = None):
    """给该源的「列表取数函数」打补丁，只保留本片的帖子。

    ## 为什么用「打补丁 + 进程内跑原生 CLI」而不是重写采集流程
    三源的采集流程差异极大（tuku 有 details/replies/ocr 三段独立缓存；
    aocai 走 collect_forum_posts；dahkg 自带 collect_posts）。
    如果我按文档逐个复刻，任何一处顺序/参数不同都会让 merge 产物与串行版**不一致**，
    而这正是分片要证明的东西。这里改成：**只切列表结果**，下游全部走模块自己的代码，
    语义天然一致。

    补丁只影响本进程（分片 job）；merge job 用 subprocess 跑完整流程，不受影响。
    """
    if shard < 0 or total <= 1:
        return None
    originals = []

    def wrap(mod, name: str):
        original = getattr(mod, name, None)
        if original is None:
            return
        def patched(*a, **kw):
            # ⚠ 2026-12-11：分片只需要本片那几十帖，却扫全部页 × 3 轮。
            #   实测分片 dahkg#7（run 48547978180）扫 **201 页** 只处理 46 帖
            #   → 该片「其他 323.5 秒」的主因。
            #   把 planned_ids 传给 scan_period，收齐就提前停（缺一个则照常扫完）。
            #   ⚠ 只有 dahkg 的 scan_period 支持该参数；其他源不传，行为不变。
            if planned_ids and name == "scan_period" and source == "dahkg":
                kw["stop_when_ids"] = set(planned_ids)
            return _slice_items(original(*a, **kw), shard, total, sink, planned_ids=planned_ids,
                                 mine_users=mine_users, source=source)
        setattr(mod, name, patched)
        originals.append((mod, name, original))

    if source == "dahkg":
        from core import dahkg
        wrap(dahkg, "scan_period")
    elif source == "aocai":
        from core import forum as forum_mod
        wrap(forum_mod, "scan_period")
    elif source == "tuku":
        from core import scraper
        wrap(scraper, "fetch_period_posts")
        wrap(scraper, "fetch_latest_posts")
    return originals


def _run_module_main(module: str, argv: list[str]) -> int:
    """在**当前进程**里调用模块自己的 `main()`（这样打上去的补丁才生效）。

    踩坑记录（2026-11-16 实测）：先用 `runpy.run_module(module, run_name="__main__")`，
    结果切片补丁完全没生效 —— 因为 runpy 把模块代码执行在**独立的 `__main__` 命名空间**里，
    而我的补丁打在 `core.scraper` 这个模块对象上，两者不是同一个 globals。
    改成 `import_module(...).main()` 后，`main()` 内部的非限定名（如 `fetch_period_posts`）
    正是从被补丁的模块 globals 里取，切片才生效。
    """
    import importlib

    mod = importlib.import_module(module)
    entry = getattr(mod, "main", None)
    if entry is None:
        raise SystemExit(f"[错误] {module} 没有 main()，无法在进程内调用")

    old_argv = sys.argv
    sys.argv = [module, *argv]
    code = 0
    try:
        result = entry()
        if isinstance(result, int):
            code = result
    except SystemExit as exc:
        if isinstance(exc.code, str):
            log(f"[shard] 模块退出：{exc.code}")
            code = 1
        else:
            code = int(exc.code or 0)
    except Exception as exc:  # noqa: BLE001
        # ⚠️ 2026-11-17 事故：模块可能抛 RuntimeError（如「澳彩交流版块没有 XXX 期的帖子」），
        # 原来只 catch SystemExit，异常会**直接冲出 do_shard**，导致后面
        # 「空片不计失败」的判断完全没机会执行、整个分片 job 变 failure。
        # 这里统一收敛成非 0 退出码，交给调用方按「空片/失败」判断。
        log(f"[shard] 模块抛异常：{type(exc).__name__}: {exc}")
        code = 1
    finally:
        sys.argv = old_argv
    return code


def _install_diag_probes() -> dict:
    """给「OCR 纯识别」与「图片下载」各装一个计时探针（仅本进程、仅 cloud 侧）。

    ## 为什么需要（2026-11-17 用户要求先分清 CPU 异构 / 网络异构）
    之前我用日志里的 `[OCR] 识别进度 … 已用 Ns` 算吞吐，那是**OCR 阶段自计时**，
    而模块的媒体流水线是「边下边识」重叠的 → 该数字混入了下载等待，不能据此断定是 CPU 慢。
    这里直接在函数边界计时：`analyze_image` 的累计秒数就是**纯识别**，
    `download_images` 的累计秒数就是**纯下载**。

    返回的 stats 由调用方读取（shard 结束时写进 artifact）。
    """
    import importlib

    stats = {
        "ocr": {"calls": 0, "seconds": 0.0},
        "download": {"calls": 0, "seconds": 0.0},
        "patched": {"ocr": [], "download": []},
    }

    def wrap(mod_name: str, attr: str, key: str) -> None:
        """包裹该模块**当前**持有的那个函数。

        ⚠️ 踩坑记录（2026-11-17）：最初只包裹 `core.ocr.analyze_image`，
        再要求「其它模块的属性 is 原始函数」才包裹。结果 `do_shard` 里
        `_patch_shard` **先**导入了 core 模块（那时异常/正常已绑定原始函数），
        之后安装探针就判断失败 → 只有 core.ocr 被包裹，dahkg 那条
        `scraper.ocr_post_images → analyze_image` 路径实际没被测到。
        改成「各自包裹自己的当前绑定」后与导入顺序无关，也不会重复计数
        （每个模块的调用只会经过它自己的那层包装）。
        """
        try:
            mod = importlib.import_module(mod_name)
        except Exception:  # noqa: BLE001 - 模块不存在就跳过
            return
        cur = getattr(mod, attr, None)
        if cur is None or getattr(cur, "_diag_wrapped", False):
            return

        def timed(*a, **kw):
            t0 = time.perf_counter()
            try:
                return cur(*a, **kw)
            finally:
                stats[key]["calls"] += 1
                stats[key]["seconds"] += time.perf_counter() - t0

        timed._diag_wrapped = True  # type: ignore[attr-defined]
        setattr(mod, attr, timed)
        stats["patched"][key].append(f"{mod_name}.{attr}")

    for m in ("core.ocr", "core.scraper", "core.forum", "core.dahkg",
              "core.history", "core.backfill", "core.ocr_samples"):
        wrap(m, "analyze_image", "ocr")
    for m in ("core.scraper", "core.forum", "core.history", "core.backfill"):
        wrap(m, "download_images", "download")

    # ⚠ 2026-12-01 根因修复（**分片耗时暴涨、预算模型失准的真根因**）：
    #   上面的探针只包裹**主进程**的 analyze_image。但 OCR 实际跑在
    #   `ProcessPoolExecutor` 的**子进程**里（core/scraper.py 的 _run_ocr_pool），
    #   子进程内的调用主进程探针**永远看不到** →
    #       diag["ocr"]["calls"] 恒为 0、seconds 恒为 0 →
    #       日志写成 `OCR 0.0s（0 次新识别 = 全部命中缓存）`
    #   于是 run_seconds - ocr_s - dl_s 把全部 OCR 时间算进「其他」：
    #       实测 12-01 15:00 dahkg#4：
    #         日志 `[OCR] 完成 165 张：新识别 154`（真做了 154 次）
    #         diag `OCR 0.0s（0 次新识别 = 全部命中缓存）`   ← 假
    #         `本片总耗时 1888.5s = OCR 0.0s + 下载 39.0s + 其他 1849.5s`
    #   后果：budget 按「OCR 不耗时」算分片容量 → 估大 → 跑不完 → SIGTERM
    #         → 下一档排队 → 用户看到「每档都要 40+ 分钟」。
    #
    #   修法（不改变任何识别行为，只补统计）：
    #     ① core/ocr.py::ocr_task 在子进程里就地计时，随 result 返回 `ocrSeconds`
    #     ② core/scraper.py 把每张图的 `ocrSeconds` 累加进 ocr_post_images 的
    #        `timing.ocr`（该值本来就有，只是没被 runner 读到）
    #     ③ 这里补一条兜底通道：包裹 ocr_post_images，读它返回的 timing.ocr，
    #        与探针结果**取较大值**（两者测的是同一件事，探针漏了子进程）
    #   ⚠⚠ 2026-12-01 二次修复（第一次只包了 core.scraper，实测无效）：
    #       `core/forum.py` L38 是 `from .scraper import ocr_post_images`，
    #       把函数**直接绑定**到自己命名空间；dahkg 走 `forum.process_media`
    #       → 调的是 `forum.ocr_post_images`，不是 `scraper.ocr_post_images`。
    #       只改 scraper 属性时 forum 仍指向原函数 → 探针不生效。
    #       （与 L2285-2291 记录的「各自包裹自己的当前绑定」是同一类坑。）
    #       所以必须遍历**所有持有该函数的模块**，逐个替换。
    try:
        import importlib as _il

        def _make_timed(fn):
            """把一个 ocr_post_images 包成计时版。"""

            def _timed_opi(*a, **kw):
                t0 = time.perf_counter()
                ret = fn(*a, **kw)
                wall = time.perf_counter() - t0
                sub = 0.0
                try:
                    sub = float((ret or {}).get("timing", {}).get("ocr") or 0.0)
                except (TypeError, ValueError, AttributeError):
                    sub = 0.0
                # 取较大值：探针只测主进程，子进程耗时必须补进来
                if sub > stats["ocr"]["seconds"]:
                    stats["ocr"]["seconds"] = sub
                if stats["ocr"]["calls"] <= 0 and sub > 0:
                    stats["ocr"]["calls"] = 1
                    stats["ocr"]["callsEstimated"] = True
                stats["ocr"]["wallSeconds"] = (
                    stats["ocr"].get("wallSeconds", 0.0) + wall
                )
                # ⚠ 2026-12-09 根因修复（假统计）：
                #   `ocr_post_images` 一直返回**真实**的 `cache_hit` / `cache_miss`
                #   （core/scraper.py L6081-6083），但这里只读了 `timing.ocr`，
                #   真实命中数被丢掉 → 分片 json 的 `ocrHitRate` 只能填**假设值 0.35**。
                #
                #   实测（12:00 档 run 48225085626 分片 dahkg#7）：
                #     json: ocrCacheHit 10132（全局缓存池条数，不是本片命中）
                #          ocrCacheMiss 0（恒为 0）
                #          ocrHitRate 0.35（假设值）
                #     实际: 本片 1058 张图，索引命中 173 张（16%），新识别 429 张
                #     日志: 「[OCR] 完成 262 张：新识别 156，缓存命中 106」
                #
                #   后果是**假数据自循环**：merge 读 35% → 写回 hitrate_<源>.json
                #   → 下一轮 plan/shard 读它当「实测命中率」→ 永远是 35%。
                #   实测两轮 merge 都报「命中率中位 35%（35%-35%，14 片）」
                #   —— 14 片全同值，说明是常量不是实测。
                #
                #   修法：把真实命中数累加进 stats，供分片 json 如实上报。
                try:
                    _hit = int((ret or {}).get("cache_hit") or 0)
                    _miss = int((ret or {}).get("cache_miss") or 0)
                except (TypeError, ValueError, AttributeError):
                    _hit = _miss = 0
                stats["ocr"]["cacheHit"] = stats["ocr"].get("cacheHit", 0) + _hit
                stats["ocr"]["cacheMiss"] = stats["ocr"].get("cacheMiss", 0) + _miss
                return ret

            _timed_opi._diag_wrapped = True  # type: ignore[attr-defined]
            return _timed_opi

        #: 所有可能 `from .scraper import ocr_post_images` 的模块
        _OPI_HOLDERS = (
            "core.scraper", "core.forum", "core.dahkg",
            "core.history", "core.backfill", "core.analysis",
        )
        for _mn in _OPI_HOLDERS:
            try:
                _m = _il.import_module(_mn)
            except Exception:  # noqa: BLE001 - 模块不存在就跳过
                continue
            _cur = getattr(_m, "ocr_post_images", None)
            if _cur is None or getattr(_cur, "_diag_wrapped", False):
                continue
            setattr(_m, "ocr_post_images", _make_timed(_cur))
            stats["patched"]["ocr"].append(f"{_mn}.ocr_post_images")
    except Exception:  # noqa: BLE001 - 统计兜底失败不能影响分片运行
        pass

    # ⚠ 2026-12-08 根因修复（diag 把下载耗时记成 0.0s）：
    #   `download_images` 跑在 forum.py 的**下载线程**里，主线程 `_fut.result(timeout=)`
    #   超时后不等它就往下走 → 打印 diag 时那次调用还没返回 →
    #   探针的 `seconds` 仍是 0 → 实测 sh0.log 写「下载 0.0s」而真实 448.1s，
    #   把 448s 全算进「其他」，掩盖了「慢的是下载不是 OCR」。
    #   修法与上面的 ocr_post_images 同样：包裹所有持有 download_images 的模块，
    #   读它返回的 `timing.download`，与探针结果**取较大值**。
    #   ⚠ 同样必须遍历所有 `from .scraper import download_images` 的模块
    #   （core/forum.py 就是这样绑定的，只改 scraper 属性对 dahkg 无效）。
    try:
        import importlib as _il2

        def _make_timed_dl(fn):
            def _timed_dl(*a, **kw):
                t0 = time.perf_counter()
                ret = fn(*a, **kw)
                wall = time.perf_counter() - t0
                sub = 0.0
                try:
                    sub = float((ret or {}).get("timing", {}).get("download") or 0.0)
                except (TypeError, ValueError, AttributeError):
                    sub = 0.0
                if sub > stats["download"]["seconds"]:
                    stats["download"]["seconds"] = sub
                if stats["download"]["calls"] <= 0 and sub > 0:
                    stats["download"]["calls"] = 1
                    stats["download"]["callsEstimated"] = True
                stats["download"]["wallSeconds"] = (
                    stats["download"].get("wallSeconds", 0.0) + wall
                )
                return ret

            _timed_dl._diag_wrapped = True  # type: ignore[attr-defined]
            _timed_dl._diag_backfill = True  # type: ignore[attr-defined]
            return _timed_dl

        _DL_HOLDERS = (
            "core.scraper", "core.forum", "core.dahkg",
            "core.history", "core.backfill",
        )
        for _mn in _DL_HOLDERS:
            try:
                _m = _il2.import_module(_mn)
            except Exception:  # noqa: BLE001 - 模块不存在就跳过
                continue
            _cur = getattr(_m, "download_images", None)
            # ⚠ 判据必须是 `_diag_backfill` 而不是 `_diag_wrapped`：
            #   上面的 `wrap()`（L2474）已经给 download_images 打过 `_diag_wrapped`，
            #   用它判会全部跳过 → 回传通道完全不生效（OCR 侧没这问题是因为
            #   ocr_post_images 不在 wrap 列表里）。
            if _cur is None or getattr(_cur, "_diag_backfill", False):
                continue
            setattr(_m, "download_images", _make_timed_dl(_cur))
            stats["patched"]["download"].append(f"{_mn}.download_images")
    except Exception:  # noqa: BLE001 - 统计兜底失败不能影响分片运行
        pass

    return stats


def _cpu_model() -> str:
    """读 CPU 型号（判断是不是所有 runner 同型号）。"""
    try:
        out = subprocess.run(["lscpu"], capture_output=True, text=True, timeout=15)
        for line in (out.stdout or "").splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except Exception:  # noqa: BLE001
        pass
    return "unknown"


def _ocr_micro_benchmark(out_root: Path, limit: int = 3) -> dict:
    """预热后对 3 张真实图做纯 OCR，返回每张秒数（用于横向比较 runner 算力）。"""
    import importlib

    try:
        from core import ocr as ocr_mod
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}"}
    analyze = getattr(ocr_mod, "analyze_image", None)
    if not analyze:
        return {"error": "core.ocr 没有 analyze_image"}
    imgs: list[Path] = []
    for pat in ("*.png", "*.jpg", "*.jpeg", "*.webp"):
        imgs += list(Path(out_root).rglob(pat))
        if len(imgs) >= limit * 4:
            break
    imgs = imgs[:limit]
    if not imgs:
        return {"error": "找不到可测的图片"}
    seconds: list[float] = []
    cache_dir = Path(out_root) / ".cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    try:
        analyze(str(imgs[0]), 0, str(cache_dir))   # 预热：把引擎拉起来
        for img in imgs:
            t0 = time.perf_counter()
            analyze(str(img), 0, str(cache_dir))
            seconds.append(round(time.perf_counter() - t0, 3))
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}", "done": seconds}
    return {
        "images": len(seconds),
        "seconds": seconds,
        "median": sorted(seconds)[len(seconds) // 2] if seconds else 0,
    }


#: 探针结果缓存（同进程只测一次）
def _install_sigterm_surrender(work: Path, source: str, shard_index: int,
                                planned_ids: set[int], log) -> bool:
    """装 SIGTERM 处理器：把「预算用完」变成**优雅投降**而不是被 SIGKILL。

    ## 为什么需要（2026-11-19 实测事故）
    分片跑到 25 分钟被 GitHub job timeout **SIGKILL** → 没写 unfinished、没建产物、判 failure。
    改成 workflow 用 `timeout --signal=SIGTERM --kill-after=30 1440`（24 分钟）后，
    SIGTERM 是**可捕获**的，于是可以：
        写 unfinished（保守：本片全部 planned_ids 都写，merge 会去重）→ `SystemExit(0)`
    `_run_module_main` 的 `except SystemExit: code = int(exc.code or 0)` 会把它当成
    「模块正常退出 0」→ do_shard 继续收尾写分片 json → 返回 0 → **分片判 success**。

    ## 牺牲与收益
    牺牲：本片没做完的活（但那部分本来就会由 merge 的 unfinished 机制补抓）
    收益：分片不被 kill、整轮 < 40 分钟、publish 能执行（数据入库）

    返回 True 表示装上了（Windows 主线程也支持 Python 级 SIGTERM 处理）。
    """
    import signal as _signal

    # ⚠ 2026-11-24 根因修复（run 45322057434 实测：handler 被**反复触发** 3 次，
    #   后两次报 FileNotFoundError）：
    #   日志实录：
    #     [shard] ⚠ 收到 SIGTERM（预算用完），写 unfinished 后优雅退出   × 3
    #     [shard] ⚠ 写 unfinished 失败：FileNotFoundError: .../work/unfinished/  × 2
    #   原因：`timeout --signal=SIGTERM --kill-after=30` 会按进程组投递信号，
    #   加上下载/OCR 的 daemon 线程仍在跑，handler 被多次调用。
    #   第一次成功写了（artifact 里确实有 unfinished 文件），
    #   之后 workflow 打包上传完 artifact、清理了 work/，第二三次就 FileNotFoundError。
    #
    #   修复：① **幂等保护**（只处理第一次）
    #         ② 用绝对路径 + os.makedirs（不依赖 cwd）
    _surrender_done = {"done": False}

    def handler(signum, frame):  # noqa: ARG001 - signal 签名固定
        if _surrender_done["done"]:
            # 已经处理过一次（工作目录可能已被清理），直接退出，不重复写
            raise SystemExit(0)
        _surrender_done["done"] = True
        log("[shard] ⚠ 收到 SIGTERM（预算用完），写 unfinished 后优雅退出")
        try:
            # ⚠ 必须在这里 import：`_guard` 只在 do_shard 函数内导入过，模块级没有。
            # 2026-11-19 踩坑：handler 里直接用 `_guard` → NameError 被 except 吞掉
            # → 文件没写、只打了「写 unfinished 失败」 → 分片「优雅退出」但交付物缺失。
            from . import _guard
            # 用绝对路径（Path.resolve 会读 cwd，这里先绝对化再拼）
            _work_abs = Path(os.path.abspath(str(work)))
            _unf_dir = _work_abs / "unfinished"
            try:
                os.makedirs(str(_unf_dir), exist_ok=True)
            except Exception:  # noqa: BLE001 - 已存在或权限问题，交给下面写时暴露
                pass
            _unf_path = _unf_dir / f"unfinished_{source}_{shard_index}.json"
            # ⚠ 2026-12-05 根因修复（run 47336375657 实测：dahkg 缺 46 帖，7+39 精确对账）：
            #   容量截断（下方 `planned_ids = set(taken)`）会先把 rest_ids 写进 unfinished，
            #   而 SIGTERM handler 原来拿的是**已被改成 taken** 的 planned_ids，
            #   于是 handler 一触发就用「已处理的帖」覆盖「未处理的缺口」，把缺口抹掉。
            #   实测：
            #     shard#1 容量截断 7 帖 → SIGTERM 覆盖写 131 帖（= taken）
            #     shard#2 容量截断 39 帖 → SIGTERM 覆盖写 139 帖（= taken）
            #   7 + 39 = 46 ←→ merge 报「缺失的 46 帖」精确相等。
            #   merge 读到 356 帖 = 24+131+139+26+7+13+5+11，补抓 86/86 成功的
            #   正是没被覆盖的 6 片合计 86 帖；被覆盖的两片永远补不到 → 整轮 failure。
            #
            #   修法：改成**并集**——读回已有文件的 ids 与新 ids 合并后再写。
            #   这样无论传进来的是「完整计划」还是「退化路径的空集」，都不会丢缺口；
            #   多登记的帖由 merge 的 `x not in got_ids` 过滤，不会误补抓。
            _ids = {int(x) for x in (planned_ids or [])}
            try:
                _prev = json.loads(_unf_path.read_text(encoding="utf-8"))
                _ids |= {int(x) for x in (_prev.get("ids") or [])}
            except Exception:  # noqa: BLE001 - 无旧文件/解析失败都按无旧记录处理
                pass
            _guard.save_json(
                _unf_path,
                {
                    "source": source,
                    "shard": shard_index,
                    "ids": sorted(_ids),
                    "reason": "SIGTERM（分片预算用完，workflow 的 timeout 触发）",
                    "ts": _beijing_now_iso(),
                },
            )
            log(f"[shard] ✅ unfinished 已写（{len(_ids)} 帖），merge 会补抓")
        except Exception as exc:  # noqa: BLE001 - 写盘失败也要正常退出
            log(f"[shard] ⚠ 写 unfinished 失败：{type(exc).__name__}: {exc}")
        raise SystemExit(0)          # 正常退出 → 分片判 success

    try:
        _signal.signal(_signal.SIGTERM, handler)
        return True
    except Exception as exc:  # noqa: BLE001 - 非主线程/平台不支持时降级
        log(f"[shard] ⚠ 装 SIGTERM handler 失败（{type(exc).__name__}），仍由 job timeout 兜底")
        return False


def _find_ocr_cache_dir(work: Path, out_root: Path) -> Path | None:
    """找本源本期的 `.cache` 目录（分片启动时只有本期缓存被铺回）。

    返回 `.../.cache`（其下有 `ocr/`），找不到返回 None。
    多期并存时取「ocr 里 json 最多」的那个 —— 命中当期的概率最大。
    """
    best: Path | None = None
    best_n = -1
    for cand in Path(out_root).rglob(".cache"):
        if not cand.is_dir():
            continue
        ocr_dir = cand / "ocr"
        n = sum(1 for q in ocr_dir.glob("*.json")) if ocr_dir.exists() else 0
        if n > best_n:
            best, best_n = cand, n
    return best


def _pick_within_budget(
    ids: list[int], cost: dict, per_image_seconds: float, budget_seconds: float,
    hit_rate: float = 0.0,
) -> tuple[list[int], list[int]]:
    """按预算挑出本机要处理的帖子，其余留给 merge。

    ## ⚠ 2026-11-21 根因修复（run 44867937884 实测）
    原实现用「每图未命中成本 × 全部图片数」估算，**忽略缓存命中率**：
    ```
    [shard] 本片 642 图，缓存命中 206（32%），有效 3.910 秒/次
    [shard] 反推未命中成本 5.755 秒/次
    → 估算 642 × 3.910 = 2510 秒 = 41.8 分钟（上限 15）
    → 只处理 46 帖，7 帖写 unfinished 交 merge
    ```
    而实测：
    ```
    [diag] 本片总耗时 243.4s = OCR 0.0s（全部命中缓存） + 下载 2.5s + 其他 240.9s
    ```
    **估算高估 10 倍**，导致不必要的截断；而 summary 模式的 merge **不做采集**，
    无法补抓 unfinished → 13 片合计缺 39 帖 → 完整性防线拦截 → 整轮失败。

    ## 修法
    按「命中率」折算期望成本：
      expected = n_img × (hit_rate × HIT_SEC + (1 - hit_rate) × per_image_seconds)
    其中 HIT_SEC ≈ 0.05 秒（读一个 OCR JSON，不是重新推理）。

    ## 保守兜底
    hit_rate 未知（0）时退化为旧行为（全按未命中算），保证安全。

    ## ⚠ 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）
    上面那段「按 cost 升序挑」有一个致命副作用：**越重的帖越晚被挑**，
    所以一旦预算不够，被丢进 unfinished 的**全是内容最多的帖**。
    实测 341 期 shard0（plan 真实数据复算）：
        154 帖合计 2477 图，容量 1080 图
        按升序挑 → 取走 147 帖只覆盖 1065 图，丢掉 7 帖却占 1412 图（57%）
    而 merge 是 summary 模式（不重采集图片/OCR），这 57% 的内容直接消失
    → 整期图片 OCR 4709 张，而计划 19170 张。

    修法：**按「单位成本覆盖的图数」降序挑**，即优先保住内容密度高的帖，
    让截断损失落在最轻的帖上；同时截断比例超过阈值时**显式告警**（不静默）。
    """
    if per_image_seconds <= 0 or budget_seconds <= 0 or not ids:
        return list(ids), []
    # 命中一张图的成本（读缓存 JSON + 匹配，实测约 0.05 秒）
    HIT_SEC = 0.05
    hr = max(0.0, min(1.0, float(hit_rate or 0.0)))
    eff_sec = hr * HIT_SEC + (1.0 - hr) * per_image_seconds
    usable = max(0.0, budget_seconds - 60.0)
    taken: list[int] = []
    rest: list[int] = []
    acc = 0.0
    # 排序口径：先按「图数」降序 —— 同样的预算优先保住内容多的帖，
    # 让 unfinished 落在最轻的帖上（旧实现按 cost 升序，恰好相反）。
    for aid in sorted(ids, key=lambda _a: (-int(cost.get(_a, 1)), _a)):
        est = max(1, cost.get(aid, 1)) * eff_sec
        if acc + est > usable:
            rest.append(aid)
            continue
        acc += est
        taken.append(aid)
    return taken, rest


def _collect_unfinished(work: Path, source: str, log) -> list[int]:
    """收集本源的 unfinished 清单（分片因预算到点留下的未处理帖子）。

    分片 job 会写 `work/unfinished/unfinished_<源>_<片>.json`，随 artifact 传到 merge；
    merge 里 artifact 解在 `work/incoming-cache/<artifact>/unfinished/...`，
    所以这里递归找一遍。失败/损坏一律忽略（不能让补抓本身把 merge 搞挂）。
    """
    ids: set[int] = set()
    seen_files = 0
    for path in Path(work).rglob(f"unfinished_{source}_*.json"):
        try:
            import json as _json

            data = _json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            log(f"[merge] ⚠ 读取 {path.name} 失败（忽略）：{type(exc).__name__}")
            continue
        seen_files += 1
        for x in data.get("ids") or []:
            try:
                ids.add(int(x))
            except (TypeError, ValueError):
                continue
    if seen_files:
        log(f"[merge] unfinished 文件 {seen_files} 份，合计 {len(ids)} 帖")
    return sorted(ids)


#: 每帖必须包含的字段（用户第三节「第 2 道：分片输出字段完整」）。
#: ⚠️ 三源字段名不同（2026-11-17 实测）：
#:   dahkg 用 `nicePoint` / `browsePoint`；tuku 用 `likes` / `views`。
#:   第一次实现只按 dahkg 取名 → tuku 1284 帖全被判"缺 nicePoint"而硬失败。
#:   改成**别名组**：每组只要有任意一个存在即算通过。
REQUIRED_FIELD_ALIASES: tuple[tuple[str, ...], ...] = (
    ("articleId",),
    ("title",),
    ("text", "content"),
    ("createTime",),
    ("userId",),
    ("username", "nickname"),
    ("images",),
    ("commentsAll", "replies", "comments"),
    ("nicePoint", "likes"),
    ("period",),
    ("browsePoint", "views"),
)


def _check_post_fields(posts: list[dict]) -> dict:
    """第 2 道：每帖字段完整性（缺任何一组 → 硬失败）。"""
    bad: list[dict] = []
    for p in posts:
        miss = [grp[0] if len(grp) == 1 else "|".join(grp) for grp in REQUIRED_FIELD_ALIASES
                if not any(f in p for f in grp)]
        if miss:
            bad.append({"articleId": p.get("articleId"), "missing": miss})
    return {"checked": len(posts), "bad": bad[:20], "badCount": len(bad), "passed": not bad}


def _check_images_fields(posts: list[dict]) -> dict:
    """第 2 道（图片部分）：每张图必须有 url/localPath/downloadStatus/ocr 相关字段。"""
    bad: list[dict] = []
    total = 0
    for p in posts:
        for img in p.get("images") or []:
            total += 1
            if not isinstance(img, dict):
                bad.append({"articleId": p.get("articleId"), "why": "image 不是 dict"})
                continue
            miss = [f for f in ("url", "localPath", "downloadStatus") if f not in img]
            if miss:
                bad.append({"articleId": p.get("articleId"), "missing": miss, "url": str(img.get("url"))[:80]})
    return {"imagesChecked": total, "bad": bad[:20], "badCount": len(bad), "passed": not bad}


def _check_reply_counts(posts: list[dict], declared_map: dict) -> dict:
    """补 1：回复数对账（声明 vs 实抓，允许 5% 缺口，超了明示）。

    declared 来自列表接口的 `replyPoint`（plan 的 postHashes 里带着）；
    fetched 用 `commentsAll`（过滤前的全量）。
    """
    shortfall: list[dict] = []
    compared = 0
    for p in posts:
        aid = int(p.get("articleId") or 0)
        declared = int((declared_map.get(str(aid)) or {}).get("replyPoint") or 0)
        if declared <= 0:
            continue
        fetched = len(p.get("commentsAll") or p.get("replies") or [])
        compared += 1
        if fetched < declared * 0.95:
            shortfall.append({
                "articleId": aid, "declared": declared, "fetched": fetched,
                "ratio": round(fetched / declared, 3),
            })
    return {
        "compared": compared,
        "shortfallCount": len(shortfall),
        "shortfall": shortfall[:20],
        "passed": True,  # 用户口径：允许 5% 缺口，只要求"明示"
    }


def _check_second_level(posts: list[dict]) -> dict:
    """补 2：楼中楼对账（secondLevelCount vs 实际 secondLevelComments，允许 5% 缺口）。"""
    checked = 0
    shortfall: list[dict] = []
    for p in posts:
        for r in p.get("commentsAll") or p.get("replies") or []:
            declared = int((r or {}).get("secondLevelCount") or 0)
            if declared <= 0:
                continue
            fetched = len((r or {}).get("secondLevelComments") or [])
            checked += 1
            if fetched < declared * 0.95:
                shortfall.append({
                    "articleId": p.get("articleId"),
                    "commentId": (r or {}).get("commentId"),
                    "declared": declared, "fetched": fetched,
                })
    return {
        "commentsChecked": checked,
        "shortfallCount": len(shortfall),
        "shortfall": shortfall[:20],
        "passed": True,  # 同上：允许 5%，只要求明示
    }


def _product_post_fingerprint(post: dict) -> str:
    """产物里一帖的内容指纹（第5道 A/B 对照用）。

    只取内容字段，**不含**任何运行期元数据（updateTime/rank/claims 顺序等），
    这样两次运行只要该帖内容相同，指纹就相同 —— 可以把"数据漂移"与"合并过程出错"分开。
    """
    import json as _json

    keep = {
        "articleId": post.get("articleId"),
        "title": post.get("title"),
        "text": post.get("text"),
        "createTime": post.get("createTime"),
        "period": post.get("period"),
        "userId": post.get("userId"),
        "username": post.get("username"),
        "images": [str((i or {}).get("url") or "") for i in (post.get("images") or [])],
        "commentsAll": len(post.get("commentsAll") or []),
        "replies": len(post.get("replies") or []),
    }
    blob = _json.dumps(keep, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    full = _sha256_text(blob)
    # 纯内容指纹：剔除「回复数/评论数」这两个随时间变化的量。
    # 两次相隔一段时间的运行，只要帖子正文/标题/图片没变，这个 hash 就相同 ——
    # 用它可以把「期间有人在盖楼」与「分片/合并把内容搞坏了」区分开。
    content_only = {k: v for k, v in keep.items() if k not in ("commentsAll", "replies")}
    cblob = _json.dumps(content_only, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return full + ":" + _sha256_text(cblob)


def _check_low_confidence(out_dir: Path, threshold: float = 0.7) -> dict:
    """OCR 七条第 6 条：把低置信度的 claim 单独列出（用户第三节·第 4 类）。

    ⚠️ 这里**只做归档，不改产物、不丢 claim**：
    用户要求的是"低于阈值的单独列出"，不是"低于阈值的删掉"。
    阈值默认 0.7（实测当期 19715 条 claim 的分布：
      <0.5 为 0；0.5–0.7 有 4627；0.7–0.9 有 2302；≥0.9 有 12786；中位 0.95）。
    可用环境变量 HUB_CONF_THRESHOLD 调整。
    """
    import json as _json

    path = Path(out_dir) / "claims.json"
    if not path.exists():
        return {"skipped": "claims.json 不存在"}
    try:
        data = _json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}"}
    items = data if isinstance(data, list) else (data.get("claims") or [])
    low: list[dict] = []
    total = 0
    for it in items:
        conf = (it or {}).get("confidence")
        if not isinstance(conf, (int, float)):
            continue
        total += 1
        if float(conf) < threshold:
            low.append({
                "claimId": it.get("claimId"),
                "articleId": it.get("articleId"),
                "confidence": round(float(conf), 3),
                "kind": it.get("kind"),
                "playName": it.get("playName"),
                "count": it.get("count"),
                "cleanText": str(it.get("cleanText") or "")[:120],
            })
    low.sort(key=lambda x: x["confidence"])
    return {
        "threshold": threshold,
        "totalClaims": total,
        "lowCount": len(low),
        "ratio": round(len(low) / total, 4) if total else 0,
        "samples": low[:50],
    }


#: 一个完整期产物应有的 21 个文件（来源：数据仓 322/323 期 tar 实测）
#: **所有源都应有**的产物（21 个）
REQUIRED_PRODUCTS = (
    "claims.csv", "claims.json", "manifest.json",
    "ocr.csv", "ocr.json",
    "posts.csv", "posts.json",
    "replies.csv", "replies.json",
    "report.md", "run_meta.json",
    "users.csv", "users.json",
    "validation.json",
    "全站文字版.html", "全站文字版.json", "全站文字版.txt",
    "123收集_看板.html", "123收集_结构化.xlsx",
    "当期文字版.txt", "文字版.html", "文字版.txt",
)

#: **只有 dahkg 才产出**的产物。
#: ⚠ 2026-11-21 二次修正（两次实测证据）：
#:   · run 44767982757「合并 tuku」失败 → 缺 论坛原帖.html
#:   · run 44809354181「合并 aocai」失败 → 缺 论坛原帖.html
#: 说明 `论坛原帖.html` **只有 dahkg（大港澳）源生成**，
#: aocai（澳彩交流）和 tuku（49图库）都不产出。
#: 之前误以为 aocai 也有，导致 cron 里的 aocai 合并必然失败。
DAHKG_ONLY_PRODUCTS = ("论坛原帖.html",)


def required_products_of(source: str) -> tuple[str, ...]:
    """该源应有的完整产物清单。

    dahkg：21 + 1（论坛原帖.html）= 22 个
    aocai：21 个
    tuku ：21 个
    """
    if source == "dahkg":
        return REQUIRED_PRODUCTS + DAHKG_ONLY_PRODUCTS
    return REQUIRED_PRODUCTS

#: 文字版相关产物（dahkg 的 run_dahkg_report 不生成，需要补）
TEXT_PRODUCTS = (
    "全站文字版.html", "全站文字版.json", "全站文字版.txt",
    "当期文字版.txt", "文字版.html", "文字版.txt",
)

#: aocai / dahkg 还需要「论坛原帖.html」（tuku 不需要）
#: ⚠ 2026-11-21 根因修复：summary 模式只调 text_report.write_text_report，
#: 它不生成 论坛原帖.html，导致：
#:   run 44767982757 合并 tuku  失败（tuku 本不需要，是我的必需清单写错）
#:   run 44790922755 合并 aocai 失败（aocai 需要，summary 没生成）
#:   run 44809354181 合并 dahkg 失败（dahkg 需要，summary 没生成）
#: 正确做法：summary 模式**补齐**该产物，而不是从必需清单里删掉标准。
FORUM_HTML_PRODUCTS = ("论坛原帖.html",)


def _count_all_images(posts: list[dict]) -> dict:
    """统计**所有位置**的图片数（正文/回复/楼中楼/评论/评论楼中楼）。

    ## 为什么需要（2026-11-20 实测）
    core 的 `imageCount` 只算 `images + replies[].images` = 9208，
    而产物里实际有 19437 张（评论图 9714 + 楼中楼 257 未计入）。
    用户看到「才 1000+」误以为漏抓 —— 其实是字段口径不对。

    返回：{total, 正文, 回复, 楼中楼, 评论, 评论楼中楼, unique_urls}
    """
    stat = {"total": 0, "正文": 0, "回复": 0, "楼中楼": 0, "评论": 0, "评论楼中楼": 0}
    urls: set[str] = set()

    def _take(pos: str, ims) -> None:
        for im in (ims or []):
            stat[pos] += 1
            stat["total"] += 1
            u = str((im or {}).get("url") or "")
            if u:
                urls.add(u)

    for p_ in posts:
        _take("正文", p_.get("images"))
        for r in (p_.get("replies") or []):
            _take("回复", r.get("images"))
            for s2 in (r.get("secondLevelComments") or []):
                _take("楼中楼", s2.get("images"))
        for c in (p_.get("commentsAll") or []):
            _take("评论", c.get("images"))
            for s2 in (c.get("secondLevelComments") or []):
                _take("评论楼中楼", s2.get("images"))

    stat["unique_urls"] = len(urls)
    return stat


def _ensure_text_products(out_dir: Path, source: str, period: int, log) -> list[str]:
    """确保文字版产物存在；缺失就用 text_report 补生成。返回补生成的清单。

    ## 为什么需要（2026-11-20 run 44597918831 实测）
    `dahkg.run_dahkg_report` 只调 `forum.write_outputs`，**没有文字版生成**，
    所以 dahkg 产物只有 17 个（缺 6 个文字版）。而 aocai/tuku 的入口里有，
    所以它们 22-23 个。这是 core 三源的历史差异，属编排层职责，在 runner 里补齐。
    """
    # aocai / dahkg 需要「论坛原帖.html」；tuku 不需要
    need = list(TEXT_PRODUCTS)
    if source in ("aocai", "dahkg"):
        need += list(FORUM_HTML_PRODUCTS)
    missing = [n for n in need if not (out_dir / n).exists()]
    if not missing:
        return []

    log(f"[merge] 文字版缺 {len(missing)} 个（{missing}）→ 调 text_report 补生成")
    try:
        from core import backfill, scraper as _scraper, source as _source, text_report

        posts: list[dict] = []
        meta: dict = {}
        from . import _period, _reconcile

        meta, posts = _reconcile.load_products(out_dir)
        if not posts:
            log("[merge] ⚠ 补文字版失败：读不到 posts")
            return []
        text_report.write_text_report(
            out_dir, posts,
            period=int(period),
            year=int(meta.get("year") or 0) or _period.plan_period_year(period),
            generated_at=str(meta.get("generatedAt") or ""),
            lottery_name=_source.source_label(source),
            date_text=backfill.fallback_date(period),
        )
        # 全站文字版由 core.user_text.write_site_texts 生成（write_text_report 不含）
        try:
            from core.user_text import write_site_texts

            users2: list[dict] = []
            from . import _reconcile as _rec2

            meta2, posts2 = _rec2.load_products(out_dir)
            users2 = _scraper.build_users(posts2) if posts2 else []
            if users2:
                st = write_site_texts(out_dir, users2, meta2)
                log(f"[merge] 全站文字版补生成：{st.get('count', 0)} 位用户")
        except Exception as exc:  # noqa: BLE001
            log(f"[merge] ⚠ 全站文字版补生成失败：{type(exc).__name__}: {exc}")

        # 论坛原帖.html：仅 aocai / dahkg 需要（tuku 无此产物）
        # 正确签名（2026-11-21 核对）：
        #   forum.write_outputs(out_root, out_dir, meta, posts, users, update_latest=True)
        if source in ("aocai", "dahkg") and not (out_dir / "论坛原帖.html").exists():
            try:
                from core import forum as _forum

                meta3, posts3 = _reconcile.load_products(out_dir)
                users3 = _scraper.build_users(posts3) if posts3 else []
                _forum.write_outputs(
                    out_dir.parent, out_dir, meta3, posts3, users3,
                    update_latest=False,
                )
                ok3 = (out_dir / "论坛原帖.html").exists()
                log(f"[merge] 论坛原帖.html 补生成{'成功' if ok3 else '仍未产出'}"
                    f"（users={len(users3)}）")
            except Exception as exc:  # noqa: BLE001
                log(f"[merge] ⚠ 论坛原帖.html 补生成失败：{type(exc).__name__}: {exc}")


        still = [n for n in TEXT_PRODUCTS if not (out_dir / n).exists()]
        ok_list = [n for n in missing if n not in still]
        log(f"[merge] 文字版补生成：成功 {len(ok_list)} 个"
            + (f"，仍缺 {still}" if still else ""))
        return ok_list
    except Exception as exc:  # noqa: BLE001
        log(f"[merge] ❌ 补文字版失败：{type(exc).__name__}: {exc}")
        return []


def _check_products_complete(out_dir: Path, source: str, log) -> None:
    """校验 21 个产物齐全；缺任一 → SystemExit(42)（拒绝交付残缺产物）。

    ## 为什么必须有（2026-11-20 实测）
    run 44597918831：`merge dahkg: success`，但产物只有 17 个（缺 6 个文字版）。
    「merge 成功」不等于「产物完整」—— 因为没有任何地方校验产物清单。
    """
    required = required_products_of(source)
    missing = [n for n in required if not (out_dir / n).exists()]
    have = len(required) - len(missing)
    log(f"[merge] 产物清单：{have}/{len(required)} 齐全"
        + (f"；缺 {missing}" if missing else ""))
    if missing:
        raise SystemExit(
            f"[merge] ❌ {source} 产物缺失 {len(missing)} 个：{missing}（拒绝交付残缺产物）"
        )


def _annotate_hit_rate(out_dir: Path, meta: dict, shard_stats: dict, log) -> None:
    """把分片上报的缓存命中率写进 run_meta（A''：校准 HIT_RATE_HISTORY 的数据来源）。

    写两个字段：
      `ocrCacheHitRate`        本轮各片命中率的中位 + 明细（机器可读）
      `ocrMissCostCalibration` 假设值 vs 本轮反推值的对比提示（供人工裁决是否回写表）
    """
    from . import budget as _budget

    hrs = list((shard_stats or {}).get("ocrHitRates") or [])
    if not hrs:
        return None
    hrs.sort()
    median = hrs[len(hrs) // 2]
    e2es = list((shard_stats or {}).get("ocrEffectiveSecs") or [])
    e2es.sort()
    meta["ocrCacheHitRate"] = {
        "median": round(median, 4),
        "min": round(hrs[0], 4),
        "max": round(hrs[-1], 4),
        "shards": len(hrs),
        "cacheHit": int((shard_stats or {}).get("ocrCacheHit") or 0),
        "cacheMiss": int((shard_stats or {}).get("ocrCacheMiss") or 0),
        "plannedImages": int((shard_stats or {}).get("plannedImages") or 0),
        "effectiveSecMedian": round(e2es[len(e2es) // 2], 4) if e2es else None,
    }
    meta["ocrMissCostCalibration"] = {
        "assumedHitRateHistory": _budget.HIT_RATE_HISTORY,
        "actualHitRateMedian": round(median, 4),
        "delta": round(median - _budget.HIT_RATE_HISTORY, 4),
        "action": ("误差 >30% → 回写 RUNNER_CPU_E2E_SECONDS 或 HIT_RATE_HISTORY；"
                   "≤30% → 保留假设并标注已校准"),
    }
    log(
        f"[预算校准] 本轮命中率中位 {median * 100:.0f}%（{hrs[0] * 100:.0f}%-{hrs[-1] * 100:.0f}%，"
        f"{len(hrs)} 片），假设值 {_budget.HIT_RATE_HISTORY * 100:.0f}%"
        f" → delta {median - _budget.HIT_RATE_HISTORY:+.3f}"
    )
    # ⚠ 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）：
    #   上面只把命中率写进 run_meta（随产物走，下一轮 plan 读不到），
    #   预算永远按固定 HIT_RATE_HISTORY=35% 估算。
    #   而实测分片 OCR 命中率是 87%（`[OCR] 完成 149 张：新识别 20，缓存命中 129`），
    #   35% → 每图有效 1.000 秒（几乎全按未命中算），
    #   87% → 每图有效约 0.18 秒。两者差 5.5 倍 → 容量被低估 5.5 倍 → 系统性截断。
    #   现在把实测命中率落盘到 state（随数据仓提交），下一轮 plan 直接读用。
    return median


def _summarize_shards(work: Path, source: str, log) -> dict:
    """汇总本轮各分片的状态，并**把失败暴露出来**（用户 2026-11-17 要求）。

    ## 为什么必须做
    给分片加了 `continue-on-error: true` 之后，分片失败不会再阻塞 publish，
    这是对的（分片只预热缓存，正确性由 merge 保证）。
    但**不能让失败变成静默**：如果某天 20 个分片全失败，run 仍显示 success，
    就没人知道分片已失效、merge 在裸跑全量。所以这里统计并告警。

    判据（用户定的三条）：
      1. 分片失败数写进报告
      2. 失败数 > 50% 告警
      3. merge 耗时 > 15 分钟 ⇒ 说明分片没起作用，记下来
    """
    import json as _json

    stats = {"total": 0, "withItems": 0, "empty": 0, "failed": 0, "details": [],
             "ocrHitRates": [], "ocrCacheHit": 0, "ocrCacheMiss": 0,
             "ocrEffectiveSecs": [], "plannedImages": 0,
             # ⚠ 2026-12-11：实测每图成本（本片总耗时 ÷ 本片图数），与
             #   `ocrEffectiveSecs`（公式估算）分开收集 —— 估算在
             #   raw_rate>=hist 时恒等于 e2e，命中率参数被抵消（实测差 6.7 倍）。
             "ocrEffectiveMeasureds": []}
    for path in Path(work).rglob(f"shard_{source}_*.json"):
        try:
            data = _json.loads(path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            continue
        stats["total"] += 1
        picked = int(data.get("pickedItems") or 0)
        code = int(data.get("exitCode") or 0)
        if code != 0:
            stats["failed"] += 1
            kind = "failed"
        elif picked == 0:
            stats["empty"] += 1
            kind = "empty"
        else:
            stats["withItems"] += 1
            kind = "ok"
        stats["details"].append({"shard": data.get("shard"), "picked": picked, "exitCode": code, "kind": kind})
        # A'' 命中率汇总（只统计有上报的片）
        if "ocrHitRate" in data:
            stats["ocrHitRates"].append(float(data.get("ocrHitRate") or 0))
            stats["ocrCacheHit"] += int(data.get("ocrCacheHit") or 0)
            stats["ocrCacheMiss"] += int(data.get("ocrCacheMiss") or 0)
            stats["plannedImages"] += int(data.get("plannedImages") or 0)
            if data.get("ocrEffectiveSec"):
                stats["ocrEffectiveSecs"].append(float(data["ocrEffectiveSec"]))
            # ⚠ 2026-12-11：收集**实测**每图成本（本片总耗时 ÷ 本片图数），
            #   供 merge 落盘 effective_<源>.json → 下一轮分片预算直接用。
            #   （`ocrEffectiveSec` 是公式估算值，在 raw_rate>=hist 时恒等于 e2e，
            #     命中率参数被抵消，实测已证与真实成本差 6.7 倍。）
            _eff_m = data.get("ocrEffectiveSecMeasured")
            _eff_n = int(data.get("ocrEffectiveSampleImages") or 0)
            # ⚠ 样本量护栏（2026-12-11 实测教训）：验证轮每片只有 40 图
            #   → 实测 1.108 秒/图（区间 0.574~2.350，差 4 倍）；
            #   拿它算 3045 图 = 56.2 分钟 → 又会截断。
            #   小样本的实测值比公式估算更不可靠，所以只收 ≥500 图/片 的样本。
            if _eff_m and _eff_n >= 500:
                try:
                    stats["ocrEffectiveMeasureds"].append(float(_eff_m))
                except (TypeError, ValueError):
                    pass
            elif _eff_m:
                stats.setdefault("ocrEffectiveSkipped", []).append(
                    {"shard": data.get("shard"), "images": _eff_n,
                     "effective": round(float(_eff_m), 4)}
                )

    if stats["ocrHitRates"]:
        hrs = sorted(stats["ocrHitRates"])
        stats["ocrHitRateMedian"] = hrs[len(hrs) // 2]
        stats["ocrCacheHitTotal"] = stats["ocrCacheHit"]
        stats["ocrCacheMissTotal"] = stats["ocrCacheMiss"]
        # ⚠ 措辞修正（2026-12-07）：原来写「缓存命中 56322 / 计划 11424」，
        #   命中数比计划数大 5 倍，看起来像统计错误。
        #   实际口径：`ocrCacheHit` 是**整个层2 缓存池的唯一文件数**（跨片/跨源/跨期共享），
        #   分母 `plannedImages` 是**本片计划图数**。两者不同量纲，相除不是命中率。
        #   真正的命中率看「各片中位 xx%」（来自 ocrHitRate）。
        #   这里改成如实描述，避免误读成数据异常。
        # ⚠ 2026-12-09：`ocrCacheHit` 已改为**本片真实命中数**（不再是全局池条数），
        #   `ocrCacheMiss` 是真实新识别数。两者相加 = 本片实际识别的图数，
        #   与 `plannedImages`（计划图数）同量纲，可以直接比。
        #   真实命中率 = ocrHitRateMedian（来自各片实测）。
        log(
            f"[分片汇总] {source}：本片计划 {stats['plannedImages']} 图 / "
            f"缓存命中 {stats['ocrCacheHit']} 张 + 新识别 {stats['ocrCacheMiss']} 张"
            f"（各片中位命中 {stats['ocrHitRateMedian'] * 100:.0f}%）；"
            f"有效秒/次中位 {sorted(stats['ocrEffectiveSecs'])[len(stats['ocrEffectiveSecs']) // 2]:.3f}"
            if stats["ocrEffectiveSecs"] else
            f"[分片汇总] {source}：本片计划 {stats['plannedImages']} 图 / "
            f"缓存命中 {stats['ocrCacheHit']} 张 + 新识别 {stats['ocrCacheMiss']} 张"
            f"（各片中位命中 {stats['ocrHitRateMedian'] * 100:.0f}%）"
        )

    if stats["total"]:
        rate = stats["failed"] / stats["total"]
        log(
            f"[分片汇总] {source}：共 {stats['total']} 片 —— 有帖 {stats['withItems']} / "
            f"空片 {stats['empty']} / 失败 {stats['failed']}（失败率 {rate * 100:.0f}%）"
        )
        if rate > 0.5:
            log(
                f"[分片汇总] ⚠️⚠️ 告警：{source} 分片失败率 {rate * 100:.0f}% > 50% —— "
                f"分片基本没起作用，本轮 merge 在裸跑全量（产物仍正确，但耗时会长）"
            )
        if stats["failed"]:
            bad = [d for d in stats["details"] if d["kind"] == "failed"]
            log(f"[分片汇总] 失败分片明细：{bad[:10]}")
    return stats


def do_shard(args) -> int:
    """分片任务：**只负责把它那一份帖子的缓存（详情/回复/图片/OCR）暖起来**。

    三源通用（2026-11-16 用户撤回「不动 runner.py」约束后实现）：
      1. 读 plan 拿期号（dahkg=短期号，aocai/tuku=整期号）
      2. 给该源的列表取数函数打切片补丁（只切列表，不碰下游）
      3. 进程内跑该模块自己的 CLI → 详情/回复/图片/OCR 全走原生代码，只处理本片
      4. 缓存落在 work/out 里，由 workflow 打包给 merge
    merge 阶段再跑一次**未打补丁**的完整流程（subprocess），产出最终产物。
    """
    from . import _guard

    # ⚠ 2026-12-08 根因修复（用户实测「三个源都缺内容」）：
    #   core/scraper.py::strip_ocr_full_text 会在报告归档后把 OCR 全文从 posts.json
    #   删掉（本地 GUI 的历史设计，为控制体积）。实测 342 期同一条流水线三源不一致：
    #     dahkg（走 core/dahkg.py，不调该函数）→ image.ocr.fullText 保留 6939 条
    #     aocai / tuku（走 main()，finally 里调该函数）→ 只剩 503 / 279 条
    #   云端是交付数据、不是本地预览，必须保留全文。
    #   这里设开关，子进程（collect() 的 subprocess）会继承。
    os.environ["QODE_KEEP_OCR_FULLTEXT"] = "1"

    work = _work_dir(args.work)
    out_root = Path(args.out or work / "out").resolve()
    source = args.source
    shard_index = int(args.shard)
    shard_total = max(1, int(args.shards))
    log("=" * 70)
    log(f"[shard] {shard_index}/{shard_total} source={source}")
    log("=" * 70)

    plan = _guard.load_json(work / "plan" / f"plan_{source}.json", {})
    if not plan:
        raise SystemExit(f"[错误] 没有 plan 文件：{work / 'plan' / f'plan_{source}.json'}")
    period = int(plan.get("period") or 0)
    if not period:
        raise SystemExit("[错误] plan 里没有期号，无法分片")

    # ⚠ 2026-12-08 根因修复（时间预算）：复用 plan 阶段的 prefetch 缓存。
    #   plan 已经抓过全部帖的详情+回复（341 期 1256 帖 / 7.8 分钟），
    #   缓存随 plan artifact 传到 work/plan-cache。这里指过去后，
    #   分片的详情/回复阶段几乎全部命中，省掉重复抓取。
    #   缓存带 TTL 2h 且按帖子 id 索引，同一轮内必然有效，不会拿到过期内容。
    if source == "dahkg":
        _pc = work / "plan-cache"
        if _pc.is_dir() and any(_pc.glob("*.json")):
            try:
                from core import dahkg as _dk0

                _dk0.set_cache_dir(_pc)
                log(f"[shard] 复用 plan 的 prefetch 缓存：{_pc}（{len(list(_pc.glob('*.json')))} 个文件）")
            except Exception as _exc:  # noqa: BLE001 - 缓存只是省时
                log(f"[shard] ⚠ 启用 prefetch 缓存失败（仅重复抓取，不影响正确性）：{type(_exc).__name__}: {_exc}")
        else:
            log("[shard] 无 prefetch 缓存可用（plan 阶段未生成或非 dahkg 源）")

    sink: dict = {"total": 0, "picked": 0}
    # 优先按**用户**分组（方案 3）：一个作者的所有帖子恒在同一片，新帖自动跟随
    planned_ids: set[int] | None = None
    mine_users: set[str] | None = None
    plan_users = plan.get("shards") or []
    if plan_users and len(plan_users) == shard_total and shard_index < len(plan_users):
        mine_users = {str(u) for u in (plan_users[shard_index] or [])}
        log(
            f"[shard] 使用 plan 的**按用户**分组：本片 {len(mine_users)} 个作者"
            f"（台账 user_shard_{source}.json 保证跨轮稳定）"
        )
    shard_plan = plan.get("shardPlan") or {}
    # 注意：即使已按用户分组，也要把 plan 的帖子 id 列表准备好 ——
    # `_slice_items` 在「按用户取到空片」时会退回用它兜底（2026-11-17 空片事故）。
    if shard_plan and int(shard_plan.get("n") or 0) == shard_total:
        group = (shard_plan.get("groups") or {}).get(str(shard_index)) or []
        planned_ids = {int(x) for x in group}
        log(
            f"[shard] 使用 plan 的均衡分组：本片 {len(planned_ids)} 帖，"
            f"计划权重 {(shard_plan.get('weightPerShard') or shard_plan.get('imagesPerShard') or ['?'])[shard_index] if shard_index < len(shard_plan.get('weightPerShard') or shard_plan.get('imagesPerShard') or []) else '?'}"
        )
    elif shard_plan:
        log(
            f"[shard] ⚠ plan 的分片数 {shard_plan.get('n')} 与本次 --shards {shard_total} 不一致，"
            f"退回 id 取模（请检查 workflow 的 SHARD_MAP 与 matrix 是否同源）"
        )
    originals = _patch_shard(source, shard_index, shard_total, sink, planned_ids=planned_ids, mine_users=mine_users)
    log(
        f"[shard] 已给 {source} 的列表取数打切片补丁"
        f"（{'plan 均衡分组' if planned_ids is not None else f'id % {shard_total} == {shard_index}'}）"
    )

    # ⚠ 2026-11-25 根因修复（配合 SHARD_MAP 扩容）：
    #
    #   把 SHARD_MAP 调大（aocai 1→6、dahkg 18→12 等）后，plan 内部可能判定
    #   「本轮用不到这么多片」（例如 aocai 图很少时只需要 2 片），
    #   此时多出来的那些分片会拿到 `planned_ids = 空集` 且 `mine_users = 空集`
    #   → `_slice_items` 取到 `picked = []` → 模块会报
    #     「列表里没有 X 期的帖子」并让整个分片 job 失败 → 连累 merge。
    #
    #   正确行为：**空片应当立即成功退出**（它本来就没活干），
    #   而不是失败。判据：plan 明确给出了本片分组、且该分组确实是空的。
    #
    #   注意：`planned_ids is None` 时不能退出（那是「plan 没给分组」的退化路径，
    #   此时应按 id 取模照常处理）。
    if planned_ids is not None and not planned_ids and not mine_users:
        log(
            f"[shard] ✅ 本片 {shard_index}/{shard_total} 无帖可处理"
            f"（plan 判定的均衡分组里本片为空）→ 立即成功退出，不产出 posts.json"
        )
        log("=" * 70)
        return 0

    # ---- A'' 预算：命中率 → 有效秒/次 → 转移决策（2026-11-19 用户裁决）----
    # 容量用「job timeout × 0.9」而不是软预算：分片能吃满 22.5 分钟（旧逻辑只有 18 分钟），
    # 且 22.5 < 25 的硬超时 → 永不被 kill（被 kill 时 unfinished 就写不出来了）。
    rest_ids: list[int] = []
    budget_est: dict = {}
    budget_dec: dict = {}
    # ⚠ 2026-12-05：容量截断（下方 `planned_ids = set(taken)`）会把 planned_ids 收窄成
    #   「本片要处理的」，SIGTERM handler 若拿到收窄后的集合，就会把「未处理的缺口」
    #   覆盖掉（本次 46 帖事故）。这里另存**截断前的完整计划**给 handler 用。
    _planned_ids_all = set(planned_ids) if planned_ids else set()

    # ⚠ 2026-11-23 根因修复（数据完整性专项审计 P0-2/A2）：
    #   分片被 SIGKILL（超出 kill-after）时 SIGTERM handler 不执行 → 无 unfinished 文件，
    #   但 products 包因 `if: always()` 恒打包、`|| echo` 吞错、124/143→exit 0，
    #   于是「分片 success、artifact 完整、内容空」→ merge 打一行 warning 跳过 → 数据静默丢失。
    #
    #   修法：**一开跑就把 planned_ids 全部写进 unfinished**。
    #   · 正常跑完 → 覆盖成实际未处理的（或空）
    #   · 被 SIGKILL → 文件还在，记录了「本该处理哪些」，merge 能看到真实缺口
    _pre_unfinished = work / "unfinished" / f"unfinished_{source}_{shard_index}.json"
    if planned_ids:
        try:
            _guard.save_json(
                _pre_unfinished,
                {
                    "source": source,
                    "shard": shard_index,
                    "ids": sorted(int(x) for x in planned_ids),
                    "reason": "开跑前预写（若被 SIGKILL 则据此判断缺口）",
                    "ts": _beijing_now_iso(),
                },
            )
            log(
                f"[shard] 已在开跑前预写 unfinished（{len(planned_ids)} 帖）"
                f"→ 即使被 SIGKILL 也能追踪缺口"
            )
        except Exception as _exc:  # noqa: BLE001 - 预写失败不能拖垮分片
            log(f"[shard] ⚠ 预写 unfinished 失败（不影响采集）：{type(_exc).__name__}: {_exc}")

    if planned_ids:
        from . import budget as _budget

        post_cost = (plan.get("postCost") or {})
        # ⚠ 2026-12-02 根因修复（**每档 40+ 分钟的直接原因**）：
        #
        #   实测 run 46806655776（12-02 12:00 档）plan dahkg：
        #     [prefetch] 完成：0/667 帖成功（失败 667）
        #     [plan] 分片均衡（learned-images）：8 片，总权重 667；每片 [82, 82, ...]
        #     [shard] 本片 82 图 …   ← 预算按「82 图」算 → 预计 1.3 分钟
        #   而分片实际处理 **1297 张**（新识别 1021 + 缓存命中 276）→ 跑了 22.9 分钟。
        #
        #   链条：prefetch 全失败 → plan["postCost"] 为空 →
        #         原代码 `info.get("count") or 1` → **每帖按 1 张图算** →
        #         total_imgs 严重偏低（667 帖算成 667 图，真实约 1.3 万张）→
        #         budget 判「很快」→ 分片容量估大 → 实际跑不完 → 超时/排队。
        #
        #   修法（两层兜底，都取**真实数据**，绝不拍脑袋给 1）：
        #     ① postCost 有该帖 → 用它（prefetch 实测，最准）
        #     ② 没有 → 用 unionMeta 的 `imgTotal`（源站列表行给的正文图数）
        #        再叠加回复图估计（回复数 × 每回复图系数）
        #     ③ 连 imgTotal 都没有 → 用本片历史均值；仍无 → 保守给 8 张
        #        （dahkg 实测均值：1297 图 / 82 帖 ≈ 15.8 张/帖，8 是保守下界）
        _meta = (plan.get("scan") or {}).get("unionMeta") or {}
        # 本片有真实数据时的均值（用于兜底，避免逐帖拍 1）
        _known = [
            int((post_cost.get(str(a)) or {}).get("count") or 0)
            for a in planned_ids
            if isinstance(post_cost.get(str(a)), dict)
            and int((post_cost.get(str(a)) or {}).get("count") or 0) > 0
        ]
        _avg_known = (sum(_known) / len(_known)) if _known else 0.0
        cost: dict[int, int] = {}
        for aid in planned_ids:
            info = post_cost.get(str(aid))
            if isinstance(info, dict) and int(info.get("count") or 0) > 0:
                cost[aid] = int(info.get("count") or 0)
                continue
            # ② 源站列表行的 imgTotal（正文图）+ 回复图估计
            _row = _meta.get(str(aid)) or {}
            _it = int(_row.get("imgTotal") or 0)
            _rp = int(_row.get("replyPoint") or 0)
            _est = _it + int(round(_rp * _REPLY_IMG_PER_REPLY))
            if _est > 0:
                cost[aid] = _est
                continue
            # ③ 本片历史均值 / 保守下界
            cost[aid] = max(1, int(round(_avg_known))) if _avg_known > 0 else 8
        total_imgs = sum(cost.values())

        # 缓存可能分布在两处（见 budget.count_cached_ocr_unique 的说明）：
        #   ① work/out/**/.cache（workflow 铺回，可能为空）
        #   ② work/ocr-cache（actions/cache 层2 直接恢复，一定有货）
        cache_dir = _find_ocr_cache_dir(work, out_root)
        cached = _budget.count_cached_ocr_unique(
            [cache_dir, work / "ocr-cache"] if cache_dir else [work / "ocr-cache"]
        )
        cpu = _budget.read_cpu_model_name()
        # ⚠ 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）：
        #   原来无条件用模块常量 HIT_RATE_HISTORY=35% 估算，而实测各片命中率
        #   常年在 80-90%（341 期分片日志：`[OCR] 完成 149 张：新识别 20，缓存命中 129`）。
        #   35% → effective ≈ 1.000 秒/图（几乎全按未命中算）；
        #   87% → effective ≈ 0.18 秒/图。差 5.5 倍 → 分片容量被低估 5.5 倍
        #   → 每片只挑 137 帖、丢 63% 的图 → merge 是 summary 模式补不回来。
        #
        #   现在：优先用上一轮 merge 落盘的**实测命中率**（state/hitrate_<源>.json），
        #   没有才退回常量。命中率越高 → effective 越低 → 容量越大 → 少截断。
        #   注意方向性：这里调高命中率会让容量变大，所以只在有实测值时才用，
        #   且用 min(实测, 0.95) 防止拿满命中率把容量算成无限。
        _hr_measured = None
        # ⚠ 2026-12-11 根因修复（分片读不到实测命中率 → 恒用 0.35 → 大量截断）：
        #   分片 job **不检出数据仓**，`state/hitrate_<源>.json` 不存在，
        #   所以原来恒回退到 `HIT_RATE_HISTORY = 0.35`。
        #   实测（run 48784529254 shard10）：「按假设值命中率 35% → 预计 33.9 分钟
        #   → 容量内只能处理 101 帖」，而本档实测 71.3% → 本该 16.4 分钟不截断。
        #   → 136 帖被截断交 merge 补抓，merge 不下载图片 → 464 张图 `<empty>` → 整档失败。
        #
        #   修法：**优先用 plan 传来的实测命中率**（同一份 plan artifact，必然存在），
        #   其次才是数据仓的 hitrate 文件，最后才回退常量。
        _plan_hit = plan.get("measuredHitRate")
        if _plan_hit is not None:
            try:
                _hr_measured = max(0.0, min(0.95, float(_plan_hit)))
                log(
                    f"[shard] 实测命中率来自 plan：{_hr_measured * 100:.0f}%"
                    f"（来源：{plan.get('measuredHitRateSource') or 'plan'}）"
                )
            except (TypeError, ValueError):
                _hr_measured = None
        if _hr_measured is None:
            try:
                _hr_data = _guard.load_json(_resolve_state_dir(args, work) / f"hitrate_{source}.json", {})
                if isinstance(_hr_data, dict):
                    _hr_v = _hr_data.get("hitRate")
                    if _hr_v is not None:
                        _hr_measured = max(0.0, min(0.95, float(_hr_v)))
            except Exception as _exc:  # noqa: BLE001 - 读不到就用常量，不影响主流程
                log(f"[shard] ⚠ 读实测命中率失败（沿用假设值）：{type(_exc).__name__}: {_exc}")
        # ⚠ 2026-12-11 根因修复（公式自我抵消）：实测命中率必须走 `measured_hit_rate`，
        #   不能再当 `hit_rate_history` 传 —— 后者会被用于反推 miss_cost，
        #   同一变量在 effective 里抵消掉，传 0.35/0.71/0.90 都得到 e2e=1.040。
        budget_est = _budget.estimate_effective_seconds(
            cpu, cached, total_imgs, measured_hit_rate=_hr_measured
        )
        budget_est["hit_rate_measured"] = _hr_measured
        budget_est["cached"] = cached
        budget_est["total_images"] = total_imgs
        # ⚠ 2026-12-11 根因修复（估算与实测脱节 6.7 倍 → 大量截断 → 整档 failure）：
        #   `estimate_effective_seconds` 的公式在 `raw_rate >= hist` 时
        #   **数学上恒等于 e2e**（miss_cost 由 hist 反推，effective 又用 hist 加权，
        #   同一个 hist 抵消了）—— 命中率参数完全失效。
        #   实测（run 48790975642 分片 dahkg#6）：估算 0.593 秒/图 vs 实测 0.089 秒/图。
        #
        #   所以：**有上一轮的实测每图成本时，直接用它，不再走公式**。
        #   实测值来自分片 json 的 `ocrEffectiveSecMeasured`（本片总耗时 ÷ 本片图数），
        #   merge 取各片中位后落盘 `state/effective_<源>.json`，或从 plan 传下来。
        _eff_measured = None
        try:
            _eff_from_plan = plan.get("measuredEffectiveSec")
            if _eff_from_plan is not None:
                _eff_measured = float(_eff_from_plan)
                _eff_src = "plan"
            else:
                _eff_data = _guard.load_json(
                    _resolve_state_dir(args, work) / f"effective_{source}.json", {}
                )
                if isinstance(_eff_data, dict) and _eff_data.get("effectiveSec") is not None:
                    _eff_measured = float(_eff_data["effectiveSec"])
                    _eff_src = "state"
                else:
                    _eff_src = ""
        except (TypeError, ValueError, OSError):
            _eff_measured = None
            _eff_src = ""
        # 合理性护栏：实测值必须在 0.02~3.0 秒/图之间，否则视为异常数据不用
        #   （0.02 = 全命中量级，3.0 = 极慢机器上限）
        if _eff_measured is not None and 0.02 <= _eff_measured <= 3.0:
            # ⚠ 2026-12-12：上一轮的实测值可能来自更冷的一档（12:00 新期首采），
            #   拿到更热的 15:00 用会过度悲观 → 误截断 → aocai 悄悄丢帖还标 success。
            #   只允许它比「已验证不会误截断的基线」更乐观（见 budget.EFFECTIVE_BASELINE）。
            _eff_raw = _eff_measured
            _eff_measured = _budget.cap_measured_effective(source, _eff_measured)
            _cap_note = (
                f"（实测 {_eff_raw:.3f} 高于基线 {_budget.EFFECTIVE_BASELINE[source]:.2f} → 按基线算）"
                if _eff_measured < _eff_raw else ""
            )
            log(
                f"[shard] 使用实测每图成本 {_eff_measured:.3f} 秒（来源：{_eff_src}）{_cap_note}"
                f"替代公式估算 {budget_est.get('effective', 0.0):.3f} 秒"
            )
            budget_est["effective_estimated"] = budget_est.get("effective", 0.0)
            budget_est["effective"] = _eff_measured
            budget_est["effectiveSource"] = _eff_src
        elif _eff_measured is not None:
            log(
                f"[shard] ⚠ 实测每图成本 {_eff_measured:.3f} 秒超出合理区间"
                f"（0.02~3.0）→ 弃用，仍用公式估算"
            )
        shard_to, merge_to = _budget.timeouts_from_env()
        budget_dec = _budget.decide_transfer(
            total_imgs, budget_est["effective"],
            shard_timeout_s=shard_to, merge_timeout_s=merge_to,
        )
        ratio = _budget.USABLE_RATIO
        # ⚠ 2026-11-23 口径修正（审计实测：日志写「本片 58 图，缓存命中 2641」超图数 45 倍）：
        #   `cached` 是**全局层2 缓存池的唯一条目数**（跨片/跨源/跨期共享），
        #   不是「本片复用了多少张」。原来写成「缓存命中 N」会让人误以为是本片命中数。
        #   现在明确区分：
        #     · 缓存池 N 条（全局可复用的 OCR 结果总量）
        #     · 按假设命中率 X% 估算（仅用于耗时预算，保守方向）
        #   真实本片复用数由 [OCR] 行的「缓存命中 Y」上报（见 diag 探针）。
        _hr_src = "上一轮实测" if budget_est.get("hit_rate_measured") is not None else "假设值"
        log(
            f"[shard] 本片 {total_imgs} 图；缓存池 {cached} 条可复用 OCR 结果"
            f"（全局共享，非本片命中数）；按{_hr_src}命中率 "
            f"{budget_est['hit_rate'] * 100:.0f}% 估算，有效 "
            f"{budget_est['effective']:.3f} 秒/次，"
            f"预计 {total_imgs * budget_est['effective'] / 60:.1f} 分钟"
            f"（分片上限 {shard_to * ratio / 60:.1f} / merge 上限 {merge_to * ratio / 60:.1f} 分）"
        )
        log(
            f"[shard] CPU {cpu}（{'命中表' if budget_est['cpu_hit'] else '未命中表→保守值'}）"
            f" E2E={budget_est['e2e_history']:.3f} 秒/次，反推未命中成本 {budget_est['miss_cost']:.3f} 秒/次"
        )

        if budget_dec["transfer"] > 0:
            # ⚠ 2026-11-21 根因修复：把**真实未命中成本 miss_cost** 与**命中率**传进去，
            #   而不是传 effective（effective 已是「按命中率折算后」的均值，
            #   再乘全部图片数会重复折算 → 高估 10 倍 → 不必要截断 → summary 缺帖）。
            _miss = float(budget_est.get("miss_cost") or budget_est["effective"])
            _hr = float(budget_est.get("hit_rate") or 0.0)
            taken, rest_ids = _pick_within_budget(
                sorted(planned_ids), cost, _miss,
                budget_seconds=budget_dec["shard_capacity"] * _miss + 60.0,
                hit_rate=_hr,
            )
            _taken_imgs = sum(max(1, int(cost.get(a, 1))) for a in taken)
            _rest_imgs = sum(max(1, int(cost.get(a, 1))) for a in rest_ids)
            log(
                f"[shard] ⏱ 分片容量内只能处理 {len(taken)} 帖（{budget_dec['shard_capacity']} 图），"
                f"剩余 {len(rest_ids)} 帖写入 unfinished_{source}_{shard_index}.json（merge 将判本档不通过）"
            )
            # ⚠ 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）：
            #   原来这里只报「帖数」，不报「图数」，而且截断后 merge 是 summary 模式
            #   （不重采集图片/OCR）→ 被截断帖的图**永久缺失**，日志却看不出损失量。
            #   实测 341 期 8 片合计：计划 28784 图，分片只取走 10705 图（37%），
            #   截断 18079 图（63%）全部无人 OCR → 整期图片 OCR 仅 4709 张。
            #   现在把图数损失明确打出来，超阈值直接给 ::warning（进 Step Summary）。
            _rest_ratio = _rest_imgs / max(1, _taken_imgs + _rest_imgs)
            log(
                f"[shard] ⏱ 图数口径：取走 {_taken_imgs} 图 / 截断 {_rest_imgs} 图"
                f"（截断占本片 {_rest_ratio * 100:.1f}%）"
            )
            if _rest_ratio > 0.25:
                log(
                    f"::warning::分片 {source}#{shard_index} 因预算截断丢弃 {_rest_ratio * 100:.0f}% 的图片"
                    f"（{_rest_imgs} 图），这些内容只能靠 merge 补抓 —— 若 merge 是 summary 模式则永久缺失"
                )
            _guard.save_json(
                work / "unfinished" / f"unfinished_{source}_{shard_index}.json",
                {
                    "source": source,
                    "shard": shard_index,
                    "ids": rest_ids,
                    "reason": (
                        f"有效 {budget_est['effective']:.3f} 秒/次（命中率 "
                        f"{budget_est['hit_rate'] * 100:.0f}%），超出分片容量 "
                        f"{budget_dec['shard_capacity']} 图"
                    ),
                    "ts": _beijing_now_iso(),
                },
            )
            planned_ids = set(taken)
            for mod, name, original in (originals or []):
                setattr(mod, name, original)
            originals = _patch_shard(source, shard_index, shard_total, sink, planned_ids=planned_ids, mine_users=mine_users)
        else:
            log("[shard] 本片工作量在分片容量内，全部自己处理")

        if budget_dec["shortfall"] > 0:
            log(f"[shard] ⚠ {budget_dec['reason']}")
            log("[shard] ⚠ 建议：提高缓存命中率（连续跑同期限）> 增加分片数（付费）> 冷启动轮单独放宽时限（需批准）")

    # SIGTERM 优雅投降（必须在跑模块**之前**装，handler 里的 planned_ids 用当前值）
    # ⚠ 2026-12-05：传 `_planned_ids_all`（容量截断**之前**的完整计划），不是被截断成
    #   taken 的 `planned_ids`。handler 内部还会与已有 unfinished 文件取并集，双保险。
    _install_sigterm_surrender(work, source, shard_index, set(_planned_ids_all), log)

    argv = ["--out", str(out_root), "--period", str(period)]
    if args.workers:
        argv += ["--workers", str(args.workers)]
    if args.delay is not None:
        argv += ["--delay", str(args.delay)]
    if args.max_pages:
        argv += ["--max-pages", str(args.max_pages)]
    if args.no_images:
        argv.append("--no-images")
    if args.no_ocr:
        argv.append("--no-ocr")
    if args.no_replies:
        argv.append("--no-replies")

    # ---- 诊断探针：区分「CPU 慢」与「网络慢」（用户 2026-11-17 要求）----
    diag = _install_diag_probes()
    log(f"[diag] OCR 探针挂载：{diag['patched']['ocr'] or '无'}")
    log(f"[diag] 下载探针挂载：{diag['patched']['download'] or '无'}")
    cpu_model = _cpu_model()
    log(f"[diag] CPU = {cpu_model}")
    run_t0 = time.perf_counter()

    try:
        code = _run_module_main(MODULE_OF[source], argv)
    finally:
        for mod, name, original in (originals or []):
            setattr(mod, name, original)
    run_seconds = round(time.perf_counter() - run_t0, 1)
    # 空片不算失败（2026-11-17 跨期事故）：如果本片一帖都没分到，
    # 模块会报「列表里没有 X 期的帖子」并以非 0 退出。
    # 但空片本身是合法状态（尤其期号正在切换、新期还没进榜时），
    # 完整性由 merge 保证（merge 会全量重采并跑五道防线），
    # 所以这里显式转成成功 + 警告，而不是让整个 run 失败、连带 publish 被跳过。
    if code != 0 and int(sink.get('picked') or 0) == 0:
        log(
            f"[shard] ⚠ 本片未分到任何帖子（模块退出码={code}），按**空片**处理、不计失败；"
            f"完整性由 merge 全量重采保证"
        )
        code = 0

    # 补齐失败的帖写进 unfinished，交 merge 补抓（不静默丢）
    _miss = sink.get("missingIds") or []
    # 2026-12-21 根因修复（20:18 run 50624136910 / 19:50 run 50621291542 实测）：
    #   分片把帖子都跑完了，但 forum.process_media 因时间预算到点把剩余批次的图片
    #   标成 not_processed / budget_skipped；旧代码只看 missingIds/rest_ids，误判
    #   「本片无遗漏」并删除预写的 unfinished → merge 汇总时才发现 265 张图无 OCR，
    #   整档失败、19:50 档缺失。现在把含未处理图片的帖子并入 unfinished：
    #   不再静默放行残缺分片；配合 SHARD_MAP 12/4/2 与缓存池回收的根因修复从源头避免预算截断。
    _ocr_incomplete = set()
    try:
        _ocr_incomplete = _collect_budget_skipped_posts(out_root)
    except Exception as _exc:  # noqa: BLE001 - 检测失败只告警，merger 仍有独立防线
        log(f"[shard] ⚠ 扫描未处理图片失败：{type(_exc).__name__}: {_exc}")
    if _ocr_incomplete:
        _miss = sorted(set(int(x) for x in _miss) | {int(x) for x in _ocr_incomplete})
        log(
            f"[shard] ❌ {len(_ocr_incomplete)} 帖存在时间预算未处理的图片（not_processed/budget_skipped）"
            f" → 并入 unfinished，不再误报「本片无遗漏」"
        )
    if _miss:
        _guard.save_json(
            work / "unfinished" / f"unfinished_{source}_{shard_index}.json",
            {
                "source": source, "shard": shard_index,
                "ids": sorted(int(x) for x in _miss),
                "reason": f"分片未完成 {len(_miss)} 帖（漏帖补不齐/时间预算未处理图片）",
                "ts": _beijing_now_iso(),
            },
        )
        log(f"[shard] ⚠ {len(_miss)} 帖未完成，已写 unfinished 清单（merge 将判本档不通过）：{sorted(_miss)[:8]}")
    else:
        # ⚠ 2026-11-24 根因修复（run 45291007783 实测：merge 报「分片遗留 563 帖」→
        #   误补抓 34 帖 → 那 34 帖没有图片/OCR → fullText 缺失率 36.4% → 整轮失败）：
        #
        #   我上一轮加的「开跑前预写 unfinished（全部 planned_ids）」有个致命缺口：
        #   分片**顺利跑完全部帖**时（rest_ids 空、_miss 空），没有任何代码覆盖或删除
        #   预写的文件 → 该文件残留「全部帖都未完成」的假记录
        #   → merge 读到后当成 563 帖遗留，把其中 34 帖误判为缺口去补抓
        #   → 补抓的帖只有列表行+详情，**没有图片下载、没有 OCR**
        #   → 它们的图片全部没有 OCR 缓存 → fullText 缺失率飙升。
        #
        #   现在：分片无遗漏时**删除**预写的 unfinished 文件（它是"还没跑完"的占位，
        #   跑完了就该消失）。只有真遗漏（rest_ids / _miss 非空）才保留。
        #
        # ⚠ 2026-11-24 第二次根因修复（run 45373762964 实测：dahkg 缺 2 帖
        #   1544888 / 1545473，merge 报「真漏帖」）：
        #   上面这个删除逻辑**没检查 rest_ids**！完整链路是：
        #     L143-172  budget transfer > 0 → planned_ids = set(taken)（60 → 59）
        #               → rest_ids（1 帖）写进 unfinished，交 merge 补抓
        #     L226-238  _miss 为空（因为 _slice_items 里 59 == 59「无漏帖」）→ 走 else
        #     L252-261  **直接删除 _pre_unfinished** → rest_ids 里的那帖永久丢失！
        #   → merge 报「缺失 1544888（属 group[2]）/ 1545473（属 group[15]）」
        #   修法：只有当**本片真的没有遗留**（rest_ids 空 且 _miss 空）时才删；
        #         有 rest_ids 时必须保留，且内容要是 rest_ids（不是预写的全量）。
        if planned_ids and not rest_ids:
            try:
                if _pre_unfinished.exists():
                    _pre_unfinished.unlink()
                    log(
                        f"[shard] ✅ 本片无遗漏 → 删除开跑前预写的 unfinished"
                        f"（{len(planned_ids)} 帖全部处理完毕）"
                    )
            except Exception as _exc:  # noqa: BLE001 - 删不掉只告警，不阻断
                log(f"[shard] ⚠ 删除预写 unfinished 失败：{type(_exc).__name__}: {_exc}")
        elif rest_ids:
            log(
                f"[shard] ⏸ 本片有 {len(rest_ids)} 帖因容量截断未处理 → "
                f"保留 unfinished 清单（merge 将判本档不通过，不交接下一档）：{sorted(rest_ids)[:8]}"
            )

    # ⚠ 2026-12-02 根因修复（日志口径错误，误导排查）：
    #   `sink["imagesPicked"]` 是 `_item_image_weight` 之和，单位是「秒 × 10」
    #   （见 _item_image_weight 的 docstring），**不是图片张数**。
    #   但下面那行日志一直写成「本片负责 N 帖 / M 图」，
    #   实测 12-02 12:00 dahkg#4 打成「本片 82 图」，而实际处理了 1297 张
    #   （新识别 1021 + 缓存命中 276）—— 差 15.8 倍，让排查方向完全跑偏。
    #   现在：优先用计划里的真实图数（postCost/imgTotal 兜底后的 total_imgs），
    #        没有就如实标注「权重」，绝不把权重冒充图数。
    _real_imgs = None
    try:
        _pc = (plan.get("postCost") or {})
        _acc = 0
        _have = 0
        for _aid in (sink.get("pickedIds") or []):
            _v = _pc.get(str(_aid)) or {}
            _n = int(_v.get("count") or 0) if isinstance(_v, dict) else 0
            if _n > 0:
                _acc += _n
                _have += 1
        if _have:
            _real_imgs = _acc
    except Exception:  # noqa: BLE001 - 只是日志口径，绝不能影响主流程
        _real_imgs = None
    if _real_imgs is not None:
        _img_text = f"{_real_imgs} 图（postCost 实测）"
    else:
        _img_text = (
            f"权重 {sink.get('imagesPicked', 0)}"
            f"（单位秒×10，非图数；prefetch 未取到真实图数）"
        )
    log(
        f"[shard] {source} 本片：源站本期共 {sink.get('total', 0)} 帖 / "
        f"{sink.get('imagesTotal', 0)} 权重，"
        f"本片负责 {sink.get('picked', 0)} 帖 / {_img_text}"
        f"（模式={sink.get('mode', '?')}）；模块退出码={code}"
    )

    # 诊断一行（用户 2026-11-18 要求）：查清「空片兜底为什么没拦住」
    try:
        log(f"[shard] 诊断：code={code}, picked={sink.get('picked')}, total={sink.get('total')}, mode={sink.get('mode')}")
    except Exception:  # noqa: BLE001 - 诊断日志绝不该阻断主流程
        pass

    # OCR/下载 分开计时（这是"CPU 慢还是网络慢"的判据）
    ocr_s = round(diag["ocr"]["seconds"], 1)
    dl_s = round(diag["download"]["seconds"], 1)
    ocr_n = diag["ocr"]["calls"]
    # ⚠️ 2026-11-17 实测事故：按用户分片 + 缓存隔离后，分片缓存命中率提高，
    # 有的分片 `ocr_n == 0`（一次新 OCR 都没做，全部命中缓存），
    # 这里直接 `ocr_s / ocr_n` 会 **ZeroDivisionError 让整个分片 job 失败**（20 片全挂）。
    # 正确写法：先判断次数，为 0 时显式说明"全部命中缓存"。
    try:
        per_call = (ocr_s / ocr_n) if ocr_n else 0.0
    except Exception:  # noqa: BLE001 - 诊断统计异常不该崩
        per_call = 0.0
    # ⚠ 2026-12-01 根因修复：`ocr_n == 0` 有两种完全不同的含义，
    #   原代码一律写成「0 次新识别 = 全部命中缓存」，把真实 OCR 耗时藏掉了：
    #     (A) 真的全部命中缓存（OCR 秒数也确实接近 0）→ 原文案正确
    #     (B) 探针漏统计（OCR 跑在子进程，主进程探针看不到）→ 原文案是**假数据**
    #   判据：ocr_s 是否明显大于 0（子进程耗时已由 ocr_post_images 回传补进来）。
    if ocr_n:
        ocr_desc = f"OCR {ocr_s}s（{ocr_n} 次调用，{per_call:.3f} 秒/次）"
    elif ocr_s > 0.5:
        # 有耗时但没有调用计数 → 统计来自子进程回传，如实说明
        ocr_desc = (
            f"OCR {ocr_s}s（子进程识别 {int(diag['ocr'].get('calls') or 0)} 次计数不可用，"
            f"按 ocr_post_images 回传累计；均摊 {ocr_s / max(1, int(sink.get('imagesPicked') or 1)):.3f} 秒/图）"
        )
    else:
        ocr_desc = f"OCR {ocr_s}s（0 次新识别 = 全部命中缓存）"
    # ⚠ 2026-12-08：下载与 OCR 是**并行重叠**的（forum.py 边下边识），
    #   所以 `总 - OCR - 下载` 会算出**负数**（实测 18:00 档修复后出现 -115.5s）。
    #   负数不是数据错误，但会让人误以为统计坏了。改成：
    #     · 如实打出「并行重叠 X 秒」而不是负的「其他」；
    #     · 「其他」按 max(0, ...) 记（真正无法归因的时间不会为负）。
    _overlap = ocr_s + dl_s - run_seconds
    if _overlap > 0:
        log(
            f"[diag] 本片总耗时 {run_seconds}s = {ocr_desc} + 下载 {dl_s}s"
            f"（两者并行重叠 {_overlap:.1f}s，故相加大于总耗时；"
            f"其他 {max(0.0, round(run_seconds - ocr_s - dl_s, 1))}s）"
        )
    else:
        log(
            f"[diag] 本片总耗时 {run_seconds}s = {ocr_desc}"
            f" + 下载 {dl_s}s + 其他 {round(run_seconds - ocr_s - dl_s, 1)}s"
        )
    bench = _ocr_micro_benchmark(out_root, limit=3) if not args.no_ocr else {"skipped": True}
    log(f"[diag] 微型基准（预热后 3 张）: {bench}")

    _guard.save_json(
        work / "shards" / f"shard_{source}_{shard_index}.json",
        {
            "source": source,
            "shard": shard_index,
            "shards": shard_total,
            "period": period,
            "totalItems": sink.get("total", 0),
            "pickedItems": sink.get("picked", 0),
            "exitCode": code,
            "ts": _beijing_now_iso(),
            # ⚠ 2026-12-09 根因修复（假统计 → 如实上报）：
            #   原来这三项填的是**预算估算值**，不是实测：
            #     ocrCacheHit  = budget_est["cached"]      ← 全局缓存池条数（实测 10132）
            #     ocrCacheMiss = total_images - cached     ← 恒为 0（池比图多）
            #     ocrHitRate   = budget_est["hit_rate"]    ← 假设值 0.35
            #   而 `ocr_post_images` 一直返回真实的 cache_hit/cache_miss，
            #   只是没人读 → 真实命中率被丢弃。
            #
            #   实测（12:00 档 run 48225085626 分片 dahkg#7）：
            #     json 报 10132 / 0 / 0.35
            #     实际本片 1058 张图，索引命中 173（16%），新识别 429
            #     日志铁证：「[OCR] 完成 262 张：新识别 156，缓存命中 106」
            #
            #   后果：merge 读 35% 写回 hitrate_<源>.json → 下一轮当「实测」读
            #   → 永远 35%（两轮 merge 都报「中位 35%（35%-35%，14 片）」）。
            #   预算按 35% 估 → 实际 16% → 分片容量被高估。
            "ocrCacheHit": int(diag["ocr"].get("cacheHit") or 0),
            "ocrCacheMiss": int(diag["ocr"].get("cacheMiss") or 0),
            # 真实命中率；本片一张图都没识别过时为 0（不能拿假设值冒充实测）
            "ocrHitRate": (
                round(
                    int(diag["ocr"].get("cacheHit") or 0)
                    / max(1, int(diag["ocr"].get("cacheHit") or 0)
                          + int(diag["ocr"].get("cacheMiss") or 0)),
                    4,
                )
                if (int(diag["ocr"].get("cacheHit") or 0)
                    + int(diag["ocr"].get("cacheMiss") or 0)) > 0
                else 0.0
            ),
            # 保留估算值供对照，但明确标注是估算不是实测
            "ocrHitRateEstimated": round(budget_est.get("hit_rate", 0.0), 4),
            "ocrPoolSize": budget_est.get("cached", 0),
            "ocrEffectiveSec": round(budget_est.get("effective", 0.0), 4),
            "ocrMissCostSec": round(budget_est.get("miss_cost", 0.0), 4),
            "ocrE2eSec": round(budget_est.get("e2e_history", 0.0), 4),
            # ⚠ 2026-12-11 根因修复（容量估算与实测脱节 6.7 倍 → 大量截断）：
            #   上面 `ocrEffectiveSec` 存的是**估算值**，下一轮 merge 又把它当历史用
            #   → 估算误差会自我固化。实测（run 48790975642 分片 dahkg#6）：
            #     估算 3045 图 × 0.593 秒 = 52.8 分钟
            #     实测 3045 图 / 4.5 分钟 = **0.089 秒/图**（OCR 全部缓存命中）
            #     误差 6.7 倍 → 容量被低估 6.7 倍 → 大量帖被截断交 merge
            #     → merge 不下载图片 → 那些帖的图全 `<empty>` → 整档 failure
            #
            #   现在额外上报**实测**：本片总耗时 ÷ 本片计划图数。
            #   这是唯一可信的「每图真实成本」，供下一轮预算直接用。
            #   ⚠ 分母用 `budget_est["total_images"]`（本片被分配的图数），
            #     与 `run_seconds`（本片真实墙钟）同属「本片」，量纲一致。
            #
            # ⚠ 2026-12-11 样本量护栏（实测教训）：
            #   验证轮 run 48795605730 每片只有 40 图 → 实测 1.108 秒/图
            #   （区间 0.574~2.350，差 4 倍）。若拿它算 3045 图 = 56.2 分钟
            #   → 又会截断。**小样本的实测值比公式估算更不可靠**。
            #   所以同时上报样本量，merge 只采信 ≥500 图/片 的样本。
            "ocrEffectiveSecMeasured": (
                round(run_seconds / max(1, int(budget_est.get("total_images") or 0)), 4)
                if run_seconds > 0 else 0.0
            ),
            "ocrEffectiveSampleImages": int(budget_est.get("total_images") or 0),
            "budgetTransfer": budget_dec.get("transfer", 0),
            "budgetShortfall": budget_dec.get("shortfall", 0),
            "plannedImages": budget_est.get("total_images", 0),
            "diag": {
                "cpuModel": cpu_model,
                "runSeconds": run_seconds,
                "ocrSeconds": ocr_s,
                "ocrCalls": ocr_n,
                "ocrSecondsPerCall": round(ocr_s / ocr_n, 4) if ocr_n else 0,
                "downloadSeconds": dl_s,
                "downloadCalls": diag["download"]["calls"],
                # ⚠ 2026-12-08：下载与 OCR 并行重叠，`总 - OCR - 下载` 可能为负。
                #   负值如实记进 overlapSeconds，otherSeconds 不给负数（避免误读）。
                "otherSeconds": max(0.0, round(run_seconds - ocr_s - dl_s, 1)),
                "overlapSeconds": round(max(0.0, ocr_s + dl_s - run_seconds), 1),
                "benchmark": bench,
            },
        },
    )
    return code


# ---------------------------------------------------------------------------
# 模式：--shard（预热缓存）
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# 模式：--run / --merge（共用主流程）
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# C1 第 2 步：merge 只汇总（--merge-mode=summary）
# ---------------------------------------------------------------------------
def _extract_shard_artifacts(work: Path, source: str, log) -> tuple[list[list[dict]], list[dict], dict, dict, list]:
    """解开各片 artifact，返回 (每片 posts, 每片 run_meta, OCR rows 索引, list 原始位置)。

    artifact 目录形如 work/incoming-cache/cache-<源>-<片>-<runid>/cacheout/
      products_<源>_<片>.tar.gz  → posts.json / run_meta.json
      cache_<源>_<片>.tar.gz     → .cache/ocr/*.json / .cache/list.json
    """
    import json as _json
    import tarfile as _tar

    incoming = work / "incoming-cache"
    shard_posts: list[list[dict]] = []
    shard_metas: list[dict] = []
    skipped_products: list[str] = []
    ocr_rows: dict[str, list[dict]] = {}
    list_order: dict[int, int] = {}

    prod_tars = sorted(incoming.rglob(f"products_{source}_*.tar.gz"))
    cache_tars = sorted(incoming.rglob(f"cache_{source}_*.tar.gz"))
    log(f"[merge-summary] 找到 products 包 {len(prod_tars)} 个 / cache 包 {len(cache_tars)} 个")

    # ⚠ 2026-12-14：包内成员一律顺序读一遍（`for member in t` + `extractfile(member)`），
    #   不再 `getnames()` 之后按名字 `extractfile(name)`：按名字取在 tarfile 内部是把全部成员
    #   从头线性找一遍，一片 1.1 万个 OCR 文件 → 每片上亿次比较。20:35 档合并 dahkg 这一步实测 108 秒；
    #   按真实规模（13 片 × 11450 个文件）本机合成复测：按名回取 63.1s → 顺序读 12.0s，结果逐条相同。
    for tf in prod_tars:
        with _tar.open(tf, "r:gz") as t:
            posts = None
            meta = None
            for member in t:
                name = member.name
                if name.endswith("/posts.json"):
                    d = _json.loads(t.extractfile(member).read())
                    posts = d if isinstance(d, list) else (d.get("posts") or [])
                elif name.endswith("/run_meta.json"):
                    meta = _json.loads(t.extractfile(member).read())
            if posts is None:
                # 2026-11-19 实测：分片被 job timeout kill 时，`if: always()` 仍会打一个**空** products 包
                # （`work/out` 里没有产物）。这不是错误配置，而是「该片没跑完」——跳过并告警，
                # 让它由「缺帖」逻辑处理（若缺得多会触发 groups 并集断言；缺得少会写进 knownDiff）。
                log(f"[merge-summary] ⚠ {tf.name} 里没有 posts.json（该片可能被 timeout kill），跳过")
                skipped_products.append(tf.name)
                continue
            shard_posts.append(posts)
            if meta:
                shard_metas.append(meta)
    if not shard_posts:
        raise SystemExit("[merge-summary] ❌ 没找到任何分片产物包（products_*.tar.gz）")

    image_members: list[tuple[Path, str]] = []      # (tar 路径, 成员名)
    for tf in cache_tars:
        with _tar.open(tf, "r:gz") as t:
            for member in t:
                name = member.name
                if "/images/" in name and not name.endswith("/") and "/.cache/" not in name:
                    image_members.append((tf, name))
                if "/ocr/" in name and name.endswith(".json"):
                    try:
                        d = _json.loads(t.extractfile(member).read())
                    except Exception:  # noqa: BLE001
                        continue
                    if not isinstance(d, dict):
                        continue
                    img = str(d.get("image") or "")
                    if img:
                        ocr_rows[img.split("/images/", 1)[-1]] = d.get("rows") or []
                elif name.endswith("/list.json"):
                    try:
                        d = _json.loads(t.extractfile(member).read())
                    except Exception:  # noqa: BLE001
                        continue
                    rows = d if isinstance(d, list) else (d.get("rows") or d.get("items") or [])
                    for idx, row in enumerate(rows if isinstance(rows, list) else []):
                        if isinstance(row, dict):
                            aid = row.get("articleId") or row.get("id") or row.get("singaporeId")
                            try:
                                list_order[int(aid)] = idx
                            except (TypeError, ValueError):
                                continue

    log(f"[merge-summary] OCR rows 索引 {len(ocr_rows)} 条 / list 原始位置 {len(list_order)} 条 / "
        f"图片成员 {len(image_members)} 个")
    if skipped_products:
        log(f"[merge-summary] ⚠ 跳过的空产物包 {len(skipped_products)} 个：{skipped_products}")
    return shard_posts, shard_metas, ocr_rows, list_order, image_members


def _iter_images(post: dict):
    """按 core `ocr_post_images` 的口径遍历一个帖的所有图（含评论规则）。"""
    from . import _guard  # noqa: F401  (保持与其它函数一致的导入风格)
    from core import scraper as _scraper

    as_int = _scraper.as_int
    for im in (post.get("images") or []):
        yield im
    for r in (post.get("replies") or []):
        for im in (r.get("images") or []):
            yield im
        for s in (r.get("secondLevelComments") or []):
            for im in (s.get("images") or []):
                yield im
    author_ids = {as_int(r.get("commentId")) for r in (post.get("replies") or [])}
    for c in (post.get("commentsAll") or []):
        cid = as_int(c.get("commentId"))
        if cid and cid in author_ids:
            # ⚠ 2026-12-08：作者父评论整条（含楼中楼）已通过 `replies` 计过，
            #   这里必须整条跳过，否则与 replies 侧重复 → imageCount 虚高。
            #   实测：含 1 条作者父评论（1 图 + 2 楼中楼图）的帖，
            #   旧口径数 9、实际唯一图 7（偏大 28%）。
            #   现与 core 的 _image_count / media_image_count 逐字一致。
            continue
        for im in (c.get("images") or []):
            yield im
        for s in (c.get("secondLevelComments") or []):
            for im in (s.get("images") or []):
                yield im


#: 图片下载成功的状态（与 _reconcile.reconcile_images 判定「下载状态异常」的口径相同）。
_IMAGE_OK_STATUS = ("exists", "downloaded", "cached")


def _published_posts(store: Path | None, source: str, period_dir: str) -> list[dict] | None:
    """数据仓里这一期这个源**已发布**的包里的帖子；这一期还没发布过返回 None。

    包在数据仓的 data/<源>/<期目录>.tar.gz。合并作业对数据仓只稀疏检出了 state/，本地没有包的内容：
    数据仓是 git 仓时先用 ls-tree 确认这个包在不在（只读目录树，不取包），在的话再按对象号只取这一个包；
    数据仓不是 git 仓（本地自测的目录）就直接读磁盘上的文件。
    """
    if store is None:
        return None
    import io as _io
    import subprocess as _sub
    import tarfile as _tar

    def posts_in(t) -> list[dict]:
        for member in t:
            if member.name == "posts.json" or member.name.endswith("/posts.json"):
                data = json.loads(t.extractfile(member).read().decode("utf-8"))
                posts = data if isinstance(data, list) else (data.get("posts") or [])
                return [p for p in posts if isinstance(p, dict)]
        raise RuntimeError(f"data/{source}/{period_dir}.tar.gz 里没有 posts.json")

    rel = f"data/{source}/{period_dir}.tar.gz"
    if (store / ".git").exists():
        def git(*args: str) -> bytes:
            r = _sub.run(["git", "-C", str(store), *args], capture_output=True)
            if r.returncode != 0:
                raise RuntimeError(f"git {args[0]} 退出码 {r.returncode}："
                                   f"{r.stderr.decode('utf-8', 'replace').strip()[:200]}")
            return r.stdout

        entry = git("ls-tree", "-z", "HEAD", "--", rel)
        if not entry:
            return None
        blob = entry.split(b"\0")[0].split(b"\t")[0].split()[2].decode()
        with _tar.open(fileobj=_io.BytesIO(git("cat-file", "blob", blob)), mode="r:gz") as t:
            return posts_in(t)
    archive = store / rel
    if not archive.exists():
        return None
    with _tar.open(archive, "r:gz") as t:
        return posts_in(t)


def _carry_published_posts(merged: list[dict], published: list[dict] | None, source: str, period: int,
                           work: Path, ocr_rows: dict, log) -> tuple[list[dict], int]:
    """把「上一版已发布、本轮产物里没有」的帖原样加到产物末尾，返回 (加进去的帖, 补回并识别的图数)。

    加进去的帖里如果有当时没下到的图，用分片收尾补下的同一个函数（retry_transient_images）各再下一次：
    补回的图当场识别，识别结果的行写进 ocr_rows（合并据此还原图内文字）；仍取不到的如实交防线2 分类。
    图片与识别缓存写在工作目录的 carry/<源>/ 下，不写进产物目录 —— 产物目录里的图片文件会被数进 imageCount。
    """
    if not published:
        return [], 0
    have: set[int] = set()
    for p in merged:
        try:
            have.add(int(p.get("articleId") or 0))
        except (TypeError, ValueError):
            continue
    carried: list[dict] = []
    for p in published:
        try:
            aid = int(p.get("articleId") or 0)
        except (TypeError, ValueError):
            continue
        if aid and aid not in have:
            have.add(aid)
            carried.append(p)
    if not carried:
        return [], 0
    failed = sum(1 for p in carried for im in _iter_images(p)
                 if str(im.get("downloadStatus") or "") not in _IMAGE_OK_STATUS)
    rescued = 0
    if failed:
        from core import scraper as _scraper

        home = work / "carry" / source
        res = _scraper.retry_transient_images(carried, home, home / ".cache", period, workers=8, delay=0.0)
        rescued = int(res.get("rescued") or 0)
        # 主结果排最后写入：同一张图还有按颜色通道重识别的变体缓存（<sha>.red.json 等），行以主结果为准
        cache = home / ".cache" / "ocr"
        for f in sorted(cache.glob("*.json"), key=lambda f: (f.name.count(".") == 1, f.name)):
            try:
                d = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            img = str((d or {}).get("image") or "").replace("\\", "/")
            if img and "/images/" in img:
                ocr_rows[img.split("/images/", 1)[-1]] = d.get("rows") or []
        log(f"[merge-summary] 保留的帖里有 {failed} 张图当时没下到 → 收尾补下 {res.get('urls', 0)} 张，"
            f"补回并识别 {rescued} 张，其余如实交防线2 分类")
    merged.extend(carried)
    log(f"[merge-summary] 上一版已发布 {len(published)} 帖：其中 {len(published) - len(carried)} 帖本轮已重采，"
        f"源站列表不再给出、原样保留 {len(carried)} 帖 → 共 {len(merged)} 帖")
    return carried, rescued


def _keep_published_replies(merged: list[dict], published: list[dict] | None, log,
                            work: Path | None = None, ocr_rows: dict | None = None,
                            source: str = "", period: int = 0) -> int:
    """同一期只增不减：本轮抓到的回复比上一版少时，用上一版的补回来。

    ⚠ 2026-12-15 根因修复（348 期图库 20:35 档实测：16 帖回复退回 18:00 的旧值）：
      分片抓评论时首屏可能被源站截断，短抓被当成完整结果写进缓存且 `commentsComplete=True`，
      合并层的五道防线全都没有拦：防线1 只核对帖子 id 在不在，防线2 只核对图片，
      防线3 的单调性比的是**全期回复总数**（20:35 新增 153 帖，增长把 16 帖的倒退盖住了），
      `_check_reply_counts` 算出了缺口但 `passed` 写死 True，`commentsComplete` 无人读取。

      用户口径是「同一期的包只增不减」。帖子级做到了（`_carry_published_posts` 原样保留
      上一版有、本轮没有的帖），但**评论级**一直空着：帖子还在、回复却变少时没有任何兜底。

      这里补上：逐帖比 `commentsAll` 条数，本轮更少就用上一版的那份（含楼中楼与图片 URL）。
      补回来的图的 `localPath` 指向上一档的分片目录，本轮产物里没有这些文件，因此：
        · 传了 work/ocr_rows 时，用 `retry_transient_images`（与 `_carry_published_posts`
          同一个函数）把缺的图重新下下来并识别，识别行写进 ocr_rows；
        · 仍取不到的如实保留 `downloadStatus`，交给防线2 分类，不在这里掩盖。
      不传 work 时只补评论文本（单测与无网环境用），不动图片状态。

    返回补回的帖数。只增加内容，绝不删改本轮任何数据。
    """
    if not published:
        return 0
    prev_by_id: dict[int, dict] = {}
    for p in published:
        try:
            aid = int(p.get("articleId") or 0)
        except (TypeError, ValueError):
            continue
        if aid:
            prev_by_id.setdefault(aid, p)

    restored: list[dict] = []
    restored_posts: list[dict] = []
    for post in merged:
        try:
            aid = int(post.get("articleId") or 0)
        except (TypeError, ValueError):
            continue
        old = prev_by_id.get(aid)
        if not old:
            continue
        now_comments = post.get("commentsAll") or []
        old_comments = old.get("commentsAll") or []
        if len(old_comments) <= len(now_comments):
            continue
        # 本轮抓到的那份条数更少 → 用上一版的整份（回复正文、楼中楼、图片 URL 一并回来）
        post["commentsAll"] = old_comments
        if len(old.get("replies") or []) > len(post.get("replies") or []):
            post["replies"] = old.get("replies") or []
        post["commentsComplete"] = old.get("commentsComplete", True)
        restored_posts.append(post)
        restored.append({
            "articleId": aid,
            "now": len(now_comments),
            "prev": len(old_comments),
        })

    if restored and work is not None:
        # 补回来的图本轮目录里没有：重新下载（只下一次，取不到的交防线2 如实分类）
        try:
            from core import scraper as _scraper

            home = Path(work) / "carry_replies" / (source or "src")
            res = _scraper.retry_transient_images(
                restored_posts, home, home / ".cache", period, workers=8, delay=0.0
            )
            got = int((res or {}).get("rescued") or 0)
            cache = home / ".cache" / "ocr"
            if ocr_rows is not None and cache.is_dir():
                # 主结果排最后写入：同一张图还有按颜色通道重识别的变体缓存（<sha>.red.json 等）
                for f in sorted(cache.glob("*.json"), key=lambda x: (x.name.count(".") == 1, x.name)):
                    try:
                        d = json.loads(f.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    img = str((d or {}).get("image") or "").replace("\\", "/")
                    if img and "/images/" in img:
                        ocr_rows[img.split("/images/", 1)[-1]] = d.get("rows") or []
            log(f"[merge-summary] 补回的回复里缺图 → 重新下载 {int((res or {}).get('urls') or 0)} 张，"
                f"补回并识别 {got} 张，其余如实交防线2 分类")
        except Exception as exc:  # noqa: BLE001 - 补下失败不影响「回复文本已补回」这件事
            log(f"[merge-summary] ⚠ 补回的回复缺图补下失败（回复文本已补回，图片交防线2）："
                f"{type(exc).__name__}: {exc}")

    if restored:
        log(f"[merge-summary] ⚠ 回复只增不减：{len(restored)} 帖本轮抓到的评论比上一版少，"
            f"已用上一版补回（同一期不许减）。样本 {restored[:5]}")
    else:
        log("[merge-summary] 回复只增不减：0 帖需要补回")
    return len(restored)


#: 图片有本地文件、但识别没做成的 ocr.status。
#:   error            重试 3 轮仍抛异常
#:   not_downloaded   文件落盘了但 OCR 没跑（tuku 批次超时后下载线程回写 localPath）
_OCR_FAILED_STATUSES = ("error", "not_downloaded")


def _collect_budget_skipped_posts(out_root) -> set[int]:
    """扫描分片产物 posts.json，返回含未处理图片（not_processed/budget_skipped）的帖子 id。"""
    import json as _json

    def _has_skipped(node) -> bool:
        if isinstance(node, dict):
            ocr = node.get("ocr")
            if isinstance(ocr, dict) and str(ocr.get("status") or "").strip().lower() in ("not_processed", "budget_skipped"):
                return True
            return any(_has_skipped(v) for v in node.values() if isinstance(v, (dict, list)))
        if isinstance(node, list):
            return any(_has_skipped(v) for v in node if isinstance(v, (dict, list)))
        return False

    ids: set[int] = set()
    root = Path(out_root)
    if not root.is_dir():
        return ids
    for path in root.rglob("posts.json"):
        try:
            data = _json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        posts = data if isinstance(data, list) else (data.get("posts") if isinstance(data, dict) else None)
        for post in posts or []:
            if not isinstance(post, dict):
                continue
            if _has_skipped(post):
                # 真实产物（三源）的帖子主键是 articleId；id/postId/tid 只是兼容兜底
                pid = post.get("articleId") or post.get("id") or post.get("postId") or post.get("tid")
                if pid is not None:
                    try:
                        ids.add(int(pid))
                    except (TypeError, ValueError):
                        pass
    return ids


def _classify_product_ocr(ocr: dict) -> str:
    """没有缓存 rows 时，按产物自己的 ocr 字段判定这张图算什么。

    返回：
      "nocache"     没做 / 分片预算跳过 / 空结果        → 缺失
      "ocr_failed"  识别失败 / 落盘但没跑                → 缺失
      "ok"          分片已识别（可能纯粹无结构化行）      → 有结果

    ⚠ 2026-12-13 根因修复：原来只看「status 非空或有 fullText」就算有结果，
      识别**失败**的图（`ocr.status == "error"`，重试 3 轮仍抛异常）因此被算成
      「已还原」—— 实测把一期的图全部改成 error，合并仍报「缺失率 0.0%」并通过。
      「有文件但识别没做成」与「没识别」是同一种缺失。
      第 ③ 层（无缓存条目但产物已有 fullText 或 status）保留，依据见下方 11-25 的实测：
      装饰图/纯标题图天然没有结构化行，缓存里不会有它的 rows，但识别确实跑过。
    """
    _st = str(ocr.get("status") or "").strip().lower()
    if _st in ("not_processed", "budget_skipped"):
        return "nocache"
    if _st in _OCR_FAILED_STATUSES:
        return "ocr_failed"
    if str(ocr.get("fullText") or "").strip() or ocr.get("rows") or _st:
        return "ok"
    return "nocache"


def do_merge_summary(args) -> int:
    """merge 只汇总：不扫列表、不抓详情、不下载图片、不做 OCR、不调 main()。"""
    import time as _time

    from . import _guard, _period, _reconcile, merge_summary as _ms
    from core import backfill, scraper as _scraper, source as _source, text_report

    work = _work_dir(args.work)
    out_root = Path(args.out or work / "out").resolve()
    source = args.source
    started = _time.time()
    # ⚠ 2026-11-27：本轮求证为「源站已删/隐藏」的帖 id。
    #   数量断言段算出后写这里，供防线1（disappeared）与防线3（排除清单）共用，
    #   避免「已判明是源站删帖却被防线3 当成我方丢失」。
    _gone_deleted_ids: set[int] = set()
    log("=" * 70)
    log(f"[merge-summary] source={source} 输出根={out_root}（只汇总，不重抓）")
    log("=" * 70)

    # ---------- ① plan ----------
    plan = _guard.load_json(work / "plan" / f"plan_{source}.json", {})
    period = int(plan.get("period") or 0)
    if not period:
        raise SystemExit("[merge-summary] ❌ plan 里没有 period")
    expected = int(((plan.get("counts") or {}).get("expectedPosts")) or 0)
    display = int(_period.normalize_period(period)) or period

    # ---------- ② 解 artifact ----------
    # ⚠ 2026-11-23 主动排查修复：区分「合法空期」与「异常缺产物」
    #   新期刚开时源站 0 帖，plan expectedPosts=0，分片可能一片都产不出 posts.json
    #   → 原来 _extract_shard_artifacts 直接 SystemExit，每天 12:00 第一档必然失败。
    #   现在：expectedPosts=0 时按**合法空期**处理（不调解包，直接给空值）。
    _expected_posts = int(((plan.get("counts") or {}).get("expectedPosts")) or 0)
    if _expected_posts == 0:
        log(
            "[merge-summary] ⚠ 本期 plan 预期 0 帖（新期刚开）→ 按**合法空期**处理，"
            "生成空产物继续"
        )
        # 仍取一份 run_meta 作模板（若分片产出了）；取不到就用 plan 里的信息兜底
        shard_posts = [[]]
        shard_metas = []
        try:
            _sp, _sm, ocr_rows, list_order, image_members = _extract_shard_artifacts(work, source, log)
            shard_metas = _sm or []
        except SystemExit:
            ocr_rows, list_order, image_members = {}, [], []
    else:
        # ⚠ 2026-11-25 根因修复（run 45631923767 实测：换期后 dahkg 只有个位数帖子，
        #   10 个分片全部 success 但都没产出 products 包（因为分到 0 帖 → 空片秒退），
        #   `_extract_shard_artifacts` 直接 SystemExit「❌ 没找到任何分片产物包」）：
        #
        #   「plan 预期帖数很小（换期瞬间）」与「一个产物包都没有」是**同一个现象**：
        #   分到的帖太少，分片把全部工作留在 unfinished 里，没生成 posts.json。
        #   这时应走与 expectedPosts==0 相同的「合法空期」路径，
        #   而不是硬失败（硬失败会让 publish 被跳过，一条数据都进不了库）。
        #
        #   判据：plan 的 expectedPosts 很小（≤ 分片数，即每片平均不到 1 帖）视为「极小期」。
        #   ⚠ 2026-11-25 二次修正：原写 `< max(1, 分片数)`，
        #     实测 run 45637190168：作者数 1 → 自动收缩到 1 片 → expectedPosts=1
        #     → `1 < max(1,1)` = `1 < 1` = False → 走 else 硬失败。
        #     改成 `<=`：`1 <= 1` = True → 正确进入极小期分支。
        _shard_cnt_now = len(plan.get("shards") or []) or 1
        if _expected_posts <= max(1, _shard_cnt_now):
            log(
                f"[merge-summary] ⚠ 本期 plan 预期仅 {_expected_posts} 帖"
                f"（< 分片数）→ 按**极小期**处理，缺产物包时不硬失败"
            )
            try:
                shard_posts, shard_metas, ocr_rows, list_order, image_members = (
                    _extract_shard_artifacts(work, source, log)
                )
            except SystemExit as _exc:
                log(f"[merge-summary] ⚠ 极小期无产物包（{_exc}）→ 按合法空期继续")
                shard_posts = [[]]
                shard_metas = []
                ocr_rows, list_order, image_members = {}, [], []
        else:
            shard_posts, shard_metas, ocr_rows, list_order, image_members = _extract_shard_artifacts(work, source, log)
    _shard_stats = _summarize_shards(work, source, log) or {}
    if not shard_metas:
        # ⚠ 2026-11-25 根因修复（run 45624455768 实测：换期 329→330，新期 0 帖
        #   → tuku 4 个分片全都没产出 posts.json → 这里 SystemExit
        #   「❌ 没有 run_meta.json 可作模板」→ 合并失败 → publish skipped）：
        #
        #   上面 L3258-3270 的「合法空期」分支本来是对的（expectedPosts=0 就给空值），
        #   但它只处理了 `_extract_shard_artifacts` 抛异常的情况；
        #   当解包**成功但一片都没产出**时（shard_metas 为空），
        #   这里又硬性 SystemExit —— 空期照样失败。
        #
        #   修法：`expectedPosts == 0`（真正的空期）时不再抛错，
        #   用 plan 里的信息造一份最小可用模板，让后续流程走完并产出「空期产物」。
        #   非空期仍抛错（那才是真的缺产物）。
        if _expected_posts == 0 or _expected_posts < max(1, len(shard_metas) or 1) or _expected_posts < 3:
            log(
                f"[merge-summary] ⚠ 极小期（plan 仅 {_expected_posts} 帖）且分片未产出 run_meta → "
                "用 plan 信息兜底造模板（按合法空期继续）"
            )
            shard_metas = [
                {
                    "source": source,
                    "lottery": (plan.get("lottery") or ""),
                    "lotteryName": str(plan.get("lotteryName") or "澳门"),
                    "lotteryType": int(plan.get("lotteryType") or 0),
                    # 2026-12-13：兜底年份不能写死 2026（跨年后短期号要按北京日历取当年）
                    "year": int(plan.get("year") or 0) or _period.plan_period_year(int(plan.get("period") or 0)),
                    "period": int(plan.get("period") or 0),
                    "periodDisplay": int(plan.get("periodDisplay") or 0),
                    "shard": 0,
                    # ⚠ 2026-11-26 补充（run 45831669113 实测：
                    #   「极小期且分片未产出 run_meta → 用 plan 信息兜底造模板」之后
                    #   `File "cloud/runner.py", line 4021, in do_merge_summary
                    #    KeyError: 'sourceUrl'` → 整轮失败）：
                    #
                    #   这份兜底模板会被 `merge_summary.build_merged_meta` 的
                    #   `meta = dict(tpl)` 原样继承，而 `core/scraper.py::write_outputs`
                    #   里有若干 **强制下标访问**：
                    #       meta['year'] / meta['period'] / meta['sourceUrl']
                    #       meta['generatedAt'] / meta['postCount'] / meta['userCount']
                    #       meta['imageCount'] / meta['onlyLatestPeriod']
                    #       meta['periodsIncluded'] / meta['durationSec']
                    #   模板里缺任何一个就 KeyError。
                    #
                    #   所以这里把**写产物必用**的字段全部预置（后面 build_merged_meta
                    #   会用真实值覆盖 postCount / userCount / imageCount 等）。
                    "sourceUrl": str(
                        plan.get("sourceUrl")
                        or {
                            "dahkg": "https://www.49208.com/",
                            "aocai": "https://www.aocai.com/",
                            "tuku": "https://jmz.jlidesign.com:4949/",
                        }.get(source, "")
                    ),
                    "generatedAt": "",
                    "postCount": 0,
                    "userCount": 0,
                    "imageCount": 0,
                    "onlyLatestPeriod": True,
                    "periodsIncluded": int(plan.get("periodDisplay") or plan.get("period") or 0),
                    "durationSec": 0.0,
                    "ocrStats": {},
                    "replyStats": {},
                    "imageStats": {},
                    "claimStats": {},
                    "claims": 0,
                    "stageSeconds": {},
                    "options": {},
                    "latestDraw": int(plan.get("periodDisplay") or 0),
                    "_fromPlanFallback": True,
                }
            ]
        else:
            raise SystemExit("[merge-summary] ❌ 没有 run_meta.json 可作模板")

    # ---------- ③ 合并去重 ----------
    merged, mstats = _ms.merge_posts(shard_posts)
    log(f"[merge-summary] 读 {mstats['shards']} 片，共 {mstats['inputTotal']} 帖；"
        f"去重 {mstats['duplicates']} 帖 → {len(merged)} 帖")

    # P1：缺帖时打印「各片上报数」+「缺失 ID」，便于定位是分页抖动还是分配漏
    # 【2026-11-19 修订】断言基准改为「plan 的 shardPlan.groups 并集」——
    # 因为分片只能处理「被分配进 groups 的帖」：
    #   plan 内部有断言①③保证 groups 并集 == union_ids（本次扫描结果），
    #   而 `counts.expectedPosts` 来自另一次独立扫描，两者可能差 1-2 帖（分页抖动）。
    #   那种「没被分配进任何分片」的帖，summary 永远拿不到（legacy 的 merge 全量重采能拿到）。
    #   → 断言用可达上限（groups 并集），并把 plan 内部差异**明确告警**（不静默）。
    planned_set: set[int] = set()
    for _g in ((plan.get("shardPlan") or {}).get("groups") or {}).values():
        for _x in (_g or []):
            try:
                planned_set.add(int(_x))
            except (TypeError, ValueError):
                continue
    target = len(planned_set) if planned_set else expected
    # ⚠ 2026-11-25：帖子数口径的 target 单独存一份（`target` 后面会被复用成 Path）。
    #   默认值 = 计划的可达上限；若后面求证到「源站已删帖」，这里会被更新。
    _expected_posts_target = int(target)
    if planned_set and expected and len(planned_set) != expected:
        log(
            f"[merge-summary] ⚠ plan 内部不一致：shardPlan.groups 并集 {len(planned_set)}"
            f" != counts.expectedPosts {expected}"
            f"（差 {abs(expected - len(planned_set))} 帖未被分配到任何分片；"
            f"summary 无法产出，legacy 全量重采可补上）"
        )

    per_shard = [len(ps or []) for ps in shard_posts]
    # ⚠ 2026-11-22 根因修复（run 44925221594 实测：aocai 228 帖 > 上限 226 帖）：
    #   plan 生成时源站是 226 帖；分片扫描时源站已变成 228 帖（plan 之后新增了 2 帖）。
    #   分片分片按 by-user 收下本片作者的新帖 → 汇总出 228 帖。
    #   这不是重复/错抓，而是**合法的实时增量**（用户要求「老用户有新增内容也实时识别」）。
    #   原逻辑 `len(merged) != target` 一律失败 → 把「只多不少」误判成错误。
    #   正确判据：
    #     · 有缺失（planned_set - got_ids 非空）        → 真缺帖，失败
    #     · 只多不少（got_ids ⊇ planned_set 且有新增）  → 合法增量，通过并如实记录
    #     · 少且多（两组都非空）                        → 异常，失败
    _got_ids_now: set[int] = set()
    for _p0 in merged:
        try:
            _a0 = int(_p0.get("articleId") or 0)
        except (TypeError, ValueError):
            continue
        if _a0 > 0:
            _got_ids_now.add(_a0)
    # ⚠ 2026-12-17：帖子数相等不代表集合相等（今天 20:35 档实测：plan 1021 帖含 2 帖
    #   采集前被源站删的；分片又实时新收 2 帖 → 总数正好抵消）。只比 len 会跳过整段求证，
    #   _gone_deleted_ids 保持空 → unfinished 里那 2 帖无法剔除 → 整档假判失败。
    if target and (len(merged) != target or (planned_set and _got_ids_now != planned_set)):
        got_ids = set()
        for _p in merged:
            try:
                got_ids.add(int(_p.get("articleId") or 0))
            except (TypeError, ValueError):
                continue
        planned = set()
        for _g in ((plan.get("shardPlan") or {}).get("groups") or {}).values():
            pass
        # plan 里的 id 列表（若有）用于算缺失；没有就只报数量与各片上报
        for _key in ("plannedIds", "planned_ids", "unionIds", "union_ids"):
            for _aid in (plan.get(_key) or []):
                try:
                    planned.add(int(_aid))
                except (TypeError, ValueError):
                    continue
        # ⚠ 2026-12-12（用户规则：分片没做完就是分片失败，merge 不接手、不补抓、不推下一档）：
        #   原来这里对分片遗留的帖「按 id 补抓」——走分片同一条采集路径抓详情+回复，
        #   但 merge 的图片下载与 OCR 是强制禁用的 → 补出来的全是无图的壳。
        #   现在整段删除：缺帖就按缺帖如实断言，未完成清单统一在下方 ⑨b-2 判不通过。

        missing = sorted(planned_set - got_ids) if planned_set else []
        extra = sorted(got_ids - planned_set) if planned_set else []
        shard_desc = ", ".join(f"shard{i}={n}" for i, n in enumerate(per_shard))
        # ---- 只多不少：plan 生成后源站新增了新帖（合法实时增量）----
        # 严格校验：extra 里的帖必须
        #   ① 帖子 ID 唯一（不重复）
        #   ② 该帖来自**恰好一个**分片（不是多片重复抓）
        #
        # ⚠ 2026-11-24 根因修复（run 45236807256 实测：aocai 多 1 帖被误判失败）：
        #   原校验③「作者必须存在于 plan 的 userToShard 里」→ 把「plan 生成后
        #   新用户发的新帖」判成异常。但 plan 到 merge 隔 20+ 分钟，新用户发帖
        #   是**完全合法**的实时增量，用户明确要求「老用户有新增内容也实时识别」，
        #   新用户同理。
        #   实测案例：帖 3233439 作者 2150182 不在 plan 里 → 判失败 → 整轮失败。
        #
        #   现在：作者不在 plan 里**不再判失败**，改为如实记录（新作者帖）。
        #   仍然保留的硬校验：重复 id 必须为 0（防止多片重复抓）。
        _extra_ok = False
        if planned_set and not missing and extra:
            # ⚠ 2026-11-24 根因修复（run 45427593746 实测：aocai
            #   「重算后 missing=0 / extra=4」却仍报「210 帖 != 可达上限 206 帖」）：
            #
            #   原代码 `_dup_ids = len(merged) - len(got_ids)` 当「重复 id 数」用，
            #   但这两者口径不同：
            #     · merged 是 **list**（可能含 articleId=0 的占位、可能同 id 多条）
            #     · got_ids 是 **set**（去重后的 int 集合）
            #   实测 aocai：len(merged)=210，len(got_ids)=211 → _dup_ids = **-1**
            #   → `_extra_ok = (_dup_ids == 0)` = False → 明明 missing=0/extra=4
            #     是合法增量，却因为 -1 != 0 被判失败。
            #
            #   正确判据：直接统计「merged 里 articleId 出现次数 > 1」的 id 数量。
            from collections import Counter as _Counter

            _id_counts = _Counter()
            _zero_id = 0
            for _p in merged:
                try:
                    _aid0 = int(_p.get("articleId") or 0)
                except (TypeError, ValueError):
                    _aid0 = 0
                if _aid0 <= 0:
                    _zero_id += 1
                    continue
                _id_counts[_aid0] += 1
            _dup_ids = sum(1 for _n in _id_counts.values() if _n > 1)
            # 统计「新作者帖」（仅用于日志，不判失败）
            _u2s = plan.get("userToShard") or {}
            _new_authors = []
            _extra_set = set(extra)
            for _p in merged:
                try:
                    _aid = int(_p.get("articleId") or 0)
                except (TypeError, ValueError):
                    continue
                if _aid not in _extra_set:
                    continue
                _uid = str(_p.get("senderId") or _p.get("userid")
                           or _p.get("userId") or "")
                if _u2s and _uid and _uid not in _u2s:
                    _new_authors.append((_aid, _uid))
            _extra_ok = (_dup_ids == 0)
            if _zero_id:
                log(
                    f"[merge-summary] ⚠ 有 {_zero_id} 条帖的 articleId<=0"
                    f"（占位/补抓未回填），不计入重复统计"
                )
            if not _extra_ok:
                log(
                    f"[merge-summary] ❌ 多出的 {len(extra)} 帖未通过校验："
                    f"重复 id {_dup_ids} 个"
                )
            elif _new_authors:
                log(
                    f"[merge-summary] ✅ 多出 {len(_new_authors)} 帖来自**新作者**"
                    f"（plan 生成后新用户发帖，合法实时增量）：{_new_authors[:3]}"
                )
        # ⚠ 2026-11-24 根因修复（run 45316538853 实测：aocai 缺 1 帖 + 多 3 帖 → 判失败）：
        #   实测日志：
        #     缺失 ID（1 个）: [3233463]
        #     多出 ID（3 个）: [3233586, 3233587, 3233588]
        #     416（上限）+ 3（新帖）- 1（缺）= 418
        #   被缺的 3233463 是**源站已删**（对方删帖/被隐藏），而 3 条是**新发**帖。
        #   这是完全正常的实时变化，但原代码因为「有缺也有多」直接 raise SystemExit(41)。
        #
        #   而「源站已删」的求证（probe_details）原来在 L603 的防线1 里 ——
        #   **在数量断言之后**，永远执行不到（和 earlier 修的 unfinished 是同一类顺序错误）。
        #
        #   修法：数量断言之前，先对缺失的帖**逐条求证**：
        #     · 源站已删/已隐藏 → 从 missing 移除，记入 disappeared（不判失败）
        #     · 源站仍存在      → 保留在 missing（真缺帖，判失败）
        if missing:
            try:
                _probe_ids = set(missing[:200])      # 上限 200，避免拖慢
                _pr = _reconcile.probe_details(
                    source, sorted(_probe_ids), log=log, target_period=period,
                )
                # ⚠ 2026-12-15 根因修复（12:00 档 run 49459504144 实测）：
                #   probe_details 对「无法确认（unknown）」也写 exists[aid]=False，
                #   这里原来只看 exists → 把求证失败（接口异常/超时）当成了「源站已删」，
                #   直接从 missing 移除并放行；若那帖其实还在源站，就是静默漏帖。
                #   只有明确 absent（不在 unknown 且 exists 为 False）才算已删；
                #   unknown 留在 missing 里，照旧判失败等下一轮重采。
                _unk = set(_pr.get("unknown") or ())
                _gone = set()
                for _aid in _probe_ids:
                    if _aid in _unk:
                        continue
                    if not (_pr.get("exists") or {}).get(_aid, True):
                        _gone.add(int(_aid))
                if _unk:
                    log(
                        f"[merge-summary] ⚠ 缺失的 {len(missing)} 帖中有 {len(_unk)} 帖"
                        f"**无法确认**（求证失败/接口异常，不按源站已删处理，继续判失败）："
                        f"{sorted(_unk)[:10]}"
                    )
                # ⚠ 2026-11-27 根因修复（run 45996392328 实测：aocai 20:10 档失败）：
                #
                #   这里已经正确判定出「缺失的 3 帖中有 3 帖源站已删/隐藏」，
                #   但 `_gone` 只是**局部变量**，没有传给防线1 的 `disappeared` 字段，
                #   也没传给防线3 的排除清单。结果：
                #     [merge-summary] ✅ 缺失的 3 帖中有 3 帖源站已删/隐藏（不算漏帖）
                #     [防线1] 帖子对账：... 源站已删 0 ...        ← 明明删了却说 0
                #     [防线3] 单调性：丢失 2 帖（样本 [3237528, 3237595]）← 误判
                #   → 整轮失败、publish skipped，957 帖入不了库。
                #
                #   修法：存到函数级变量，供防线1/防线3 使用。
                _gone_deleted_ids.update(_gone)
                if _gone:
                    log(
                        f"[merge-summary] ✅ 缺失的 {len(missing)} 帖中有 {len(_gone)} 帖"
                        f"**源站已删/隐藏**（不算漏帖）：{sorted(_gone)[:10]}"
                    )
                    missing = [x for x in missing if x not in _gone]
                    # ⚠ 2026-11-24 第二次根因修复（run 45382356685 实测：
                    #   「✅ 缺失的 4 帖中有 4 帖源站已删」之后仍报
                    #   「❌ 汇总后 797 帖 != 可达上限 786 帖」）：
                    #   只改 `missing` 不够 —— `planned_set` 里仍有这 4 个已删帖，
                    #   而 `target = len(planned_set)` 也没变；
                    #   797（产物，含 11 条新帖） vs 786（含 4 个已删帖的上限）
                    #   永远对不上。而且我又减了一次 target（786-4=782）→ 更错。
                    #
                    #   正确：把已删帖从**基线**里移除，让 target 与产物口径一致；
                    #   这样 797 - (786-4) = 15 全部落进 extra（合法新帖）。
                    planned_set -= _gone
                    target = len(planned_set) if planned_set else target
                    # ⚠ 2026-11-25：把「帖子数口径的 target」另存一份。
                    #   原因：`target` 这个变量名在本函数后面（解包图片那段）
                    #   被复用成 `target = images_dir / rel`（Path），
                    #   而 build_merged_meta 需要的是**帖子数**。
                    #   不另存就会把 Path 传进去 → expected_override 变成无效值。
                    _expected_posts_target = int(target)
                    # ⚠ 2026-11-24 第三次根因修复（run 45390849469 实测：
                    #   「✅ 缺失的 11 帖中有 11 帖源站已删」之后仍报
                    #   「❌ 汇总后 903 帖 != 可达上限 887 帖」）：
                    #   `extra` 是在 L183 用**旧的** planned_set 算出来的，
                    #   planned_set 变了之后没有重算 → extra 里缺了「本该新增的」那部分
                    #   → 走不到「✅ 上限 + 新帖」分支 → 直接判失败。
                    #   修法：基线变了就**重算** missing / extra，让三分类拿到一致的数据。
                    missing = sorted(planned_set - got_ids)
                    extra = sorted(got_ids - planned_set)
                    log(
                        f"[merge-summary]    已删帖从基线移除后：可达上限 {target} 帖"
                        f"（原 {target + len(_gone)}），"
                        f"重算后 missing={len(missing)} / extra={len(extra)}"
                    )
                    # ⚠ 2026-11-26 根因修复（run 45826251463 实测：aocai
                    #   「已删帖从基线移除后：可达上限 1074 帖，重算后 missing=0 / extra=2」
                    #   之后仍报「❌ 汇总后 1076 帖 != 可达上限 1074 帖」→ 整轮失败）：
                    #
                    #   `_extra_ok` 是在 L3632 的 `if planned_set and not missing and extra:`
                    #   里算出来的。而**那一刻 missing 还非空**（含 1 个源站已删帖）
                    #   → 整个块被跳过 → `_extra_ok` 保持初始值 False。
                    #
                    #   之后才在 L3730 把已删帖从基线移除、重算 missing/extra，
                    #   此时 missing=0 / extra=2 本来是**完全合法**的实时增量，
                    #   但 `_extra_ok` 仍是 False → 三分类落到 else 分支 → SystemExit(41)。
                    #
                    #   修法：基线重算之后，**重新判定** `_extra_ok`
                    #   （判据不变：merged 里不能有重复 articleId）。
                    try:
                        from collections import Counter as _Counter2

                        _idc2 = _Counter2()
                        for _p2 in merged:
                            try:
                                _a2 = int(_p2.get("articleId") or 0)
                            except (TypeError, ValueError):
                                _a2 = 0
                            if _a2 > 0:
                                _idc2[_a2] += 1
                        _dup2 = sum(1 for _n2 in _idc2.values() if _n2 > 1)
                        _extra_ok = (_dup2 == 0)
                        log(
                            f"[merge-summary]    重算 extra 校验：重复 id {_dup2} 个 → "
                            f"{'通过（多出的是合法实时增量）' if _extra_ok else '不通过'}"
                        )
                    except Exception:  # noqa: BLE001 - 校验失败不改变原判定
                        pass
                else:
                    log(
                        f"[merge-summary] ⚠ 缺失的 {len(missing)} 帖在源站**仍存在**"
                        f"（真漏帖，继续判失败）"
                    )
            except Exception as _exc:  # noqa: BLE001 - 求证失败不改变判定
                log(
                    f"[merge-summary] ⚠ 缺失帖求证失败（按原判定继续）："
                    f"{type(_exc).__name__}: {_exc}"
                )

        if planned_set and not missing and extra and _extra_ok:
            log(
                f"[merge-summary] ✅ 汇总 {len(merged)} 帖 = 上限 {target} 帖 + "
                f"新帖 {len(extra)} 帖（plan 生成后源站新增，已实时收全）"
            )
            log(f"[merge-summary]    新帖 ID: {extra[:20]}{'…' if len(extra) > 20 else ''}")
            log(f"[merge-summary]    各片上报: {shard_desc}（合计 {sum(per_shard)}）")
            # 不算失败，继续走后续流程（fullText 还原 / 产物生成 / 五道防线）
            missing = []
        elif not missing and not extra:
            # ⚠ 2026-11-24 根因修复（run 45274224739 实测：日志打印
            #   「943 帖 != 可达上限 943 帖」—— 数字明明相等却判失败）：
            #   原条件 `if planned_set and not missing and extra and _extra_ok:`
            #   要求 `extra` **非空**才算通过。但「帖数正好等于上限」时
            #   `extra` 为空列表 → 条件为 False → 落入 else 分支 → raise SystemExit(41)。
            #   这是纯粹的**逻辑漏洞**：数量相等恰恰是最理想的情况，却被判失败。
            #
            #   正确三分类：
            #     missing 非空            → 真缺帖，失败
            #     missing 空 + extra 非空  → 合法实时增量，通过
            #     missing 空 + extra 空    → 数量正好相等，**通过**（本分支）
            log(
                f"[merge-summary] ✅ 汇总 {len(merged)} 帖 = 可达上限 {target} 帖"
                f"（数量正好相等，无缺失无多余）"
            )
            log(f"[merge-summary]    各片上报: {shard_desc}（合计 {sum(per_shard)}）")
            missing = []
        else:
            log(f"[merge-summary] ❌ 汇总后 {len(merged)} 帖 != 可达上限 {target} 帖"
                f"（groups 并集）")
            log(f"[merge-summary]    各片上报: {shard_desc}（合计 {sum(per_shard)}）")
            if missing:
                log(f"[merge-summary]    缺失 ID（{len(missing)} 个）: {missing[:20]}"
                    f"{'…' if len(missing) > 20 else ''}")
            if extra:
                log(f"[merge-summary]    多出 ID（{len(extra)} 个）: {extra[:20]}"
                    f"{'…' if len(extra) > 20 else ''}")
            if not missing and not extra:
                log("[merge-summary]    plan 里没有 id 列表 → 只能看各片上报数")
            # ⚠ 2026-12-12：原来在 raise 之前把缺失帖写进跨档待补台账（交下一档补抓）。
            #   用户规则：不能把没完成的任务交给别的。本档判不通过后 publish 被跳过，
            #   台账本就到不了数据仓；下一档 plan 的清单是本期全量扫描结果（不是增量），
            #   这些帖下一档本来就会处理。所以直接判不通过，原因回分片侧去查。
            raise SystemExit(41)

    # 记录分片在 plan 之后从源站实时新采到的帖（传给防线1，避免刚采到又在合并前被源站删的新帖误判幽灵）
    _shard_new_ids: set[int] = (
        {int(_p.get("articleId") or 0) for _p in merged if _p.get("articleId")} - planned_set
        if planned_set else set()
    )

    # ---------- ③b 上一版已发布的帖不许少 ----------
    # ⚠ 2026-12-14 根因修复：同一期一天发五次，每次都是重采整期再发布，后一档的包直接覆盖前一档的。
    #   源站在两档之间删帖后，后一档的包就比前一档少帖 —— 已经采到并发布过的内容从数据仓里消失。
    #   实测 347 期 aocai：末档发布 1041 帖，之后源站又删了 12 帖，再采一次只剩 1029 帖。
    #   分片只处理源站列表还在给出的帖，已删的帖抓不到，只能从上一版已发布的包里原样保留。
    #   读不到上一版的包就无从保证「不许少」，不带着这个缺口往下走。
    _store = Path(args.state).resolve().parent if getattr(args, "state", "") else None
    _pub_lottery = str((shard_metas[0] or {}).get("lotteryName") or "澳门")
    _pub_year = int((shard_metas[0] or {}).get("year") or 0) or _period.plan_period_year(period)
    _prev_ids: set[int] = set()
    _t_pub = _time.time()
    try:
        _published = _published_posts(_store, source, f"{_pub_lottery}_{_pub_year}_{display}期")
    except Exception as _exc:  # noqa: BLE001 - 读失败要让合并失败，这里只为把原因写进日志
        raise SystemExit(f"[merge-summary] ❌ 读上一版已发布的包失败：{type(_exc).__name__}: {_exc}") from _exc
    log(f"[merge-summary] 上一版已发布的包："
        f"{'这一期还没有发布过' if _published is None else f'{len(_published)} 帖'}"
        f"（读取 {_time.time() - _t_pub:.1f} 秒）")
    if _published:
        _prev_ids = {int(p.get("articleId") or 0) for p in _published if p.get("articleId")}
    _carried, _carried_rescued = _carry_published_posts(merged, _published, source, period, work, ocr_rows, log)
    _reply_kept = _keep_published_replies(
        merged, _published, log, work=work, ocr_rows=ocr_rows, source=source, period=period
    )

    # ---------- ④ 排序（list.json 原始顺序）----------
    merged = _ms.order_posts_by_list(merged, list_order)
    for i, p in enumerate(merged, 1):
        p["rank"] = i
    log(f"[merge-summary] 按 list.json 原始顺序排序完成（{len(merged)} 帖）")

    # ---------- ⑤ fullText 还原（rowCount 截断）----------
    n_ft = n_trunc = n_nocache = 0
    rc_mismatch = 0
    # ⚠ 2026-11-24 根因修复（run 45262734964 实测：fullText 缺失率 30.8% 判失败）：
    #   原统计把「图片根本没下载到（localPath 为空）」也算进「无 OCR 缓存」，
    #   于是「图片下载失败」被当成「OCR 缓存缺失」，两个不同问题混成一个数字。
    #
    #   实测本片：38 张图里 29 张无 localPath（522 下载失败），9 张有 localPath。
    #   → 29/38 = 76% 被算成"无缓存"，但真实原因是图片没下来。
    #
    #   现在分开统计：
    #     · n_not_downloaded：localPath 为空 → 图片没下载（属防线2 的范畴，已单独判定）
    #     · n_nocache：有图片文件但 OCR 缓存里没有对应 rows → 这才是"OCR 缓存缺失"
    #   fullText 缺失率只用「有图片文件但没 OCR 结果」算，不再冤枉下载失败。
    n_not_downloaded = 0
    n_cache_skipped = 0
    n_ocr_failed = 0
    for p in merged:
        for im in _iter_images(p):
            lp = str((im or {}).get("localPath") or "")
            key = lp[7:] if lp.startswith("images/") else lp
            ocr = im.get("ocr")
            if not isinstance(ocr, dict):
                ocr = {}
                im["ocr"] = ocr
            if not key:
                # ⚠ 2026-12-08 区分两种「没有本地文件」：
                #   ① 命中 URL→sha 索引、**主动跳过下载**的图（`ocrSha` 有值）
                #      → OCR 结果已在缓存里，是设计行为，不是缺失；
                #   ② 真的没下载下来（`ocrSha` 空）→ 归防线2 判定。
                #   实测（验证轮 48080858991）：索引命中 629 张 = merge 报「未下载」
                #   629 张，而 `fullText 还原 397/397 缺失率 0.0%` —— 这些图有结果，
                #   被误报成「未下载」还触发了 Watchdog 的 L11 数据问题告警。
                if str((im or {}).get("ocrSha") or "").strip():
                    n_cache_skipped += 1
                    continue
                # 图片没下载 → 谈不上 OCR，归防线2 统计，不计入 fullText 缺失率
                n_not_downloaded += 1
                continue
            rows = ocr_rows.get(key)
            # ⚠ 2026-11-25 根因修复（run 45505217582 实测：dahkg fullText 缺失率 32.2%
            #   > 30% → 拒绝交付；但产物里这些图的 ocr.fullText **是有值的**）：
            #
            #   实测数据（帖 1546014 的 13 张评论图）：
            #     downloadStatus = 'downloaded'
            #     ocr.cacheHit   = True
            #     ocr.status     = 'explicit' 或 'decorative'
            #     ocr.rows       = 0            ← 结构化行为空
            #     ocr.fullText   = '328期：...' ← 但文字是有的
            #   而 cache 包里根本没有这些图的文件（因为 rows 为空时未写缓存）。
            #
            #   原判据 `if rows is None: n_nocache += 1` 把「缓存文件不存在」
            #   一律算作「OCR 缺结果」→ 装饰图/纯标题图（天然无结构化行）
            #   全部被算成缺失 → 缺失率虚高到 32.2% → 整轮判失败。
            #
            #   正确判据（三层，等价于「这张图有没有被 OCR 处理过」）：
            #     ① 有缓存 rows（非空 list）         → 有结果，按 rows 还原
            #     ② 缓存 rows 是空 list              → 有结果（图里确实无文字行）
            #     ③ 无缓存条目，但产物 ocr 里已有
            #        fullText 或 status 且非 not_processed → 有结果（分片已识别）
            #     ④ 其余（真无缓存 + 产物也无结果）  → 才算 nocache
            if rows is not None:
                rc = ocr.get("rowCount")
                if isinstance(rc, int) and 0 < rc < len(rows):
                    n_trunc += 1
                    rc_mismatch += 1
                ocr["fullText"] = _ms.build_fulltext_from_rows(rows, rc, ocr.get("rowIndexes"))
                n_ft += 1
                continue
            # 无缓存条目 → 看产物自己有没有识别结果（判据见 _classify_product_ocr）
            _cls = _classify_product_ocr(ocr)
            if _cls == "nocache":
                n_nocache += 1
                continue
            if _cls == "ocr_failed":
                n_ocr_failed += 1
                continue
            # 分片已经识别过（可能纯粹无结构化行）→ 算有结果，不重复还原
            n_ft += 1
            continue
    # ⚠ 2026-11-23 根因修复（审查发现 L2：这段原来零断言，静默失败）
    #   历史 run 实录「fullText 还原 0 张（无缓存 413 张）」仍然继续跑 →
    #   图内文字（OCR 结果）全丢，产物照样交付，属于内容缺失。
    #   2026-11-23 先按「无缓存比例」分级（≤5% 正常 / 5-30% 告警 / >30% 判失败），
    #   2026-12-13 起取消分级，见下方根因修复。
    _ft_total = n_ft + n_nocache
    _ft_miss_rate = (n_nocache / _ft_total) if _ft_total else 0.0
    log(
        f"[merge-summary] fullText 还原 {n_ft}/{_ft_total} 张"
        f"（其中按 rowCount 截断 {n_trunc} 张，无缓存 {n_nocache} 张，"
        f"缺失率 {_ft_miss_rate * 100:.1f}%；"
        f"识别失败 {n_ocr_failed} 张；"
        f"另有 {n_cache_skipped} 张命中 OCR 缓存索引**主动跳过下载**（有识别结果，非缺失）；"
        f"{n_not_downloaded} 张图未下载，归防线2 判定，不计入本缺失率）"
    )
    # ⚠ 2026-12-13 根因修复：原来的「缺失率 > 30% 才判失败、5%~30% 只告警」在 summary 模式下
    #   是漏洞 —— merge 不做 OCR，任何一张「有文件但没结果」都是真缺失，没有「合法增量」；
    #   而 forum.process_media 因时间预算跳过批次时只把图标成 not_processed，
    #   注释里说的「do_shard 把 skippedBatches 写进 unfinished」从未实现（runner.py 零引用）
    #   → 截断不到 30% 的档位会带着没识别的图通过并发布。
    #   现在：无结果 / 识别失败只要有 1 张就判不通过，与防线2「能下到却没下」同一口径
    #   （正常档位这两项恒为 0：12-12 五档实测三源均为 0）。
    # 注意：此处 passed 尚未定义（防线段在更后面才 `passed = True`），
    # 所以只置一个标志，等防线段再合并进 passed。
    _ft_failed = False
    if n_nocache or n_ocr_failed:
        log(
            f"[merge-summary] ❌ {n_nocache} 张图无 OCR 结果、{n_ocr_failed} 张图识别失败"
            f" → 图内文字缺失，拒绝交付"
        )
        _ft_failed = True

    # ---------- ⑥ 纯函数链 ----------
    users = _scraper.build_users(merged)
    t_claims = _time.time()
    claims, claim_stats = _scraper.collect_claims(merged, period)
    claims_sec = _time.time() - t_claims
    users = _scraper.attach_user_claims(users, claims)
    if _carried_rescued:
        # 补回的图可能带出新的预测：保留下来的帖，预测条数按合并重算后的预测列表更新
        for _p in _carried:
            _p["claimCount"] = len(_p.get("claims") or [])
    log(f"[merge-summary] users={len(users)} claims={len(claims)}（重跑 collect_claims {claims_sec:.2f}s）")

    # ---------- ⑦ meta（三类规则）----------
    # summary 模式是**创建**产物目录，不能用 _find_period_dir（它要求目录已存在）。
    # core 的目录名规则：out_root / f"{lotteryName}_{year}_{display}期"
    # （见 core.scraper.main / core.forum.run_forum_report / core.dahkg.run_dahkg_report）
    _sub = SOURCE_SUBDIR.get(source, "")
    _lottery_name = str((shard_metas[0] or {}).get("lotteryName") or "澳门")
    _year = int((shard_metas[0] or {}).get("year") or 0) or _period.plan_period_year(period)
    _base = (out_root / _sub) if _sub else out_root
    out_dir = _base / f"{_lottery_name}_{_year}_{display}期"
    out_dir.mkdir(parents=True, exist_ok=True)
    log(f"[merge-summary] 产物目录：{out_dir}")

    # 把各片 cache 里的 images/ 落盘（summary 不跑 main()，没人替我们做这件事）
    images_dir = out_dir / "images"
    n_written = 0
    if image_members:
        import tarfile as _tar2

        by_tar: dict[Path, list[str]] = {}
        for tf, name in image_members:
            by_tar.setdefault(tf, []).append(name)
        for tf, names in by_tar.items():
            with _tar2.open(tf, "r:gz") as t:
                for name in names:
                    rel = name.split("/images/", 1)[-1]
                    target = images_dir / rel
                    if target.exists():
                        continue
                    target.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        src = t.extractfile(name)
                        if src is None:
                            continue
                        target.write_bytes(src.read())
                        n_written += 1
                    except Exception:  # noqa: BLE001 - 单张失败不连累整体
                        continue
        log(f"[merge-summary] 图片落盘 {n_written} 张 → {images_dir}")
    n_images_on_disk = sum(1 for _ in images_dir.rglob("*") if _.is_file()) if images_dir.exists() else 0
    # 分片 artifact 只打 .cache（不含图片文件）→ summary 没有磁盘图片可数，
    # 退而用「产物声明的去重图片数」，并在已知差异里标注未做磁盘核对。
    _declared: set[str] = set()
    for _p in merged:
        for _im in _iter_images(_p):
            _u = str((_im or {}).get("url") or "")
            if _u:
                _declared.add(_u)
    n_images = n_images_on_disk or len(_declared)
    if n_images_on_disk == 0 and _declared:
        log(f"[merge-summary] ⚠ artifact 不含图片文件 → imageCount 用声明去重数 {len(_declared)}（未做磁盘核对）")
    plan_with_scan = dict(plan)
    meta = _ms.build_merged_meta(
        template=shard_metas[0], shard_metas=shard_metas, merged_posts=merged, users=users,
        claims=claims, claim_stats=claim_stats, plan=plan_with_scan, images_unique=n_images,
        timings={"durationSec": 0.0, "rebuildDurationSec": 0.0, "claimsSec": claims_sec},
        # ⚠ 2026-11-25 根因修复：把 do_merge_summary 里已按「源站已删帖」修正过的
        #   target（= 去删帖后的可达上限）传给 build_merged_meta，
        #   避免它用 plan 的原始 expectedPosts 二次判死。
        #   实测 run 45502591279：本函数已判 313 帖合规（missing=0/extra=0），
        #   但 build_merged_meta 仍用 317 判「少于预期」→ 整轮失败。
        #
        #   ⚠⚠ 注意：`target` 这个变量名在本函数后面（解包图片那段）
        #   被复用成 `target = images_dir / rel`（Path 对象）！
        #   所以必须在更早的地方把帖子数存进**独立变量**，不能用 locals() 兜底，
        #   否则传进去的是 Path 而不是 int。
        expected_override=_expected_posts_target,
        carried_posts=len(_carried),
    )

    # ---------- ⑧ 写产物 ----------
    t_rb = _time.time()
    _scraper.write_outputs(out_root, out_dir, meta, merged, users)
    from types import SimpleNamespace
    structured, _site_texts = _scraper._write_outputs_parallel(
        out_dir, out_root, meta, merged, users, claims,
        (meta.get("ocrStats") or meta.get("ocr_stats") or {}),
        (meta.get("replyStats") or meta.get("reply_stats") or {}),
        SimpleNamespace(play=""),
    )
    # ⚠ 2026-11-20：文字版**失败必须让 merge 失败**（不再 try/except 吞掉）。
    # 原因：吞掉后产物少 4 个（当期文字版.txt / 文字版.html/.txt / 论坛原帖.html），
    # 违反「产物完整无缺失」。宁可整轮失败重跑，也不交付残缺产物。
    # ⚠ 2026-11-21 根因修复（run 44864155826 实测，merge dahkg 15.9 分被取消）：
    #   `text_report.write_text_report` 在 fullText 缺失时会走 process_media，
    #   而 merge 手里没有图片文件 → **开始下载图片 + OCR**！
    #   实测日志：[媒体] 整体 627/7321 张（8%），预计还需约 89 分钟。
    #   OCR 是分片的职责，merge 绝不能做（违反「各司其职」）。
    #   这里强制禁用下载与 OCR：fullText 只能来自各片已合并的 ocr 结果。
    os.environ["NO_IMAGES"] = "true"
    os.environ["NO_OCR"] = "true"
    log("[merge-summary] 已强制禁用图片下载与 OCR（merge 只汇总，不重采集）")
    try:
        text_report.write_text_report(
            out_dir, merged, period=period, year=int(meta.get("year") or 0) or _period.plan_period_year(period),
            generated_at=str(meta.get("generatedAt") or ""),
            lottery_name=_source.source_label(source),
            date_text=backfill.fallback_date(display),
            # ⚠ 2026-11-23 主动排查修复：合法空期（新期刚开 0 帖）时
            #   plan expectedPosts=0，允许产出空产物而不是抛 TextReportError。
            allow_empty=(_expected_posts == 0),
        )
    except Exception as exc:  # noqa: BLE001
        log(f"[merge-summary] ❌ 文字版生成失败（拒绝交付残缺产物）：{type(exc).__name__}: {exc}")
        raise SystemExit(42) from exc

    # ---------- ⑦b 论坛原帖.html（仅 aocai / dahkg 需要，tuku 无）----------
    # ⚠ 2026-11-21 根因修复：summary 模式没有调 forum.write_outputs，
    # 导致产物少 1 个 → 合并 aocai / dahkg 必然失败：
    #   run 44790922755 / 44809354181 实测：[merge-summary] ❌ 产物缺失 ['论坛原帖.html']
    # 正确签名：forum.write_outputs(out_root, out_dir, meta, posts, users, update_latest=True)
    if source in ("aocai", "dahkg") and not (out_dir / "论坛原帖.html").exists():
        try:
            from core import forum as _forum

            # 正确入口（core/forum.py L1181）：write_thread_html(out_dir, posts)
            # forum.write_outputs 不生成这个文件，它在 run_forum_report 里单独调
            _forum.write_thread_html(out_dir, merged)
            _okf = (out_dir / "论坛原帖.html").exists()
            log(f"[merge-summary] 论坛原帖.html "
                f"{'✅ 已生成' if _okf else '❌ 仍未产出'}（{len(merged)} 帖）")
            if not _okf:
                raise SystemExit(42)
        except SystemExit:
            raise
        except Exception as exc:  # noqa: BLE001
            log(f"[merge-summary] ❌ 论坛原帖.html 生成失败：{type(exc).__name__}: {exc}")
            raise SystemExit(42) from exc

    rebuild_sec = _time.time() - t_rb
    log(f"[merge-summary] 产物写出完成（{rebuild_sec:.2f}s）")

    # ---------- ⑨ 防线 ----------
    passed = True
    # 合并 ⑤ 段算出的 fullText 缺失判定（那段在 passed 定义之前，只能先存标志）
    if _ft_failed:
        passed = False
        log("[merge-summary] ❌ 有图无 OCR 结果或识别失败 → 本轮判不通过")
    period_check = _period.check_posts_period(merged, period)
    log(f"[防线4] 逐帖期号校验：检查 {period_check['checked']} 帖，错误 {period_check['wrongCount']} 个")
    if not period_check["passed"]:
        passed = False
        log(f"[防线4] 错误样本：{period_check['wrong'][:5]}")

    field_check = _check_post_fields(merged)
    log(f"[防线5] 字段完整性：{'通过' if field_check.get('passed') else '存在问题'}"
        f"（缺字段 {len(field_check.get('missing') or [])} 处）")
    if not field_check.get("passed"):
        passed = False

    img_check = _check_images_fields(merged)
    log(f"[防线2] 图片字段：{'通过' if img_check.get('passed') else '存在问题'}"
        f"（异常 {len(img_check.get('bad') or [])} 处）")
    if not img_check.get("passed"):
        passed = False

    low_conf = _check_low_confidence(out_dir, threshold=0.7)
    log(f"[防线5] 低置信度归档：{low_conf.get('lowCount', 0)} 条（只归档、不删改）")

    # ---------- ⑨a-2 内容完整性：声明有回复但产物零内容 = 空壳帖 ----------
    # ⚠ 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）：
    #   五道防线全绿却丢了 64% 的回复 —— 因为防线1 只核对「帖子 id 在不在」，
    #   完全不看「帖子里有没有内容」。实测 341 期 357 帖是空壳
    #   （commentsAll 为空但源站声明有回复），防线1 判「无缺失」。
    #
    #   判据必须能区分三种「commentsAll 为空」：
    #     ① 抓到了，但全是灌水（"666666" / "👍👍👍"）被过滤 → **正常**，不能判失败
    #        实测帖 1561553：声明 100 条、实抓 107 条、过滤后 0 条
    #     ② 我方抓取抛异常（replyStats.error 有值）→ **我方缺陷**，必须判失败
    #     ③ 源站接口正常返回 success=true 但两个列表都空 → **源站数据不一致**
    #        （声明 replyPoint=10 但接口给 0 条；实测帖 1563324）
    #        → 如实记录，**不判失败**（这不是漏抓，重跑也拿不到）
    #   区分依据是产物里的 `replyStats`（本轮新增，见 core/forum.py）。
    #   老产物没有这个字段时退回保守判定：只报数量、不判失败（避免误杀历史期）。
    _declared_map = (plan.get("postHashes") or {})
    _shell_threshold = 10
    shells: list[dict] = []
    source_empty: list[dict] = []
    unknown: int = 0
    for _p in merged:
        _aid = int(_p.get("articleId") or 0)
        _decl = int((_declared_map.get(str(_aid)) or {}).get("replyPoint") or 0)
        if _decl < _shell_threshold:
            continue
        _got = len(_p.get("commentsAll") or _p.get("replies") or [])
        if _got > 0:
            continue
        _rs = _p.get("replyStats") or {}
        if not isinstance(_rs, dict) or "fetched" not in _rs:
            # 无抓取统计 → 无法区分，只计数不判失败（保守）
            unknown += 1
            continue
        _fetched = int(_rs.get("fetched") or 0)
        if _fetched == 0:
            if _rs.get("error"):
                # 我方抓取抛异常 → 真缺陷
                shells.append(
                    {"articleId": _aid, "declared": _decl, "fetched": 0,
                     "error": str(_rs.get("error"))[:120]}
                )
            else:
                # 接口 success=true 但返回空 → 源站数据不一致，如实记录不判失败
                source_empty.append({"articleId": _aid, "declared": _decl})
        # else：抓到了但全被过滤 → 正常，不判失败
    log(
        f"[防线5] 内容完整性：声明回复≥{_shell_threshold} 条却**一条没抓到**的空壳帖 "
        f"{len(shells)} 个"
        + ("  ✅" if not shells else f"  ❌ 样本 {shells[:5]}")
        + (f"；源站接口返回空 {len(source_empty)} 帖（源站数据不一致，不判失败，样本 "
           f"{source_empty[:3]}）" if source_empty else "")
        + (f"；另有 {unknown} 帖无抓取统计（老产物，只报不判）" if unknown else "")
    )
    if source_empty:
        try:
            _guard.save_json(
                work / "audit" / f"source_empty_replies_{source}.json",
                {"source": source, "period": period, "count": len(source_empty),
                 "posts": source_empty[:200], "ts": _beijing_now_iso(),
                 "_note": "源站声明有回复但接口返回空列表（success=true）—— 源站数据不一致，非我方漏抓"},
            )
        except Exception:  # noqa: BLE001 - 审计文件写失败不影响判定
            pass
    if shells:
        passed = False
        _guard.save_json(
            work / "audit" / f"shell_posts_{source}.json",
            {"source": source, "period": period, "count": len(shells),
             "unknown": unknown, "posts": shells[:200], "ts": _beijing_now_iso()},
        )

    # ---------- ⑨b 产物齐全硬校验（按源，缺一即失败）----------
    # ⚠ 2026-11-20 根因修复：原来把 aocai 特有的「论坛原帖.html」列进通用清单，
    # 导致 tuku 合并误报「产物缺失」→ 合并 tuku 失败（run 44767982757）。
    _REQUIRED_PRODUCTS = required_products_of(source)
    # 2026-12-07：产物改名后，历史期仍是旧文件名 → 用兼容查找，避免误报缺失。
    from cloud import _reconcile as _rec
    _missing_products = [
        n for n in _REQUIRED_PRODUCTS if _rec._present_path(out_dir, n) is None
    ]
    log(f"[merge-summary] 产物清单：{len(_REQUIRED_PRODUCTS) - len(_missing_products)}"
        f"/{len(_REQUIRED_PRODUCTS)} 齐全"
        + (f"；缺 {_missing_products}" if _missing_products else ""))
    if _missing_products:
        raise SystemExit(
            f"[merge-summary] ❌ 产物缺失 {len(_missing_products)} 个：{_missing_products}"
            f"（拒绝交付残缺产物）"
        )
    # ==========================================================================
    # ⑨b-2 补抓分片遗留的 unfinished 帖（2026-11-23 根因修复）
    # --------------------------------------------------------------------------
    # ## 问题
    # 分片因预算到点会写 `work/unfinished/unfinished_<源>_<片>.json`，
    # 日志明确说「交 merge 补抓」。
    # 但 `_collect_unfinished` 唯一的调用点在 `do_run`（本地完整采集），
    # 云端跑的是 `do_merge_summary` —— **从来不读它**。
    # 后果：预算截断的帖永远补不回来，日志却在骗人。
    #
    # ## 修法
    # merge 里读 unfinished 清单 → 对仍缺的 id 逐个补抓（只读源站，不重跑全片）。
    # 补到的帖追加进 merged；补不到的如实列出（交给防线1 判失败）。
    # ==========================================================================
    # ⚠ 2026-11-23 修正（审查发现 L1：上一版写错，_catch.get("details") 恒为空）
    #   `_reconcile.probe_details` 返回的是 {"exists","periods","created","unknown"}，
    #   它是「求证帖子是否还存在」，**不返回帖子内容** —— 所以补抓恒 0 帖，
    #   日志却打「补抓完成」，比不修更危险。
    #
    # merge 的职责是「只汇总、不重采集」（文档 4.2），不能像 do_run 那样
    # 用 `_run_module_main` 重跑采集模块。
    #
    # 所以正确行为是：**如实报告缺口，交给防线1 判定**。
    #   · 缺的帖在源站仍存在 → 防线1 判 missing → 整轮失败（宁可失败也不静默丢数据）
    #   · 缺的帖源站已删 → 防线1 归到 disappeared，不判失败
    #   · 下一轮重跑时这些帖会重新进入 plan，自然补上
    try:
        _unfinished_ids = _collect_unfinished(work, source, log)
    except Exception as _exc:  # noqa: BLE001
        log(f"[merge] ⚠ 读 unfinished 清单失败（不影响本轮）：{type(_exc).__name__}: {_exc}")
        _unfinished_ids = []
    if _unfinished_ids:
        # ⚠ 2026-12-13 根因修复（run 49105962144 实测：19:50 档 aocai 因 2 帖 unfinished
        #   判不通过，而同一份日志上面已写明这 2 帖「源站已删/隐藏（不算漏帖）」）：
        #   源站已删帖的详情接口无有效响应 → 任何分片都采不到、重采也采不到，
        #   分片把它写进 unfinished 是保守行为，不是「分片没做完」。
        #   合并段数量断言已用 probe_details 逐条求证过（_gone_deleted_ids），
        #   这里先剔除这些已求证删帖再判，避免源站删帖把整档假判成失败。
        _gone_unfinished = set(_unfinished_ids) & _gone_deleted_ids
        if _gone_unfinished:
            log(
                f"[merge] 📌 unfinished 里 {len(_gone_unfinished)} 帖源站已删/隐藏、"
                f"任何分片都采不到（不算未完成，已剔除）：{sorted(_gone_unfinished)[:10]}"
            )
            _unfinished_ids = [x for x in _unfinished_ids if x not in _gone_unfinished]
    if _unfinished_ids:
        # ⚠ 2026-12-12（用户规则：分片没做完就是分片失败，merge 不接手、不推下一档）：
        #   原来这里只「如实报告」然后交给防线1 判，但被截断的帖不在产物的声明里，
        #   aocai 的防线1/2 都查不出来 → 整轮标 success 却缺帖
        #   （12-11 18:00 run 48759413034 这样丢了 328 帖）。
        #   现在只要有未完成的帖，本档直接判不通过，原因回分片侧去查。
        passed = False
        log(
            f"[merge] ❌ 分片有 {len(_unfinished_ids)} 帖未完成（预算截断/被中止）："
            f"{sorted(_unfinished_ids)[:15]} → 本档判不通过；merge 只整合，不接手分片的采集"
        )

    # 跨档待补台账 state/pending_<源>.json 的收尾（与 do_plan 里「读待补台账」成对）：
    #   ⚠ 2026-12-12：本档不再往台账里新增任何条目（分片未完成的帖、图片没下到的帖、
    #     缺帖都不写 —— 用户规则：不能把没完成的任务交给别的）。这里只做两件事：
    #     · 已完整处理完的（在 merged 里）→ 从台账删除
    #     · 旧版本代码留下的条目（不在产物里）→ 原样保留并如实上报
    #     下一档 plan 的清单是本期全量扫描结果，不依赖这份台账。
    try:
        from . import _pending as _pend2

        _done_ids = {int(p_.get("articleId") or 0) for p_ in merged if p_.get("articleId")}
        # ⚠ 2026-12-12（用户规则：不能把没完成的任务交给别的）：分片未完成的帖不再写进跨档台账。
        #   有未完成清单时本档已在 ⑨b-2 判不通过、不发布，台账本就传不出去；
        #   日志再写「待下档继续」就是把问题往后排。下一档 plan 本来就全量扫描本期帖子。
        if _unfinished_ids:
            log(f"[merge] 分片未完成的 {len(_unfinished_ids)} 帖不写跨档台账：本档不通过、不发布、不交接下一档")
        # ⚠ 2026-12-12：图片没下到的帖也不再进这份台账（原来 reason 记为图片失败，下一轮
        #   plan 强制并入重下）。那是把分片没做完的活交给下一档；实测 run 48873184845
        #   aocai 3 张图（源站 503）就是这样被放行后交接的。现在这类图由防线2 向源站求证：
        #   图在 / 源站取不到 → 本档不通过、不发布；源站确认已删 → 记清单。
        # 台账里已有、但不在本档产物里的条目，只能来自旧版本代码 → 原样保留、如实上报。
        _legacy = sorted(
            int(_k)
            for _k in (_pend2.load_pending(
                _resolve_state_dir(args, work), source, int(plan.get("period") or 0),
            ).get("items") or {})
        )
        _led_out = _pend2.merge_pending(
            _resolve_state_dir(args, work), source, int(plan.get("period") or 0),
            newly_failed={}, done_ids=_done_ids,
        )
        if _legacy:
            log(
                f"[merge] 📌 跨档待补台账里有 {len(_legacy)} 条旧版本代码留下的条目"
                f"（不在本档产物里，仅如实上报；本档不新增、不交接）：{_legacy[:8]}"
            )
        else:
            log("[merge] 📌 跨档待补台账已清空（本档不新增、不交接下一档）")
    except Exception as _exc:  # noqa: BLE001 - 台账写失败不能拖垮 merge
        log(f"[merge] ⚠ 更新跨档待补台账失败（不影响本轮产物）：{type(_exc).__name__}: {_exc}")

    # ==========================================================================
    # ⑨c 防线 1/2/3 完整实现（2026-11-23 根因修复）
    # --------------------------------------------------------------------------
    # ## 为什么加
    # 审计发现：防线 1/2/3 的完整实现只在 do_run（L3318-3483），
    # 而三源 merge 走 do_merge_summary —— **从没接上**。
    # 日志里 `[防线1]` / `[防线3]` grep 命中 0，只有弱化版防线2（字段格式）。
    # 后果：R11「绝不漏帖子」/ R12「绝不漏图片」/ R13「绝不漏新增内容」
    #       三条零容忍红线全部失效。
    #
    # ## 为什么不违反「merge 只汇总」
    # 下面三步全是**只读核对**：扫源站列表、求证详情、比对快照。
    # 不写产物、不重采集、不改 posts —— 只是拿源站真实清单和产物对账。
    # ==========================================================================
    log("[防线1] ===== 帖子独立对账（R11 绝不漏帖）=====")
    _scan: dict = {}
    _post_check: dict = {"passed": None}
    _image_check: dict = {"passed": None}
    _scan_complete = True
    try:
        # ⚠ 2026-11-23 修复（run 45058970030 实测：防线2「声明 0 张」/ 防线1「expected=0」）：
        #   原写 `_collect_started = meta["generatedAtUnix"]`，
        #   那是**产物生成时间**（merge 时刻，比采集晚 ~20 分钟），
        #   而 independent_scan 用它过滤「此时间之后的帖子算 lateIds」
        #   → 整期帖子全判成 lateIds → unionMeta 几乎为空 → declared 全 0。
        #
        #   merge 阶段本就不需要时间对齐：
        #     分片全部跑完后才 merge，产物已固定；
        #     独立扫描拿到的就是这一期完整清单，直接对账即可。
        #   所以 created_before 传 0（=不做时间对齐）。
        _scan = _reconcile.independent_scan(
            source, period, max_pages=200,
            created_before=0.0, log=log,
        )
        _scan_complete = bool(_scan.get("complete", True))
        if not _scan_complete:
            log(
                f"[防线1] ⚠ 独立扫描有 {_scan.get('pageErrorCount', 0)} 页重试 "
                f"{_reconcile.PAGE_RETRIES} 次仍失败 → 对账基准不可信，判**不通过**"
            )
        _got_ids = {int(p_.get("articleId") or 0) for p_ in merged if p_.get("articleId")}
        _late_ids = {int(x) for x in (_scan.get("lateIds") or [])}
        _want_ids = set(_scan.get("unionIds") or [])
        _candidates = sorted(_got_ids - _want_ids - _late_ids)
        _miss_candidates = sorted(_want_ids - _got_ids)
        # 上一版已发布、原样保留的帖不逐帖求证：它们本来就不再出现在源站列表里，求证的结果不改变任何判定，
        # 而 aocai 对已删帖求证要 3 次都等满超时（真机 run 49162959755：16 帖白等 4 分钟）。
        # 不求证的帖在 reconcile_posts 里记为「待复核」，不计漏帖。
        _carried_ids = {int(p_.get("articleId") or 0) for p_ in _carried}
        _probe_ids = sorted((set(_candidates) | set(_miss_candidates)) - _carried_ids)
        _probe = (
            _reconcile.probe_details(source, _probe_ids, log=log,
                                     target_period=period)
            if _probe_ids else None
        )
        # 同理：collect_started 传 None（不做「采集期间新发帖」的索引延迟豁免），
        # merge 时所有帖子都已固定，不存在这个场景。
        # ⚠ 2026-11-23 修复（run 45060719884 实测：3232213 被判「缺 1 帖」）
        #   原因：plan 生成时源站 299 帖，30 分钟后 merge 独立扫描已 300 帖。
        #   多出的那帖是 **plan 之后新发布的**，不是漏抓。
        #   修法：把 plan 的帖 id 并集作为基线传进去，
        #        只有「plan 内有、产物没有」才算真漏帖；
        #        「plan 外、扫描有」记为新帖（如实列出，不判失败）。
        _plan_ids: set[int] = set()
        for _g in ((plan.get("shardPlan") or {}).get("groups") or {}).values():
            for _x in (_g or []):
                try:
                    _plan_ids.add(int(_x))
                except (TypeError, ValueError):
                    continue
        _post_check = _reconcile.reconcile_posts(
            merged, _scan,
            # 上一版已发布里有的帖，本轮列表不再给出、详情求证源站已无 → 源站删帖（disappeared），不是幽灵帖
            previous_ids=_prev_ids or None,
            probe=_probe,
            target_period=period,
            collect_started=None,
            plan_ids=_plan_ids or None,
            live_new_ids=_shard_new_ids or None,
        )
        log(
            f"[防线1] 帖子对账：采集前已存在 {_post_check['expected']} 帖 / 产物 "
            f"{_post_check['actual']} 帖 / 缺 {_post_check['missingCount']}"
            f" / 索引延迟 {_post_check.get('indexLagCount', 0)}"
            f" / 扫描盲区 {_post_check['scanGapCount']}"
            f" / 源站已删 {_post_check['disappearedCount']}"
            f" / 幽灵 {_post_check['phantomCount']}"
            f" / 待复核 {_post_check.get('unverifiedCount', 0)}"
            f" / plan后新发 {_post_check.get('newAfterPlanCount', 0)}"
            f"  ← {'通过' if _post_check['passed'] else '不通过'}"
        )
        if _carried and _post_check.get("unverifiedCount"):
            log(f"[防线1] 待复核的 {_post_check['unverifiedCount']} 帖就是上面原样保留的帖"
                f"（上一版已发布、本轮源站列表不再给出；不逐帖求证，不计漏帖）")
        if _post_check.get("missing"):
            log(f"[防线1] 漏帖样本（前 20）：{_post_check['missing'][:20]}")
        if _post_check.get("scanGap"):
            log(f"[防线1] 扫描盲区样本（前 20）：{_post_check['scanGap'][:20]}")
        if _post_check.get("disappeared"):
            log(f"[防线1] 源站已删样本（前 20）：{_post_check['disappeared'][:20]}")
        if _post_check.get("phantom"):
            log(f"[防线1] 幽灵帖样本（前 20）：{_post_check['phantom'][:20]}")
        if not _scan_complete or _post_check.get("passed") is False:
            passed = False
    except Exception as _exc:  # noqa: BLE001 - 对账炸了不能静默通过
        log(f"[防线1] ❌ 独立对账异常：{type(_exc).__name__}: {_exc}")
        passed = False
        _post_check = {"passed": False, "error": f"{type(_exc).__name__}: {_exc}"}

    log("[防线2] ===== 图片独立对账（R12 绝不漏图）=====")
    try:
        # 档位来自 plan（闸门给的 slot）；档位表 = HUB_SLOTS。
        # ⚠ 2026-12-13（用户裁决）：交下一档是没办法时的兜底，不许随便用 ——
        #   所有留到下一档的图 19:50 必须全部补齐、19:50 自己不许有任何失败；20:35 是末档。
        #   所以最后两档都没有「可交的下一档」，源站波动遗留的图一律判不通过。
        _slot_now = str(plan.get("slot") or "")[:5]
        _slots_all = (os.environ.get("HUB_SLOTS") or "").split()
        _idx = _slots_all.index(_slot_now) if _slot_now in _slots_all else -1
        _is_final_slot = _idx >= len(_slots_all) - 2
        _image_check = _reconcile.reconcile_images(
            merged, _scan or {},
            require_files=None,      # merge 手上没有图片文件，只做声明口径核对
            probe_bad_images=True,   # 坏图 URL 求证（只读 HEAD 请求）
            log=log,
            final_slot=_is_final_slot,
        )
        # 每一类都打出来 —— run 48882497820 的教训：行里数字全是 0 却写「不通过」，无从查起。
        log(
            f"[防线2] 图片对账：声明 {_image_check.get('declaredTotal', 0)} 张 / 实际 "
            f"{_image_check.get('actualTotal', 0)} 张 / 不符帖子 "
            f"{_image_check.get('mismatchPosts', 0)} / 能下到却没下 "
            f"{_image_check.get('retryableImages', 0)} / 源站404或空 "
            f"{_image_check.get('unrecoverableImages', 0)} / 源站取不到 "
            f"{_image_check.get('unavailableImages', 0)} / 无法确认 "
            f"{_image_check.get('unknownImages', 0)} / 源站波动交下一档 "
            f"{_image_check.get('transientImages', 0)} / 源站持续不交付(OSS私有区) "
            f"{_image_check.get('sourceDarkImages', 0)}  ← "
            f"{'通过' if _image_check.get('passed') else '不通过'}"
        )

        def _posts_holding(urls: set[str]) -> list[int]:
            """这批图 URL 落在哪些帖里（正文图或回复图）。"""
            return sorted(
                {
                    int(p_.get("articleId") or 0)
                    for p_ in merged
                    if any(u in json.dumps(p_.get("images") or [], ensure_ascii=False)
                           or any(u in json.dumps(r_.get("images") or [], ensure_ascii=False)
                                  for r_ in (p_.get("replies") or []))
                           for u in urls)
                }
            ) if urls else []

        _tr = int(_image_check.get("transientImages") or 0)
        if _tr:
            # 如实上报：没下到的是哪些图、什么原因，以及这一轮怎么处置
            _tr_urls = {str(x.get("url") or "") for x in (_image_check.get("transient") or [])}
            _tr_posts = _posts_holding(_tr_urls)
            _tr_why = sorted({str(x.get("shardError") or "")[:40] for x in (_image_check.get("transient") or [])})
            log(
                f"[防线2] 📌 {_tr} 张图因**源站瞬时故障**没下到（{_tr_why}），涉及帖 {_tr_posts[:10]} → "
                + ("本档没有可交的下一档（19:50 是补齐全部遗留的硬期限、20:35 是末档）→ 判不通过"
                   if _is_final_slot
                   else "交下一档补（兜底；下一档会重新下载；不写台账、merge 不接手）")
            )
        # ⚠ 2026-12-13（真机 run 49119871540）：这类图不进任何失败项，汇总行里若不带它的数字，
        #   103 张缺图就只剩逐张的 [求证图片] 日志，汇总看上去全绿 —— 静默放过。
        _dk = int(_image_check.get("sourceDarkImages") or 0)
        if _dk:
            _dk_urls = {str(x.get("url") or "") for x in (_image_check.get("sourceDark") or [])}
            log(
                f"[防线2] 📌 {_dk} 张图**源站持续不交付**（图只在源站 OSS 私有区、签名交付 503；"
                f"不是瞬时波动，重试和下一档同样取不到），涉及帖 {_posts_holding(_dk_urls)[:10]} → "
                "记清单、不阻塞发布；publish 登记进 state/pending_dark.json，源站恢复后按期号补采重发"
            )
        # ⚠ 2026-11-25：把「不判失败」的几类也如实打出来，避免看起来像静默放过
        _np = int(_image_check.get("noDetailPostsCount") or 0)
        _dp = int(_image_check.get("deletedPostsCount") or 0)
        _fp = int(_image_check.get("driftPostsCount") or 0)
        _pp = int(_image_check.get("placeholderPostsCount") or 0)
        # ⚠ 2026-12-11：源站在采集之后改过帖（updateTime 不等）→ 不判失败，但必须留证
        _mp_mod = int(_image_check.get("modifiedPostsCount") or 0)
        if _np or _dp or _fp or _pp or _mp_mod:
            log(
                f"[防线2] 不判失败的差额来源：源站已删帖 {_dp} 个 / "
                f"详情未抓到（无据核对）{_np} 个 / 采样漂移（|差额|≤2）{_fp} 个 / "
                f"源站占位图凑数 {_pp} 个 / "
                f"源站采集后改帖（updateTime 不等）{_mp_mod} 个"
            )
            for _lst, _label in (
                (_image_check.get("deletedPosts") or [], "已删帖"),
                (_image_check.get("noDetailPosts") or [], "无详情"),
                (_image_check.get("driftPosts") or [], "采样漂移"),
                (_image_check.get("placeholderPosts") or [], "占位图"),
                (_image_check.get("modifiedPosts") or [], "源站改帖"),
            ):
                if _lst:
                    log(f"[防线2]   {_label}样本（前5）：{_lst[:5]}")
        # 真不符必须逐条留证：只有数量没有明细，事后无法判断是漏图还是源站改帖
        _mp = int(_image_check.get("mismatchPostListCount") or 0)
        if _mp:
            log(f"[防线2] 判定失败的不符帖 {_mp} 个，逐条明细（前30）："
                f"{_image_check.get('mismatchPostList') or []}")
        if _image_check.get("passed") is False:
            passed = False
    except Exception as _exc:  # noqa: BLE001
        log(f"[防线2] ❌ 图片对账异常：{type(_exc).__name__}: {_exc}")
        passed = False
        _image_check = {"passed": False, "error": f"{type(_exc).__name__}: {_exc}"}

    # ⚠ 2026-12-13 真机 run 49123627496：摘要模式（线上实际跑的就是它）原来**不落审计文件**，
    #   只有 legacy do_run 才写 audit_<源>_*.json。结果 publish 读不到「源站持续不交付」张数
    #   → 登记簿被写成空的 periods:{}，103 张缺图从此没人补（空的等于「无待补」）。
    #   审计是防线结论唯一的机器可读载体（publish 的登记、监控的核查都靠它），
    #   摘要模式必须和 legacy 一样落盘。
    try:
        _audit_file = work / "audit" / f"audit_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json"
        _guard.save_json(_audit_file, {
            "source": source,
            "mode": "summary",
            "period": int(plan.get("period") or 0) if isinstance(plan, dict) else 0,
            "generatedAt": _beijing_now_iso(),
            "checks": {"imagesReconcile": _image_check},
            "passed": passed,
        })
        log(
            f"[merge] 审计已落盘 {_audit_file.name}（源站持续不交付 "
            f"{int(_image_check.get('sourceDarkImages') or 0)} 张）"
        )
    except Exception as _exc:  # noqa: BLE001 - 审计落盘失败不能拖垮 merge，但必须明说
        log(f"[merge] ⚠ 审计落盘失败（不影响产物，但 publish 将无法登记缺图）："
            f"{type(_exc).__name__}: {_exc}")

    log("[防线3] ===== 新增内容不漏（R13）=====")
    try:
        # 单调性：与上一轮快照比，产物帖数不能少（少了就是丢了新增或旧帖）
        # ⚠ 2026-11-27 根因修复（防线3 一直「无上轮快照（首次）」的真正原因）：
        #   这里原来写 `work / "state"`，与 L4464 是**同一个错误**的第二个实例。
        #   快照写进 <work>/state，而下一轮 plan/merge 从 --state（云端 work/store/state）读
        #   → 永远读不到 → 每轮都判「首次」→ 单调性检查从未生效。
        #   实测 run 45963991280 / 45969047428 两轮都打印「无上轮快照（首次）」。
        #   修法：统一用 _resolve_state_dir(args, work)。
        _snap_path = _resolve_state_dir(args, work) / f"snapshot_{source}_{_period.state_period_key(period)}.json"
        _prev_ids: set[int] = set()
        if _snap_path.exists():
            try:
                import json as _j

                _prev = _j.loads(_snap_path.read_text(encoding="utf-8"))
                _prev_ids = {int(x) for x in (_prev.get("ids") or [])}
            except (OSError, ValueError):
                _prev_ids = set()
        _curr_ids = {int(p_.get("articleId") or 0) for p_ in merged if p_.get("articleId")}
        if _prev_ids:
            _lost_all = sorted(_prev_ids - _curr_ids)
            # ⚠ 2026-11-27 根因修复（run 45981975062：防线1 与防线3 自相矛盾）：
            #
            #   tuku 实测：
            #     [防线1] 帖子对账：采集前已存在 1784 / 产物 1775 / 缺 0 / 扫描盲区 13 / 源站已删 0 ← 通过
            #     [防线3] 单调性：上轮 1598 → 本轮 1775，丢失 23 帖 ← 不通过
            #   aocai 实测：防线1 缺 0，防线3 报「丢失 5 帖」。
            #
            #   两条防线对同一批帖给出相反结论。原因：防线3 只做 `上轮快照 - 本轮产物`，
            #   把**防线1 已经归因清楚、明确不算漏帖**的类别也当成"丢失"：
            #     · 扫描盲区（scanGap）      —— 源站列表索引延迟，本轮拿不到，下轮会补
            #     · 索引延迟（indexLag）     —— 同上
            #     · 源站已删（disappeared）  —— 帖子真的没了，不是我方问题
            #     · 幽灵（phantom）          —— 列表里有、详情已不存在
            #     · 待复核（unverified）     —— 无法确认
            #   防线3 的本意是「新增内容不漏」，不该把已归因项重复算成丢失。
            #
            #   修法：从 _lost 中排除防线1 已归因的 id，只对「上轮有、本轮无、
            #         且防线1 也没归因」的帖报警（那才是真正需要人看的不一致）。
            _explained: set[int] = set()
            if isinstance(_post_check, dict):
                for _k in ("scanGap", "indexLag", "disappeared", "phantom", "unverified"):
                    for _x in (_post_check.get(_k) or []):
                        try:
                            _explained.add(int(_x))
                        except (TypeError, ValueError):
                            continue
            # ⚠ 2026-11-27：合并段求证为「源站已删/隐藏」的帖也要排除。
            #   这些帖在上轮快照里有、本轮没有，且已确认源站已删 —— 不是我方丢失。
            #   实测 run 45996392328：3 帖已判明源站已删，却仍被防线3 报「丢失 2 帖」→ 整轮失败。
            _explained |= _gone_deleted_ids
            _lost = [x for x in _lost_all if x not in _explained]
            _n_explained = len(_lost_all) - len(_lost)
            # ⚠ 2026-11-27 根因修复之二（run 45981975062：防线3 与防线1 结论相反）：
            #
            #   上面排除了防线1 已归因的类别后，tuku 仍剩 10 个「丢失」，
            #   但防线1 对同一批帖判「缺 0 / 盲区 13 / 已删 0 / 幽灵 0 / 待复核 0」。
            #
            #   根因：两条防线检查的是**不同集合**。
            #     · 防线1 查 `want - got`（本轮采集前已存在、本轮该有，却没有）
            #     · 防线3 查 `上轮快照 - 本轮产物`，**没校验这些帖本轮是否还该有**
            #   上轮快照里天然会含「上一期的帖」「已被源站下架/删除的帖」，
            #   它们本轮本就不该出现 → 被防线3 误算成"丢失"。
            #
            #   正确判据：只有「上轮有 **且本轮 plan 仍要求** 且本轮产物没有」才是真丢失。
            #   plan 不要求的帖，本轮没有它是正常的。
            _plan_required: set[int] = set()
            for _key in ("plannedIds", "planned_ids", "unionIds", "union_ids"):
                for _aid in (plan.get(_key) or []):
                    try:
                        _plan_required.add(int(_aid))
                    except (TypeError, ValueError):
                        continue
            for _g in ((plan.get("shardPlan") or {}).get("groups") or {}).values():
                for _aid in (_g or []):
                    try:
                        _plan_required.add(int(_aid))
                    except (TypeError, ValueError):
                        continue
            if _plan_required:
                _lost_strict = [x for x in _lost if x in _plan_required]
                _n_not_required = len(_lost) - len(_lost_strict)
                _lost = _lost_strict
            else:
                # 拿不到 plan 要求集合时保守处理：不缩减（宁可报警也不静默放过）
                _n_not_required = 0
            log(
                f"[防线3] 单调性：上轮 {len(_prev_ids)} 帖 → 本轮 {len(_curr_ids)} 帖"
                f"，丢失 {len(_lost)} 帖"
                + (f"（另有 {_n_explained} 帖已被防线1 归因：盲区/索引延迟/源站已删/幽灵/待复核）"
                   if _n_explained else "")
                + (f"（另有 {_n_not_required} 帖本轮 plan 不再要求，不计丢失）"
                   if _n_not_required else "")
                + (f"（样本 {_lost[:10]}）← 不通过" if _lost else "  ← 通过")
            )
            if _lost:
                passed = False
        else:
            log(f"[防线3] 单调性：无上轮快照（首次），建立基线 {len(_curr_ids)} 帖")
        # 写本轮快照供下轮比对
        try:
            _guard.save_json(
                _snap_path,
                {"source": source, "period": period,
                 "ids": sorted(_curr_ids),
                 "ts": _beijing_now_iso()},
            )
        except OSError as _exc:
            log(f"[防线3] ⚠ 快照写入失败（不影响本轮）：{_exc}")
    except Exception as _exc:  # noqa: BLE001
        log(f"[防线3] ❌ 单调性检查异常：{type(_exc).__name__}: {_exc}")
        passed = False

    passed = bool(passed)

    # ==========================================================================
    # ⑨d state 持久化（2026-11-23 根因修复）
    # --------------------------------------------------------------------------
    # ## 问题
    # do_run（本地完整采集）会写四个 state 文件，但 do_merge_summary（云端 merge）
    # **一个都不写**。而 do_run 自己的注释已写明设计意图：
    #   「plan job 里也写了一份，但 plan job 不提交数据仓（只有 cleanup 与 publish
    #     会 commit/push），所以 plan 写的台账会随 job 结束丢失 → 下一轮又从头分组
    #     → 跨轮不稳定。merge 跑在 publish 之前、且 publish 会 git add -A 提交 state，
    #     因此在这里补写才能真正确保「老用户归属不变」。」
    #
    # 云端从不执行 do_run → 这条设计在云端从未生效：
    #   · user_shard_<源>.json 永远缺失 → 每轮重新分片 → 老用户换片 → 缓存命中率崩
    #   · hashsnapshot_<源>_<期>.json 永远缺失 → 内容变更识别失效
    #   · imagecost_<源>.json 永远缺失 → 分片成本基线永远过期
    #   · snapshot_<源>_<期>.json 永远缺失 → 防线3 单调性永远走「首次」分支
    # ==========================================================================
    if passed:
        # ⚠ 2026-11-27 根因修复（这才是「台账永远停在旧期/旧片数」的真正原因）：
        #
        #   原代码 `_state_dir = work / "state"` → 写到 <work>/state。
        #   但本函数的 state 目录由 `--state` 指定，云端是 `work/store/state`
        #   （数据仓 checkout 的位置），上传 artifact / 提交数据仓用的也是它。
        #   → 这 4 个文件全部写到了**另一个目录**，随后随 runner 销毁：
        #       user_shard_<源>.json    ← 台账永远读数据仓里的旧文件（实测停在 329 期/18 片，11-25）
        #       snapshot_<源>_<期>.json ← 防线3 每轮都「无上轮快照（首次）」
        #       hashsnapshot / imagecost ← 内容变更识别与成本基线永远缺失
        #
        #   实证（run 45937346257 的 merge artifact，同一目录内）：
        #       pending_dahkg.json      period=331  updatedAt=2026-11-27T12:25:55  ← 新（用 _resolve_state_dir）
        #       user_shard_dahkg.json   period=329  updatedAt=2026-11-25 01:26:54  ← 旧（用了 work/"state"）
        #   日志却打印「已落盘 613 个作者 → 8 片」——写成功了，只是写到了没人读的目录。
        #
        #   修法：与 pending 台账同源，统一用 _resolve_state_dir(args, work)。
        _state_dir = _resolve_state_dir(args, work)
        try:
            _state_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass

        # ① 用户分片台账
        try:
            _u2s = plan.get("userToShard") or {}
            if _u2s:
                _mapping = {}
                for _k, _v in _u2s.items():
                    try:
                        _mapping[str(_k)] = int(_v)
                    except (TypeError, ValueError):
                        continue
                _n_shards = len(plan.get("shards") or []) or 0
                _guard.save_json(
                    _state_dir / f"user_shard_{source}.json",
                    {
                        "period": period,
                        "shards": _n_shards,
                        "updatedAt": _beijing_now_iso(),
                        "_note": "按用户分片：同一作者固定落同一片，跨轮稳定；"
                                 "新用户进入当前最轻的片",
                        "_writtenBy": "do_merge_summary",
                        "userToShard": _mapping,
                    },
                )
                log(
                    f"[merge-summary] 已落盘用户分片台账 user_shard_{source}.json："
                    f"{len(_mapping)} 个作者 → {_n_shards} 片（供下一轮沿用，保证归属稳定）"
                )
            else:
                log("[merge-summary] ⚠ plan 里没有 userToShard（未走按用户分组），本轮不更新台账")
        except Exception as _exc:  # noqa: BLE001
            log(f"[merge-summary] ⚠ 写用户分片台账失败（不影响产物）：{type(_exc).__name__}: {_exc}")

        # ② 内容指纹快照
        try:
            _hashes = plan.get("postHashes") or {}
            if _hashes:
                _guard.save_json(
                    _state_dir / f"hashsnapshot_{source}_{_period.state_period_key(period)}.json",
                    {
                        "period": period,
                        "updatedAt": _beijing_now_iso(),
                        "_note": "每帖 title/content/images/replies 四个 hash；供下一轮内容变更识别",
                        "_writtenBy": "do_merge_summary",
                        "hashes": _hashes,
                    },
                )
                log(
                    f"[merge-summary] 已落盘内容指纹快照 hashsnapshot_{source}_{_period.state_period_key(period)}.json："
                    f"{len(_hashes)} 帖"
                )
            else:
                log("[merge-summary] ⚠ plan 里没有 postHashes（可能预抓失败），本轮不更新内容指纹快照")
        except Exception as _exc:  # noqa: BLE001
            log(f"[merge-summary] ⚠ 写内容指纹快照失败（不影响产物）：{type(_exc).__name__}: {_exc}")

        # ③ 分片成本基线（每帖图片数与像素面积，供下一轮均衡分片）
        try:
            def _imgs_of(_p: dict) -> list[str]:
                out: list[str] = []
                for _im in (_p.get("images") or []):
                    _u = str((_im or {}).get("url") or "")
                    if _u:
                        out.append(_u)
                return out

            _cost = {}
            _total_imgs = 0
            for _p in merged:
                _aid = int(_p.get("articleId") or 0)
                if not _aid:
                    continue
                _urls = _imgs_of(_p)
                _total_imgs += len(_urls)
                _cost[str(_aid)] = {"count": len(_urls), "detArea": 0}
            _guard.save_json(
                _state_dir / f"imagecost_{source}.json",
                {
                    "_period": period,
                    "_updatedAt": _beijing_now_iso(),
                    "_note": "每帖 count=正文图+回复图张数；detArea=det 输入端像素和"
                             "（merge 阶段无 det 尺寸信息，记 0）；供下一轮分片均衡",
                    "_writtenBy": "do_merge_summary",
                    "cost": _cost,
                },
            )
            log(
                f"[merge-summary] 已落盘分片成本基线 imagecost_{source}.json："
                f"{len(_cost)} 帖，合计 {_total_imgs} 图（供下一轮分片均衡）"
            )
        except Exception as _exc:  # noqa: BLE001
            log(f"[merge-summary] ⚠ 写分片成本基线失败（不影响产物）：{type(_exc).__name__}: {_exc}")

        # ④ 帖 id 快照（供下一轮防线3 单调性比对）
        try:
            _ids = sorted({int(_p.get("articleId") or 0) for _p in merged
                           if _p.get("articleId")})
            _guard.save_json(
                _state_dir / f"snapshot_{source}_{_period.state_period_key(period)}.json",
                {
                    "source": source,
                    "period": period,
                    "updatedAt": _beijing_now_iso(),
                    "_note": "本轮产物帖 id 列表；供下一轮防线3 单调性比对（丢帖即报警）",
                    "_writtenBy": "do_merge_summary",
                    "ids": _ids,
                },
            )
            log(f"[merge-summary] 已落盘帖 id 快照 snapshot_{source}_{_period.state_period_key(period)}.json：{len(_ids)} 帖")
        except Exception as _exc:  # noqa: BLE001
            log(f"[merge-summary] ⚠ 写帖 id 快照失败（不影响产物）：{type(_exc).__name__}: {_exc}")
    else:
        log("[merge-summary] 存在未通过项，**不更新** state 基线（避免污染下一轮）")

    # ---------- ⑩ 已知差异标注（条件 2）----------
    known_diff = {
        "reason": "缓存 rows 是更新后的版本，legacy 用的是当次 rowCount 截断的版本",
        "imagesWithRowCountMismatch": rc_mismatch,
        "imagesWithoutCache": n_nocache,
        "fullTextRestored": n_ft,
        "netDiffPct": None,
        "imagesOnDisk": n_images_on_disk,
        "imagesDeclaredUnique": len(_declared),
        "diskImageCheckSkipped": n_images_on_disk == 0,
        "impact": "仅影响「文字版」的图内文字小节；artifact 不含图片→防线2 未做磁盘核对；posts/users/claims/ocr/replies 完全一致",
    }
    meta["textReportKnownDiff"] = known_diff
    meta["durationSec"] = round(_time.time() - started, 2)
    meta["rebuildDurationSec"] = round(rebuild_sec, 2)
    _hr_median = _annotate_hit_rate(out_dir, meta, _shard_stats, log)
    if _hr_median is not None and passed:
        # 把本轮实测命中率落盘到 state（随数据仓提交），下一轮 plan 直接读用。
        try:
            _guard.save_json(
                _resolve_state_dir(args, work) / f"hitrate_{source}.json",
                {
                    "_period": period,
                    "_updatedAt": _beijing_now_iso(),
                    "_note": "本轮各分片 OCR 缓存命中率中位数（实测），供下一轮预算估算使用",
                    "_writtenBy": "do_merge_summary",
                    "hitRate": round(float(_hr_median), 4),
                    "shards": len(list((_shard_stats or {}).get("ocrHitRates") or [])),
                },
            )
            log(
                f"[merge-summary] 已落盘实测命中率 hitrate_{source}.json："
                f"{float(_hr_median) * 100:.0f}%（供下一轮预算估算）"
            )
        except Exception as _exc:  # noqa: BLE001
            log(f"[merge-summary] ⚠ 写命中率基线失败（不影响产物）：{type(_exc).__name__}: {_exc}")
    # ⚠ 2026-12-11 根因修复（容量估算与实测脱节 6.7 倍 → 大量截断 → 整档 failure）：
    #   把各片上报的**实测每图成本**（`ocrEffectiveSecMeasured` = 本片总耗时 ÷ 本片图数）
    #   取中位后落盘，供下一轮分片预算直接用，不再走会自我抵消的公式。
    #   实测（run 48790975642）：公式估 0.593 秒/图，实际 0.089 秒/图 → 差 6.7 倍
    #   → 容量被低估 6.7 倍 → 136 帖被截断交 merge → merge 不下载图 → 图全 `<empty>`。
    try:
        _effs = [
            float(v) for v in ((_shard_stats or {}).get("ocrEffectiveMeasureds") or [])
            if isinstance(v, (int, float)) and 0.02 <= float(v) <= 3.0
        ]
        if _effs:
            _effs.sort()
            _eff_med = _effs[len(_effs) // 2]
            _guard.save_json(
                _resolve_state_dir(args, work) / f"effective_{source}.json",
                {
                    "_period": period,
                    "_updatedAt": _beijing_now_iso(),
                    "_note": "本轮各分片实测每图成本（本片总耗时/本片图数）中位数，"
                             "供下一轮分片预算直接使用（替代会自我抵消的公式估算）",
                    "_writtenBy": "do_merge_summary",
                    "effectiveSec": round(_eff_med, 4),
                    "samples": len(_effs),
                    "range": [round(_effs[0], 4), round(_effs[-1], 4)],
                },
            )
            log(
                f"[merge-summary] 已落盘实测每图成本 effective_{source}.json："
                f"{_eff_med:.3f} 秒/图（{len(_effs)} 片，区间 "
                f"{_effs[0]:.3f}~{_effs[-1]:.3f}，供下一轮预算）"
            )
        else:
            # ⚠ 样本不足时必须明说，不能静默（下一轮会退回公式估算）
            _skipped = (_shard_stats or {}).get("ocrEffectiveSkipped") or []
            log(
                f"[merge-summary] ⚠ 本轮无足够大的实测样本（需 ≥500 图/片）"
                f"→ 不落盘 effective_{source}.json，下一轮沿用上次实测值或公式估算"
                + (f"；跳过 {len(_skipped)} 片（图数 "
                   f"{[x.get('images') for x in _skipped[:5]]}）" if _skipped else "")
            )
    except Exception as _exc:  # noqa: BLE001
        log(f"[merge-summary] ⚠ 写实测每图成本失败（不影响产物）：{type(_exc).__name__}: {_exc}")
    _guard.save_json(out_dir / "run_meta.json", meta)
    log(f"[merge-summary] 已知差异标注：{known_diff}")

    log("=" * 70)
    log(f"[merge-summary] 结论：{'全部通过 ✅' if passed else '未通过 ❌'}  "
        f"期号={period} 帖子={len(merged)} 用户={len(users)} claims={len(claims)}")
    log("=" * 70)
    return 0 if passed else 40



def do_run(args, mode: str = "run") -> int:
    from . import _guard, _period, _reconcile

    work = _work_dir(args.work)
    out_root = Path(args.out or work / "out").resolve()
    source = args.source
    started = time.time()
    log("=" * 70)
    log(f"[{mode}] source={source} 输出根={out_root}")
    log("=" * 70)

    state_file = _resolve_state_dir(args, work) / f"periods_{source}.json"
    state = _guard.load_json(state_file, {})
    last_period = int(state.get("lastPeriod") or 0)
    learned_offset = int(state.get("learnedOffset") or 0)
    # 上轮快照要早读：防线1 需要用它把「源站删帖」与「真多出」区分开
    snapshot_file = _resolve_state_dir(args, work) / f"snapshot_{source}.json"
    prev_snapshot = _guard.load_json(snapshot_file, {})
    log(f"[state] 期号状态={state_file.name} 上轮期号={last_period or '无'} 上轮快照={len(prev_snapshot)} 帖")

    # ---- 期号（R6/M2：每次重新探测，绝不沿用上次；但允许用户显式指定覆盖）----
    period = 0
    evidence: dict = {}
    period_override = int(getattr(args, "period", 0) or 0)
    if period_override:
        period = period_override
        evidence = {"override": True, "requested": period_override}
        log(f"[{mode}] 指定期号 {period}，跳过自动探测与期号四重校验")
    elif source == "dahkg":
        period, evidence = _period.detect_verified_dahkg(
            last_period=last_period, learned_offset=learned_offset, log=log
        )
        log(f"[大港澳] 未指定期号，自动使用当期 {period}")

    # ---- 采集（现有模块，同参数入口）----
    collect_started = time.time()          # 时间对齐基准：只对账"采集前已存在"的帖子

    # ---- 分片状态汇总 + 告警（continue-on-error 之后必须让失败可见）----
    shard_stats: dict = {}
    if mode == "merge":
        shard_stats = _summarize_shards(work, source, log) or {}

    # ---- merge 侧补抓：分片因 CPU 慢/预算到点而留下的 unfinished 清单 ----
    if mode == "merge":
        catch_up = _collect_unfinished(work, source, log)
        if catch_up:
            log(f"[merge] 发现分片遗留 {len(catch_up)} 帖（unfinished_*.json），先补抓再走完整流程")
            t0 = time.time()
            sink: dict = {"total": 0, "picked": 0}
            patched = _patch_shard(source, 0, 1, sink, planned_ids=set(catch_up))
            try:
                rc_cu = _run_module_main(MODULE_OF[source], _collect_argv(out_root, args, period))
                log(f"[merge] 补抓退出码={rc_cu} 耗时={time.time()-t0:.1f}s（本机 CPU 慢时这一步会久一些）")
            finally:
                for mod, name, orig in (patched or []):
                    setattr(mod, name, orig)
        else:
            log("[merge] 没有分片遗留，直接走完整流程")

    if source == "dahkg":
        # dahkg 走**进程内**：这样"按赞+按时间并集"的 scan_period 补丁才生效
        # （模块的 fetch_list_page 把 sortType 写死成 3，按赞分页有竞态，实测漏过 1 帖）
        argv = _collect_argv(out_root, args, period)
        log(f"[采集] 进程内执行 core.dahkg {argv}")
        originals = _patch_dahkg_multisort_union(log)
        try:
            rc = _run_module_main("core.dahkg", argv)
        finally:
            for mod, name, orig in (originals or []):
                setattr(mod, name, orig)
        elapsed = time.time() - collect_started
        log(f"[采集] 退出码={rc} 耗时={elapsed:.1f}s（进程内 + 多排序并集）")
    else:
        rc, elapsed = collect(MODULE_OF[source], out_root, args, period=period)
    if rc != 0:
        log(f"[{mode}] 采集退出码 {rc} ≠ 0 —— 中止，不进入校验（文档 3-C 第 7 项）")
        return rc

    out_dir = _find_period_dir(work, out_root, source, period=period)
    log(f"[{mode}] 产物目录：{out_dir}")
    meta, posts = _reconcile.load_products(out_dir)

    # A'' 命中率写进 run_meta（用户 2026-11-19 条件②：供下一轮校准 HIT_RATE_HISTORY）
    if mode == "merge":
        _annotate_hit_rate(out_dir, meta, shard_stats, log)
        # ① 补文字版（dahkg 的 run_dahkg_report 不生成）
        _ensure_text_products(out_dir, source, period, log)
        # ② imageCount 口径修正：统计所有位置的图（含评论图/楼中楼图）
        _img = _count_all_images(meta.get("_posts_for_count") or [])
        # meta 里没有 posts，重新读一遍（load_products 已读过）
        try:
            from . import _reconcile as _rec3

            _meta3, _posts3 = _rec3.load_products(out_dir)
            _img = _count_all_images(_posts3)
            _old_ic = int(meta.get("imageCount") or 0)
            meta["imageCount"] = _img["total"]
            meta["imageCountByPosition"] = {
                k: v for k, v in _img.items() if k not in ("total",)
            }
            from . import _guard as _g3

            _g3.save_json(out_dir / "run_meta.json", meta)
            log(f"[merge] imageCount 口径修正：{_old_ic} → {_img['total']}"
                f"（正文 {_img['正文']} / 回复 {_img['回复']} / 楼中楼 {_img['楼中楼']}"
                f" / 评论 {_img['评论']} / 评论楼中楼 {_img['评论楼中楼']}；"
                f"去重 URL {_img['unique_urls']}）")
        except Exception as exc:  # noqa: BLE001
            log(f"[merge] ⚠ imageCount 修正失败：{type(exc).__name__}: {exc}")
        # ③ 21 产物齐全硬校验（缺任一即失败）
        _check_products_complete(out_dir, source, log)
    got_period = int(meta.get("period") or 0)
    if not period:
        period = got_period
    log(f"[{mode}] 采集完成：期号={got_period} 帖子={len(posts)} 图片={meta.get('imageCount')} claims={meta.get('claims')}")

    # ---- 防线 4 第 5 道：内容期号逐帖校验 ----
    period_check = _period.check_posts_period(posts, period)
    log(
        f"[防线4] 逐帖期号校验：检查 {period_check['checked']} 帖，错误 {period_check['wrongCount']} 个"
        + ("" if period_check["passed"] else f"  ← 中止！样本 {period_check['wrong'][:3]}")
    )
    if not period_check["passed"]:
        _guard.save_json(work / "audit" / f"FAIL_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json",
                         {"reason": "periodMismatch", "detail": period_check})
        return 30

    # ---- 产物完整性（逐源：dahkg 17 / aocai 20 / tuku 22）----
    product_check = _reconcile.check_products(out_dir, source)
    if args.limit:
        # 限量跑少生成若干派生产物（实测 tuku --limit 2 缺 文字版.html/.txt/当期文字版.txt），
        # 属该模式固有限制；限量跑不用于验收，所以这里只报告、不阻塞，且明确写出来。
        log(
            f"[产物] 限量运行：{product_check['present']}/{product_check['expected']} 个文件"
            + (f"，缺 {product_check['missing']}（限量模式固有，仅供链路验证）" if product_check["missing"] else "")
        )
        product_check["limitedRun"] = True
        product_check["passedRaw"] = product_check["passed"]
        product_check["passed"] = True
    else:
        log(f"[产物] {product_check['present']}/{product_check['expected']} 个文件存在"
            + ("" if product_check["passed"] else f"  缺失：{product_check['missing']}"))
        if product_check.get("guiOnlyPresent"):
            log(f"[产物] 另有 GUI 侧产物存在：{product_check['guiOnlyPresent']}（云端不判定）")

    # ---- 产物指纹（第5道：分片版 vs 不分片版对照用；日志里就能取，不依赖 artifact 下载）----
    try:
        import hashlib

        stamped = {"run_meta.json", "manifest.json", "validation.json"}
        fingerprints: dict[str, str] = {}
        for fpath in sorted(out_dir.iterdir()):
            if not fpath.is_file() or fpath.name in stamped:
                continue
            h = hashlib.sha256(fpath.read_bytes()).hexdigest()
            fingerprints[fpath.name] = h
            log(f"[产物指纹] {fpath.name} {h}")
        log(f"[产物指纹] 合计 {len(fingerprints)} 个文件（已排除 {sorted(stamped)}）")
        # 每帖指纹（第5道 A/B 对照：可分帖区分"数据漂移"与"合并出错"）
        per_post = {int(p.get("articleId") or 0): _product_post_fingerprint(p)
                    for p in posts if int(p.get("articleId") or 0)}
        for aid in sorted(per_post):
            log(f"[帖子指纹] {aid} {per_post[aid]}")
        agg = hashlib.sha256("\n".join(f"{a}:{per_post[a]}" for a in sorted(per_post)).encode()).hexdigest()
        log(f"[帖子指纹汇总] 帖数={len(per_post)} sha256={agg}")
        _guard.save_json(work / "audit" / f"fingerprints_{source}.json",
                         {"period": period, "files": fingerprints})
    except Exception as exc:  # noqa: BLE001 - 指纹失败不该影响产物
        log(f"[产物指纹] ⚠ 计算失败（不影响本轮）：{type(exc).__name__}: {exc}")

    # ---- 第 2 道 + 回复对账 + 楼中楼对账（用户第三节：每轮自动跑）----
    plan_data = _guard.load_json(work / "plan" / f"plan_{source}.json", {})
    declared_map = plan_data.get("postHashes") or {}
    field_check = _check_post_fields(posts)
    image_field_check = _check_images_fields(posts)
    reply_check = _check_reply_counts(posts, declared_map)
    sub_check = _check_second_level(posts)
    log(
        f"[完整性] 第2道 字段：{field_check['checked']} 帖 → "
        f"{'✅ 全含必需字段' if field_check['passed'] else f'❌ {field_check["badCount"]} 帖缺字段 {field_check["bad"][:3]}'}"
    )
    log(
        f"[完整性] 第2道 图片字段：{image_field_check['imagesChecked']} 张 → "
        f"{'✅' if image_field_check['passed'] else f'❌ {image_field_check["badCount"]} 张缺字段 {image_field_check["bad"][:3]}'}"
    )
    log(
        f"[完整性] 回复数对账：比对 {reply_check['compared']} 帖，"
        f"声明缺口(<95%) {reply_check['shortfallCount']} 帖"
        + (f" 样本 {reply_check['shortfall'][:3]}" if reply_check["shortfallCount"] else "  ✅")
    )
    log(
        f"[完整性] 楼中楼对账：比对 {sub_check['commentsChecked']} 条二级回复，"
        f"缺口(<95%) {sub_check['shortfallCount']} 条"
        + (f" 样本 {sub_check['shortfall'][:3]}" if sub_check["shortfallCount"] else "  ✅")
    )
    # ---- OCR 七条第 6 条：低置信度 claim 单独归档（只归档，不删改产物）----
    conf_threshold = float(os.environ.get("HUB_CONF_THRESHOLD", "0.7"))
    conf_check = _check_low_confidence(out_dir, threshold=conf_threshold)
    if conf_check.get("totalClaims"):
        _guard.save_json(work / "audit" / f"low_confidence_{source}.json", conf_check)
        log(
            f"[完整性] 低置信度归档：{conf_check['totalClaims']} 条 claim 中 "
            f"<{conf_threshold:g} 的 {conf_check['lowCount']} 条（{conf_check['ratio'] * 100:.1f}%），"
            f"已写 work/audit/low_confidence_{source}.json（只归档、不删改）"
        )
    integrity = {
        "postFields": field_check,
        "imageFields": image_field_check,
        "replyCounts": reply_check,
        "secondLevel": sub_check,
        "lowConfidence": conf_check,
    }
    if not field_check["passed"]:
        log("[完整性] ❌ 第2道字段完整性不通过 → 硬失败（不生成残缺产物）")
        _guard.save_json(
            work / "audit" / f"FAIL_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json",
            {"reason": "postFieldIncomplete", "detail": field_check},
        )
        return 31
    if not image_field_check["passed"]:
        log("[完整性] ❌ 图片字段完整性不通过 → 硬失败")
        _guard.save_json(
            work / "audit" / f"FAIL_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json",
            {"reason": "imageFieldIncomplete", "detail": image_field_check},
        )
        return 32

    # ---- 防线 1 / 2：独立对账（三源都做）----
    scan = {}
    post_check = {"passed": None}
    image_check = {"passed": None}
    if args.limit:
        # `--limit N` 是**故意只抓 N 条**，产物天然比源站少 —— 完整性对账在这种跑法下无意义。
        # 而且能做全量独立扫描（10 个排序 × 数十页）纯属浪费：直接跳过，明确写出来。
        scan = {"complete": True, "unionIds": [], "lateIds": [], "pageErrors": [], "pageErrorCount": 0}
        scan_complete = True
        log(
            f"[防线1] 本次为限量运行（--limit {args.limit}）："
            f"产物 {len(posts)} 帖，**跳过完整性对账与独立扫描**（限量跑不用于验收）"
        )
        probe = None
        post_check = {"passed": True, "limited": True, "expected": 0,
                      "actual": len(posts), "missingCount": 0, "scanGapCount": 0, "disappearedCount": 0,
                      "phantomCount": 0, "unverifiedCount": 0, "lateExcluded": 0,
                      "lateButCollected": 0, "missing": [], "scanGap": [], "disappeared": [],
                      "phantom": [], "unverified": []}
    else:
        scan = _reconcile.independent_scan(
            source, period, max_pages=args.max_pages, created_before=collect_started, log=log
        )
        # 独立扫描若有不完整页（重试后仍失败），对账基准就不可信 —— 必须判不通过
        scan_complete = scan.get("complete", True)
        if not scan_complete:
            log(
                f"[防线1] ⚠ 独立扫描有 {scan.get('pageErrorCount', 0)} 页重试 {_reconcile.PAGE_RETRIES} 次仍失败"
                f"（明细见 audit 的 postsReconcile.scanPageErrors）→ 本轮对账基准不可信，判**不通过**"
            )
        # 「产物有、列表没扫到」的候选 + 「列表有、产物没有」的漏帖候选，
        # 都要向源站详情求证：前者要区分盲区/已删/幽灵，后者要拿 createTime 判断是否为索引延迟
        got_ids = {int(p.get("articleId") or 0) for p in posts if p.get("articleId")}
        late_ids = {int(x) for x in (scan.get("lateIds") or [])}
        want_ids = set(scan.get("unionIds") or [])
        candidates = sorted(got_ids - want_ids - late_ids)
        miss_candidates = sorted(want_ids - got_ids)
        probe_ids = sorted(set(candidates) | set(miss_candidates))
        probe = _reconcile.probe_details(source, probe_ids, log=log, target_period=period) if probe_ids else None
        post_check = _reconcile.reconcile_posts(
            posts,
            scan,
            previous_ids=set(prev_snapshot) or None,
            probe=probe,
            target_period=period,
            collect_started=collect_started,
        )
        log(
            f"[防线1] 帖子对账：采集前已存在 {post_check['expected']} 帖 / 产物 {post_check['actual']} 帖"
            f" / 缺 {post_check['missingCount']}"
            f" / 索引延迟(新帖刚发，列表未收录) {post_check.get('indexLagCount', 0)}"
            f" / 扫描盲区(源站确认存在) {post_check['scanGapCount']}"
            f" / 源站已删 {post_check['disappearedCount']}"
            f" / 幽灵(源站无且上轮无) {post_check['phantomCount']}"
            f" / 待复核(求证不可用) {post_check.get('unverifiedCount', 0)}"
            f" / 时间对齐排除 {post_check['lateExcluded']}"
            f"  ← {'通过' if post_check['passed'] else '不通过'}"
        )
        if post_check["missingCount"]:
            log(f"[防线1] 漏帖样本（前 20）：{post_check['missing'][:20]}")
        if post_check["phantomCount"]:
            log(f"[防线1] 幽灵帖样本（前 20）：{post_check['phantom'][:20]}")
        if post_check["scanGapCount"]:
            log(f"[防线1] 扫描盲区样本（前 20，源站详情已确认存在）：{post_check['scanGap'][:20]}")
        if post_check["disappearedCount"]:
            log(f"[防线1] 源站已删样本（前 20）：{post_check['disappeared'][:20]}")

    image_roots = [p for p in out_dir.rglob("images") if p.is_dir()]
    require_files = image_roots[0].parent if image_roots else None
    image_check = _reconcile.reconcile_images(posts, scan, require_files=require_files, log=log)
    log(
        f"[防线2] 图片对账：声明 {image_check['declaredTotal']} 张 / 实际 {image_check['actualTotal']} 张"
        f" / 不符帖子 {image_check['mismatchPosts']}"
        f" / 源站删帖(列表口径滞后) {image_check.get('deletedPostsCount', 0)}"
        f" / **能下到却没下 {image_check.get('retryableImages', 0)}**"
        f" / 源站404或空文件 {image_check.get('unrecoverableImages', 0)}"
        f" / 源站5xx {image_check.get('unavailableImages', 0)}"
        f" / 源站持续不交付(OSS私有区) {image_check.get('sourceDarkImages', 0)}"
        f" / 网络未确认 {image_check.get('unknownImages', 0)}"
        f" / 文件缺失 {image_check['missingFiles']}"
        f" / 无声明口径帖子 {image_check.get('noDeclaredPosts', 0)}"
        f"  ← {'通过' if image_check['passed'] else '不通过'}"
    )
    for label, key in (("源站物理不可救（404/空文件）", "unrecoverable"),
                       ("源站 5xx 不可用", "unavailable"),
                       ("源站持续不交付（只在 OSS 私有区、签名交付 503）", "sourceDark"),
                       ("网络未确认", "unknown")):
        items = image_check.get(key) or []
        if items:
            log(f"[防线2] {label} {len(items)} 张（如实列出，不阻塞门禁）：{[u['url'][-50:] for u in items[:5]]}")

    # ---- 防线 3：快照 + 单调性（prev_snapshot 已在流程开头读过）----
    curr_snapshot = _guard.build_snapshot(posts)
    reply_total = sum(len(p.get("replies") or []) for p in posts)
    snap_diff = _guard.diff_snapshots(prev_snapshot, curr_snapshot) if prev_snapshot else {"firstRun": True}
    if period_override:
        # 指定期号（补跑/压测历史期）时**豁免单调性**：
        # 否则拿 321 期的产物去和 322 期的快照比，会误报"丢帖"。
        monotonic = {"passed": True, "firstRun": True, "skippedByOverride": True}
        log(f"[防线3] 指定期号 {period_override}，跳过单调性检查（不与历史快照比较）")
    else:
        monotonic = (
            _guard.check_monotonic(
                prev_snapshot, curr_snapshot, int(state.get("replyTotal") or 0), reply_total
            )
            if prev_snapshot
            else {"passed": True, "firstRun": True}
        )
    if not snap_diff.get("firstRun"):
        log(
            f"[防线3] 快照对比：上轮 {snap_diff['prevCount']} 帖 → 本轮 {snap_diff['currCount']} 帖"
            f" / 新增 {snap_diff['newCount']} / 变化 {snap_diff['changedCount']} / 丢失 {snap_diff['lostCount']}"
        )
    if not monotonic["passed"] and monotonic.get("lostPosts"):
        # 帖子集合变少：先逐帖向源站求证，区分「源站删帖」与「我们真丢了」
        lost_int = [int(x) for x in monotonic["lostPosts"]]
        pr = _reconcile.probe_details(source, lost_int, log=log, target_period=period)
        # unknown = 无法确认，不能当成「已从源站消失」放行（2026-12-15）
        _pr_unknown = set(pr.get("unknown") or ())
        still_alive = [
            a for a in lost_int
            if (pr.get("exists") or {}).get(a) or a in _pr_unknown
        ]
        if still_alive:
            log(f"[防线3] 单调性：丢失 {len(lost_int)} 帖中 {len(still_alive)} 帖源站仍存在或无法确认 → 真丢失 {still_alive[:10]}（不通过）")
        else:
            log(f"[防线3] 单调性：丢失 {len(lost_int)} 帖经详情求证**全部已从源站消失** → 记作源站删帖，不判失败")
            monotonic["passed"] = True
            monotonic["disappearedVerified"] = len(lost_int)
    log(
        f"[防线3] 单调性：{'通过' if monotonic['passed'] else '不通过 → ' + '; '.join(monotonic.get('problems') or [])}"
    )

    # ---- 防线 5 第 5 道：乱码扫描 ----
    mojibake = _guard.scan_mojibake({"meta": meta, "posts": posts})
    log(
        f"[防线5] 乱码扫描：检查 {mojibake['stringsScanned']} 个字符串，"
        f"硬乱码 {mojibake['hardCount']} / 连续问号 {mojibake['softCount']}"
        + ("" if mojibake["passed"] else f" → 硬乱码样本 {mojibake['hard'][:3]}，中止")
        + ("" if not mojibake["softCount"] else "（连续问号已记录，人工复核）")
    )
    if not mojibake["passed"]:
        _guard.save_json(
            work / "audit" / f"abnormal_text_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json",
            mojibake,
        )

    # ---- 审计报告 ----
    passed = (
        rc == 0
        and period_check["passed"]
        and product_check["passed"]
        and (post_check["passed"] is not False)
        and (image_check["passed"] is not False)
        and monotonic["passed"]
        and scan_complete          # 独立扫描不完整 → 对账不可信，不能算通过
    )
    audit = {
        "source": source,
        "mode": mode,
        "period": period,
        "generatedAt": _beijing_now_iso(),
        "durationSec": round(time.time() - started, 1),
        "collectElapsedSec": round(elapsed, 1),
        "collectExitCode": rc,
        "outDir": str(out_dir),
        "periodEvidence": evidence,
        "checks": {
            "products": product_check,
            "periodPerPost": period_check,
            "postsReconcile": {**post_check, "scanPageErrors": scan.get("pageErrors") or [],
                              "scanComplete": scan_complete},
            "imagesReconcile": image_check,
            "snapshot": snap_diff,
            "monotonic": monotonic,
            "mojibake": mojibake,
        },
        "counts": {
            "posts": len(posts),
            "users": len(meta.get("users") or []) or meta.get("userCount"),
            "images": meta.get("imageCount"),
            "claims": meta.get("claims"),
        },
        "passed": passed,
    }
    _guard.save_json(work / "audit" / f"audit_{source}_{time.strftime('%Y%m%d_%H%M%S')}.json", audit)

    # ---- 状态写回（仅全部通过才写，避免污染下一轮单调性基线）----
    # 指定期号时**一律不写**：否则下一轮自动探测会以为"上轮是 321"，
    # 造成期号单调性误报，也会把 321 的快照当成 322 的基线。
    if passed and period_override:
        log(f"[{mode}] 指定期号 {period_override}：跳过 state 写回（不污染自动探测的 lastPeriod/快照）")
    elif passed:
        new_state = {
            "lastPeriod": period,
            "replyTotal": reply_total,
            "learnedOffset": (period - int(evidence.get("check4_drawCrossCheck", {}).get("drawPeriods") or 0))
            if evidence.get("check4_drawCrossCheck", {}).get("drawPeriods")
            else learned_offset,
            "updatedAt": _beijing_now_iso(),
        }
        _guard.save_json(state_file, new_state)
        _guard.save_json(snapshot_file, curr_snapshot)
        # v4/v6：把本轮实测的「每帖图数 + det 面积」落盘，供下一轮 plan 当分片权重
        def _post_images_all(p: dict) -> list[str]:
            urls = [str((img or {}).get("url") or "") for img in (p.get("images") or [])]
            for rep in p.get("replies") or []:
                urls += [str((img or {}).get("url") or "") for img in (rep.get("images") or [])]
            return [u for u in urls if u]

        image_cost = {
            "_period": period,
            "_updatedAt": _beijing_now_iso(),
            "_note": "每帖 count=正文图+回复图张数；detArea=det 输入端像素和（URL 无尺寸的源为 0）",
            "cost": {
                str(int(p.get("articleId") or 0)): {
                    "count": len(_post_images_all(p)),
                    "detArea": sum(_det_input_area(u) for u in _post_images_all(p)),
                }
                for p in posts
                if int(p.get("articleId") or 0)
            },
        }
        _guard.save_json(state_file.parent / f"imagecost_{source}.json", image_cost)
        # ---- 用户分片台账：merge 成功时再写一次 ----
        # 为什么要在这里写：plan job 里也写了一份（用于当轮分组），
        # 但**plan job 不提交数据仓**（只有 cleanup 与 publish 会 commit/push），
        # 所以 plan 写的台账会随 job 结束丢失 → 下一轮又从头分组 → 跨轮不稳定。
        # merge 跑在 publish 之前、且 publish 会 `git add -A` 提交 state，
        # 因此在这里补写才能真正确保「老用户归属不变」（审查项·一致性测试 8）。
        try:
            plan_for_map = _guard.load_json(_work_dir(args.work) / "plan" / f"plan_{source}.json", {})
            user_map = plan_for_map.get("userToShard") or {}
            if user_map:
                mapping = {str(k): int(v) for k, v in user_map.items()}
                n_shards = len(plan_for_map.get("shards") or []) or 0
                _save_user_shard(state_file.parent, source, mapping, period, n_shards)
                log(
                    f"[{mode}] 已落盘用户分片台账 user_shard_{source}.json："
                    f"{len(mapping)} 个作者 → {n_shards} 片（供下一轮沿用，保证归属稳定）"
                )
            else:
                log(f"[{mode}] ⚠ plan 里没有 userToShard（可能未走按用户分组），本轮不更新台账")
        except Exception as exc:  # noqa: BLE001 - 台账失败不该让整轮失败
            log(f"[{mode}] ⚠ 写用户分片台账失败（不影响产物）：{type(exc).__name__}: {exc}")
        # ---- 内容指纹快照：只在**本轮全部通过**时写（用户第四节），供下一轮 plan 比对 ----
        try:
            plan_path = _work_dir(args.work) / "plan" / f"plan_{source}.json"
            plan_data = _guard.load_json(plan_path, {})
            hashes = plan_data.get("postHashes") or {}
            if hashes:
                _guard.save_json(
                    state_file.parent / f"hashsnapshot_{source}_{period}.json",
                    {
                        "period": period,
                        "updatedAt": _beijing_now_iso(),
                        "_note": "每帖 title/content/images/replies 四个 hash；供下一轮内容变更识别",
                        "hashes": hashes,
                    },
                )
                log(f"[{mode}] 已落盘内容指纹快照 hashsnapshot_{source}_{period}.json：{len(hashes)} 帖（数据仓兜底）")
            else:
                log(f"[{mode}] ⚠ plan 里没有 postHashes（可能预抓失败），本轮不更新内容指纹快照")
        except Exception as exc:  # noqa: BLE001 - 快照失败不该让整轮失败
            log(f"[{mode}] ⚠ 写内容指纹快照失败（不影响本轮产物）：{type(exc).__name__}: {exc}")
        log(
            f"[{mode}] 已落盘分片成本基线 imagecost_{source}.json：{len(image_cost['cost'])} 帖，"
            f"合计 {sum(v['count'] for v in image_cost['cost'].values())} 图 / "
            f"{sum(v['detArea'] for v in image_cost['cost'].values())/1e8:.2f} 亿像素（供下一轮分片均衡）"
        )
        log(f"[{mode}] 状态已更新：期号 {last_period or '无'} -> {period}，回复总数 {reply_total}")
    else:
        log(f"[{mode}] 存在未通过项，**不更新**状态基线（避免污染下一轮）")

    log("=" * 70)
    log(f"[{mode}] 结论：{'全部通过 ✅' if passed else '未通过 ❌'}  期号={period} 帖子={len(posts)}")
    log("=" * 70)
    return 0 if passed else 40


# ---------------------------------------------------------------------------
# 模式：--selftest（阶段 1 各项验收的单元测试，真实断言）
# ---------------------------------------------------------------------------
def do_selftest(args) -> int:
    from . import _cleanup, _guard, _period

    results: list[dict] = []

    def case(name: str, fn) -> None:
        t0 = time.time()
        try:
            detail = fn()
            results.append({"case": name, "ok": True, "detail": detail, "ms": round((time.time() - t0) * 1000)})
            log(f"[自检] ✅ {name}  {detail}")
        except AssertionError as exc:
            results.append({"case": name, "ok": False, "error": f"AssertionError: {exc}"})
            log(f"[自检] ❌ {name}  {exc}")
        except Exception as exc:  # noqa: BLE001
            results.append({"case": name, "ok": False, "error": f"{type(exc).__name__}: {exc}"})
            log(f"[自检] ❌ {name}  {type(exc).__name__}: {exc}")
            traceback.print_exc()

    # 1.5 分片：1293 帖分 10 片，每片 129±2，无重无漏
    def case_shard():
        total, shards = 1293, 10
        buckets = [[] for _ in range(shards)]
        for tid in range(1, total + 1):
            buckets[tid % shards].append(tid)
        sizes = [len(b) for b in buckets]
        all_ids = [i for b in buckets for i in b]
        assert sum(sizes) == total, f"分片总数 {sum(sizes)} != {total}"
        assert len(set(all_ids)) == total, "分片有重复"
        assert min(sizes) >= 129 - 2 and max(sizes) <= 129 + 2, f"分片大小不均衡：{sizes}"
        return f"10 片大小 {sizes}（129±2）"

    # 1.4 期号探测：mock 列表返回 319 → 拿到 319，且 isCurrPeriods 交叉验证生效
    def case_period_mock():
        from . import _period as P

        calls: list[tuple[int, int]] = []

        def fake_page(page: int, sort_type: int, page_size: int = 20):
            calls.append((page, sort_type))
            if sort_type == 1:
                return [{"periods": 319, "isCurrPeriods": True, "singaporeId": 1}]
            return [{"periods": 319, "isCurrPeriods": True, "singaporeId": 2}]

        orig_page, orig_draw = P._list_page, P._draw_periods
        P._list_page, P._draw_periods = fake_page, lambda: 120
        try:
            period, ev = P.detect_verified_dahkg(last_period=318, learned_offset=199, log=lambda m: None)
        finally:
            P._list_page, P._draw_periods = orig_page, orig_draw
        assert period == 319, f"期望 319，实际 {period}"
        assert calls[0] == (1, 1), f"首次探测必须用 sortType=1，实际 {calls[0]}"
        assert ev["check1_sortType1_page1"]["period"] == 319
        assert ev["check3_monotonic"]["passed"] if "passed" in ev.get("check3_monotonic", {}) else True
        return f"period={period} 首调用={calls[0]}"

    # 1.4b 期号倒退必须中止
    def case_period_regression():
        from . import _period as P

        orig_page, orig_draw = P._list_page, P._draw_periods
        P._list_page = lambda page, sort_type, page_size=20: [{"periods": 317, "isCurrPeriods": True, "singaporeId": 1}]
        P._draw_periods = lambda: 120
        try:
            try:
                P.detect_verified_dahkg(last_period=320, learned_offset=199, log=lambda m: None)
            except P.PeriodAbort as exc:
                return f"按预期中止：{exc}"
            raise AssertionError("期号倒退未被中止")
        finally:
            P._list_page, P._draw_periods = orig_page, orig_draw

    # 1.2 图片轮转：造 3 天图片，cleanup 后只剩今天+昨天
    def case_cleanup_images():
        import shutil
        from datetime import date, timedelta

        root = _work_dir(args.work) / "_selftest" / "images"
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True, exist_ok=True)
        today = date.today()
        for offset, count in ((0, 3), (1, 2), (2, 4)):
            for i in range(count):
                p = root / f"d{offset}_{i}.png"
                p.write_bytes(b"x")
                ts = time.mktime((today - timedelta(days=offset)).timetuple())
                os.utime(p, (ts, ts))
        stats = _cleanup.cleanup_images([root], keep_days=2, today=today)
        left = sorted(p.name for p in root.glob("*.png"))
        assert stats["kept"] == 5, f"应保留 5 张（今天3+昨天2），实际 {stats['kept']}"
        assert stats["deleted"] == 4, f"应删除 4 张（2天前），实际 {stats['deleted']}"
        assert all(not n.startswith("d2_") for n in left), f"2 天前的图片未清干净：{left}"
        return f"保留 {stats['kept']} / 删除 {stats['deleted']}，剩 {left}"

    # 1.8 产物轮转：造 32 期，剩 27 期（与线上 --keep-periods 27 同口径）
    def case_rotate():
        import shutil

        root = _work_dir(args.work) / "_selftest" / "store" / "dahkg"
        shutil.rmtree(root.parent, ignore_errors=True)
        for i in range(289, 321):
            (root / f"澳门_2026_{i}期").mkdir(parents=True, exist_ok=True)
        stats = _cleanup.rotate_periods(root.parent, keep=27)
        left = sorted(p.name for p in root.iterdir())
        assert len(left) == 27, f"应剩 27 期，实际 {len(left)}"
        assert "澳门_2026_289期" not in left, "最旧一期未被删除"
        assert "澳门_2026_320期" in left, "最新一期被误删"
        return f"剩 {len(left)} 期，删 {stats['removedCount']} 期，首期={left[0]}"

    # 1.3 快照：正确识别新增 / 正文变更 / 回复变化
    def case_snapshot():
        prev = _guard.build_snapshot(
            [
                {"articleId": 1, "title": "A", "text": "t1", "nicePoint": 10, "images": [], "replies": []},
                {"articleId": 2, "title": "B", "text": "t2", "nicePoint": 20, "images": [], "replies": []},
            ]
        )
        curr = _guard.build_snapshot(
            [
                {"articleId": 1, "title": "A", "text": "t1", "nicePoint": 10, "images": [], "replies": []},
                {"articleId": 2, "title": "B", "text": "t2-CHANGED", "nicePoint": 20, "images": [], "replies": []},
                {"articleId": 3, "title": "C", "text": "t3", "nicePoint": 30, "images": [], "replies": []},
            ]
        )
        diff = _guard.diff_snapshots(prev, curr)
        assert diff["newCount"] == 1 and diff["newPosts"] == ["3"], f"新增识别错误：{diff}"
        assert diff["changedCount"] == 1 and diff["changed"]["2"] == ["contentHash"], f"变更识别错误：{diff}"
        assert diff["lostCount"] == 0
        return f"新增 1 / 变更 1（contentHash）/ 丢失 0"

    # 防线3 第4道：单调性被破坏时必须报错
    def case_monotonic():
        prev = _guard.build_snapshot([{"articleId": i, "replies": []} for i in (1, 2, 3)])
        curr = _guard.build_snapshot([{"articleId": i, "replies": []} for i in (1, 2)])
        res = _guard.check_monotonic(prev, curr, 10, 5)
        assert res["passed"] is False, "帖子集合减少未被发现"
        assert res["lostPosts"] == ["3"]
        return f"正确报警：{res['problems']}"

    # 乱码扫描
    def case_mojibake():
        bad = _guard.scan_mojibake({"a": "正常文本", "b": "锟斤拷锟斤拷"})
        good = _guard.scan_mojibake({"a": "正常文本 489 六肖"})
        assert bad["hitCount"] == 1 and not bad["passed"], f"乱码未命中：{bad}"
        assert good["hitCount"] == 0 and good["passed"], f"正常文本被误判：{good}"
        return f"命中 1 / 干净文本 0"

    # 产物清单自洽（逐源实测：dahkg 17 / aocai 20 / tuku 22；文档 21 = 核心17 + 文字版3 + report.html）
    def case_products():
        from . import _reconcile as R

        assert len(R.PRODUCTS_DOC_21) == 21, f"文档参照清单应为 21 项，实际 {len(R.PRODUCTS_DOC_21)}"
        assert len(set(R.PRODUCTS_DOC_21)) == 21, "文档参照清单有重复项"
        assert len(R.PRODUCTS_CLI_CORE) == 17, f"核心 CLI 产物应为 17 项，实际 {len(R.PRODUCTS_CLI_CORE)}"
        expect = {"dahkg": 17, "aocai": 20, "tuku": 22}
        got = {k: len(v) for k, v in R.PRODUCTS_BY_SOURCE.items()}
        assert got == expect, f"逐源产物数不符：实际 {got}，期望 {expect}"
        assert set(R.PRODUCTS_CLI_CORE) | set(R.PRODUCTS_SITE_TEXT) | {"report.html"} == set(R.PRODUCTS_DOC_21), \
            "核心17 + 文字版3 + report.html 应正好等于文档 21 项"
        return f"逐源 17/20/22 项；文档21 = 核心17 + 文字版3 + report.html"

    for name, fn in [
        ("1.5 分片分配不变式", case_shard),
        ("1.4 期号探测(按时间优先+mock)", case_period_mock),
        ("1.4b 期号倒退中止", case_period_regression),
        ("1.2 图片 2 天轮转", case_cleanup_images),
        ("1.8 产物 30 期轮转", case_rotate),
        ("1.3 多字段快照", case_snapshot),
        ("防线3-4 单调性报警", case_monotonic),
        ("防线5-5 乱码扫描", case_mojibake),
        ("产物清单 21 项", case_products),
    ]:
        case(name, fn)

    ok = all(r["ok"] for r in results)
    work = _work_dir(args.work)
    _guard.save_json(work / "audit" / "selftest.json", {"ok": ok, "results": results})
    log("=" * 70)
    log(f"[自检] 结果：{sum(1 for r in results if r['ok'])}/{len(results)} 通过  {'✅' if ok else '❌'}")
    log("=" * 70)
    return 0 if ok else 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="123收集 · 云端采集调度器")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--cleanup", action="store_true", help="清理旧图片 + 轮转产物")
    mode.add_argument("--plan", action="store_true", help="期号校验 + 独立扫描 + 输出计划")
    mode.add_argument("--shard", type=int, help="分片号（配合 --shards）")
    mode.add_argument("--merge", action="store_true", help="合并分片后跑完整产物")
    mode.add_argument("--run", action="store_true", help="一体化采集（生产默认）")
    mode.add_argument("--selftest", action="store_true", help="单元自检")

    parser.add_argument("--source", default="dahkg", choices=sorted(MODULE_OF))
    parser.add_argument("--shards", type=int, default=1, help="总分片数")
    parser.add_argument("--work", default="", help="工作目录（默认 ./work）")
    parser.add_argument("--out", default="", help="产物输出根")
    parser.add_argument("--store", default="", help="数据仓目录（--cleanup 轮转用）")
    parser.add_argument("--state", default="", help="状态目录（期号/快照），默认 <work>/state")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--delay", type=float, default=0.05)
    parser.add_argument("--max-pages", type=int, default=200)
    parser.add_argument(
        "--merge-mode", default="legacy", choices=["legacy", "summary"],
        help="merge 模式：legacy=重跑模块（默认，安全）；summary=只汇总各片产物（C1）",
    )
    parser.add_argument(
        "--slot", default="",
        help="档位（12:00/15:00/18:00/19:50/20:35）。当天最后一档、21:30 之后、档位属于更早一天的运行，"
             "据此锁定到档位所属日历日的那一期；空=不锁",
    )
    parser.add_argument(
        "--period", type=int, default=0,
        help="指定期号（0=自动探测）。用于补跑/压测历史期；"
             "指定时不会写回 state 的 lastPeriod/快照，也不会做单调性检查",
    )
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--ocr-limit", type=int, default=0)
    parser.add_argument("--no-images", action="store_true")
    parser.add_argument(
        "--no-prefetch",
        action="store_true",
        help="plan 阶段不预抓详情+回复（预抓用于算出每帖真实图数/det 面积，让分片均衡）",
    )
    parser.add_argument("--no-ocr", action="store_true")
    parser.add_argument("--no-replies", action="store_true")
    parser.add_argument("--keep-days", type=int, default=2)
    # 产物保留期数默认 27（与 crawl.yml 的 --keep-periods 27 同口径）。
    # 2026-12-15：30 → 27。单期三源包从 61.6 MiB 涨到 114.3 MiB，git 历史日增约
    # 0.57 GiB，30 期没到就先撞 GitHub 10 GB；只缩短保留窗口，不动任何流程逻辑。
    parser.add_argument("--keep-periods", type=int, default=27)
    parser.add_argument("--skip-periods", action="store_true", help="cleanup 只清图片，不轮转产物")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    from . import _compat

    env = _compat.prepare()
    args = parse_args(argv)
    log(f"[环境] {json.dumps(env, ensure_ascii=False)}")

    if args.selftest:
        return do_selftest(args)
    if args.cleanup:
        return do_cleanup(args)
    if args.plan:
        return do_plan(args)
    if args.shard is not None:
        return do_shard(args)
    if args.merge:
        from .merge_summary import resolve_merge_mode

        mode_name = (getattr(args, "merge_mode", "") or "").strip() or resolve_merge_mode()
        if mode_name == "summary":
            return do_merge_summary(args)
        return do_run(args, mode="merge")
    if args.run:
        return do_run(args, mode="run")
    raise SystemExit("未知模式")


if __name__ == "__main__":
    raise SystemExit(main())









