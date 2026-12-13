"""防线 4：期号四重校验（R6 / R14）。

**为什么必须自己做**（2026-11-16 实测）：
  `core/dahkg.py::detect_current_period()` 走的是 `fetch_list_page()`，
  而 `fetch_list_page` 里把 `sortType` 写死成 `SORT_MOST_LIKED=3`（按赞）。
  文档第 4 道防线「六条硬性约束」第 1 条明确要求**必须用 sortType=1（按时间）**，
  第 2 条要求 isCurrPeriods 交叉验证 —— 现有实现两条都没有。

  本文档的实测（2026-11-16 09:20，期号 320）：
    sortType=1 第1页 -> {320: 20} ；sortType=3 第1页 -> {320: 20}（此刻恰好一致）
    开奖接口 periods = 121，列表期号 320，偏移 = 199（11-14 实测 197/198，逐期 +1）
  说明「两判据恰好一致」是运气，不是保证 —— 新期刚开、高赞帖还在旧期时，
  sortType=3 会把旧期顶到第一页。所以校验必须每次都跑，不能靠上次结论。

本模块只做「探测 + 校验 + 证据」，不改 core 源码。
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

_BJ = timezone(timedelta(hours=8))


class PeriodAbort(RuntimeError):
    """期号校验不通过 —— 必须中止整轮，不许带病出产物（文档 3-C）。"""


def normalize_period(value: Any) -> int:
    """短期号归一化：2026320 -> 320（沿用 core/source.py::display_period 口径）。"""
    try:
        period = int(value)
    except (TypeError, ValueError):
        return 0
    if period <= 0:
        return 0
    return period % 1000 if period >= 1000000 else period


def _dahkg():
    from core import dahkg

    return dahkg


def _list_page(page: int, sort_type: int, page_size: int = 20) -> list[dict]:
    """直接打列表接口（不经 fetch_list_page，后者把 sortType 写死成 3）。"""
    d = _dahkg()
    data = d._api_post(
        {
            "uri": d.URI_LIST,
            "currentPage": int(page),
            "pageSize": int(page_size),
            "sortType": int(sort_type),
            "lastRefreshTime": 0,
        }
    )
    if not data.get("success"):
        return []
    return (data.get("data") or {}).get("list") or []


def _draw_periods() -> int:
    """开奖接口的 periods —— 与列表期号是**两套编号**（禁止当列表期号用）。"""
    try:
        d = _dahkg()
        payload = d._api_get("sys/openPrize/index")
        return int((payload.get("data") or {}).get("periods") or 0)
    except Exception:  # noqa: BLE001 - 开奖接口只用于交叉提示，不可成为阻塞点
        return 0


def detect_verified_dahkg(
    last_period: int = 0,
    learned_offset: int = 0,
    flag_pages: int = 5,
    log: Callable[[str], None] | None = None,
) -> tuple[int, dict]:
    """大港澳当期期号 —— 四重校验，任一不一致即 `PeriodAbort`。

    返回 (期号, 证据字典)。证据会写进 run_meta，供验收逐条核对。
    """
    say = log or (lambda message: None)
    ev: dict[str, Any] = {"source": "dahkg", "checkedAt": time.strftime("%Y-%m-%d %H:%M:%S")}
    t0 = time.time()

    # ---- 校验 1（主）：按时间排序的第 1 页 ----
    r1 = _list_page(1, sort_type=1)
    periods_time = [normalize_period(row.get("periods")) for row in r1]
    periods_time = [p for p in periods_time if p > 0]
    if not periods_time:
        raise PeriodAbort("校验1失败：sortType=1 第1页没有任何有效期号（源站异常）")
    period_by_time = max(periods_time)
    ev["check1_sortType1_page1"] = {
        "period": period_by_time,
        "rows": len(r1),
        "distinct": sorted(set(periods_time), reverse=True),
    }
    say(f"[期号校验1] sortType=1 第1页 -> {period_by_time}（{len(r1)} 行，期号集合 {sorted(set(periods_time), reverse=True)}）")

    # ---- 校验 2：isCurrPeriods 标记（翻前 N 页，两种排序一起收） ----
    flagged: dict[int, int] = {}
    pages_seen = 0
    for sort_type in (1, 3):
        for page in range(1, flag_pages + 1):
            try:
                rows = _list_page(page, sort_type=sort_type)
            except Exception as exc:  # noqa: BLE001 - 单页失败不否定标记校验
                say(f"[期号校验2] sortType={sort_type} 第{page}页取失败（跳过该页）：{exc}")
                continue
            if not rows:
                break
            pages_seen += 1
            for row in rows:
                if row.get("isCurrPeriods") is True:
                    p = normalize_period(row.get("periods"))
                    if p > 0:
                        flagged[p] = flagged.get(p, 0) + 1
    flag_set = sorted(flagged, reverse=True)
    ev["check2_isCurrPeriods"] = {"pagesScanned": pages_seen, "periods": flag_set, "counts": flagged}
    if len(flag_set) > 1:
        raise PeriodAbort(f"校验2失败：isCurrPeriods 同时标了多个期号 {flag_set}（源站数据矛盾）")
    period_by_flag = flag_set[0] if flag_set else 0
    say(f"[期号校验2] isCurrPeriods 标记 -> {period_by_flag or '（前 N 页无标记）'}（扫 {pages_seen} 页）")

    # ---- 校验 3：单调性（与上次期号比较） ----
    ev["check3_monotonic"] = {"lastPeriod": last_period, "current": period_by_time}
    if last_period:
        if period_by_time < last_period:
            raise PeriodAbort(f"校验3失败：期号倒退 {period_by_time} < 上次 {last_period}")
        if period_by_time - last_period > 2:
            raise PeriodAbort(f"校验3失败：期号跳变过大 {last_period} -> {period_by_time}（>2）")
        say(f"[期号校验3] 单调性通过：上次 {last_period} -> 本次 {period_by_time}")
    else:
        say("[期号校验3] 无历史期号记录，本轮建立基线（首轮，无需比较）")

    # ---- 校验 4：开奖接口交叉验证（只 warn，不 abort —— 两套编号差 197+） ----
    draw = _draw_periods()
    ev["check4_drawCrossCheck"] = {
        "drawPeriods": draw,
        "learnedOffset": learned_offset,
        "impliedOffset": (period_by_time - draw) if draw else 0,
    }
    if draw and learned_offset:
        if draw + learned_offset != period_by_time:
            say(
                f"[期号校验4] 提示：开奖序号+偏移({draw}+{learned_offset}) != 列表期号"
                f"({period_by_time}) —— 两套编号，仅作提示"
            )
    elif draw:
        say(f"[期号校验4] 开奖序号 {draw}，列表期号 {period_by_time}，偏移 {period_by_time - draw}（首轮学习）")

    # ---- 一致性判定 ----
    if period_by_flag and period_by_flag != period_by_time:
        raise PeriodAbort(
            f"两判据不一致：按时间={period_by_time} isCurrPeriods={period_by_flag}"
        )
    if not period_by_flag:
        say("[期号校验2] 提示：前 N 页没有 isCurrPeriods=True，本判据缺席（仅靠校验1/3/4）")

    ev["elapsedSeconds"] = round(time.time() - t0, 2)
    ev["period"] = period_by_time
    ev["passed"] = True
    say(
        f"[大港澳] 期号四重校验通过: 按时间={period_by_time} isCurrPeriods={period_by_flag or 'N/A'} "
        f"上次={last_period or 'N/A'} 开奖序号={draw}（耗时 {ev['elapsedSeconds']}s）"
    )
    return period_by_time, ev


def detect_period_tuku(delay: float = 0.05, log: Callable[[str], None] | None = None) -> dict:
    """49图库当期期号。

    口径（读了 `core/scraper.py::resolve_target` 与 `main()` 确认）：
      `resolve_target(2, delay, 0)` 返回 `(latest, year, last, page1, manual)`，
      `latest` 是**整期号**（如 2026320）；`main()` 里随后会 `short_period(latest)` 得到 320。
      `--period` 帮助文本写明「可写 316 或 2026316」，两种都收。
    → 这里统一把**整期号**作为 pass 值，展示用短期号。
    """
    say = log or (lambda message: None)
    from core import scraper, source

    latest, year, last, _page1, manual = scraper.resolve_target(2, delay, 0)
    if not latest:
        raise PeriodAbort("49图库 resolve_target 返回空期号")
    short = int(source.display_period(latest)) or int(latest)
    ev = {
        "source": "tuku",
        "caliber": "full",
        "periodFull": int(latest),
        "periodShort": short,
        "year": int(year or 0),
        "manual": bool(manual),
        "lastPeriod": last.get("period") if isinstance(last, dict) else None,
        "checkedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    say(f"[期号/tuku] resolve_target -> 整期号 {latest}（展示 {short} 期，year={year}）")
    return {"period": int(latest), "display": short, "evidence": ev}


def detect_period_aocai(delay: float = 0.05, log: Callable[[str], None] | None = None) -> dict:
    """澳彩交流当期期号。

    口径（读了 `core/forum.py` 主流程 1763-1769 行确认）：
      `first_items = parse_list_payload(fetch_luntan_page(0))`
      `latest = max(as_int(item["qs"]) for item in first_items)` —— **整期号**（2026320）
      目录名用 `display_period(target)` 得到 320。
    ⚠️ aocai 的 `scan_period`/`infer_item_period` 拿 target 与行内 `qs` 直接比，
       所以传**整期号**才是对的；传 320 会让所有行判成"非本期"。
    """
    say = log or (lambda message: None)
    from core import forum as forum_mod, source

    payload = forum_mod.fetch_luntan_page(0, delay=delay)
    items = forum_mod.parse_list_payload(payload)
    if not items:
        raise PeriodAbort("澳彩交流版块首页无帖子，无法确定当期")
    periods = [forum_mod.as_int(it.get("qs")) for it in items if forum_mod.as_int(it.get("qs")) > 0]
    if not periods:
        raise PeriodAbort("澳彩交流首页行内 qs 全为 0，无法确定当期")
    latest = max(periods)
    short = int(source.display_period(latest)) or int(latest)
    ev = {
        "source": "aocai",
        "caliber": "full",
        "periodFull": int(latest),
        "periodShort": short,
        "rows": len(items),
        "distinct": sorted({forum_mod.as_int(it.get("qs")) for it in items if forum_mod.as_int(it.get("qs")) > 0}, reverse=True)[:5],
        "checkedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    say(f"[期号/aocai] 首页 max(qs) -> 整期号 {latest}（展示 {short} 期）")
    return {"period": int(latest), "display": short, "evidence": ev}


def detect_period(
    source_id: str,
    last_period: int = 0,
    learned_offset: int = 0,
    log: Callable[[str], None] | None = None,
) -> dict:
    """统一入口：返回 {period(传给模块的值), display(短期号), evidence, caliber}。

    三源口径**不同**，不能照抄：
      · dahkg（大港澳）：列表口径是**短期号**（320）；四重校验；传短期号。
      · aocai（澳彩）  ：`qs` 是**整期号**（2026320）；传整期号。
      · tuku （49图库）：`--period` 两种都收；为一致性传整期号，展示用短期号。
    """
    if source_id == "dahkg":
        period, ev = detect_verified_dahkg(
            last_period=last_period, learned_offset=learned_offset, log=log
        )
        return {"period": period, "display": normalize_period(period), "evidence": ev,
                "caliber": "short" if period < 1000000 else "full"}
    if source_id == "aocai":
        return detect_period_aocai(log=log)
    if source_id == "tuku":
        return detect_period_tuku(log=log)
    raise ValueError(f"未知源：{source_id}")


def check_posts_period(posts: list[dict], target: int) -> dict:
    """防线 4 第 5 道：内容期号逐帖校验（错误数必须 = 0）。"""
    want = normalize_period(target)
    wrong: list[dict] = []
    for post in posts:
        raw = post.get("period")
        got = normalize_period(raw)
        if got != want:
            wrong.append(
                {
                    "articleId": post.get("articleId"),
                    "period": raw,
                    "normalized": got,
                    "title": str(post.get("title") or "")[:40],
                }
            )
    return {
        "checked": len(posts),
        "target": want,
        "wrongCount": len(wrong),
        "wrong": wrong[:20],
        "passed": len(wrong) == 0,
    }



# ---------------------------------------------------------------------------
# 阶段 1（v5 任务书）：安全期号判定 =「第 1 页唯一性 + 台账锁定」
# ---------------------------------------------------------------------------

#: 源站换期的时刻（北京时间）：六合彩 21:30 开奖，之后各源陆续切到下一期
#: （实测 21:55 第 1 页已是新一期）。从这一刻起，带档位的运行一律锁定到档位所属日历日的那一期。
SWITCH_GUARD_MIN = 21 * 60 + 30


def _slot_minute(name: str) -> int | None:
    """档位名换成当日第几分钟；不是 HH:MM 形态返回 None。"""
    try:
        _h, _m = (int(x) for x in str(name or "").split(":")[:2])
    except ValueError:
        return None
    return _h * 60 + _m


def lock_policy(slot: str, now: datetime | None = None) -> str:
    """档位的换期策略：allow_switch 按源站当前期号走；keep_ledger 锁定到档位所属日历日的那一期。

    期号 = 年内第几天，源站每晚换到下一期。带档位的运行只有在「档位属于今天、且源站还在
    今天这一期上」时才按源站走 —— 当天首档的换期靠它完成。下面三种时刻源站已经不在（或随时
    可能不在）档位所属日的那一期上，必须锁定，否则会采到别的期、还把台账写成错的：
      · 当天最后一档（HUB_SLOTS 的最后一个，任何时刻、含补跑）：之后没有档位，补跑可能落在换期之后；
      · 21:30 之后：末档的补跑、夜里的兜底补跑、源站恢复后的补采；
      · 档位属于更早的一天：第二天上午补昨天的末档。
    档位名带「(补跑)」后缀时按档位名本身判。不带档位 / 非档位名（manual、verify）→ allow_switch。

    ⚠ 2026-12-13：用户明确 20:35 是当天最后一档、再往后的数据不需要 → 撤掉 21:55 封盘档。
      封盘档专用的「按档位查表锁定」换成上面这条按时刻判的规则：末档的补跑、夜里的兜底补跑
      在换期之后才起跑，按源站走会采到下一期（当天最终包没补上，还把末档记成已完成）。
    """
    name = str(slot or "").split("(")[0].strip()
    if _slot_minute(name) is None:
        return "allow_switch"
    _now = (now or beijing_now()).astimezone(_BJ)
    _last = ((os.environ.get("HUB_SLOTS") or "").split() or [""])[-1]
    if (name == _last
            or _now.hour * 60 + _now.minute >= SWITCH_GUARD_MIN
            or slot_day(slot, _now).date() != _now.date()):
        return "keep_ledger"
    return "allow_switch"


def slot_day(slot: str, now: datetime | None = None) -> datetime:
    """档位所属的北京日历日。

    到点之后（含补跑）是今天；**到点之前**触发的只能是手动跑，
    它补的是昨天那一档 → 昨天。期号按日历编号，锁定档位的运行采哪一期由这个日期决定。
    """
    _now = (now or beijing_now()).astimezone(_BJ)
    _name = str(slot or "").split("(")[0].strip()
    try:
        _h, _m = (int(x) for x in _name.split(":")[:2])
    except ValueError:
        return _now
    if _now.hour * 60 + _now.minute < _h * 60 + _m:
        return _now - timedelta(days=1)
    return _now


def calendar_period(day: datetime, caliber_of: int) -> int:
    """日历期号：期号 = 年内第几天。口径跟给定期号 —— 短期号 346，整期号 2026346。"""
    _doy = day.timetuple().tm_yday
    return day.year * 1000 + _doy if int(caliber_of) >= 1_000_000 else _doy


def _display(period: int) -> int:
    """展示口径：整期号 2026322 -> 322。"""
    return int(normalize_period(period)) or int(period)


def _caliber(period: int) -> str:
    return "full" if int(period) >= 1_000_000 else "short"


def beijing_now() -> datetime:
    """北京时间。期号按北京日历编号（2026-12-12 = 346 期 = 年内第 346 天），
    所以凡是「按日期推年份」都必须用北京日历，不能用 runner 本地时区（云端是 UTC）。"""
    return datetime.now(_BJ)


def beijing_year() -> int:
    return beijing_now().year


def plan_period_year(period: int, now: datetime | None = None) -> int:
    """产物目录名 `澳门_<年>_<期>期` 里的年份。

    整期号（aocai/tuku：2027001）年份就在期号里；短期号（dahkg：001）只能按北京日历取当年。
    ⚠ 2026-12-13：workflow 里原有 14 处写死 2026，2027-01-01 起目录会建到去年去。
    """
    period = int(period)
    if period >= 1_000_000:
        return period // 1000
    return int((now or beijing_now()).year)


def state_period_key(period: int, now: datetime | None = None) -> int:
    """按期分文件的状态文件（帖子快照 / 内容指纹快照）用的期号键：一律是整期号。

    ⚠ 2026-12-13：dahkg/tuku 的期号是短期号，文件名以前只带短期号（snapshot_dahkg_320.json）。
    明年同期号（320~365）会读到今年的旧快照 —— 防线3 把去年那一期的帖全算成「丢失」→ 每档都判不通过。
    """
    period = int(period)
    return period if period >= 1_000_000 else plan_period_year(period, now) * 1000 + period


def _is_year_rollover(ledger_period: int, period: int, now: datetime) -> bool:
    """短期号跨年：台账还是往年的期，第 1 页已经是新年的期。

    期号 = 年内第几天，所以「365 → 001」数值上变小，但它是换期，不是回退。
    只在下面两种日历条件下成立，其余一律照旧按回退中止：
      · 北京时间的 1 月，页面期号在 1 ~ 今天之间（今年已经到过的那一天）；
        台账 ≥ 32 就不可能是今年 1 月的期（1 月只有 31 天）
      · 北京时间 12 月 31 日（源站 21:35 换期后的当晚补跑），页面是 001~007
        ⚠ 2026-12-13：原来写的是「25 日以后」，比真实换期早了 6 天 ——
          这一周里源站若把期号标成 001~007，回退会被当成跨年放行。收到 31 日当天。
    """
    if ledger_period < 32:
        return False
    if now.tzinfo is not None:
        now = now.astimezone(_BJ)
    if now.month == 1:
        return 1 <= period <= now.day
    if now.month == 12 and now.day >= 31:
        return 1 <= period <= 7
    return False


def _fetch_first_page(source: str) -> list[dict]:
    """抓各源**第 1 页**列表行，统一成 [{"periods": <int>}, ...]。

    · dahkg：直接打 URI_LIST，sortType=1（按时间；`fetch_list_page` 写死 3，不能用）
    · aocai：论坛首页，行内 `qs` 就是整期号
    · tuku ：其列表接口必须带期号 → 先用 resolve_target 拿当期，再抓该期第 1 页；
             拿不到就返回空列表（交给「空页」分支处理）
    """
    if source == "dahkg":
        rows = _list_page(1, 1)
        return [{"periods": int(r.get("periods") or 0)} for r in (rows or [])]
    if source == "aocai":
        from core import forum as forum_mod

        payload = forum_mod.fetch_luntan_page(0, delay=0.05)
        items = forum_mod.parse_list_payload(payload)
        return [{"periods": int(forum_mod.as_int(it.get("qs")) or 0)} for it in (items or [])]
    if source == "tuku":
        from core import scraper

        latest, _year, _last, _page1, _manual = scraper.resolve_target(2, 0.05, 0)
        if not latest:
            return []
        # resolve_target 是该源的权威期号来源 → **先把它作为一条种子行**。
        # 否则「该期还没有帖子 / 源站 502」会被误判成「第1页无期号」→ 无台账时直接中止。
        seeds = [{"periods": int(latest)}]
        # ⚠ 2026-11-25 根因修复（run 45479568938 实测：
        #   「计划 tuku」耗时 5.4 分钟，其中「期号判定」阶段独占 **137 秒**，
        #   日志里有 40+ 条
        #     [网络] /unite49/h5/article/search 第 1/2 次失败（接口返回失败: 操作成功）
        #     [网络] /unite49/h5/article/search 第 1/2 次失败（HTTPSConnectionPool ... Max retries exceeded）
        #   ）：
        #   原来这里调 `fetch_period_posts(49, latest, 1, 0.0)`，
        #   而它内部 `_fetch_period_windows(..., sorts_mode=None)`
        #   → `period_sorts(None)` = (1,0,2,4,5,6,7,8,9,15) **共 10 个排序**
        #   → 为「确认期号」这一个目的发了 10 次列表请求（每次还可能重试 2 轮）
        #   → 20-40 次请求 × 每次 0.7-1.8 秒退避 = 137 秒纯等待。
        #
        #   但期号已经由 resolve_target 拿到（`latest`），这里抓帖子**只是为了
        #   多几条 seed 行**，完全不需要遍历 10 个排序。
        #
        #   修法：改用 `search_page(...)` 单次请求（1 页 1 个排序），
        #         拿到多少 seeds 算多少 —— seed 的作用只是「防止空页被误判」，1 条就够。
        try:
            page_rows = scraper.search_page(2, 1, 1, 0.0, number=int(latest))
        except Exception:  # noqa: BLE001 - 抓帖子失败不影响期号结论
            page_rows = []
        for row in page_rows or []:
            try:
                seeds.append({"periods": int(str(row.get("periods") or row.get("period") or latest))})
            except (TypeError, ValueError):
                seeds.append({"periods": int(latest)})
        return seeds
    raise ValueError(f"未知源：{source}")


def detect_period_safe(
    source: str,
    ledger_path,
    log: Callable[[str], None] | None = None,
    first_page_rows: list[dict] | None = None,
    lock_ledger: bool = False,
    now: datetime | None = None,
    slot: str = "",
) -> dict:
    """安全期号判定：第 1 页唯一性 + 台账锁定（8 种情况，见 v5 任务书阶段 1）。

    与现有 `detect_period` 的关系：**并存**，不改旧函数。
    `first_page_rows` 只为单测注入；生产传 None 时走 `_fetch_first_page(source)`。
    `now` 同理只为单测注入（跨年判定要看日历），生产传 None 取北京时间。
    ⚠ 2026-12-13：短期号跨年（365 → 001）原来会被判成「回退」而中止，
    现在「情况 4」和「情况 5」都先过 `_is_year_rollover`。
    """
    _now = now or beijing_now()
    import json as _json
    from pathlib import Path as _Path

    say = log or (lambda message: None)
    path = _Path(ledger_path)
    ledger = {}
    if path.exists():
        try:
            ledger = _json.loads(path.read_text(encoding="utf-8")) or {}
        except Exception:  # noqa: BLE001 - 台账坏了按「无台账」处理，但要明说
            say(f"[期号] ⚠ 台账 {path.name} 解析失败，按无台账处理")
            ledger = {}
    ledger_period = int(ledger.get("period") or 0)

    rows = first_page_rows if first_page_rows is not None else _fetch_first_page(source)
    periods = {int(r["periods"]) for r in (rows or []) if int(r.get("periods") or 0) > 0}

    # 台账锁定（lock_policy 判 keep_ledger 的运行）：不换期，采的是档位所属日历日的那一期 —— 避免当晚数据被拆成两期
    # ⚠ 2026-12-13：期号 = 年内第几天，这一期由日历唯一确定。原来直接返回台账期号：
    #   台账被 21:30 之后的补跑推到新一期（或白天五档全没发布、停在昨天那一期）时，
    #   锁定的运行会采错的一期，还把档位记成已完成。现在以日历为准：
    #   不一致时明说并纠正，计划阶段随后把纠正后的期号写回台账。
    if lock_ledger and ledger_period:
        _want = calendar_period(slot_day(slot, _now), ledger_period)
        if _want != ledger_period:
            say(f"[期号/{source}] ⚠ 台账期号 {ledger_period} 与档位所属日的期号 {_want} 不一致 → 按日历纠正")
        else:
            say(f"[期号/{source}] 锁定档位：台账期号 {ledger_period} 与日历一致")
        return {"period": int(_want), "display": _display(_want),
                "caliber": _caliber(_want),
                "evidence": {"reason": "锁定档位，按日历用当天期号", "firstPage": sorted(periods),
                             "ledger": ledger_period, "source": source, "code": "locked_ledger"}}

    def _result(period: int, reason: str, **extra) -> dict:
        ev = {"reason": reason, "firstPage": sorted(periods), "ledger": ledger_period,
              "source": source, "code": extra.pop("code", "")}
        ev.update(extra)
        say(f"[期号/{source}] {reason} → 采用 {period}（展示 {_display(period)} 期）")
        return {"period": int(period), "display": _display(period),
                "caliber": _caliber(period), "evidence": ev}

    if len(periods) == 1:                                  # 情况 1/2/3/4
        # 用 next(iter(...)) 而**不是** pop()：pop 会把唯一元素从集合里删掉，
        # 导致 _result 里的 firstPage=sorted(periods) 变成 []（日志显示「第1页 []」，
        # 实际抓到了数据），abort 消息也会丢掉原始集合。2026-11-18 用户审查发现。
        p = next(iter(periods))
        if not ledger_period:
            return _result(p, "首轮建立基线", code="single_no_ledger")
        if p == ledger_period:
            return _result(p, "与台账一致", code="single_consistent")
        if p > ledger_period:
            return _result(p, f"换期 {ledger_period}→{p}", code="single_greater")
        if _is_year_rollover(ledger_period, p, _now):
            return _result(p, f"跨年换期 {ledger_period}→{p}", code="single_year_rollover")
        raise PeriodAbort(
            f"[期号/{source}] 源站期号回退：台账 {ledger_period} > 当前 {p}（第1页 {sorted(periods | {p})}）"
        )
    if len(periods) > 1:                                   # 情况 5/6
        if ledger_period:
            # 跨年夜的混期页（365 与 001 同时在第 1 页）：新年的期号才是当期
            for q in sorted(periods, reverse=True):
                if _is_year_rollover(ledger_period, q, _now):
                    return _result(q, f"跨年换期 {ledger_period}→{q}（第1页混期，取新年期号）",
                                   code="mixed_year_rollover")
            return _result(ledger_period, "过渡期混期，用台账", code="mixed_ledger")
        pmax = max(periods)
        return _result(pmax, "过渡期无台账取最大", code="mixed_max")
    if ledger_period:                                      # 情况 7
        return _result(ledger_period, "第1页无期号，用台账", code="empty_ledger")
    raise PeriodAbort(f"[期号/{source}] 第1页无期号且无台账，拒绝猜期号")   # 情况 8
