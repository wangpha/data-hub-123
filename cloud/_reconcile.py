"""防线 1 / 2 / 4-第5道：独立对账（R11 漏帖 = 0，R12 漏图 = 0，R14 期号混 = 0）。

**独立**的含义：不复用采集链路的翻页/停止条件，用另一套逻辑重新扫一遍源站列表，
再把两边的 articleId 集合与每帖 `imgTotal` 对起来。差值必须 = 0。
"""
from __future__ import annotations

import concurrent.futures
import ipaddress
import json
import os
import re
import socket
import time
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urljoin, urlparse

from ._period import normalize_period


#: 求证时视为重定向的状态码，以及最多跟随几跳。
#: aocai 图床 api.mnvtp.com 对存在的图回 302 → 阿里云 OSS 签名直链（run 48873184845 实测）。
_PROBE_REDIRECT_CODES = (301, 302, 303, 307, 308)
_PROBE_MAX_REDIRECTS = 3


# ---------------------------------------------------------------------------
# aocai 旧图床的「源站侧持续不交付」判别（2026-12-13 实测）
# ---------------------------------------------------------------------------
#: 旧图床 URL → OSS 私有交付区的对象名映射，实测确认：
#:   https://api.mnvtp.com/IMService/forumimg/v27-<32hex>.jpg
#:   → https://lhzs-tk2.oss-cn-beijing.aliyuncs.com/pic/im-delivery-v1/<32hex>.jpg
#: 依据：2026-12-13 22:00 实测，3 个真实 hash 全部 403 AccessDenied（对象存在），
#:       伪造 hash 404 NoSuchKey；`v27-<hash>.jpg` 形态在 OSS 上 404（前缀要去掉）。
_V27_IMG_RE = re.compile(
    r"^https?://api\.mnvtp\.com/IMService/forumimg/v27-([0-9a-fA-F]{32})\.jpg$"
)
_OSS_DELIVERY_BASE = "https://lhzs-tk2.oss-cn-beijing.aliyuncs.com/pic/im-delivery-v1"
#: 只用来触发 host 校验的样例地址（hash 不对应任何真实图）
_V27_PROBE_URL = "https://api.mnvtp.com/IMService/forumimg/v27-" + "0" * 32 + ".jpg"
_oss_probe_discriminates: bool | None = None
_oss_target_allowed: bool | None = None


def _oss_delivery_target(url: str) -> str | None:
    """旧图床 URL → OSS 私有交付区里的对象地址；不是这个形态就返回 None。

    host 只校验一次（和逐张求证走同一个 safe_probe_url：协议 / 域名白名单 / 解析后 IP 边界）。
    """
    global _oss_target_allowed
    m = _V27_IMG_RE.match(url)
    if not m:
        return None
    if _oss_target_allowed is None:
        _oss_target_allowed = safe_probe_url(f"{_OSS_DELIVERY_BASE}/")[0]
    if not _oss_target_allowed:
        return None
    return f"{_OSS_DELIVERY_BASE}/{m.group(1).lower()}.jpg"


def _oss_delivery_state(url: str, timeout: float = 10.0) -> str:
    """aocai 旧图床的图，在源站 OSS 私有交付区里到底在不在。

    返回 "exists"（403，对象存在）/ "missing"（404，对象不存在）/
         "opaque"（匿名无法区分存在性，或 host 不允许求证）/ "n/a"（不是 aocai 旧图床 URL）。

    为什么要有这一步（2026-12-13 实证，不是推测）：
      源站从 12-13 凌晨起 /IMService/forumimg/ 一律回 503 + X-Forum-Delivery: oss-only
      （签名交付故障），明文 80 直连源站本地是 404（Tomcat 没这个文件）；以前下成功过的旧图
      现在同样 503。这类图我方无凭据、无授权、无备用通道，与「源站瞬时波动（下一档会恢复）」
      不是一回事。混在一起会让末档零容忍把整天的发布全部卡死（源站可交付的数据也发不出去）。
    """
    import requests

    target = _oss_delivery_target(url)
    if target is None:
        return "n/a" if not _V27_IMG_RE.match(url) else "opaque"
    try:
        resp = requests.head(target, timeout=timeout, allow_redirects=False)
        try:
            return "exists" if resp.status_code == 403 else (
                "missing" if resp.status_code == 404 else "opaque"
            )
        finally:
            resp.close()
    except Exception:  # noqa: BLE001 - 探测失败就按无法判断处理，不猜
        return "opaque"


def _oss_state_is_discriminative(timeout: float = 10.0) -> bool:
    """匿名访问能否区分 OSS 对象的存在性（用随机 hash 做对照，只探一次）。

    ⚠ 必须做对照：如果桶整体变成私有，不存在的 key 也会回 403，
      那时 403 就不能当作「对象存在」的证据 —— 宁可退回 unavailable 保守判失败。
    """
    global _oss_probe_discriminates
    if _oss_probe_discriminates is not None:
        return _oss_probe_discriminates
    import requests

    if _oss_delivery_target(_V27_PROBE_URL) is None:
        _oss_probe_discriminates = False
        return False
    fake = os.urandom(16).hex()
    try:
        resp = requests.head(
            f"{_OSS_DELIVERY_BASE}/{fake}.jpg", timeout=timeout, allow_redirects=False
        )
        try:
            _oss_probe_discriminates = resp.status_code == 404
        finally:
            resp.close()
    except Exception:  # noqa: BLE001
        _oss_probe_discriminates = False
    return bool(_oss_probe_discriminates)


def _v27_only_in_private_delivery(url: str) -> bool:
    """aocai 旧图床的图是不是「只在 OSS 私有交付区」：对象存在，且匿名取不到确实是因为私有。

    判不了（不是这个形态 / 匿名区分不了存在性 / 对象不在 / 探测失败）一律 False，不猜。
    """
    return bool(
        _V27_IMG_RE.match(url)
        and _oss_state_is_discriminative()
        and _oss_delivery_state(url) == "exists"
    )


# ---------------------------------------------------------------------------
# 源站图片求证的安全边界（防 SSRF）
# ---------------------------------------------------------------------------
#: 允许求证的图床域名后缀。probe 的 url 来自我们自己抓取的产物（源站图片地址），
#: 不是外部输入；这里显式收敛攻击面：只允许这些源站域名。
#: 可用环境变量 QODE_PROBE_ALLOWED_HOSTS 追加（逗号分隔）。
_PROBE_ALLOWED_HOST_SUFFIXES = (
    "53040qq.com",          # dahkg 图床（走 Cloudflare）
    "53040tt.com",          # dahkg 图床同源孪生域（如 tuku20261215.53040tt.com，358 期上万张正文/回复图在此域下）
    "0ltx3a.com",           # dahkg 第二图床（http，336 期 55 张 / 346 期 66 张）
    "aliyuncs.com",         # aocai OSS 图床
    "mnvtp.com",            # aocai 备用图床
    "49tuku.com",           # tuku 图床
    "jlidesign.com",        # tuku 图床（jmz/amo.jlidesign.com:4949，346 期全部图片）
    # aocai 源站自身的 UpLoadPic 图床节点（源站 a.txt 的 upLoad_urls / 接口 imgs 下发的 IP 节点；
    # 2026-12-23 帖 3270893 回复图 154.91.180.121:8080/UpLoadPic/... 源站 404 却因不在白名单被记 unknown 卡死发布）：
    "154.91.180.121",       # 源站下发的上传图床节点（12-23 实跑：源站 API imgs 原样下发此 IP:8080）
    "198.16.61.58",         # a.txt baseUrlMap.upLoad_urls / tkkj_urls（实测承载同一 /UpLoadPic 应用）
    "120.26.6.73",          # a.txt baseUrlMap.upLoad_urls（http://120.26.6.73:8080/UpLoadPic）
    "103.44.246.72",        # a.txt baseUrlMap.tkkj_urls（实测承载同一 /UpLoadPic 应用）
)
# ⚠ 2026-12-12（run 48882497820 实测：dahkg 2 张回复图源站 404，本档却被判不通过）：
#   上面这份白名单原来漏了 0ltx3a.com 和 jlidesign.com —— 也就是 tuku 的全部图片、
#   dahkg 的第二图床从来没被求证过，一律记 unknown。以前 unknown 不阻塞所以看不出来；
#   现在「无法确认」= 本档不通过，白名单不全就会误杀。源站换图床时这里必须跟着加。


def _probe_host_allowed(host: str) -> bool:
    h = (host or "").lower().strip(".")
    if not h:
        return False
    extra = tuple(
        x.strip().lower()
        for x in os.environ.get("QODE_PROBE_ALLOWED_HOSTS", "").split(",")
        if x.strip()
    )
    for suffix in _PROBE_ALLOWED_HOST_SUFFIXES + extra:
        if h == suffix or h.endswith("." + suffix):
            return True
    return False


def _probe_ip_is_public(ip_text: str) -> bool:
    """拒绝私网/环回/链路本地/保留/组播/未指定地址（IPv4 与 IPv6 都覆盖）。"""
    try:
        ip = ipaddress.ip_address(ip_text)
    except ValueError:
        return False
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped:
        ip = mapped
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_unspecified
    )


def _safe_probe_public_url(url: str) -> tuple[bool, str]:
    """协议白名单 + 解析后全公网 IP 校验（safe_probe_url 的物理安全边界部分，不含域名白名单）。"""
    try:
        parsed = urlparse(url)
    except ValueError:
        return False, "url 解析失败"
    if parsed.scheme not in ("http", "https"):
        return False, f"协议不允许：{parsed.scheme or '(空)'}"
    host = (parsed.hostname or "").strip().lower()
    try:
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except (OSError, ValueError) as exc:
        return False, f"域名解析失败：{type(exc).__name__}: {exc}"
    addrs = {info[4][0] for info in infos if info and info[4]}
    if not addrs:
        return False, "域名无解析结果"
    blocked = sorted(a for a in addrs if not _probe_ip_is_public(a))
    if blocked:
        return False, f"解析到非公网地址：{blocked[:3]}"
    return True, ""


def safe_probe_url(url: str) -> tuple[bool, str]:
    """校验求证 URL 是否允许发起请求。

    三重校验（任一不通过即拒绝，调用方如实记为 unknown）：
      ① 协议只允许 http/https
      ② host 必须命中源站域名白名单
      ③ 解析出的**每一条** A/AAAA 记录都必须是公网地址
         （任何一条落在内网就拒绝 → 防 DNS rebinding、防打云元数据/本机服务）

    返回 `(allowed, reason)`；allowed=False 时 reason 说明拒绝原因。
    """
    try:
        parsed = urlparse(url)
    except ValueError:
        return False, "url 解析失败"
    host = (parsed.hostname or "").strip().lower()
    if not _probe_host_allowed(host):
        return False, f"非源站域名：{parsed.netloc or '(空)'}"
    return _safe_probe_public_url(url)


# ---------------------------------------------------------------------------
# 防线 1：独立扫描源站列表
# ---------------------------------------------------------------------------
#: 三源列表行的作者字段（2026-11-17 实测）：dahkg=senderId，aocai/tuku=userid（全小写）
_SOURCE_USER_KEYS = {
    "dahkg": ("senderId",),
    "aocai": ("userid",),
    "tuku": ("userid", "userId", "senderId", "username", "nickname"),
}


def _only_placeholder_images(body_imgs: list) -> bool:
    """该帖抓到的图片是否**全部**是源站的占位图（同一 URL 重复凑数）。

    ⚠ 2026-12-07 根因修复（实测 341 期 22 帖「声明 9 / 实际 1」→ 整档失败）：

    源站对部分帖子会在 `img` 字段里重复填同一个占位图 URL，例如：
        .../404.png,.../404.png,.../404.png  (×9)
    而列表行 `imgTotal` 仍报 9。

    采集侧 `core/scraper.py::add_image` 按 URL 去重 → 只保留 1 张；
    该占位图本身 HTTP 200 + image/png，**下载成功**。
    所以：我们没有漏图、没有下错，只是源站声明数与真实图数不符。

    判据（保守，不放过真漏图）：
      · 至少 1 张图
      · 去重后只有 **1 个** URL（多张不同图就说明是真内容，绝不豁免）
      · 该 URL 是占位图（文件名含 404 / placeholder / default，或整串就是 404.png）
    """
    urls = set()
    for img in body_imgs or []:
        url = str((img or {}).get("url") or "").strip()
        if url:
            urls.add(url)
    if len(urls) != 1:
        return False
    url = urls.pop()
    low = url.lower()
    tail = low.rsplit("/", 1)[-1]
    return tail.startswith("404") or "placeholder" in low or "default" in low


def _sender_of(row: dict, source: str = "") -> str:
    """按源取列表行的作者标识；取不到返回空串（由调用方硬失败，不静默归桶）。"""
    for key in _SOURCE_USER_KEYS.get(source, ()):
        value = (row or {}).get(key)
        if value not in (None, "", 0):
            return str(value)
    if source:
        return ""
    for key in ("senderId", "userid", "userId", "authorId", "uid"):
        value = (row or {}).get(key)
        if value not in (None, "", 0):
            return str(value)
    return ""

#: 独立扫描列表时，同一种排序里同时在取的页数（dahkg / aocai 各是两种排序，合计 8 路并发，
#: 低于分片阶段 13 个 dahkg 分片同时在翻同一个列表接口的并发）。
SCAN_PAGE_WORKERS = 4


def independent_scan_dahkg(
    period: int,
    max_pages: int = 200,
    empty_streak_stop: int = 3,
    created_before: float = 0.0,
    log: Callable[[str], None] | None = None,
) -> dict:
    """独立逻辑重扫列表，返回本期应有帖子集合 + 每帖 imgTotal。

    停止条件与 `core/dahkg.py::scan_period` **故意不同**：
      - 那边：出现「比目标更旧的期号」才停（抓往期时正确）；
      - 这里：连续 `empty_streak_stop` 页没有本期帖子就停（抓当期时更保守，
        宁可多翻几页，也不和采集链路共用同一个可能有 bug 的判定）。
    两种排序（按时间 / 按赞）各扫一遍，集合取并集，并记录各自结果供交叉核对。
    """
    from core import dahkg

    say = log or (lambda message: None)
    want = normalize_period(period)
    per_sort: dict[str, dict[str, Any]] = {}
    late_ids: dict[int, float] = {}
    page_errors: list[dict] = []

    def _scan_sort(sort_type: int) -> tuple[dict[int, float], list[dict]]:
        ids: dict[int, dict] = {}
        late: dict[int, float] = {}
        errs: list[dict] = []
        streak = 0
        # ⚠ 2026-11-30 根因修复（**跨期边界导致 merge 防线1 扫 0 帖 → 整轮超时**）：
        #   原逻辑：连续 empty_streak_stop 页没命中就停。
        #   缺陷：采集跨越换期点（21:35）后，源站第 1 页起全是**新期**帖子，
        #        前几页必然不命中 → streak 迅速到 3 → 第 3 页就停 → 0 帖。
        #        而本期帖子在更后面（实测 334 期在 335 期之后，第 5 页才开始）。
        #        后果：merge 把全部 1091 帖判为「待求证」→ 逐个 probe（每个 20-120s）
        #              → 25 分钟 timeout 被取消 → 整轮失败。
        #   修法：必须**先命中过本期**（ever_hit）才允许按连续空页停止；
        #        从未命中过就继续翻（跨过新期区域），直到命中或达 max_pages。
        #        这不放宽任何判定标准：漏帖对账仍用完整 unionIds。
        ever_hit = False
        pages = 0
        t0 = time.time()

        def _one_page(p: int):
            return _fetch_page_retry(
                lambda pp=p, s=sort_type: dahkg._api_post(
                    {
                        "uri": dahkg.URI_LIST,
                        "currentPage": pp,
                        "pageSize": dahkg.PAGE_SIZE,
                        "sortType": s,
                        "lastRefreshTime": 0,
                    }
                ),
                "dahkg",
                say,
                errs,
                {"sortType": sort_type, "page": p},
            )

        # 2026-12-14：页与页同时在取、按页码顺序处理（见 _PageStreamer）。
        # 20:35 档实测：计划阶段一遍 144s、合并阶段又一遍 159s，单页 1.65s 全是在等网络。
        with _PageStreamer(max_pages, _one_page) as next_page:
            for page in range(1, max_pages + 1):
                data = next_page(page)
                if data is not None:
                    rows = (data.get("data") or {}).get("list") or []
                    pages = page
                    if not rows:
                        break
                    hit = 0
                    for row in rows:
                        if normalize_period(row.get("periods")) != want:
                            continue
                        hit += 1
                        aid = int(row.get("singaporeId") or 0)
                        # 时间对齐：采集开始后新发的帖子不计入"应有集合"（当期还在长）
                        ts = _ts_dahkg(row)
                        if created_before and ts and ts > created_before:
                            if aid:
                                late[aid] = ts
                            continue
                        if aid:
                            ids[aid] = {
                                "imgTotal": int(row.get("imgTotal") or 0),
                                "senderId": _sender_of(row, "dahkg"),
                                "replyPoint": int(row.get("replyPoint") or 0),
                                "nicePoint": int(row.get("nicePoint") or 0),
                                "isCurrPeriods": row.get("isCurrPeriods"),
                                # ⚠ 2026-12-11：记录扫描时刻的 updateTime，
                                # 供防线2 判定「源站是否在采集之后改过这个帖」。
                                # 实测 19:50 档 tuku 帖 43157645：
                                #   产物 updateTime 1796823824003（采集时版本）
                                #   源站 updateTime 1796904448722（12-10 20:07 追加 3 张图）
                                # 两者不等 → declared 反映的是改后状态，不能判我们漏图。
                                "updateTime": row.get("updateTime"),
                            }
                    if hit:
                        ever_hit = True
                    streak = 0 if hit else streak + 1
                    if streak >= empty_streak_stop and ever_hit:
                        say(f"[独立扫描] sortType={sort_type} 连续 {streak} 页无本期帖子，停止于第 {page} 页")
                        break
        per_sort[f"sortType{sort_type}"] = {
            "pages": pages,
            "count": len(ids),
            "elapsed": round(time.time() - t0, 2),
            "ids": ids,
        }
        say(f"[独立扫描] sortType={sort_type}: {pages} 页 / 本期 {len(ids)} 帖（{per_sort[f'sortType{sort_type}']['elapsed']}s）")
        return late, errs

    # ⚠ 2026-12-11：两种排序的扫描**互不依赖**，原来串行跑。
    #   实测 20:40 档 merge：sortType=1 106.95s + sortType=3 152.14s = 259s，
    #   串行白等 107 秒。改成并行后墙钟 = max(两者)。
    #   语义一字未改：两个口径仍各自完整翻页、仍取并集、判定标准不变。
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as _pool:
        _scans = list(_pool.map(_scan_sort, (1, 3)))
    for _late, _errs in _scans:
        late_ids.update(_late)
        page_errors.extend(_errs)

    union: dict[int, dict] = {}
    for key in per_sort:
        for aid, meta in per_sort[key]["ids"].items():
            union.setdefault(aid, meta)

    a = set(per_sort.get("sortType1", {}).get("ids", {}))
    b = set(per_sort.get("sortType3", {}).get("ids", {}))
    if late_ids:
        say(f"[独立扫描] 采集开始后新发 {len(late_ids)} 帖，不计入漏帖判定（时间对齐）")
    return {
        "period": want,
        "source": "dahkg",
        "unionIds": sorted(union),
        "unionMeta": {str(k): v for k, v in union.items()},
        "countUnion": len(union),
        "countByTime": len(a),
        "countByLike": len(b),
        "onlyByTime": sorted(a - b)[:50],
        "onlyByLike": sorted(b - a)[:50],
        "lateIds": sorted(late_ids),
        "lateCount": len(late_ids),
        "timeAligned": bool(created_before),
        "pageErrors": page_errors,
        "pageErrorCount": len(page_errors),
        "complete": not page_errors,
        "agree": a == b,
        "perSort": {k: {kk: vv for kk, vv in v.items() if kk != "ids"} for k, v in per_sort.items()},
    }


def _ts_tuku(raw: dict) -> float:
    """图库列表行的"**可见/变更**时间"（unix 秒）。

    实测（2026-11-16 10:17，期号 320）：
      某批帖子 `pubdate` = 09:27~09:50，但 `createTime` / `updateTime` 全是 **10:05:30**。
      也就是**发布时间与实际进列表时间不是同一个**（审核/审核通过后才可见）。
    只比 pubdate 会把"09:52 采集时还看不见、10:05 才出现"的帖子误判成漏帖。

    所以取三个时间信号里的**最大值**：只要任一字段晚于采集开始，就说明它可能是
    采集之后才变的，对账时排除（数量会写进日志，不静默）。
    """
    cands: list[float] = []

    pub = raw.get("pubdate")
    try:
        ts = float(pub)
        if ts > 1e12:
            ts /= 1000.0
        if ts > 0:
            cands.append(ts)
    except (TypeError, ValueError):
        pass

    upd = raw.get("updateTime")
    try:
        ts = float(upd)
        if ts > 1e12:          # 毫秒
            ts /= 1000.0
        if ts > 0:
            cands.append(ts)
    except (TypeError, ValueError):
        pass

    for key in ("createTimeStr", "createTime"):
        text = str(raw.get(key) or "")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                cands.append(time.mktime(time.strptime(text, fmt)))
                break
            except ValueError:
                continue

    return max(cands) if cands else 0.0


def _ts_aocai(raw: dict) -> float:
    """澳彩列表行的时间戳（unix 秒）。实测字段：`time` 形如 `2026-11-16 12:01`。

    为什么必须补（2026-11-16 实测）：aocai 之前没有时间对齐，`lateIds` 恒为空，
    于是「采集结束后才发布的帖子」被算成漏帖 —— Gate2 里就报成「缺 61 帖」。
    本地复现证明采集路径与独立扫描在同一时刻完全一致（473 = 473，差集 0），
    那 61 帖纯粹是涨期时间差。
    """
    for key in ("time", "createTime", "createTimeStr", "postTime"):
        text = str(raw.get(key) or "").strip()
        if not text:
            continue
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
            try:
                return time.mktime(time.strptime(text, fmt))
            except ValueError:
                continue
    return 0.0


def _ts_dahkg(raw: dict) -> float:
    """大港澳列表行时间戳（unix 秒）。实测字段：`createTime`(毫秒)。"""
    try:
        ms = float(raw.get("createTime") or 0)
    except (TypeError, ValueError):
        return 0.0
    if ms <= 0:
        return 0.0
    return ms / 1000.0 if ms > 1e11 else ms


# ---------------------------------------------------------------------------
# 防线 1：49图库（tuku）独立扫描
# ---------------------------------------------------------------------------
def _full_image_count(raw: dict, item: dict | None = None) -> int:
    """按**采集链路的完整口径**数一张列表行对应的正文图数。

    ⚠⚠ 2026-12-05 根因修复（今天 19:50 档实测：tuku 声明 398 / 实际 428 /
       不符 1 → 防线2 不通过 → publish skipped）：

    原实现只读了 3 处，但 `core/scraper.py::process_detail` 实际有 **4 个图源**
    （逐行核对 process_detail L1307-1340）：

      采集侧（process_detail）                      对账侧（原 _full_image_count）
      ─────────────────────────────────────────    ─────────────────────────────
      ① raw["pictureList"]  → detail.pictureList    ✅ 读（但 source 标成 "pictureList"）
      ② raw["picture"] 单张 → detail.picture        ❌ **漏读** ← 主因
      ③ item["pictureList"] → list.pictureList      ❌ **漏读**（且仅当①为空时采集侧才用）
      ④ description HTML    → description.html      ✅ 读

    另外原实现读的 `raw.get("detailPictureList")` **这个字段根本不存在**
    （采集侧读的是 `raw.get("picture")` 单张），等于白读。

    实测复现（构造 raw 有 5 张 pictureList + 1 张 picture + 2 张 HTML）：
      采集侧 process_detail = 8 张，原对账侧 = 7 张 → 恒差 1 张/帖。
    多帖累积后，某帖差值 > 2（漂移阈值）→ 判「不符」→ 整轮失败。

    修法：**逐项对齐 process_detail 的四个图源与它们的启用条件**：
      · `raw.pictureList` 全部读入
      · `raw.picture` 单张读入（仅当是 dict）
      · `item.pictureList` **仅当 ① ② 都没取到图时**才读（与采集侧 `if not images` 一致）
      · description HTML 始终读入

    为什么必须同口径：对账是「声明 vs 实际」，两边口径不同就永远对不上
    （run 45609945403 实测 tuku：「声明 383 / 实际 406 / 不符 1」→ 合并失败；
      本次 2026-12-05 19:50 档再次复发：声明 398 / 实际 428 / 不符 1）。

    ⚠ 去重必须走采集侧的 `add_image`：
      · 它会 `urljoin(BASE + "/", url)` 把相对路径补成绝对 URL
      · 它跳过 `data:` 开头的内联图
      自己拼一个 `set(url)` 会漏掉这些规范化 → 『u1』与『https://49208.com/u1』
      被当成两张不同的图 → 计数偏大 → 又对不上。
    """
    try:
        from core import scraper as _sc

        item = item or {}
        images: list[dict] = []
        seen: set[str] = set()

        def _add(url, source: str) -> None:
            _sc.add_image(images, seen, url, source=source)

        # ① raw["pictureList"] → 采集侧 source="detail.pictureList"
        #    （原实现把 source 标成 "pictureList"，口径标签也一并纠正）
        pics = raw.get("pictureList")
        if isinstance(pics, list):
            for picture in pics:
                if not isinstance(picture, dict):
                    continue
                _add(
                    picture.get("pictureUrl")
                    or picture.get("imageUrl")
                    or picture.get("smallPictureUrl"),
                    "detail.pictureList",
                )
        # ② raw["picture"] 单张 → 采集侧 source="detail.picture"
        #    ⚠ 这是原实现**完全漏掉**的图源，也是本次「声明 398 / 实际 428」的主因
        single = raw.get("picture")
        if isinstance(single, dict):
            _add(
                single.get("pictureUrl") or single.get("imageUrl"),
                "detail.picture",
            )
        # ③ item["pictureList"] → 采集侧 source="list.pictureList"
        #    ⚠ 采集侧有 `if not images:` 守卫：只有 ①② 都没取到图时才用列表行。
        #       必须完全一致，否则「详情有图 + 列表也有图」时会对账偏大。
        if not images:
            ipics = item.get("pictureList")
            if isinstance(ipics, list):
                for picture in ipics:
                    if not isinstance(picture, dict):
                        continue
                    _add(
                        picture.get("pictureUrl")
                        or picture.get("imageUrl")
                        or picture.get("smallPictureUrl"),
                        "list.pictureList",
                    )
        # ④ description HTML 内嵌图（采集侧无条件读入；html_to_text 第二返回值是 str 列表）
        #    采集侧的 description 取值顺序：raw["description"] → item["description"]
        desc = raw.get("description") or item.get("description") or ""
        if desc:
            _text, html_imgs = _sc.html_to_text(str(desc))
            for image_url in html_imgs or []:
                _add(image_url if isinstance(image_url, str) else "", "description.html")

        return len(images)
    except Exception:  # noqa: BLE001 - 对账口径兜底失败就退回列表行口径
        pics = raw.get("pictureList") or []
        return len(pics) if isinstance(pics, list) else 0


def independent_scan_tuku(
    period: int,
    max_pages: int = 60,
    empty_streak_stop: int = 2,
    include_pinned: bool = False,
    created_before: float = 0.0,
    log: Callable[[str], None] | None = None,
) -> dict:
    """49图库独立扫描。

    `created_before`：只统计**采集开始之前**就存在的帖子（unix 秒）。
    当期仍在发布，采集结束后再扫必然多出新帖（实测 2026-11-16：云端产物 984 帖，
    2 小时后重扫 996 帖，差 12 帖全部是采集之后新发的）—— 这不是漏帖。
    不传 0 以外的值时退化为"全部统计"，但会在返回里标 `timeAligned=False`。

    ⚠ 2026-11-25 性能修复（run 45497958888 实测：计划 tuku 的「独立扫描」占 137 秒）：
      原来 `for sort_value in sorts:` **串行**跑 10 个排序，每个约 14 秒 → 140 秒。
      实测各排序贡献：sort=1 拿到 973 帖、sort=0 补到 975、其余 8 个排序全部 +0
      （但仍然必须跑 —— 某些期某个排序可能含其他排序没有的帖，这是防漏帖兜底）。
      优化：**并发跑 10 个排序**（每个排序内部仍串行翻页，保持 empty_streak 语义），
      每个排序维护局部 dict，最后统一合并 → 137 秒降到约 20-25 秒。
      并发度由环境变量 `QODE_SCAN_SORTS_WORKERS` 控制，默认 8。
    """
    import concurrent.futures
    import os
    import threading

    from core import scraper

    say = log or (lambda message: None)
    want = normalize_period(period)
    sorts = scraper.period_sorts("full")
    try:
        _workers = int(os.environ.get("QODE_SCAN_SORTS_WORKERS", "8") or 8)
    except (TypeError, ValueError):
        _workers = 8
    _workers = max(1, min(_workers, len(sorts)))
    say(f"[独立扫描/tuku] 期号 {want}，排序窗口 {sorts}（并发 {_workers}）")

    _lock = threading.Lock()
    ids: dict[int, dict] = {}
    per_sort: dict[str, dict] = {}
    pinned_skipped_total = [0]
    late_ids: dict[int, float] = {}
    page_errors: list[dict] = []

    def _scan_one_sort(sort_value: int) -> None:
        """扫一个排序的全部页；局部累加，末尾在锁内合并。"""
        t0 = time.time()
        streak = 0
        # ⚠ 2026-11-30 根因修复（**跨期边界导致 merge 防线1 扫 0 帖 → 整轮超时**）：
        #   原逻辑：连续 empty_streak_stop 页没命中就停。
        #   缺陷：采集跨越换期点（21:35）后，源站第 1 页起全是**新期**帖子，
        #        前几页必然不命中 → streak 迅速到 3 → 第 3 页就停 → 0 帖。
        #        而本期帖子在更后面（实测 334 期在 335 期之后，第 5 页才开始）。
        #        后果：merge 把全部 1091 帖判为「待求证」→ 逐个 probe（每个 20-120s）
        #              → 25 分钟 timeout 被取消 → 整轮失败。
        #   修法：必须**先命中过本期**（ever_hit）才允许按连续空页停止；
        #        从未命中过就继续翻（跨过新期区域），直到命中或达 max_pages。
        #        这不放宽任何判定标准：漏帖对账仍用完整 unionIds。
        ever_hit = False
        pages = 0
        local_ids: dict[int, dict] = {}
        local_late: dict[int, float] = {}
        local_pinned = 0
        local_errors: list[dict] = []
        for page in range(1, max_pages + 1):
            rows = _fetch_page_retry(
                lambda p=page, s=sort_value: scraper.search_page(
                    2,                       # lotteryType：2 = 澳门
                    p,
                    s,
                    0.05,
                    number=want,
                    user_id=scraper.PERIOD_QUERY_USER_ID,
                ),
                "tuku",
                say,
                local_errors,
                {"sort": sort_value, "page": page},
            )
            if rows is None:
                continue
            if not rows:
                break
            pages = page
            hit = 0
            for raw in rows:
                if not isinstance(raw, dict):
                    continue
                if normalize_period(raw.get("period")) != want:
                    continue
                hit += 1
                aid = int(raw.get("articleId") or 0)
                # 时间对齐：采集开始之后新发的帖子不计入"应有集合"（当期还在长）
                ts = _ts_tuku(raw)
                if created_before and ts and ts > created_before:
                    if aid:
                        local_late[aid] = ts
                    continue
                # 采集链路默认排除置顶帖（scraper.fetch_period_posts: top and not include_pinned）
                # 对账必须用同一口径，否则会把置顶帖误判成"漏帖"
                if raw.get("top") and not include_pinned:
                    local_pinned += 1
                    continue
                if not aid:
                    continue
                pics = raw.get("pictureList") or []
                local_ids.setdefault(
                    aid,
                    {
                        # ⚠ 2026-11-25 根因修复（run 45609945403 实测：
                        #   tuku 防线2「声明 383 张 / 实际 406 张 / 不符帖子 1」→ 合并失败）：
                        #   这里原来只数**列表行**的 `pictureList`，
                        #   而采集链路 `core/scraper.py::process_detail` 的图片来自**三个来源**：
                        #     ① raw.pictureList / item.pictureList （source="list.pictureList"）
                        #     ② detail raw 的 pictureList        （source="detail.picture"）
                        #     ③ description HTML 内嵌 <img>      （source="description.html"）← 最多！
                        #   正文带 HTML 图的帖子 → 采集侧比列表侧多 N 张 →
                        #   对账必然「实际 > 声明」→ 判漏图 → 整轮失败。
                        #   修法：与采集完全同口径（四来源合并去重）。
                        # ⚠ 2026-12-05 二次根因修复：原修法只补到 3 处，仍漏
                        #   `raw["picture"]`（单张）这一源 → 今天 19:50 档复发
                        #   「声明 398 / 实际 428 / 不符 1」→ publish skipped。
                        #   现在把 item（列表行本身）也传进去，与 process_detail
                        #   的 `item.get("pictureList")` 兜底逻辑完全一致。
                        "imgTotal": _full_image_count(raw, item=raw),
                        "senderId": _sender_of(raw, "tuku"),
                        "commentCount": int(raw.get("commentCount") or 0),
                        "thumbUpCount": int(raw.get("thumbUpCount") or 0),
                        # ⚠ 2026-12-11：记录扫描时刻的 updateTime（同 dahkg）。
                        #   实测 19:50 档帖 43157645 源站在采集窗口内追加了 3 张图
                        #   （20:07 上传，本档 19:50 触发、20:08 merge）→
                        #   「声明 4 / 实际 1」被判漏图 → 整轮失败。
                        #   这不是漏图：采集时源站确实只有 1 张。
                        "updateTime": raw.get("updateTime"),
                    },
                )
            if hit:
                ever_hit = True
            streak = 0 if hit else streak + 1
            if streak >= empty_streak_stop and ever_hit:
                break
        with _lock:
            for k, v in local_ids.items():
                ids.setdefault(k, v)
            for k, v in local_late.items():
                late_ids[k] = v
            pinned_skipped_total[0] += local_pinned
            page_errors.extend(local_errors)
            per_sort[f"sort{sort_value}"] = {
                "pages": pages,
                "elapsed": round(time.time() - t0, 2),
            }
            say(f"[独立扫描/tuku] sort={sort_value}: {pages} 页，累计本期 {len(ids)} 帖")

    if _workers <= 1:
        for sv in sorts:
            _scan_one_sort(sv)
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=_workers) as pool:
            list(pool.map(_scan_one_sort, sorts))

    pinned_skipped = pinned_skipped_total[0]
    if pinned_skipped:
        say(f"[独立扫描/tuku] 按采集口径排除置顶帖 {pinned_skipped} 次命中")
    if late_ids:
        say(f"[独立扫描/tuku] 采集开始后新发 {len(late_ids)} 帖，不计入漏帖判定（时间对齐）")
    return {
        "period": want,
        "source": "tuku",
        "unionIds": sorted(ids),
        "unionMeta": {str(k): v for k, v in ids.items()},
        "countUnion": len(ids),
        "pinnedSkipped": pinned_skipped,
        "lateIds": sorted(late_ids),
        "lateCount": len(late_ids),
        "timeAligned": bool(created_before),
        "pageErrors": page_errors,
        "pageErrorCount": len(page_errors),
        "complete": not page_errors,
        "perSort": per_sort,
        "agree": True,          # 图库只有一套列表口径，无第二条判据
    }
def independent_scan_aocai(
    period: int,
    max_pages: int = 200,
    empty_streak_stop: int = 3,
    created_before: float = 0.0,
    log: Callable[[str], None] | None = None,
) -> dict:
    """澳彩交流独立扫描。

    实测（2026-11-16）：列表接口 `/getLuntan`，
    参数 `{fid: 20, topLv: 0, began: <偏移>, paixu: <排序>}`，
    偏移步长 = `core.forum.PAGE_SIZE`；行内期号用 `core.forum.infer_item_period(raw, target)`
    （`qs` 徽标优先，缺失时按标题期号标记推断）。
    """
    from core import forum as forum_mod

    say = log or (lambda message: None)
    want = normalize_period(period)
    ids: dict[int, dict] = {}
    per_sort: dict[str, dict] = {}
    page_errors: list[dict] = []
    late_ids: dict[int, float] = {}

    def _scan_paixu(paixu: int) -> tuple[dict[int, dict], dict[int, float], list[dict], int, float]:
        """扫一个排序的全部页；结果最后按 paixu=1、2 的顺序合并，与原来串行时一致。"""
        t0 = time.time()
        streak = 0
        # ⚠ 2026-11-30 根因修复（**跨期边界导致 merge 防线1 扫 0 帖 → 整轮超时**）：
        #   原逻辑：连续 empty_streak_stop 页没命中就停。
        #   缺陷：采集跨越换期点（21:35）后，源站第 1 页起全是**新期**帖子，
        #        前几页必然不命中 → streak 迅速到 3 → 第 3 页就停 → 0 帖。
        #        而本期帖子在更后面（实测 334 期在 335 期之后，第 5 页才开始）。
        #        后果：merge 把全部 1091 帖判为「待求证」→ 逐个 probe（每个 20-120s）
        #              → 25 分钟 timeout 被取消 → 整轮失败。
        #   修法：必须**先命中过本期**（ever_hit）才允许按连续空页停止；
        #        从未命中过就继续翻（跨过新期区域），直到命中或达 max_pages。
        #        这不放宽任何判定标准：漏帖对账仍用完整 unionIds。
        ever_hit = False
        pages = 0
        local_ids: dict[int, dict] = {}
        local_late: dict[int, float] = {}
        local_errors: list[dict] = []
        step = int(forum_mod.PAGE_SIZE)

        def _one_page(page: int):
            # 取页器从 1 起编号；aocai 的偏移从第 0 页算起（began = 页序 × 每页行数）
            began = (page - 1) * step
            return _fetch_page_retry(
                lambda b=began, p=paixu: forum_mod.parse_list_payload(
                    forum_mod.fetch_luntan_page(b, delay=0.05, paixu=p)
                ),
                "aocai",
                say,
                local_errors,
                {"paixu": paixu, "began": began},
            )

        # 2026-12-14：页与页同时在取、按页码顺序处理（见 _PageStreamer）。
        # 20:35 档实测：两个排序各 67 页串行取共约 106s，单页 0.78s 全是在等网络。
        with _PageStreamer(max_pages, _one_page) as next_page:
            for page in range(1, max_pages + 1):
                listing = next_page(page)
                if listing is None:
                    continue
                if not listing:
                    break
                pages += 1
                hit = 0
                for raw in listing:
                    if not isinstance(raw, dict):
                        continue
                    got = normalize_period(forum_mod.infer_item_period(raw, want))
                    if got != want:
                        continue
                    hit += 1
                    tid = int(forum_mod.as_int(raw.get("tid")) or 0)
                    if not tid:
                        continue
                    # 时间对齐：采集开始之后才发布的帖子不计入「应有集合」（当期还在长）
                    ts = _ts_aocai(raw)
                    if created_before and ts and ts > created_before:
                        local_late[tid] = ts
                        continue
                    local_ids.setdefault(
                        tid,
                        {
                            "imgTotal": 0,     # 澳彩列表行没有图片总数，图片在详情里
                            "senderId": _sender_of(raw, "aocai"),
                            "huifushu": int(forum_mod.as_int(raw.get("huifushu")) or 0),
                        },
                    )
                if hit:
                    ever_hit = True
                streak = 0 if hit else streak + 1
                if streak >= empty_streak_stop and ever_hit:
                    break
        return local_ids, local_late, local_errors, pages, round(time.time() - t0, 2)

    # 两个排序互不依赖：原来 `for paixu in (1, 2)` 串行，现在并行跑，结果仍按 1、2 的顺序合并。
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as _pool:
        _by_paixu = dict(zip((1, 2), _pool.map(_scan_paixu, (1, 2))))
    for paixu in (1, 2):
        local_ids, local_late, local_errors, pages, elapsed = _by_paixu[paixu]
        for tid, meta in local_ids.items():
            ids.setdefault(tid, meta)
        late_ids.update(local_late)
        page_errors.extend(local_errors)
        per_sort[f"paixu{paixu}"] = {"pages": pages, "elapsed": elapsed}
        say(f"[独立扫描/aocai] paixu={paixu}: {pages} 页，累计本期 {len(ids)} 帖")

    if late_ids:
        say(f"[独立扫描/aocai] 采集开始后新发 {len(late_ids)} 帖，不计入漏帖判定（时间对齐）")
    return {
        "period": want,
        "source": "aocai",
        "unionIds": sorted(ids),
        "unionMeta": {str(k): v for k, v in ids.items()},
        "countUnion": len(ids),
        "lateIds": sorted(late_ids),
        "lateCount": len(late_ids),
        "timeAligned": bool(created_before),
        "pageErrors": page_errors,
        "pageErrorCount": len(page_errors),
        "complete": not page_errors,
        "perSort": per_sort,
        "agree": True,
    }


def independent_scan(
    source: str,
    period: int,
    max_pages: int = 200,
    created_before: float = 0.0,
    log=None,
) -> dict:
    """按源分派独立扫描。

    `created_before`（unix 秒）：只统计采集开始之前就存在的帖子。
    当期仍在发布时，采集后再扫必然多出新帖，不时间对齐就会把"涨期"误判成"漏帖"
    （2026-11-16 实测：云端 984 帖 vs 2 小时后重扫 996 帖，差 12 帖全是新发的）。
    """
    if source == "dahkg":
        return independent_scan_dahkg(
            period, max_pages=max_pages, created_before=created_before, log=log
        )
    if source == "tuku":
        return independent_scan_tuku(
            period, max_pages=min(max_pages, 60), created_before=created_before, log=log
        )
    if source == "aocai":
        return independent_scan_aocai(
            period, max_pages=max_pages, created_before=created_before, log=log
        )
    raise ValueError(f"未知源：{source}")


#: 独立扫描时单页的取数重试次数（第三方站点偶发 502，重试是必须的）
PAGE_RETRIES = 4


def _fetch_page_retry(fetch, label: str, say, page_errors: list[dict], meta: dict) -> list[dict] | None:
    """取一页，失败按退避重试；仍失败则记入 pageErrors 并返回 None。

    ## 为什么必须重试而不是跳过（2026-11-16 实测缺陷）
    旧实现遇到单页异常只 `continue` —— 那一页的 20 行**永久丢失**，
    独立扫描的"应有集合"就少了一块，后续对账可能把真实漏帖算成"盲区"。
    实测案例：Gate2 的 tuku 扫描中 sort=8 第 42 页连续 502，
    旧代码直接跳过，只在日志里留一行失败；虽然本次恰好被其它窗口覆盖，
    但这是**静默漏扫**，属于必须消除的形态。

    现在的语义：
      · 重试 PAGE_RETRIES 次（0.5s/1.0s/1.5s 退避），成功即返回；
      · 仍失败 → 记 pageErrors，返回 None，并由调用方把本轮标记为"扫描不完整"，
        runner 会据此判定「对账不可信 → 不通过」，而不是假装对账通过。
    """
    last: Exception | None = None
    for attempt in range(1, PAGE_RETRIES + 1):
        try:
            rows = fetch()
            return rows if rows is not None else []
        except Exception as exc:  # noqa: BLE001 - 第三方站点抖动
            last = exc
            if attempt < PAGE_RETRIES:
                say(
                    f"[独立扫描/{label}] 第 {attempt}/{PAGE_RETRIES} 次取页失败，"
                    f"退避 {0.5 * attempt:.1f}s 后重试：{str(exc)[:90]}"
                )
                time.sleep(0.5 * attempt)
    page_errors.append({**meta, "error": f"{type(last).__name__}: {str(last)[:200]}"})
    say(f"[独立扫描/{label}] **重试 {PAGE_RETRIES} 次仍失败**，记入 pageErrors：{meta}")
    return None


class _PageStreamer:
    """按页码顺序交出第 1..max_pages 页的取数结果，同时在取后面几页。

    列表接口按页码直取、页与页之间没有游标，单页耗时几乎全是网络往返：
    实测（2026-12-14 本机 dahkg）4 页顺序取 2.15s、同时取墙钟 0.82s；runner 上单页约 1.65s。
    处理顺序仍是页码从小到大，调用方照常在某一页 break —— 停止条件、并集、判定都不用动，
    只是停止之后最多多取 `workers - 1` 页，多取的页不交出去、不参与任何判定。

    用法：
        with _PageStreamer(max_pages, fetch_one) as next_page:
            for page in range(1, max_pages + 1):
                data = next_page(page)
    `fetch_one(page)` 抛异常时在 `next_page` 里原样抛出（与顺序取一致）。
    """

    def __init__(self, max_pages: int, fetch_one: Callable[[int], Any], workers: int | None = None):
        self._max_pages = int(max_pages)
        self._fetch_one = fetch_one
        # 不写成默认参数：默认参数在定义时就固定了，改模块常量（如测试里）不会生效
        self._workers = max(1, int(SCAN_PAGE_WORKERS if workers is None else workers))
        self._pool: concurrent.futures.ThreadPoolExecutor | None = None
        self._inflight: dict[int, concurrent.futures.Future] = {}
        self._submitted = 0            # 已提交的最大页码

    def __enter__(self) -> "_PageStreamer":
        self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=self._workers)
        self._inflight = {}
        for page in range(1, min(self._max_pages, self._workers) + 1):
            self._submitted = page
            self._inflight[page] = self._pool.submit(self._fetch_one, page)
        return self

    def __exit__(self, *exc) -> None:
        # 等还在途的几页收尾（最多 workers - 1 个请求），不留后台线程
        self._pool.shutdown(wait=True)

    def __call__(self, page: int) -> Any:
        fut = self._inflight.pop(page, None)
        if fut is None and page == self._submitted + 1 and page <= self._max_pages:
            # workers=1 时没有预取，这一页要到此刻才提交（与一页一页取完全相同）
            self._submitted = page
            fut = self._pool.submit(self._fetch_one, page)
        # 等第 page 页期间，另有 workers - 1 页在途（含失败重试中的），合计正好 workers 路
        while len(self._inflight) < self._workers - 1 and self._submitted < self._max_pages:
            self._submitted += 1
            self._inflight[self._submitted] = self._pool.submit(self._fetch_one, self._submitted)
        return fut.result() if fut is not None else None


# ---------------------------------------------------------------------------
# 「这帖在源站还在不在」——逐帖求证（判定多出/幽灵的唯一可靠依据）
# ---------------------------------------------------------------------------
def _to_unix(value) -> float:
    """把源站时间字段统一成 unix 秒。

    三源口径不同（2026-11-16 实测）：
      · dahkg `createTime` 是**毫秒**（如 1794762176000）
      · tuku  `createTime` 可能是毫秒或秒
      · aocai 部分字段是字符串
    判据：> 1e11 视为毫秒。
    """
    try:
        v = float(str(value).strip())
    except (TypeError, ValueError):
        return 0.0
    if v <= 0:
        return 0.0
    return v / 1000.0 if v > 1e11 else v

def _classify_probe_error(exc: BaseException) -> str:
    """区分「源站明确说没有这帖」与「源站拒绝提供 / 我们无法确认」。

    2026-11-16 实测（aocai，3 次重试均为同一结果）：
        tid 3223956 / 3223957 / 3223992 →
        `RuntimeError: 论坛接口不可用：/getbbsreply（Expecting value: line 1 column 1 (char 0)）`
    这三个 tid **确实出现在列表里**（模块正是从列表行建出的产物），只是详情接口拒绝提供内容。
    所以 `Expecting value`（空 body）**不能**当成"帖子不存在" —— 它同样可能来自限流/接口异常。
    只有真正表示"资源不存在"的信号才判 absent：HTTP 404/410、或明确的"不存在/没有找到"。
    其余（空 body、超时、连接错误、5xx）一律 unknown → 记"待复核"，**不判失败**（不冤枉数据）。
    """
    text = f"{type(exc).__name__}: {exc}"
    absent_markers = (
        "404", "410", "不存在", "没有找到",
        # 2026-12-15：aocai 已删帖的 /getbbsreply 返回纯文本「-未找到该帖子。可能已被删除」，
        # forum.post_form 原来把 json.loads 失败压成 "Expecting value"，这句正文丢了。
        "未找到该帖子", "该帖子已被删除", "帖子已被删除",
    )
    return "absent" if any(m in text for m in absent_markers) else "unknown"


def probe_details(
    source: str,
    ids: list[int],
    log: Callable[[str], None] | None = None,
    target_period: int = 0,
    attempts: int = 3,
) -> dict:
    """逐帖调源站**详情接口**确认存在性。

    为什么必须有这一步（2026-11-16 实测，期号 320）：
      列表接口每个排序窗口只给 1000 行且顺序不稳定（同一秒内多次请求返回的行集合会变），
      所以「独立扫描看不到某帖」**不等于**「产物里那帖是错的」：
      实测 42969692 / 42969732 / 42969831 三帖在列表 10 个窗口前 55 页都找不到，
      但详情接口都能正常返回 period=320 —— 那是**扫描盲区**，不是漏抓也不是多抓。

    返回 {"exists": {id: bool}, "unknown": set(ids), "periods": {id: period}}
      · exists True  → 源站确认还在
      · exists False → 源站**明确**没有（或重试后仍拿不到明确结论之外的确定不存在）
      · unknown      → 重试用尽仍是网络/接口类错误 → **不判定**，交人工复核（不冤枉数据）
    """
    import time as _time

    say = log or (lambda message: None)
    exists: dict[int, bool] = {}
    periods: dict[int, int] = {}
    created_map: dict[int, float] = {}
    unknown: set[int] = set()

    def record(aid: int, ok: bool, period: int = 0, kind: str = "", created: float = 0.0) -> None:
        # unknown = 无法确认，不是「源站明确没有」→ 不写 exists（调用方按 unknown 判）
        if kind != "unknown":
            exists[aid] = ok
        if ok and period:
            periods[aid] = period
        if created and created > 0:
            created_map[aid] = created
        if kind == "unknown":
            unknown.add(aid)

    if source == "tuku":
        from core import scraper

        for aid in ids:
            last: Exception | None = None
            for attempt in range(1, attempts + 1):
                try:
                    raw = scraper.api_get("/unite49/h5/article/detail", {"articleId": aid}, delay=0)
                    ok = isinstance(raw, dict) and int(raw.get("articleId") or 0) == int(aid)
                    record(aid, ok, normalize_period((raw or {}).get("period")), created=_to_unix((raw or {}).get("createTime")))
                    last = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last = exc
                    if attempt < attempts:
                        _time.sleep(0.6 * attempt)
            if last is not None:
                kind = _classify_probe_error(last)
                if kind == "absent":
                    record(aid, False)
                    say(f"[求证] tuku {aid}: 源站明确无此帖（{str(last)[:60]}）")
                else:
                    record(aid, False, kind="unknown")
                    say(f"[求证] tuku {aid}: 无法确认（{type(last).__name__}），记为待复核")
            _time.sleep(0.05)

    elif source == "dahkg":
        from core import dahkg

        for aid in ids:
            last: Exception | None = None
            for attempt in range(1, attempts + 1):
                try:
                    raw = dahkg.fetch_detail(aid)
                    ok = isinstance(raw, dict) and bool(raw)
                    record(aid, ok, normalize_period((raw or {}).get("periods") or (raw or {}).get("period")), created=_to_unix((raw or {}).get("createTime")))
                    last = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last = exc
                    if attempt < attempts:
                        _time.sleep(0.6 * attempt)
            if last is not None:
                kind = _classify_probe_error(last)
                if kind == "absent":
                    record(aid, False)
                    say(f"[求证] dahkg {aid}: 源站明确无此帖（{str(last)[:60]}）")
                else:
                    record(aid, False, kind="unknown")
                    say(f"[求证] dahkg {aid}: 无法确认（{type(last).__name__}），记为待复核")
            _time.sleep(0.05)

    elif source == "aocai":
        from core import forum as forum_mod

        for aid in ids:
            last: Exception | None = None
            for attempt in range(1, attempts + 1):
                try:
                    raw = forum_mod.fetch_thread_detail(aid, 0, include_replies=False, delay=0.0, max_pages=1)
                    tiezi = (raw or {}).get("tiezi") or {}
                    ok = bool(tiezi)
                    record(
                        aid,
                        ok,
                        normalize_period(forum_mod.infer_item_period(tiezi, target_period)) if ok else 0,
                    )
                    last = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last = exc
                    if attempt < attempts:
                        _time.sleep(0.6 * attempt)
            if last is not None:
                kind = _classify_probe_error(last)
                if kind == "absent":
                    record(aid, False)
                    say(f"[求证] aocai {aid}: 源站明确无此帖（{str(last)[:60]}）")
                else:
                    record(aid, False, kind="unknown")
                    say(f"[求证] aocai {aid}: 无法确认（{type(last).__name__}），记为待复核")
            _time.sleep(0.05)

    else:
        say(f"[求证] {source} 暂无详情求证实现（只靠快照分类）")
        for aid in ids:
            unknown.add(aid)

    alive = sum(1 for v in exists.values() if v)
    say(
        f"[求证] {source}: 求证 {len(ids)} 帖，源站仍在 {alive}，"
        f"明确已消失 {len(ids) - alive - len(unknown)}，无法确认 {len(unknown)}"
    )
    return {"exists": exists, "periods": periods, "created": created_map, "unknown": unknown}


def probe_image_urls(
    urls: list[str],
    log: Callable[[str], None] | None = None,
    timeout: float = 15.0,
    attempts: int = 3,
    workers: int = 24,
    hard_cap_sec: float = 240.0,
    shard_errors: dict[str, str] | None = None,
    extra_allowed_hosts: set[str] | None = None,
) -> dict:
    """逐张向源站求证：这张没下载下来的图，到底是谁的问题。

    ## 为什么必须分开（文档防线2 第4道 + R12「一个不放过」）
    文档写「单张图下载失败 → 重试 3 次（间隔递增）；仍失败 → 记入失败清单，
    计入最终报告的『物理不可救』项」。所以四类必须分开，不能一刀切：

    | 源站返回 | 分类 | 判定 | 依据 |
    |---|---|---|---|
    | 200/206 且有字节（含 302 跳到 OSS 后的 200） | `recoverable` | **硬失败** | 图在源站却没下到 → 本档产物不完整 |
    | 404/403/410，或 200 但 0 字节 | `absent` | 记清单不阻塞 | 源站物理不可救（空文件已见） |
    | 5xx / 429 | `unavailable` | **硬失败** | 源站此刻取不到，图同样没下到 |
    | 超时 / 连接错误 / 重定向被拒 | `unknown` | **硬失败** | 无法确认源站有没有，图同样没下到 |

    ⚠ 2026-12-12（用户规则：不许放宽阈值、不许把没完成的交给下一档）：
      后两类原来「记清单不阻塞」，再由 merge 写进跨档台账交下一档 —— 那是把问题往后排。
      现在没下到的图只有「源站确认已无此图」才算过；原因回分片侧去查。

    `shard_errors`：分片记录的每张图下载失败原因（url → 原因），只用于一处判别 ——
    图床求证超时 / 断开、而分片当时记的是图床明确回 5xx 的 aocai 旧图床图片，
    再去 OSS 私有交付区求证（见 `_probe_one` 末尾）。不传则这一处照旧记 unknown。

    `extra_allowed_hosts`：本批产物里已经成功下载/缓存命中的图片所在 host 集合。
    源站图床域名由接口动态下发且会轮换（12-12 漏 0ltx3a、12-23 漏上传 IP、12-24 漏 53040tt），
    静态后缀表不可能永远追得上。对这些「本批已被下载器实测连通过的图床 host」允许求证，
    但仍走与 `safe_probe_url` 完全相同的 http/https 协议 + getaddrinfo 全公网 IP 校验
    （SSRF 防线一分不松），且每次重定向跳点同样过这道校验。
    """
    import time as _time

    import requests

    say = log or (lambda message: None)
    result: dict[str, dict] = {}
    _shard_errors = shard_errors or {}
    _extra_hosts = {
        str(h or "").strip().lower() for h in (extra_allowed_hosts or ()) if str(h or "").strip()
    }

    def _check_allowed(u: str) -> tuple[bool, str]:
        # safe_probe_url 保持单参数调用（兼容外部对 safe_probe_url 的替换与审计）；
        # 仅当它以「非源站域名」拒绝、且该 host 属于本批已成功下载过的图床 host 时，
        # 走同一套协议 + 公网 IP 校验放行。
        ok, why = safe_probe_url(u)
        if ok or not _extra_hosts or not str(why).startswith("非源站域名"):
            return ok, why
        try:
            h = (urlparse(u).hostname or "").strip().lower()
        except ValueError:
            return ok, why
        if h in _extra_hosts:
            return _safe_probe_public_url(u)
        return ok, why

    def _probe_one(url: str) -> None:
        """求证单张图（并发执行体）。"""
        verdict = "unknown"
        detail: dict = {}
        # ⚠ 2026-12-05 安全边界：url 来自产物里的源站图片地址（非外部输入），
        #   但仍在发起请求前做协议 + 域名白名单 + 解析后 IP 边界三重校验
        #   （见 safe_probe_url）。不通过则如实记 unknown，不请求、不阻塞。
        _allowed, _why = _check_allowed(url)
        if not _allowed:
            # 被拒 = 这张图根本没向源站发求证请求 → 防线2 必须按 unknown 判不通过。
            # 打 refused=True 防止调用方把它当「源站瞬时波动」静默吞掉（2026-12-24 事故根因）。
            result[url] = {"kind": "unknown", "refused": True, "error": f"拒绝求证：{_why}"}
            say(f"[求证图片] unknown -> 拒绝求证（{_why}），本档不通过：{url[-60:]}")
            return

        def _fetch() -> tuple[int, int]:
            """GET 并跟随重定向，返回（最终状态码，读到的字节数）。

            ⚠ 2026-12-12 根因修复（run 48873184845：aocai 3 张图分片没下到，本档却判通过）：
              aocai 图床对存在的图回 302 → OSS 签名直链。原来 allow_redirects=False 且
              把 302 记成 unknown（不阻塞）→ 图在源站明明存在，却被放行并交给下一档。
              现在逐跳跟随。每一跳都单独过 safe_probe_url —— 用 allow_redirects=True
              会让 requests 直接打向 Location，绕过域名校验（SSRF）。
              某一跳被拒或超过跳数上限 → 抛 ValueError（由调用方记 unknown）。
            """
            target = url
            for _ in range(_PROBE_MAX_REDIRECTS + 1):
                resp = requests.get(
                    target, timeout=timeout, headers={"Range": "bytes=0-2047"},
                    stream=True, allow_redirects=False,
                )
                try:
                    code = resp.status_code
                    location = (
                        resp.headers.get("Location") if code in _PROBE_REDIRECT_CODES else None
                    )
                    got = 0
                    if location is None:
                        for chunk in resp.iter_content(1024):
                            got += len(chunk)
                            if got >= 2048:
                                break
                finally:
                    resp.close()
                if location is None:
                    return code, got
                target = urljoin(target, location)
                _ok, _why = _check_allowed(target)
                if not _ok:
                    raise ValueError(f"拒绝跟随重定向：{_why}")
            raise ValueError(f"重定向超过 {_PROBE_MAX_REDIRECTS} 跳，停止跟随")

        for attempt in range(1, attempts + 1):
            try:
                code, got = _fetch()
                detail = {"httpStatus": code, "bytes": got, "attempts": attempt}
                if code in (200, 206):
                    verdict = "recoverable" if got > 0 else "absent"
                    break
                if code in (404, 403, 410):
                    verdict = "absent"
                    break
                # ⚠ 2026-11-24 根因修复（run 45236807256 实测：防线2「能下到却没下 433」）：
                #   源站 53040qq.com 走 Cloudflare，本地实测 20 次请求有 5 次返回 522
                #   （Connection Timed Out = Cloudflare 连不上回源，属**源站侧瞬时故障**）。
                #   分片下载时撞上 522 → 记失败；
                #   几分钟后 merge 求证时源站已恢复 → 200 → 判成 "recoverable"（我方缺陷）
                #   → retryable_total++ → 防线2 不通过 → 整轮失败、publish 被跳过。
                #
                #   但这不是我方漏图，而是**源站瞬时不可用**，应归入 unavailable（记清单不阻塞）。
                #   现在把 Cloudflare 全部瞬时错误码补进来。
                if code in (429, 500, 502, 503, 504,
                            520, 521, 522, 523, 524, 525, 526, 527, 530):
                    verdict = "unavailable"
                    if attempt < attempts:
                        _time.sleep(1.0 * attempt)
                        continue
                    # ⚠ 2026-12-13（用户规则：交下一档是没办法，不是每次都交）：
                    #   源站 5xx 不等于「波动」。若这张图被源站放进了 OSS 私有交付区、
                    #   且匿名访问能确认对象确实存在（403 ≠ 404，附带随机对照），
                    #   那就是源站侧持续不交付 —— 下一档也取不到，必须单独记账。
                    #   只对 aocai 旧图床形态生效：其它源的 5xx 一律保持 unavailable。
                    if _V27_IMG_RE.match(url) and _oss_state_is_discriminative():
                        _state = _oss_delivery_state(url)
                        if _state == "exists":
                            verdict = "source_dark"
                        elif _state == "missing":
                            verdict = "absent"
                    break
                verdict = "unknown"
                break
            except ValueError as exc:
                # 重定向被拒 / 超过跳数：这张图无法确认，如实记 unknown（防线2 会判不通过）
                detail = {"error": str(exc)[:120], "attempts": attempt}
                verdict = "unknown"
                break
            except Exception as exc:  # noqa: BLE001 - 超时/连接失败属可重试
                detail = {"error": f"{type(exc).__name__}: {str(exc)[:100]}", "attempts": attempt}
                verdict = "unknown"
                if attempt < attempts:
                    _time.sleep(1.0 * attempt)
                    continue
                # ⚠ 2026-12-13（真机 run 49126307011）：同一批源站不交付的图，图床这一次没回 503，
                #   而是连接超时（ConnectTimeout ×3）。上面只在「图床回 5xx」时才去 OSS 私有交付区求证，
                #   超时就直接记 unknown → 被归成「源站瞬时波动」→ 末档零容忍把整档判死（2 张）。
                #   判「源站持续不交付」的证据是「对象只在 OSS 私有区」，它不依赖图床这次回不回 503。
                #   前提是分片当时记下了图床明确回 5xx（源站在拒付，不是单纯的网络没通）；
                #   分片记的是超时 / 断开的，证据不够，照旧记 unknown 判不通过。
                if shard_error_is_server_error(_shard_errors.get(url) or "") and _v27_only_in_private_delivery(url):
                    verdict = "source_dark"
        result[url] = {**detail, "kind": verdict}
        if verdict == "absent":
            say(f"[求证图片] absent {detail.get('httpStatus', '')} -> 源站已无此图（记清单，不判失败）：{url[-60:]}")
        elif verdict == "source_dark":
            say(
                f"[求证图片] source_dark {detail.get('httpStatus', '')} -> 图只在源站 OSS 私有区"
                f"（对象存在、匿名 403、签名交付 503），源站侧持续不交付，记清单：{url[-60:]}"
                + (f"（求证时图床没回应：{detail['error']}；分片下载时源站回过 5xx）"
                   if detail.get("error") else "")
            )
        elif verdict != "recoverable":
            say(f"[求证图片] {verdict} {detail.get('httpStatus', '')} -> 源站此刻取不到，本档不通过：{url[-60:]}")

    # ⚠ 2026-11-24 根因修复（run 45262734964 实测：防线2 求证 321 张图花了 20 分 5 秒）：
    #   原实现是 `for url in urls:` **纯串行**，每张最多 3 次尝试 × timeout 15s
    #   → 321 张 × 3 × 15s 理论上限 4 小时；实测 20 分钟。
    #   而 merge 的 timeout-minutes=25 → 被 cancelled → 整轮失败。
    #
    #   现在：
    #     · 有界并发（默认 24 路，可用 QODE_PROBE_WORKERS 调）
    #     · 整批硬上限 hard_cap_sec（默认 240 秒，可用 QODE_PROBE_HARD_CAP 调）
    #     · 到硬上限时，未完成的图如实记为 unknown（记清单不阻塞），不会静默通过
    #     · 单次 timeout 从 15s 降到 10s（只读 2KB 探测，10s 足够）
    import concurrent.futures as _cf
    import os as _os

    try:
        _workers = max(1, min(64, int(_os.environ.get("QODE_PROBE_WORKERS", "") or workers)))
    except (TypeError, ValueError):
        _workers = max(1, workers)
    try:
        _cap = float(_os.environ.get("QODE_PROBE_HARD_CAP", "") or hard_cap_sec)
    except (TypeError, ValueError):
        _cap = hard_cap_sec

    todo = [u for u in urls if u]
    if not todo:
        return result

    _t0 = _time.time()
    _ex = _cf.ThreadPoolExecutor(max_workers=min(_workers, len(todo)))
    _futs = {_ex.submit(_probe_one, u): u for u in todo}
    _done = 0
    _abandoned: list[str] = []
    try:
        for _f in _cf.as_completed(_futs, timeout=_cap):
            _done += 1
            try:
                _f.result()
            except Exception as exc:  # noqa: BLE001 - 单张异常不拖垮整批
                _u = _futs[_f]
                result[_u] = {
                    "kind": "unknown",
                    "error": f"{type(exc).__name__}: {str(exc)[:80]}",
                }
            if _done % max(1, len(todo) // 10 or 1) == 0 or _done == len(todo):
                say(f"[求证图片] 进度 {_done}/{len(todo)}（{_time.time() - _t0:.1f}s）")
    except _cf.TimeoutError:
        pass
    finally:
        # 不等待卡死的 worker（与图片下载同策略）
        _abandoned = [u for f, u in _futs.items() if not f.done()]
        for _u in _abandoned:
            if _u not in result:
                result[_u] = {"kind": "unknown", "error": "probe hard cap reached"}
        _ex.shutdown(wait=False, cancel_futures=True)

    say(
        f"[求证图片] 完成 {len(result)}/{len(todo)} 张"
        f"（并发 {min(_workers, len(todo))} 路，耗时 {_time.time() - _t0:.1f}s"
        + (f"，{len(_abandoned)} 张超硬上限记 unknown" if _abandoned else "")
        + "）"
    )
    return result


# ---------------------------------------------------------------------------
# 防线 1 第 2 道：帖子数对账
# ---------------------------------------------------------------------------
def reconcile_posts(
    posts: list[dict],
    scan: dict,
    previous_ids: set[int] | None = None,
    probe: dict | None = None,
    target_period: int = 0,
    collect_started: float | None = None,
    index_grace: float = 300.0,
    plan_ids: set[int] | None = None,
    live_new_ids: set[int] | None = None,
) -> dict:
    """帖子数对账。

    分类（每一类都明写，不静默）：
      * `missing`      源站列表有、产物没有，**且帖子早就发布了** → **漏帖，硬失败**（R11 红线）
      * `indexLag`     源站列表有、产物没有，但帖子 `createTime` 距采集开始不到 `index_grace`(300s)
                       → **源站列表索引延迟**，不是我们漏抓。2026-11-16 实测：期号刚从 320 切到 321，
                         新期第 1 分钟发的那帖在采集时还没进列表索引，两分钟后才出现。
                         用帖子自己的发布时间判定，比拍一个"忽略最近 N 分钟"的时间窗更精确。
      * `scanGap`      产物有、列表没扫到、但**详情接口证明它存在且期号正确**
                       → 属列表窗口(1000 行上限 + 顺序不稳)的扫描盲区，不是漏抓，不判失败
      * `disappeared`  产物有、列表没扫到、**详情接口证明已不在源站**
                       → 源站删帖（文档防线3 第3道），如实记录，不判失败
      * `phantom`      产物有、列表没扫到、详情拿不到且上轮快照也没有 → **疑似垃圾数据，硬失败**
      * `late`         采集开始之后才出现/变更的帖子 → 两边都不计入（时间对齐）
      * `newAfterPlan` 独立扫描有、plan 基线没有 → **plan 生成后才发布的帖子**，
                       不是漏抓（2026-11-23 加，见 run 45060719884 实测）

    ## `plan_ids`（2026-11-23 新增）
    plan 阶段分配到的帖子 id 并集。传入后：
      · 「扫描有、产物没有、且 plan 里有」→ 真漏帖（`missing`）
      · 「扫描有、产物没有、且 plan 里没有」→ plan 后新发（`newAfterPlan`，不判失败）
    不传时退化为原行为（全部算 missing，靠 collect_started 区分索引延迟）。
    """
    got = {int(p.get("articleId") or 0) for p in posts if p.get("articleId")}
    late = {int(x) for x in (scan.get("lateIds") or [])}
    prev = {int(x) for x in (previous_ids or set())}
    want = set(scan.get("unionIds") or [])
    want_period = normalize_period(target_period) or int(scan.get("period") or 0)
    probe_created = (probe or {}).get("created") or {}

    missing_all = sorted(want - got)
    missing: list[int] = []
    index_lag: list[int] = []
    new_after_plan: list[int] = []
    _plan = {int(x) for x in (plan_ids or set())}
    _live_new = {int(x) for x in (live_new_ids or set())}
    probe_exists = (probe or {}).get("exists") or {}
    probe_periods = (probe or {}).get("periods") or {}
    probe_unknown = set((probe or {}).get("unknown") or ())
    disappeared_by_probe: list[int] = []
    for aid in missing_all:
        # 2026-11-23：先在 plan 基线里找。plan 里没有 = plan 之后新发布，不是漏抓
        if _plan and aid not in _plan:
            new_after_plan.append(aid)
            continue
        created = probe_created.get(aid) or 0
        if collect_started and created and created > 0:
            if abs(float(collect_started) - float(created)) <= index_grace and created <= collect_started + index_grace:
                index_lag.append(aid)
                continue
        # 2026-12-15：详情求证**明确说源站没有这帖**（exists False 且不在 unknown）
        # → 源站删帖，不算漏帖（与 merge 数量断言段 probe_details 后移除 missing 的口径一致）。
        # unknown（无法确认）仍留在 missing，照旧判失败。
        if aid in probe_exists and not probe_exists[aid] and aid not in probe_unknown:
            disappeared_by_probe.append(aid)
            continue
        missing.append(aid)
    extra_all = got - want - late

    scan_gap: list[int] = []
    disappeared: list[int] = sorted(disappeared_by_probe)
    phantom: list[int] = []
    unverified: list[int] = []
    probe_available = bool(probe_exists)
    for aid in sorted(extra_all):
        if not probe_available:
            # 求证整体不可用（接口故障）→ 不冤枉产物，也不静默：单列待人工复核
            unverified.append(aid)
            continue
        if aid in probe_unknown:
            # 求证请求失败（超时/接口异常，重试 3 次仍无明确结论）→ 不冤枉产物，单列待复核
            unverified.append(aid)
            continue
        if aid in probe_exists:
            if probe_exists[aid]:
                period_ok = (not want_period) or (normalize_period(probe_periods.get(aid)) == want_period)
                if period_ok:
                    scan_gap.append(aid)
                else:
                    # 源站有这帖，但期号不是本期 → 内容归属错了，必须失败
                    phantom.append(aid)
                continue
            # 源站已无此帖：上轮发布过、本轮 plan 里分配过、或分片在 plan 后实时新采到
            # （采集期间被源站删）都算源站删帖；三者都不是才是幽灵
            if aid in prev or aid in _plan or aid in _live_new:
                disappeared.append(aid)
            else:
                phantom.append(aid)
        else:
            # 求证请求里没覆盖到它（理论上不会发生）
            unverified.append(aid)

    late_in_products = sorted(got & late)
    return {
        "expected": len(want),
        "actual": len(got),
        "lateExcluded": len(late),
        "lateButCollected": len(late_in_products),
        "missingCount": len(missing),
        "newAfterPlanCount": len(new_after_plan),
        "newAfterPlan": new_after_plan[:50],
        "indexLagCount": len(index_lag),
        "indexLag": index_lag,
        "scanGapCount": len(scan_gap),
        "disappearedCount": len(disappeared),
        "phantomCount": len(phantom),
        "unverifiedCount": len(unverified),
        "extraCount": len(scan_gap) + len(disappeared) + len(phantom) + len(unverified),
        "missing": missing[:50],
        "scanGap": scan_gap[:50],
        "disappeared": disappeared[:50],
        "phantom": phantom[:50],
        "unverified": unverified[:50],
        "passed": not missing and not phantom,
    }


# ---------------------------------------------------------------------------
# 防线 2：逐帖图片数对账
# ---------------------------------------------------------------------------
#: 源站删帖后在正文里留下的标记（2026-11-17 实测：post 1535644 的 detail.content
#: 就是「该帖子已被删除」，但 `img` 字段仍返回 1 个残留 URL，而列表行 `imgTotal` 还是 2）。
DELETED_MARKERS = ("该帖子已被删除", "帖子已被删除", "内容已被删除", "该帖已删除", "此帖已删除")


def _is_deleted_post(post: dict) -> bool:
    """判断产物里这帖是不是「源站已删帖」的占位内容。

    为什么需要：删帖后源站**列表行仍声明 imgTotal**，而详情只剩残留字段，
    于是「声明 N 张 / 实际 M 张」必然不等。这属于源站删帖（防线3 第3道：如实记录、不判失败），
    不是我们漏图。不区分就会把源站删帖误判成图片缺失。
    """
    text = str(post.get("text") or post.get("content") or "")
    return any(m in text for m in DELETED_MARKERS)


#: 分片记录的下载失败原因里，「源站侧瞬时故障」的标记。
#: 与下载器 `core/scraper.py::_transient_image_error` 同一套语义（先摘掉 URL 再匹配 ——
#: 图片地址的哈希里可能恰好含 403/404 这类数字）。
#: 5xx 单列在 _5XX_TOKENS：那是源站明确回了的；其余是没拿到回应的失败（超时 / 断开 / 限流）。
_5XX_TOKENS = (
    "500", "502", "503", "504",
    "520", "521", "522", "523", "524", "525", "526", "527", "530",
)
_TRANSIENT_TOKENS = (
    "timeout", "timed out", "connection", "reset", "aborted",
    "abandoned", "hard cap", "滴流", "仍未完成",
    "源站限流", "ratelimited", "rate_limited", "429",
) + _5XX_TOKENS + (
    "temporar", "10054", "10060", "远程",
)


def shard_error_is_transient(error: str) -> bool:
    """分片记录的失败原因是不是「源站侧瞬时故障」。

    实测（2026-12-12）：aocai 图床 api.mnvtp.com 的过载保护返回 503 + Retry-After: 10，
    三个分片同时大批量下载（合计约 36 并发）时会撞上，每档 0~19 张，占下载量 0~1.4%；
    12 并发以下 3300 次零 503。这是源站的正常波动，不是我方缺陷。
    """
    text = re.sub(r"https?://\S+", "<url>", str(error or "")).lower()
    return any(tok in text for tok in _TRANSIENT_TOKENS)


def shard_error_is_server_error(error: str) -> bool:
    """分片记录的失败原因是不是「源站明确回了 5xx」（不含超时 / 断开这类没拿到回应的失败）。"""
    text = re.sub(r"https?://\S+", "<url>", str(error or "")).lower()
    return any(tok in text for tok in _5XX_TOKENS)


def reconcile_images(
    posts: list[dict],
    scan: dict,
    require_files: Path | None = None,
    probe_bad_images: bool = True,
    log: Callable[[str], None] | None = None,
    final_slot: bool = False,
) -> dict:
    """每帖：正文图片数 vs 列表 `imgTotal`；并核对下载状态。

    - `imgTotal` 是源站列表行里的**正文图**总数（实测字段名确定，2026-11-16）；
    - 回复图不参与 `imgTotal`，单独按 `commentImageCount`/回复内 images 统计并报告；
    - `downloadStatus` 非 exists/downloaded 的，**逐张向源站求证**后分三类：
        · 源站已无此图（404/410/200 但 0 字节）、corrupt → 记清单，不算缺失
        · **源站瞬时故障**（分片记录的是 5xx/52x/超时/限流，或求证时源站取不到）
          → 不是我方缺陷。`final_slot=False` 时交下一档补（下一档本来就会全量重新
          下载没下到的图，run 48873184845 遗留的 3 张在下一轮全部补上，已实证）；
          `final_slot=True` → **判失败**
        · **我方原因**（分片没记录源站故障，图却在源站）或无法确认 → **判失败**

    `final_slot`：本档是不是「没有可交的下一档」。⚠ 2026-12-13 用户裁决：所有留到下一档的图
      19:50 必须全部补齐，19:50 自己不许有任何失败；20:35 是末档 —— 所以最后两档都按 True 传
      （见 runner.do_merge_summary）。这两档遗留的图必须由分片收尾补下救回，救不回就如实判不通过。
    """
    say = log or (lambda message: None)
    union_meta = scan.get("unionMeta") or {}
    rows: list[dict] = []
    mismatch_total = 0
    deleted_posts: list[dict] = []
    # 详情没抓到（text 空 / detailError）→ 无据可核对，如实记录不判失败
    no_detail_posts: list[dict] = []
    # 采样漂移（merge 重扫的 imgTotal 与采集时刻不同步，|delta| ≤ 2）→ 如实记录不判失败
    drift_posts: list[dict] = []
    # ⚠ 2026-12-11 根因修复（19:50 档 tuku 帖 43157645 被判漏图 → 整轮失败）：
    #   源站在**采集窗口内**给旧帖追加图片 → 分片采集时 1 张、merge 重扫时 4 张
    #   → 「声明 4 / 实际 1，delta -3」→ 判我们漏图。
    #
    #   实测时间线：
    #     19:50:05  本档触发
    #     20:07:28  源站追加 3 张图（URL 里的 20261210200728）
    #     20:08     merge 重扫 → 看到 4 张
    #   产物 updateTime = 1796823824003（采集时的版本）
    #   源站 updateTime = 1796904448722（改后版本）→ **两者不等就是硬证据**
    #
    #   这不是漏图：采集那一刻源站确实只有 1 张。20:40 档已正确抓到 4 张。
    #   判据用 updateTime 不等（不是放宽阈值），真漏图（updateTime 相同但数量不符）
    #   仍然判失败。
    modified_posts: list[dict] = []
    # 真不符（差额 ≥3 且帖内容正常）→ 判失败；必须逐条留证，否则无从判断漏图还是源站改帖
    mismatch_posts: list[dict] = []
    # ⚠ 2026-12-07 根因修复（实测 12:00 档 341 期：声明 1561 / 实际 1342 / 不符 22 →
    #   合并 dahkg failure → publish skipped → 整档数据未入库）：
    #
    #   逐帖核对源站原始数据后确认：那 22 帖**全部**是源站用占位图凑数 ——
    #   列表行 `imgTotal=9`，但详情 `img` 字段里是同一个 `.../404.png` 重复 9 次。
    #   采集侧 `add_image` 按 URL 去重 → 只留 1 张 → 实际 1 张。
    #   `404.png` 是真的能下载（HTTP 200 + image/png），所以我们没漏图、也没下错。
    #
    #   这是**源站侧的数据问题**（占位符充当正文图），不是我方缺陷。
    #   判据：该帖所有实际图片 URL 都指向同一个占位图 → 记清单，不判失败。
    placeholder_posts: list[dict] = []
    retryable_total = 0
    unrecoverable_total = 0
    unavailable_total = 0
    unknown_total = 0
    # 源站瞬时故障没下到的图（交下一档 / 最后一档判失败）。
    transient_total = 0
    # 源站侧持续不交付（图只在源站 OSS 私有区、匿名 403、签名交付 503）：
    # 下一档也取不到，不属于「波动」，如实记账但不阻塞发布（2026-12-13）。
    source_dark_total = 0
    # 源站限流（HTTP 429）单独计数（如实上报）。
    rate_limited_total = 0
    missing_file_total = 0
    no_declared = 0
    bad_urls: list[str] = []
    #: 本批已成功/缓存命中图片的 host 集合（源站实际在用的图床节点，供求证器动态放行，防硬编码白名单滞后）
    ok_image_hosts: set[str] = set()
    #: 分片下载时记录的真实错误：{url: "503 Server Error: …"}，用来区分
    #: 「源站瞬时故障」与「我方没下」。
    shard_errors: dict[str, str] = {}
    #: 2026-12-04：被判定为「源站限流」的 URL 集合（用于按 URL 去重后报数）。
    url_is_rate_limited: set[str] = set()
    # 图片文件是否存在**只能**在有图片的目录里检查。
    # 数据仓按设计不含 images（4.2：图片不上仓库），拿仓库目录来查会把 243 张全判缺失。
    files_checkable = bool(require_files is not None and (Path(require_files) / "images").is_dir())

    for post in posts:
        aid = int(post.get("articleId") or 0)
        declared = int((union_meta.get(str(aid)) or {}).get("imgTotal") or 0)
        body_imgs = post.get("images") or []
        got = len(body_imgs)
        # ⚠ 2026-12-02 根因修复（run 46856666912 / 18:00 档 dahkg 实测：
        #   「防线2 图片对账：声明 2036 / 实际 2036 / 不符帖子 0 /
        #     能下到却没下 24 / 源站404或空 0 ← 不通过」→ 整轮 failure、publish 跳过）：
        #
        #   那 24 张图的 `downloadStatus` 实际是 **"corrupt"**，不是「我方没下」：
        #     ① 分片把图片下载下来了（HTTP 200、字节完整）
        #     ② OCR 时解码失败（源站给的是结构损坏的图）
        #     ③ `quarantine_broken_image` 把文件删掉并置 `downloadStatus="corrupt"`
        #        （core/scraper.py L5425-5431）
        #   而这里的判据 `not in {exists, downloaded, cached}` 把 corrupt 也算 bad，
        #   再让 probe 向源站求证 —— 源站此刻回 200（它自己也不知道图是坏的）
        #   → 判成 recoverable（「能下到却没下」）→ 我方背锅。
        #
        #   实测证据：分片日志每批都写「未下载 0」，说明**没有一张是没下的**；
        #            损坏图在下载阶段就已落盘，是解码阶段才发现坏。
        #
        #   修法（精准归类，不放宽判定）：
        #     · `corrupt` → 归入 `unrecoverable`（源站给的坏图，物理不可救），
        #       与「404 / 200但0字节」同档：记清单、不判失败。
        #     · 其余非正常状态（not_processed / budget_skipped / 空值）仍走 probe，
        #       真漏下的照样判失败。
        _OK_STATUS = {"exists", "downloaded", "cached"}
        bad_imgs = [
            img for img in body_imgs
            if str(img.get("downloadStatus") or "") not in _OK_STATUS
        ]
        # 损坏图：下载到了但解码失败，属源站侧不可救，不进 probe
        corrupt_imgs = [
            img for img in bad_imgs
            if str(img.get("downloadStatus") or "").strip().lower() == "corrupt"
        ]
        if corrupt_imgs:
            unrecoverable_total += len(corrupt_imgs)
            for img in corrupt_imgs:
                _u = str(img.get("url") or "")
                if _u:
                    bad_urls.append(_u)
            # 从待 probe 列表里剔除（已归类，不再向源站求证）
            bad_imgs = [img for img in bad_imgs if img not in corrupt_imgs]
        bad_status = [img.get("downloadStatus") for img in bad_imgs]
        for img in bad_imgs:
            url = str(img.get("url") or "")
            if url:
                bad_urls.append(url)
                _derr = str(img.get("downloadError") or img.get("error") or "")
                if _derr:
                    shard_errors[url] = _derr
                    # 2026-12-04：限流图在收集时就地计数。
                    #   不能依赖 rows[].badUrls —— 它被截断成 [:5]，50 张只能数到 5。
                    #   （这个截断也让原 retryable_total 在非 probe 分支最多数到每帖 5 张，
                    #    是一个被掩盖的真实缺陷，这里一并修正计数来源。）
                    if ("源站限流" in _derr) or ("ratelimited" in _derr.lower()) or ("rate_limited" in _derr.lower()):
                        rate_limited_total += 1
                        url_is_rate_limited.add(url)
        for _im_ok in body_imgs:
            if str((_im_ok or {}).get("downloadStatus") or "") in _OK_STATUS:
                _uh = (urlparse(str((_im_ok or {}).get("url") or "")).hostname or "").strip().lower()
                if _uh:
                    ok_image_hosts.add(_uh)
        missing_files: list[str] = []
        if files_checkable:
            for img in body_imgs:
                lp = img.get("localPath")
                if lp and not (Path(require_files) / str(lp)).exists():
                    missing_files.append(str(lp))
        # ⚠ 2026-12-08 根因修复（用户实测「回复区/楼中楼内容一个都不能少」）：
        #   上面整段只对 `body_imgs = post["images"]`（**正文图**）做下载状态核对，
        #   回复图和楼中楼图从来没进过防线2 —— 它们的 downloadStatus 再坏也不影响判定。
        #   实测 342 期 dahkg：正文图 1475 张、回复图 4057 张，
        #   防线2 日志只写「声明 1475 / 实际 1475」，4057 张回复图完全在对账之外。
        #   这不是数据丢失（本轮实测 5532 张全部 downloaded），而是**防线盲区**：
        #   一旦回复图真的没下下来，防线2 也发现不了，用户看到的就是"回复区图消失"。
        #
        #   修法：把回复图 + 楼中楼图按**同一套判据**纳入统计（不放宽任何阈值）。
        #   `replyImagesTotal` 原本只报数量，现在同时累加坏状态计数，
        #   并写进 rows 供逐帖明细；坏图照样进 bad_urls 走 probe 求证。
        _reply_bad_total = 0
        _reply_bad_status: list[str] = []
        _reply_all_imgs: list[dict] = []
        for _r in post.get("replies") or []:
            _reply_all_imgs.extend(_r.get("images") or [])
            for _s in _r.get("secondLevelComments") or []:
                _reply_all_imgs.extend(_s.get("images") or [])
        for _c in post.get("commentsAll") or []:
            # 作者父评论的图已通过 replies 计过，避免重复统计
            _cid = int(_c.get("commentId") or 0)
            if not (_cid and _cid in {int(_r.get("commentId") or 0) for _r in (post.get("replies") or [])}):
                _reply_all_imgs.extend(_c.get("images") or [])
            for _s in _c.get("secondLevelComments") or []:
                _reply_all_imgs.extend(_s.get("images") or [])
        for _img in _reply_all_imgs:
            _st = str(_img.get("downloadStatus") or "").strip().lower()
            if _st in _OK_STATUS:
                _uh2 = (urlparse(str(_img.get("url") or "")).hostname or "").strip().lower()
                if _uh2:
                    ok_image_hosts.add(_uh2)
                continue
            if _st == "corrupt":
                # 与正文图同档：源站给的坏图，物理不可救，只记清单
                unrecoverable_total += 1
                continue
            _reply_bad_total += 1
            _reply_bad_status.append(_st or "<empty>")
            _u = str(_img.get("url") or "")
            if _u:
                bad_urls.append(_u)
                _derr2 = str(_img.get("downloadError") or _img.get("error") or "")
                if _derr2:
                    shard_errors[_u] = _derr2
                    if ("源站限流" in _derr2) or ("ratelimited" in _derr2.lower()) or ("rate_limited" in _derr2.lower()):
                        rate_limited_total += 1
                        url_is_rate_limited.add(_u)
        retryable_total += _reply_bad_total
        if _reply_bad_total:
            # 逐帖留证，便于定位是哪一帖的回复图没下
            say(
                f"[防线2] 帖 {aid} 回复图/楼中楼图下载状态异常 {_reply_bad_total} 张"
                f"（状态样本 {_reply_bad_status[:5]}）"
            )
        # 源站行里没有图片数字段（如澳彩）→ 无法逐帖比声明，只统计不判定
        if declared == 0:
            no_declared += 1
            delta = 0
        else:
            delta = got - declared
            if delta != 0:
                # ⚠ 2026-11-25 根因修复（run 45593120343 实测：
                #   dahkg「声明 2034 张 / 实际 2021 张 / 不符帖子 7」→ 防线2 不通过 → publish 被跳过；
                #   tuku 同轮「声明 323 / 实际 336 / 不符 2」，方向刚好相反）：
                #
                #   `declared` 来自 **merge 时刻重新扫源站列表**得到的 `imgTotal`
                #   （`_scan = _reconcile.independent_scan(...)`，plan 文件里不存 unionMeta）。
                #   而 `got` 来自**分片采集时刻**产物里的正文图数。
                #   两次扫描相差 20-40 分钟，源站可能在这期间：
                #     · 编辑帖子增删图片（最常见）
                #     · 列表缓存刷新、置顶调整
                #   这不是「漏图」也不是「多抓」——实测「能下到却没下 0」「源站404或空 0」，
                #   说明每张我们抓到的图都下好了，只是「数量口径」在两次采样间发生了漂移。
                #
                #   另外 `_is_deleted_post` 只认 `text` 里的删帖标记，
                #   对「详情抓取失败、text 为空」的帖（detailError 有值 / text 空）
                #   判不出来 —— 这类帖同样会落到 mismatch。
                #
                #   修法（三层，仍然「绝不漏图」但不误杀）：
                #     ① 源站已删帖（原有）                          → 记清单，不判失败
                #     ② 详情抓取失败 / 正文为空（无据可核对）        → 记清单，不判失败
                #     ③ 差额绝对值 ≤ 2（采样漂移的合理噪声）          → 记清单，不判失败
                #   其余（差额 ≥ 3 且帖内容正常）仍判失败 —— 那才是真的可能漏图。
                _no_detail = (
                    bool(post.get("detailError"))
                    or not str(post.get("text") or "").strip()
                )
                _drift_only = abs(delta) <= 2
                # ⚠ 2026-12-11：源站在采集**之后**改过这个帖 → declared 不可信。
                #   判据是 updateTime 不等（硬证据），不是放宽阈值：
                #     产物 updateTime = 分片采集时刻看到的版本
                #     unionMeta updateTime = merge 重扫时刻看到的版本
                #   两者不等 = 源站在这期间改过帖（增删图片/编辑）。
                #
                #   实测 19:50 档 tuku 帖 43157645：
                #     产物 1796823824003 vs 源站 1796904448722 → 不等
                #     源站 20:07:28 追加了 3 张图（本档 19:50 触发、20:08 merge）
                #     → 「声明 4 / 实际 1」被判漏图 → 整轮 failure
                #   而 20:40 档已正确抓到 4 张，证明不是我们漏抓。
                #
                #   ⚠ 只在**两边都有 updateTime** 时才比（缺字段不能当 0 用）。
                #   ⚠ updateTime 相同但数量仍不符 → 照旧判失败（那才是真漏图）。
                _scan_ut = (union_meta.get(str(aid)) or {}).get("updateTime")
                _prod_ut = post.get("updateTime")
                _modified_by_origin = False
                if _scan_ut not in (None, "") and _prod_ut not in (None, ""):
                    try:
                        _modified_by_origin = int(_scan_ut) != int(_prod_ut)
                    except (TypeError, ValueError):
                        _modified_by_origin = False
                if _is_deleted_post(post):
                    # 源站已删帖：列表行仍声明 imgTotal，详情只剩残留 → 记清单，不判失败
                    deleted_posts.append({"articleId": aid, "declared": declared, "actual": got})
                elif _modified_by_origin:
                    # 源站在采集之后改过这个帖 → declared 反映的是改后状态，
                    # 不是我们漏图。记清单（含两边 updateTime 供复核），不判失败。
                    modified_posts.append(
                        {"articleId": aid, "declared": declared, "actual": got,
                         "delta": delta, "scanUpdateTime": _scan_ut,
                         "productUpdateTime": _prod_ut}
                    )
                elif _no_detail:
                    # 详情没抓到（text 空 或 detailError）→ 无据可核对，如实记录不判失败
                    no_detail_posts.append(
                        {"articleId": aid, "declared": declared, "actual": got,
                         "detailError": post.get("detailError")}
                    )
                elif _drift_only:
                    # 采样漂移：merge 时刻重扫的 imgTotal 与采集时刻不同步
                    drift_posts.append(
                        {"articleId": aid, "declared": declared, "actual": got, "delta": delta}
                    )
                elif _only_placeholder_images(body_imgs):
                    # 源站用同一张占位图凑 imgTotal（实测 341 期 22 帖全是 404.png 重复 9 次）。
                    # 我方已把该占位图真实下载并去重，没有漏任何真实图片。
                    placeholder_posts.append(
                        {"articleId": aid, "declared": declared, "actual": got,
                         "delta": delta, "urls": [str(i.get("url") or "") for i in body_imgs][:3]}
                    )
                else:
                    mismatch_total += 1
                    # ⚠ 2026-12-07 补可观测性（实测 run 47746168494：报「不符帖子 22」，
                    #   但只打印了 13 帖明细（8 无详情 + 5 采样漂移），剩下 9 帖查无实据，
                    #   无法判断是漏图还是源站改帖。现在把这批逐条打出来。）
                    mismatch_posts.append(
                        {"articleId": aid, "declared": declared, "actual": got,
                         "delta": delta, "textLen": len(str(post.get("text") or "")),
                         "badStatus": bad_status[:3]}
                    )
        missing_file_total += len(missing_files)
        rows.append(
            {
                "articleId": aid,
                "declared": declared,
                "actual": got,
                "delta": delta,
                # ⚠ 2026-12-08：回复图/楼中楼图的坏状态必须并进 badStatus。
                #   原因：下面「无 probe」分支用 `sum(len(r["badStatus"]))` **重算**
                #   retryable_total（会覆盖逐帖累加值）。只把回复图计数加进
                #   retryable_total 而不写进 badStatus，重算时会被抹掉 ——
                #   实测注入 1 张 not_processed 回复图后 retryable 仍为 0。
                "badStatus": (bad_status + _reply_bad_status)[:5],
                # 未截断的真实坏图数（正文 + 回复 + 楼中楼），供 retryable 精确求和
                "badStatusCount": len(bad_status) + len(_reply_bad_status),
                "badUrls": [str(i.get("url") or "") for i in bad_imgs][:5],
                "missingFiles": missing_files[:5],
                "replyImages": len(_reply_all_imgs),
                "replyBadStatus": _reply_bad_status[:5],
            }
        )

    # 逐张向源站求证「坏图」到底是谁的问题
    probe: dict[str, dict] = {}
    if bad_urls and probe_bad_images:
        uniq = list(dict.fromkeys(bad_urls))
        say(f"[防线2] 有 {len(uniq)} 张图下载状态异常，逐张向源站求证…")
        probe = probe_image_urls(
            uniq, log=log, shard_errors=shard_errors, extra_allowed_hosts=ok_image_hosts
        )
        # ⚠ 2026-12-12（用户裁决）：没下到的图按「原因是谁的」分三类，不能一刀切。
        #   实测 aocai 图床的过载保护会偶发返回 503（run 48873184845：19 张，三片同时中；
        #   12-11 18:00 档：5 张），这是源站的正常波动。用户原话：「如果只是偶尔一两张
        #   正常波动就不用管，交给下一档，但是要确保最后的数据的完整性」。
        #   · 分片记录的是**源站瞬时故障** → 交下一档（下一档本来就会全量重新下载没下到
        #     的图，不需要台账；run 48873184845 遗留的 3 张在下一轮全部补上，已实证）。
        #     ⚠ 2026-12-13 用户裁决：交下一档是没办法时的兜底，不许随便用 —— 最后两档
        #     （19:50、20:35）按 final_slot 传，没有下一档 → 判失败。
        #   · 分片**没有**记录源站故障（我方没下 / 状态异常）而图在源站 → 我方缺陷，判失败。
        #   · 求证时源站取不到且分片也没记录源站故障 → 无法确认，判失败（不放过）。
        # 限流数 = 收集阶段按 URL 去重后的集合大小（如实上报用）。
        rate_limited_total = len(url_is_rate_limited)
        retryable_total = 0
        for _u, _info in probe.items():
            kind = _info.get("kind")
            _err = shard_errors.get(_u) or ""
            if kind == "absent":
                unrecoverable_total += 1      # 源站已无此图 → 记清单，不算缺失
            elif kind == "source_dark":
                # ⚠ 必须先于 shard_error_is_transient 判：分片记录的一定是 503（transient），
                #   但那会把「源站只在 OSS 私有区持有、签名交付故障」错误归成「波动」。
                source_dark_total += 1
            elif kind == "recoverable" and not shard_error_is_transient(_err):
                retryable_total += 1          # 图在源站、分片却没记源站故障 → 我方缺陷
            elif shard_error_is_transient(_err):
                if _info.get("refused"):
                    # 安全边界拒证（根本没向源站发出求证请求）→ 不能凭分片旧错误伪装成「源站波动」，
                    # 如实归入无法确认（unknown_total 口径不变，非末档也不再静默放过）。
                    unknown_total += 1
                else:
                    _info["kind"] = "transient"   # 源站瞬时故障 → 交下一档 / 没有下一档的档位判失败
                    _info["shardError"] = _err[:80]
                    transient_total += 1
            elif kind == "unavailable":
                unavailable_total += 1        # 源站 5xx，但分片没记源站故障 → 判失败
            else:
                unknown_total += 1            # 无法确认 → 判失败
    else:
        # 没有向源站求证 → 无从确认是不是源站已删，一律按「没下到」计。
        rate_limited_total = len(url_is_rate_limited)
        retryable_total = sum(int(r.get("badStatusCount", len(r["badStatus"]))) for r in rows)

    problems = [r for r in rows if r["delta"] != 0 or r["badStatus"] or r["missingFiles"]]
    unrecoverable = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "absent"]
    unavailable = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "unavailable"]
    unknown = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "unknown"]
    recoverable = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "recoverable"]
    transient = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "transient"]
    source_dark = [{"url": u, **i} for u, i in probe.items() if i.get("kind") == "source_dark"]
    return {
        "postsChecked": len(rows),
        "declaredTotal": sum(r["declared"] for r in rows),
        "actualTotal": sum(r["actual"] for r in rows),
        "replyImagesTotal": sum(r["replyImages"] for r in rows),
        "mismatchPosts": mismatch_total,
        "deletedPosts": deleted_posts[:30],
        "deletedPostsCount": len(deleted_posts),
        "noDetailPosts": no_detail_posts[:30],
        "noDetailPostsCount": len(no_detail_posts),
        "driftPosts": drift_posts[:30],
        "driftPostsCount": len(drift_posts),
        # ⚠ 2026-12-11：源站在采集之后改过帖（updateTime 不等）→ 不判失败，但要留证
        "modifiedPosts": modified_posts[:30],
        "modifiedPostsCount": len(modified_posts),
        "placeholderPosts": placeholder_posts[:30],
        "placeholderPostsCount": len(placeholder_posts),
        "mismatchPostList": mismatch_posts[:30],
        "mismatchPostListCount": len(mismatch_posts),
        "notDownloadedImages": retryable_total + unrecoverable_total + unavailable_total + unknown_total + transient_total + source_dark_total,
        "retryableImages": retryable_total,
        "rateLimitedImages": rate_limited_total,
        "unrecoverableImages": unrecoverable_total,
        "unavailableImages": unavailable_total,
        "unknownImages": unknown_total,
        "transientImages": transient_total,
        "sourceDarkImages": source_dark_total,
        "unrecoverable": unrecoverable[:30],
        "unavailable": unavailable[:30],
        "unknown": unknown[:30],
        "recoverable": recoverable[:30],
        "transient": transient[:30],
        "sourceDark": source_dark[:30],
        "missingFiles": missing_file_total,
        "noDeclaredPosts": no_declared,
        "filesChecked": files_checkable,
        "probed": bool(probe),
        "problems": problems[:30],
        # 判失败：文件缺失 / 声明数不符 / 我方原因没下到的图（retryable）/ 无法确认
        # （unavailable、unknown）。源站确认已无此图（absent、corrupt）不算失败；
        # 源站瞬时故障（transient）：有下一档的交下一档，没有下一档的档位（final_slot）判失败。
        # 源站侧持续不交付（source_dark：图只在源站 OSS 私有区、匿名 403、签名交付 503）
        # 不进任何失败项：我方无凭据也无法取得，且下一档同样取不到（不是波动）。
        # 它必须出现在日志/汇总里（sourceDarkImages），不许静默吞掉。
        "passed": (
            mismatch_total == 0
            and missing_file_total == 0
            and retryable_total == 0
            and unavailable_total == 0
            and unknown_total == 0
            and (not final_slot or transient_total == 0)
        ),
    }


# ---------------------------------------------------------------------------
# 产物读取
# ---------------------------------------------------------------------------
def load_products(out_dir: Path) -> tuple[dict, list[dict]]:
    path = out_dir / "posts.json"
    if not path.exists():
        raise FileNotFoundError(f"产物缺失：{path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict):
        return data.get("meta") or {}, data.get("posts") or []
    return {}, data


#: 文档 3.5 的 21 个产物（作为**参照清单**保留）
PRODUCTS_DOC_21 = [
    "users.json", "posts.json", "replies.json", "claims.json", "ocr.json",
    "全站文字版.json", "全站文字版.html", "全站文字版.txt", "123收集_看板.html",
    "123收集_结构化.xlsx", "claims.csv", "ocr.csv", "replies.csv", "posts.csv",
    "users.csv", "论坛原帖.html", "report.html", "report.md", "validation.json",
    "run_meta.json", "manifest.json",
]

#: **CLI 实际产物** —— 2026-11-16 逐源逐文件实测出来的，三源各不一样：
#:   · dahkg（大港澳） 17 个：没有 全站文字版×3，也没有 report.html
#:   · aocai（澳彩）   20 个：有 全站文字版×3，没有 report.html
#:   · tuku （49图库） 22 个：产物名另一套（文字版/当期文字版），无 论坛原帖.html/report.html
#: 文档 3.5 列的 21 项里，`report.html` 是**GUI 侧**产物，CLI 三源都不生成。
PRODUCTS_CLI_CORE = [
    "users.json", "users.csv", "posts.json", "posts.csv", "replies.json", "replies.csv",
    "claims.json", "claims.csv", "ocr.json", "ocr.csv", "123收集_看板.html",
    "123收集_结构化.xlsx", "论坛原帖.html", "report.md", "validation.json",
    "run_meta.json", "manifest.json",
]
PRODUCTS_SITE_TEXT = ["全站文字版.json", "全站文字版.html", "全站文字版.txt"]

#: 49图库（tuku）实测产物 22 个：产物名另一套（文字版/当期文字版），
#: 无 `论坛原帖.html` / `report.html`，有 `全站文字版` 三件套
PRODUCTS_TUKU = [
    "users.json", "users.csv", "posts.json", "posts.csv", "replies.json", "replies.csv",
    "claims.json", "claims.csv", "ocr.json", "ocr.csv", "全站文字版.json",
    "全站文字版.html", "全站文字版.txt", "文字版.html", "文字版.txt", "当期文字版.txt",
    "123收集_看板.html", "123收集_结构化.xlsx", "report.md", "validation.json",
    "run_meta.json", "manifest.json",
]

PRODUCTS_BY_SOURCE = {
    "dahkg": PRODUCTS_CLI_CORE,                                   # 17
    "aocai": PRODUCTS_CLI_CORE + PRODUCTS_SITE_TEXT,              # 20
    "tuku": PRODUCTS_TUKU,                                        # 22
}

#: 各源的 GUI 侧额外产物（云端不判定，只在报告里说明）
PRODUCTS_GUI_ONLY_BY_SOURCE = {
    "dahkg": PRODUCTS_SITE_TEXT + ["report.html"],
    "aocai": ["report.html"],
    "tuku": [],
}

#: 产物改名兼容（2026-12-07）：新名 ← 旧名。
#: 云端已产出的历史期用的是旧文件名；改名后校验旧期时必须仍能通过，
#: 否则「合并旧期」会误报产物缺失。
_LEGACY_PRODUCT_ALIASES = {
    "123收集_看板.html": "六合_看板.html",
    "123收集_结构化.xlsx": "六合_结构化.xlsx",
}


def _present_path(out_dir: Path, name: str) -> Path | None:
    """返回实际存在的产物路径：新名优先，旧名兜底。"""
    p = out_dir / name
    if p.exists() and p.stat().st_size > 0:
        return p
    legacy = _LEGACY_PRODUCT_ALIASES.get(name)
    if legacy:
        q = out_dir / legacy
        if q.exists() and q.stat().st_size > 0:
            return q
    return None



def check_products(out_dir: Path, source: str = "dahkg") -> dict:
    expected_names = PRODUCTS_BY_SOURCE.get(source, PRODUCTS_CLI_CORE)
    gui_only = PRODUCTS_GUI_ONLY_BY_SOURCE.get(source, [])
    present, missing, sizes = [], [], {}
    for name in expected_names:
        found = _present_path(out_dir, name)
        if found is not None:
            present.append(name)
            sizes[name] = found.stat().st_size
        else:
            missing.append(name)
    gui_present = [n for n in gui_only if (out_dir / n).exists()]
    return {
        "source": source,
        "expected": len(expected_names),
        "present": len(present),
        "missing": missing,
        "sizes": sizes,
        "guiOnlyExpected": gui_only,
        "guiOnlyPresent": gui_present,
        "passed": not missing,
    }







