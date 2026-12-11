"""预算模型（A''）：命中率 → 有效秒/次 → 转移决策。

## 为什么需要这个模块（2026-11-19 实测演进）
1. 旧探针（合成图）低估 4.8 倍：合成图 OCR 后 rows=0，rec 阶段不跑
2. 改用 CPU 型号映射后，发现「纯 OCR 值」与 `[diag] 秒/次` 量纲不同（AMD 差 2.3 倍）
3. 试图统一乘 `END_TO_END_FACTOR=2.34` → 被 20 片实测推翻：
   AMD 需 ×2.3，但 Intel 6975P-C 需 ×0.6（真实图兜底测出的 1.56 反而是高估）
4. 最终口径：用 20 片实测的「端到端秒/次」中位做基准，再用**当场测得的缓存命中率**换算

## 核心公式
    hit_rate  = 当场测（数 .cache/ocr/*.json ÷ 本片计划图数）
    miss_cost = (E2E_HISTORY - HIT_RATE_HISTORY × HIT_COST) / (1 - HIT_RATE_HISTORY)
    effective = miss_cost × (1 - hit_rate) + HIT_COST × hit_rate

## HIT_RATE_HISTORY 是 PENDING 假设值（必读）
`HIT_RATE_HISTORY = 0.74` **不是独立实测**，它与 `miss_cost` 构成**循环依赖**：
    1.04（实测 E2E）+ 0.74（假设）→ 反推 miss_cost = 3.99
    3.99（反推值）  + 0.74（假设）→ 再算 effective 当然得回 1.04（数学恒成立）
所以它**无法自我证伪**。真实命中率要等分片上报 `ocrCacheHit/Miss`（任务 4）才能拿到。

**误差方向（2026-11-19 用户纠正，我先写反过）**：
    miss_cost = (E2E - h×HIT_COST) / (1-h)   → **h 越大，miss_cost 越大**
      h=0.50 → 2.08 / h=0.74 → 3.99 / h=0.85 → 6.91 / h=0.90 → 10.36

    真实 h **>** 0.74（假设偏低）→ miss_cost 被**低估** → effective 低估
      → 容量**高估** → **转移偏少** → 分片可能超时被 kill  ← ⚠ **危险侧**
      例：真实 0.85 时 miss_cost 应为 6.91，我们按 3.99 算（低估 1.73 倍）
          → 容量 2242 而真实 1298；若本片 1500 图，我们判「不转移」，
            真实耗时 26 分 > 25 分 timeout → 被 kill
    真实 h **<** 0.74（假设偏高）→ miss_cost 被**高估** → 容量低估 → 过度转移（安全侧）

**所以不确定时应把 h 往高取**（更保守），而不是往低取。

**校准时机**：任务 4 上线后第一轮，用真实 `ocrHitRate` 重算：
    |delta| < 0.05 → 0.74 准确，保留
    delta > 0（真实更高）→ **调高** HIT_RATE_HISTORY（否则容量高估 = 危险）
    delta < 0（真实更低）→ 调低（只是过度转移，安全但浪费 merge）

## 冷启动为什么不需要额外处理
冷启动时 `hit_rate` 是**当场测的 0**（.cache/ocr 空）→ `effective = miss_cost × 1 = 3.99`，
公式本身正确。`HIT_RATE_HISTORY` 只影响 miss_cost 的反推值，不影响冷启动的 effective 计算。
冷启动真正的风险是**物理下限**（1097 图 × 3.99 = 73 分钟 > 容量），由 `decide_transfer` 的
`shortfall` 明确告警，不靠公式掩盖。
"""
from __future__ import annotations

import os
from pathlib import Path

#: 命中缓存一次的固定开销（实测）
HIT_COST: float = 0.005

#: **PENDING 假设值**（见模块 docstring 的循环依赖说明）：最近一轮实测的缓存命中率
# ⚠ 2026-11-23 根因修复（三个独立调查员实测一致）：
#   原值 0.74 是 **PENDING 假设值**（代码自己的注释已承认「不是独立实测、
#   与 miss_cost 循环依赖、无法自我证伪」）。
#
#   实测真实命中率（13 片全量核算，125801 个真实缓存）：
#     15:00 档：36.2%（4054/11212）
#     18:00 档：34.3%（4924/14376）
#   → 真实值 ≈ 35%
#
#   用 0.74 的后果：miss_cost 反推成 3.86 秒（严重低估），
#   effective = 1.04 秒/次 → 预估 1554 图仅需 26.9 分钟（看似在预算内）；
#   实际 0.35 时 effective = 2.53 秒 → 需要 65 分钟 → 24 分钟预算必然超时 → SIGTERM → 数据缺失。
#
#   现在改成实测值 0.35。宁可高估耗时（提前分走 / 提前投降），不要低估（撞死丢数据）。
HIT_RATE_HISTORY: float = 0.35

#: 分片容量利用率。
#:
#: ## 2026-12-08 根因修复（用户实测「341 期内容少三分之二」）
#: 原值 0.6 是 2026-11-19 定的「临时止血」，前提是 **merge 重跑 main() 要 10 分钟**。
#: 现在 merge 是 summary 模式（只汇总，2 分钟），那个前提已经不成立，
#: 但 0.6 一直没调回来 → 分片容量被压到 900 图/片。
#:
#: 实测后果（341 期 20:40 档 shard0 真实日志）：
#:   本片计划 3535 图，容量只给 1080 图 → 只挑 137 帖
#:   而分片实际 9 分 20 秒就跑完了（media 预算 1500s 只用了 342s = 23%）
#:   → 78% 的图从未进入下载/OCR 队列 → 用户看到内容少三分之二
#:
#: 实测吞吐（同一份日志）：media 阶段 513 图 / 342 秒 = **1.50 图/秒**，
#: 跑满 1500s 预算可处理 2250 图/片。
#:
#: 新值 1.0 的含义：**容量 = 时间预算 × 实测吞吐**，不再额外打 4 折。
#: 这不是「放宽阈值」，而是修正一个与实测吞吐不符的假设 —— 分片 job
#: 仍有 `timeout-minutes: 30` + SIGTERM 优雅投降 + unfinished 台账三重兜底，
#: 超时的帖会被下一档/merge 补回，不会静默丢。
USABLE_RATIO: float = 1.0

#: 已验证「不会误截断」的每图成本基线（秒/图）。实测值只在**比基线更乐观**时采用。
#:
#: ## 2026-12-12 依据（run 48759413034 / 48784529254 / 48806926471 实测）
#: 分片容量 = 1800 秒 ÷ 每图成本。merge 每档把「上一轮实测中位」落盘，下一档直接沿用。
#: 但 12:00 是一天里最冷的一档（新期首采 aocai 命中率 15~24%、0.43 秒/图），
#: 这个值拿到 15:00 用会把容量压到 4200~4600 图，而 15:00 最大片上界是 3700~4200 图。
#: 一旦截断：merge 只汇总不补图，aocai 防线2 又是「声明 0 张」查不出来
#: → 帖子被悄悄推到下一档，整轮仍标 success（12-11 18:00 实测这样丢了 328 帖）。
#:
#: 截断在当前流程里没有任何好处，所以容量没有理由比基线更悲观。
#: 基线 = 各源历史最大分片的偏保守实测成本：
#:   dahkg 0.40（最大片 3028 图，实测 0.19~0.48）→ 容量 4500
#:   aocai 0.22（最大片 5801 图，实测 0.04~0.16）→ 容量 8181
#:   tuku  0.50（最大片 1844 图，实测 0.12~0.43）→ 容量 3600
EFFECTIVE_BASELINE: dict[str, float] = {
    "dahkg": 0.40,
    "aocai": 0.22,
    "tuku": 0.50,
}


def cap_measured_effective(source: str, measured: float) -> float:
    """实测每图成本不得超过该源的基线（只允许比基线更乐观）。"""
    base = EFFECTIVE_BASELINE.get(source)
    if base is None:
        return float(measured)
    return min(float(measured), float(base))

#: GitHub runner 池 CPU → **端到端秒/次**（2026-11-19 run 44358492008 的 20 片实测中位）
RUNNER_CPU_E2E_SECONDS: dict[str, float] = {
    "AMD EPYC 7763": 1.040,       # 5 片：1.018/1.043/1.055/1.202/1.275
    "AMD EPYC 9V74": 0.960,       # 3 片：0.846/0.964/1.144
    "Intel Xeon 6975P-C": 0.950,  # 11 片：0.541-1.186（本轮不比 AMD 慢）
    "AMD EPYC 9V45": 1.000,       # 无本轮样本，按 AMD 均值
    "Intel Xeon 8370C": 1.200,    # 无本轮样本
}

#: 未知 CPU 的保守端到端值（慢机上限量级）
UNKNOWN_CPU_E2E_SECONDS: float = 1.500


def read_cpu_model_name() -> str:
    """读本机 CPU 型号名（Linux 读 /proc/cpuinfo；Windows 用 platform 兜底）。"""
    try:
        info = Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace")
        for line in info.splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[-1].strip()
    except OSError:
        pass
    try:
        import platform

        return platform.processor() or platform.machine() or "unknown"
    except Exception:  # noqa: BLE001
        return "unknown"


def normalize_cpu_name(raw: str) -> str:
    """归一化 CPU 型号名，便于与表做子串匹配。

    实测坑（2026-11-19）：`/proc/cpuinfo` 给 `Intel(R) Xeon(R) 6975P-C`，
    表里写 `Intel Xeon 6975P-C` → 直接 `in` 匹配失败 → 11 片 Intel 白走兜底探针。
    """
    t = str(raw or "").replace("(R)", " ").replace("(TM)", " ").replace("(tm)", " ")
    t = t.replace("CPU ", " ").replace("Processor", " ")
    return " ".join(t.split())


def count_cached_ocr(cache_dir: Path | str) -> int:
    """数 `<cache_dir>/ocr/*.json` 的个数（`cache_dir` 就是 `.../.cache` 目录）。

    层2 缓存（`work/ocr-cache/ocr`）在「分片预热」之前已经 `cp -n` 铺回这里，
    所以分片启动时数到的就是可命中的上限。
    """
    ocr_dir = Path(cache_dir) / "ocr"
    if not ocr_dir.exists():
        return 0
    return sum(1 for p in ocr_dir.glob("*.json") if p.is_file())


def count_cached_ocr_unique(cache_dirs: list[Path | str]) -> int:
    """跨多个目录统计 OCR 缓存**唯一**条目数（按文件名去重）。

    ## 为什么必须跨目录（2026-11-19 run 44385229471 实测 bug）
    分片启动时缓存可能在两处：
      ① `work/out/**/.cache/ocr/`  —— workflow 的「铺回」把它拷进来
         但铺回只遍历**已存在的** `.cache` 目录（`find work/out -type d -name .cache`），
         新容器里 work/out 下没有 .cache → 一个都没铺 → 这处为空
      ② `work/ocr-cache/ocr/`      —— actions/cache 层2 直接恢复到这里，**一定有货**
    只数 ① 会得到假的 0%（实测：模型有效 3.64 秒/次，而真实只要 0.87-2.55 秒/次，
    证明有大量命中）。所以两个位置都要数。

    OCR 缓存文件名就是图片 sha256 → 按文件名天然去重。
    """
    names: set[str] = set()
    for d in cache_dirs or []:
        if not d:
            continue
        ocr_dir = Path(d) / "ocr"
        if not ocr_dir.exists():
            continue
        for p in ocr_dir.glob("*.json"):
            if p.is_file():
                names.add(p.name)
    return len(names)


def _resolve_e2e(cpu_model: str, e2e_table: dict[str, float] | None,
                 unknown_e2e: float | None) -> tuple[float, bool, str]:
    table = RUNNER_CPU_E2E_SECONDS if e2e_table is None else e2e_table
    unknown = UNKNOWN_CPU_E2E_SECONDS if unknown_e2e is None else unknown_e2e
    norm = normalize_cpu_name(cpu_model)
    for model, sec in table.items():
        if normalize_cpu_name(model) in norm:
            return float(sec), True, model
    return float(unknown), False, ""


def estimate_effective_seconds(
    cpu_model: str,
    cached_count: int,
    total_images: int,
    *,
    e2e_table: dict[str, float] | None = None,
    unknown_e2e: float | None = None,
    hit_rate_history: float | None = None,
    hit_cost: float | None = None,
    measured_hit_rate: float | None = None,
) -> dict:
    """估算本片「有效秒/次」和命中率。

    ## miss_cost 的来源（必读，用户 2026-11-19 条件①）
        miss_cost = (RUNNER_CPU_E2E_SECONDS[cpu] - HIT_RATE_HISTORY × HIT_COST)
                    / (1 - HIT_RATE_HISTORY)

    ⚠️ `HIT_RATE_HISTORY = 0.74` 是 **PENDING 假设值，不是独立实测**：
       - 它和 miss_cost 是**循环依赖**（1.04 + 0.74 → 3.99，再验证 1.04 当然成立）
       - 真实 hit_rate 要等「分片上报 ocrCacheHit/Miss」（任务 4）才能拿到
       - 误差方向：真实 hit_rate < 0.74 → miss_cost 高估 → effective 高估
                   → 容量低估 → **过度转移（安全侧）**
       - 校准时机：任务 4 上线后第一轮，用真实 ocrHitRate 重算

    返回 dict：`effective` / `hit_rate` / `miss_cost` / `e2e_history` / `cpu_hit` / `cpu_matched`
    """
    hist = HIT_RATE_HISTORY if hit_rate_history is None else float(hit_rate_history)
    hcost = HIT_COST if hit_cost is None else float(hit_cost)

    total = max(0, int(total_images))
    cached = max(0, int(cached_count))
    # ⚠ 口径近似：cached 是**整个层2 缓存的唯一条目数**（跨片/跨源/跨期共享），
    # 而分母是**本片计划图数** → 比值可能远超 1（实测 run 44402947409：本片 63 图 / 层2 缓存 1027 条）。
    #
    # 2026-11-19 血泪教训：若直接 `min(1.0, cached/total)`，命中率会恒等于 100%
    #   → effective = miss_cost×0 + hit_cost = 0.005 秒/次
    #   → 分片容量 = 900/0.005 = 18 万图（等于无限）→ 永不转移
    #   → 分片吃满全部帖，实测跑 24.6 分钟（容量上限 15 分钟形同虚设）
    #
    # 所以按「**不乐观假设**」：缓存再多，也不假设命中率超过历史实测值。
    # 理由：命中率的高估是**危险方向**（effective 低估 → 容量高估 → 分片超时），
    #       而低估计只是过度转移（安全侧）。
    # ⚠ 2026-11-23 口径说明（审计实测：日志曾写「本片 58 图，缓存命中 2641」超图数 45 倍）：
    #   `cached` 是**全局层2 缓存池的唯一条目数**（跨片/跨源/跨期共享），
    #   不是「本片图片里有多少张命中」。
    #   所以 raw_rate = 池大小 / 本片图数 往往 > 1.0，被 min(1.0, …) 截断后
    #   再被 min(…, hist=0.74) 截断 → **恒等于 0.74**（四源实测百分比都一样，就是这个原因）。
    #   这个 hit_rate 仅用于「耗时预算估算」（保守方向正确，不会低估耗时），
    #   不能当作「真实缓存命中率」对外展示。
    #   真实命中率由分片 [OCR] 行的 ocrCacheHit / ocrCacheMiss 上报。
    raw_rate = (cached / total) if total > 0 else 0.0
    # ⚠ 2026-12-11 根因修复（「预算公式自我抵消」，run 48790975642 实测）：
    #   原来调用方把**本轮实测命中率**当 `hit_rate_history` 传进来，而同一变量
    #   既用于反推 miss_cost、又用于加权 effective：
    #       miss_cost = (e2e - h×hcost)/(1-h)
    #       effective = miss_cost×(1-h) + hcost×h  →  = e2e   （h 完全抵消）
    #   实测：h=0.35/0.50/0.71/0.90 全部得 effective=1.0400，容量恒按 e2e 算
    #   → 3045 图判 49 分钟 → 每片只取 51 帖 → 截断 → merge 无图可补 → 整档 failure。
    #
    #   修法：**miss_cost 只由历史常量反推**（E2E 表就是在那个命中率下测的），
    #   本轮实测命中率单独走 `measured_hit_rate`，只用于加权。
    #   这样 e2e=1.04、hist=0.35、实测 71% → effective=0.467（实测中位 0.304），
    #   与「实测每图成本」同一量级，不再高估 3.4 倍。
    if measured_hit_rate is None:
        hit_rate = min(1.0, min(raw_rate, hist))
    else:
        hit_rate = min(1.0, max(0.0, float(measured_hit_rate)))

    e2e, cpu_hit, matched = _resolve_e2e(cpu_model, e2e_table, unknown_e2e)
    denom = max(1e-6, 1.0 - hist)
    miss_cost = max(0.01, (e2e - hist * hcost) / denom)

    if total <= 0:
        effective = 0.0
    else:
        effective = miss_cost * (1.0 - hit_rate) + hcost * hit_rate

    # 条件③：合理范围自检 —— cache_dir 指错（如指到 out_dir 而非 .cache）时立刻抓
    assert 0.0 <= hit_rate <= 1.0, f"hit_rate 越界: {hit_rate}"
    assert 0.01 <= miss_cost <= 30.0, f"miss_cost 越界: {miss_cost}"
    assert 0.001 <= effective <= 30.0 or effective == 0.0, f"effective 越界: {effective}"

    return {
        "effective": effective,
        "hit_rate": hit_rate,
        "hit_rate_raw": raw_rate,
        "miss_cost": miss_cost,
        "e2e_history": e2e,
        "cpu_hit": cpu_hit,
        "cpu_matched": matched,
    }


def decide_transfer(
    total_images: int,
    effective_seconds: float,
    *,
    shard_timeout_s: float = 1500.0,
    merge_timeout_s: float = 1500.0,
    usable_ratio: float | None = None,
) -> dict:
    """决定本片转移多少图给 merge（A'' 三段式）。

    ## 核心原则（用户 2026-11-19 裁决）
    ① 分片用满 `job_timeout × 0.9` 的量 —— 最大化本片产出，同时**永不被 kill**
       （旧逻辑用软预算 1080s，只发挥 72% 的 timeout → 分片少干 2.3 倍的活）
    ② merge 也用满 `merge_timeout × 0.9` —— 最大化补抓能力
    ③ 两部分加起来还不够 → **明确告警「物理下限」**，不掩盖
       （被 kill 时 `unfinished` 已写，merge 至少有数据可补；不转移才是「什么都没写就死」）

    返回 dict：`transfer` / `shortfall` / `shard_capacity` / `merge_capacity` / `reason`
    """
    ratio = USABLE_RATIO if usable_ratio is None else float(usable_ratio)
    eff = max(0.0, float(effective_seconds))
    total = max(0, int(total_images))

    if eff <= 0:
        # 无有效秒/次（如 total=0 或环境异常）→ 不做裁剪，全部自己处理
        return {"transfer": 0, "shortfall": 0, "shard_capacity": total,
                "merge_capacity": 0, "reason": "无有效秒/次，不做预算裁剪"}

    shard_capacity = int(shard_timeout_s * ratio / eff)
    if total <= shard_capacity:
        return {"transfer": 0, "shortfall": 0, "shard_capacity": shard_capacity,
                "merge_capacity": int(merge_timeout_s * ratio / eff),
                "reason": "容量足够，全部分片自己处理"}

    transferable = total - shard_capacity
    merge_capacity = int(merge_timeout_s * ratio / eff)
    transfer = min(transferable, merge_capacity)
    shortfall = transferable - transfer
    if shortfall == 0:
        reason = "正常转移（分片+merge 都能按时完成）"
    else:
        reason = (f"物理下限：{shortfall} 图无人处理"
                  f"（{shortfall * eff / 60:.1f} 分钟的工作量），整轮会失败")
    return {
        "transfer": transfer,
        "shortfall": shortfall,
        "shard_capacity": shard_capacity,
        "merge_capacity": merge_capacity,
        "reason": reason,
    }


def timeouts_from_env() -> tuple[float, float]:
    """从环境变量读分片/merge 的 job timeout（秒），默认 1500（25 分）。"""
    shard = float(os.environ.get("HUB_SHARD_JOB_TIMEOUT", "1500") or 1500)
    merge = float(os.environ.get("HUB_MERGE_JOB_TIMEOUT", "1500") or 1500)
    return shard, merge
