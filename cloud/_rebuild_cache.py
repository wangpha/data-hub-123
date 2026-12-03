"""从已发布产物重建 OCR 缓存池（云端一次性恢复）。

## 为什么需要
2026-12-02 的缓存清理把 4 天累积的 OCR 缓存（938 条目 / 9.99 GB）删到 0，
之后每档只能净增约 236 条，而每期有 12000+ 张图 —— 覆盖速度远远跟不上换期消耗。
实测后果：OCR 命中率 75% → 16%，本片耗时 501s → 1043s（2.08 倍）。

## 数据来源
数据仓 `data/<源>/<期>.tar.gz` 里的 `ocr.json`：
  · sha256        —— 缓存键（与 core/ocr.py::file_sha256 同一算法）
  · evidenceRows  —— OCR 行（y0 / text / score）
  · status / rowCount / targetText / periods

## 用法（云端 workflow 调用）
    python -m cloud._rebuild_cache \
        --store work/store \
        --source dahkg \
        --shards 8 \
        --recent 12 \
        --out work/ocr-cache

## 安全性
· 缓存键仍是图片内容 sha256 —— 命中判据完全不变
· 只重建 status 非 error/not_downloaded/disabled 的条目（等价于原本会写缓存的）
· 版本号精确对齐 core/ocr.py（错一个就会被判定「需修复」而重跑）
"""
from __future__ import annotations

import argparse
import json
import sys
import tarfile
from pathlib import Path

# ⚠ 必须与 core/ocr.py 精确一致，否则缓存会被 _cache_needs_*_recovery 判定需修复
CACHE_VERSION = 2
GRID_VERSION = 2          # _GRID_RECOVERY_VERSION
CIRCLE_VERSION = 1        # _CIRCLED_CELL_VERSION
BALL_ROW_VERSION = 3      # _BALL_ROW_VERSION
COLOR_ROW_VERSION = 1     # _COLOR_ROW_VERSION
NUMBER_ROW_VERSION = 5    # _NUMBER_ROW_REPAIR_VERSION

_SKIP_STATUS = {"error", "not_downloaded", "disabled", "not_processed", "budget_skipped"}


def _rows_from_evidence(evidence) -> list[dict]:
    """evidenceRows → 缓存 rows 结构（box / text / score）。"""
    out: list[dict] = []
    for ev in evidence or []:
        if not isinstance(ev, dict):
            continue
        text = str(ev.get("text") or "").strip()
        if not text:
            continue
        try:
            y0 = float(ev.get("y0") or 0.0)
        except (TypeError, ValueError):
            y0 = 0.0
        try:
            score = float(ev.get("score") or 0.0)
        except (TypeError, ValueError):
            score = 0.0
        out.append({"box": [None, y0, None, y0], "text": text, "score": score})
    return out


def rebuild_from_ocr_json(ocr_json: Path, cache_dir: Path) -> dict:
    stat = {"total": 0, "written": 0, "skip_sha": 0, "skip_status": 0, "skip_exists": 0}
    try:
        data = json.loads(ocr_json.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
    images = data.get("images") if isinstance(data, dict) else None
    if not isinstance(images, list):
        return {"error": "images 不是 list"}

    out_dir = cache_dir / "ocr"
    out_dir.mkdir(parents=True, exist_ok=True)

    for img in images:
        stat["total"] += 1
        if not isinstance(img, dict):
            continue
        sha = str(img.get("sha256") or "").strip()
        if len(sha) != 64:
            stat["skip_sha"] += 1
            continue
        if str(img.get("status") or "").strip() in _SKIP_STATUS:
            stat["skip_status"] += 1
            continue
        path = out_dir / f"{sha}.json"
        if path.exists():
            stat["skip_exists"] += 1
            continue
        rows = _rows_from_evidence(img.get("evidenceRows") or [])
        payload = {
            "cacheVersion": CACHE_VERSION,
            "gridVersion": GRID_VERSION,
            "circleVersion": CIRCLE_VERSION,
            "ballRowVersion": BALL_ROW_VERSION,
            "colorRowVersion": COLOR_ROW_VERSION,
            "numberRowVersion": NUMBER_ROW_VERSION,
            "image": str(img.get("imageUrl") or ""),
            "sha256": sha,
            "createdAt": "2026-12-03 00:00:00",
            "elapsed": 0.0,
            "items": [],
            "rows": rows,
            "rowCount": len(rows),
            "cacheHit": False,
            "_rebuilt": True,
        }
        try:
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            stat["written"] += 1
        except OSError:
            pass
    return stat


def _recent_products(store: Path, source: str, n: int) -> list[Path]:
    """按文件名期号倒序取最近 n 个产物。"""
    base = store / "data" / source
    if not base.is_dir():
        return []
    files = sorted(base.glob("*.tar.gz"))
    # 文件名形如 澳门_2026_337期.tar.gz —— 按提取的期号数字排序
    def _key(p: Path) -> int:
        digits = "".join(ch if ch.isdigit() else " " for ch in p.stem).split()
        for tok in reversed(digits):
            try:
                return int(tok)
            except ValueError:
                continue
        return 0
    files.sort(key=_key, reverse=True)
    return files[:n]


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--store", required=True, help="数据仓 checkout 根目录")
    ap.add_argument("--source", required=True)
    ap.add_argument("--shards", type=int, default=1,
                    help="复制到几片目录（每片内容相同 —— 缓存是内容寻址，"
                         "每片只读自己的 key，所以必须每片都给全量）")
    ap.add_argument("--recent", type=int, default=12, help="取最近几个产物")
    ap.add_argument("--out", required=True, help="输出根目录（其下生成 sh0/sh1/...）")
    ap.add_argument("--only-shard", type=int, default=-1,
                    help="只生成指定片号（云端并行时用，避免每 job 复制 N 份）")
    args = ap.parse_args(argv)

    store = Path(args.store)
    out_root = Path(args.out)
    tmp = out_root.parent / "_rebuild_tmp"
    tmp.mkdir(parents=True, exist_ok=True)

    products = _recent_products(store, args.source, args.recent)
    print(f"[rebuild] {args.source}: 找到 {len(products)} 个产物（取最近 {args.recent} 个）")
    if not products:
        print("[rebuild] ⚠ 没有产物可重建")
        return 0

    # ① 先重建到单一批量目录（去重天然由 sha 文件名完成）
    base = out_root / "_all"
    grand = {"total": 0, "written": 0, "skip_sha": 0, "skip_status": 0, "skip_exists": 0}
    for tp in products:
        try:
            with tarfile.open(tp, "r:gz") as tf:
                member = None
                for m in tf.getmembers():
                    if m.name.endswith("ocr.json"):
                        member = m
                        break
                if member is None:
                    continue
                fh = tf.extractfile(member)
                if fh is None:
                    continue
                target = tmp / f"{tp.stem}.ocr.json"
                target.write_bytes(fh.read())
        except (OSError, tarfile.TarError) as exc:
            print(f"[rebuild] 跳过 {tp.name}（{type(exc).__name__}）")
            continue

        st = rebuild_from_ocr_json(target, base)
        for k in grand:
            grand[k] += int(st.get(k) or 0)
        print(f"[rebuild] {tp.name}: 累计写入 {grand['written']}")
        try:
            target.unlink()
        except OSError:
            pass

    # ② 复制到各片目录
    #    ⚠ 必须每片都给全量：分片的 cache key 带片号，每片只 restore 自己的那份，
    #      按 sha 取模切分会让每片只看到 1/N 的缓存 → 命中率反而下降 N 倍。
    #      体积代价：N × 单份大小（实测 12 个产物 ≈ 96MB × 8 片 ≈ 770MB，10GB 内可接受）。
    src_ocr = base / "ocr"
    n_files = len(list(src_ocr.glob("*.json"))) if src_ocr.exists() else 0
    if args.only_shard >= 0:
        shard_ids = [args.only_shard]
        print(f"[rebuild] 只生成 sh{args.only_shard}（云端并行模式）")
    else:
        shard_ids = list(range(max(1, args.shards)))
        print(f"[rebuild] 批量目录共 {n_files} 个缓存文件，复制到 {len(shard_ids)} 片…")
    import shutil

    for si in shard_ids:
        dst = out_root / f"sh{si}" / "ocr"
        dst.mkdir(parents=True, exist_ok=True)
        if not src_ocr.exists():
            continue
        for f in src_ocr.glob("*.json"):
            tgt = dst / f.name
            if not tgt.exists():
                try:
                    shutil.copy2(f, tgt)
                except OSError:
                    pass

    print(
        f"[rebuild] 完成：读取 {grand['total']} 条，写入 {grand['written']} 条"
        f"（跳过 sha={grand['skip_sha']} status={grand['skip_status']} 已存在={grand['skip_exists']}）"
    )
    print(f"[rebuild] 每片 {n_files} 个文件，共生成 {len(shard_ids)} 片")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
