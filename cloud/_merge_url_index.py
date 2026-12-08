"""把跨片共享的 URL→sha 索引并入本片缓存池。

## 为什么需要（2026-12-08 实测 69 张已识别的图被重新识别）

URL→sha 索引原先只存在**本片**的 OCR 缓存里（`ocr-pool-<源>-sh<片>`）。
但 plan 的「按用户分组」**跨轮不稳定**（实测分片作者数从 9 变 23、11 变 20），
同一批帖子换片后拿不到索引 → 重新下载 + 重新 OCR。

实测：第二轮 1026 张图里有 69 张是第一轮已识别的（结果与第一轮逐字相同，
纯性能损失，不是数据错误）。

## 修法
merge 阶段把所有分片的索引按 URL 取并集（`cloud/merge_caches.py`），
存成**不按片隔离**的缓存层；分片启动时恢复它，用本脚本并入本片池。
于是任何分片都能跳过「别的分片识别过的图」的下载。

## 用法
    python3 -m cloud._merge_url_index <本片 .cache/ocr 目录> <跨片 url-index.json>

本片优先：本片的 sha 是本轮实测的，跨片的是上一轮/别的分片的。
索引只影响「是否跳过下载」，判据仍由 `core/ocr.py::ocr_cache_ready` 把关
（缓存不可用 / 会触发复核的图一律照常下载），所以并集不会造成误判。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path


def merge_index(dst_dir: Path, shared_path: Path) -> tuple[int, int, int]:
    """返回 (本片条数, 跨片条数, 合并后条数)。"""
    shared: dict[str, str] = {}
    if shared_path.is_file():
        try:
            data = json.loads(shared_path.read_text(encoding="utf-8"))
            raw = data.get("urls") if isinstance(data, dict) else None
            if isinstance(raw, dict):
                shared = {str(u): str(s) for u, s in raw.items() if u and s}
        except (OSError, ValueError):
            shared = {}

    dst = dst_dir / "url-index.json"
    own: dict[str, str] = {}
    if dst.is_file():
        try:
            data = json.loads(dst.read_text(encoding="utf-8"))
            raw = data.get("urls") if isinstance(data, dict) else None
            if isinstance(raw, dict):
                own = {str(u): str(s) for u, s in raw.items() if u and s}
        except (OSError, ValueError):
            own = {}

    if not shared and not own:
        return 0, 0, 0

    merged = {**shared, **own}
    dst_dir.mkdir(parents=True, exist_ok=True)
    dst.write_text(
        json.dumps({"urls": merged}, ensure_ascii=False), encoding="utf-8"
    )
    return len(own), len(shared), len(merged)


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    dst_dir = Path(argv[1])
    shared_path = Path(argv[2])
    if not dst_dir.is_dir():
        print(f"[索引] 目标目录不存在：{dst_dir}")
        return 0
    own, shared, merged = merge_index(dst_dir, shared_path)
    if merged == 0:
        print("[索引] 本片与跨片索引都为空")
        return 0
    print(f"[索引] {dst_dir}: 本片 {own} + 跨片 {shared} → 合并 {merged} 条")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
