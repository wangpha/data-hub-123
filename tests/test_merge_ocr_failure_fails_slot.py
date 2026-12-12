"""锁住「图有文件但没识别出结果 → 合并必须判本档不通过」。

## 背景（2026-12-13 审计实测）

`do_merge_summary` 的 fullText 还原段只把 `not_processed / budget_skipped` 算作「无缓存」，
而且缺失率要到 30% 以上才判失败；图片 `ocr.status == "error"`（重试 3 轮仍抛异常）
因为「status 非空」被算成「有结果」。把一期的图**全部**改成 error，
合并日志仍是「缺失率 0.0%」并通过、发布。

同一个洞还有一条路：forum.process_media 因时间预算跳过批次时只把图标成 not_processed，
注释里写的「do_shard 把 skippedBatches 写进 unfinished」从未实现（runner.py 零引用），
所以截断不到 30% 的档位会带着没识别的图通过。

merge 是 summary 模式（不做 OCR），「有文件但没结果」没有任何合法情形。
12-12 五档实测：三源 15 个合并的无缓存数全部为 0，分片 OCR 失败 0 张。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))

from cloud import runner  # noqa: E402


# ---------------------------------------------------------------- 单图判据
@pytest.mark.parametrize("ocr", [
    {"status": "error", "error": "识别失败（已重试 3 轮）"},
    {"status": "not_downloaded", "localPath": "images/a.jpg"},
    {"status": " ERROR "},
])
def test_recognition_failure_is_a_gap(ocr):
    assert runner._classify_product_ocr(ocr) == "ocr_failed"


@pytest.mark.parametrize("ocr", [
    {"status": "not_processed", "error": "budget_skipped"},
    {"status": "budget_skipped"},
    {},                                   # 分片没跑 OCR 时留下的空字典
    {"cacheHit": False},                  # 有键但既无 status 也无结果
])
def test_never_processed_is_a_gap(ocr):
    assert runner._classify_product_ocr(ocr) == "nocache"


@pytest.mark.parametrize("ocr", [
    {"status": "explicit", "fullText": "328期：01 02"},
    {"status": "no_text"},                # 跑了，图里确实没字
    {"status": "decorative"},
    {"status": "explicit", "rows": []},   # 11-25 实测：装饰图/纯标题图天然无结构化行
    {"fullText": "只有文字没有状态"},
    {"status": "statistics"}, {"status": "advertisement"}, {"status": "reference"},
    {"status": "inherited"}, {"status": "inferred_row"}, {"status": "no_target"},
])
def test_recognized_images_have_results(ocr):
    assert runner._classify_product_ocr(ocr) == "ok"


# ---------------------------------------------------------------- 合并段的接线
def _src() -> str:
    return Path(runner.__file__).read_text(encoding="utf-8")


def test_merge_counts_each_class_and_fails_on_any_gap():
    src = _src()
    call = src.index("_cls = _classify_product_ocr(ocr)")
    wiring = src[call:call + 600]
    nocache = wiring.index('if _cls == "nocache":')
    failed = wiring.index('if _cls == "ocr_failed":')
    assert wiring.index("n_nocache += 1", nocache) < failed
    assert wiring.index("n_ocr_failed += 1", failed) < wiring.index("n_ft += 1", failed)
    assert "if n_nocache or n_ocr_failed:" in src, "只要有 1 张缺失就必须判不通过"
    assert "_ft_failed = True" in src[src.index("if n_nocache or n_ocr_failed:"):][:400]


def test_images_that_never_downloaded_are_left_to_defence_2():
    """没下载成功的图（346 期 aocai 8 张源站 404：无 localPath、ocrSha 空、status=not_downloaded）
    归防线2 向源站求证，不能在这里被算成「识别失败」—— 否则源站坏图会让整档发不出去。"""
    src = _src()
    call = src.index("_cls = _classify_product_ocr(ocr)")
    loop = src.rindex("for im in _iter_images(p):", 0, call)
    assert loop < src.index("n_not_downloaded += 1", loop) < call, (
        "「没有本地文件 → 归防线2 → continue」必须排在识别失败判定之前"
    )
    assert loop < src.index("n_cache_skipped += 1", loop) < call


def test_old_rate_thresholds_are_gone():
    """旧的 5% / 30% 分级：1/50 的缺失也必须判不通过，不能再按比例放行。"""
    src = _src()
    assert "_ft_miss_rate > 0.30" not in src
    assert "_ft_miss_rate > 0.05" not in src
    # 缺失率的分母仍只含「有文件但没 OCR 结果」的图
    assert "_ft_total = n_ft + n_nocache" in src


def test_failed_status_is_never_treated_as_ok():
    """_OCR_FAILED_STATUSES 与「有结果」的判据互斥，防止以后往一边加状态时漏另一边。"""
    for status in runner._OCR_FAILED_STATUSES:
        assert runner._classify_product_ocr({"status": status, "fullText": "残留文字"}) == "ocr_failed", (
            f"{status} 即使带着 fullText 也是失败（识别结果不可信）"
        )
