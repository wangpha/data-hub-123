"""运行环境不能自己漂：runner 镜像、OCR 依赖版本、缓存清理的请求量都必须是确定的。

## 背景（2026-12-13 审计实测）

  1. `opencv-python` 没钉：rapidocr-onnxruntime 硬依赖 `opencv-python>=4.5.1.48`，pip 一定会装它。
     以前只钉了 headless，runner 上实际装到 5.1.0.95。pip 缓存 key 是 requirements 的哈希，
     缓存被淘汰后重建时装哪个版本由当天的 PyPI 决定 —— 识别行为不可复现。
  2. 看门狗 job 用 `ubuntu-latest`：GitHub 换代（24.04 → 26.04）时脚本没验证过就跟着换。
  3. 缓存清理不带 `key=`：把全仓库 3005 条缓存逐页拉下来再本地筛，
     13 个 dahkg 分片 × 3 组 = 每档 1209 次请求（额度 1000 次/小时），且随缓存条数线性上涨。
"""
from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
_WF = _REPO / ".github" / "workflows"


def _code(yml: Path) -> str:
    return "\n".join(ln for ln in yml.read_text(encoding="utf-8").splitlines()
                     if not ln.lstrip().startswith("#"))


def test_no_job_floats_on_ubuntu_latest():
    floating = [p.name for p in _WF.glob("*.yml") if re.search(r"runs-on:\s*ubuntu-latest", _code(p))]
    assert floating == [], f"这些 workflow 还有 job 用 ubuntu-latest：{floating}"


def test_runner_images_in_use():
    images = sorted({m for p in _WF.glob("*.yml") for m in re.findall(r"runs-on:\s*(\S+)", _code(p))})
    assert images == ["ubuntu-24.04"], images


def test_both_opencv_distributions_are_pinned_to_the_same_version():
    req = (_REPO / "cloud" / "requirements.txt").read_text(encoding="utf-8")
    pins = dict(re.findall(r"^(opencv-python(?:-headless)?)==(\S+)", req, flags=re.M))
    assert set(pins) == {"opencv-python", "opencv-python-headless"}, pins
    assert pins["opencv-python"] == pins["opencv-python-headless"], pins


def test_cache_cleanup_lists_only_its_own_group():
    code = _code(_WF / "crawl.yml")
    assert code.count('actions/caches?key=$GROUP_PREFIX&per_page=100') == 3, "三源各一处缓存清理"
    unscoped = [ln.strip() for ln in code.splitlines() if "actions/caches?per_page" in ln]
    assert unscoped == [], f"缓存清理必须带 key= 前缀过滤，否则请求量随缓存总数线性涨：{unscoped}"


def test_publish_logs_token_expiry():
    code = _code(_WF / "crawl.yml")
    assert "github-authentication-token-expiration" in code
    assert "HUB_DATA_TOKEN 到期时间" in code
