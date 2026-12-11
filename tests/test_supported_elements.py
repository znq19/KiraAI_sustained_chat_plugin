# -*- coding: utf-8 -*-
"""supported_elements 双世代取值：协程不得未 await、异步版必须 await。

背景（3.x 实测）：
    RuntimeWarning: coroutine 'QQIMCapability.get_message_metadata' was never awaited
    **elements_kw(KiraMessageEvent, adapter_supported_elements(adapter)),
`IMCapability.get_message_metadata()` 在 3.x 全线是 `async def`，同步 helper 直接调用
会生成永不 await 的协程（告警 + 对象泄漏），并且拿不到返回值。

覆盖：
  E1 同步 helper：异步元数据接口 → 不产生「never awaited」告警，值仍正确（读能力声明）
  E2 同步 helper：同步元数据接口 → 正常调用（保持旧语义）
  E3 异步 helper：协程接口 → 正确 await，值与同步版一致
  E4 2.x 形态（只有 message_types，无 get_capability）→ 同步/异步都能取到
  E5 两者都没有 → 返回 fallback

Run: python3 tests/test_supported_elements.py [plugin_dir]
无真实核心（无 core.adapter.capabilities）时，E1–E3 自动 SKIP。
"""
import asyncio
import gc
import importlib.util
import os
import sys
import types
import warnings
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLUGIN = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else HERE.parent
sys.path.insert(0, str(HERE / "_stub"))
# 想覆盖 E1–E3 时指向真实核心：KIRA_CORE=/path/to/KiraAI python3 tests/test_supported_elements.py
_env_core = os.environ.get("KIRA_CORE", "").strip()
if _env_core and Path(_env_core, "core", "adapter", "capabilities.py").is_file():
    sys.path.insert(0, _env_core)
    os.makedirs(os.path.join(_env_core, "data"), exist_ok=True)
    os.chdir(_env_core)          # 框架日志写 ./data，跟着核心目录走
sys.path.insert(0, str(PLUGIN))

spec = importlib.util.spec_from_file_location("qm_under_test", PLUGIN / "queue_merge.py")
qm = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = qm          # dataclass 解析需要模块在 sys.modules 里
spec.loader.exec_module(qm)

try:
    import core.adapter.capabilities as _capabilities
    HAS_IMCAP = hasattr(_capabilities, "IMCapability")
except Exception:
    HAS_IMCAP = False

results = []


def check(label, cond, detail=""):
    results.append(bool(cond))
    print(("  PASS  " if cond else "  FAIL  ") + label
          + (f" — {detail}" if detail and not cond else ""))


def meta(elems):
    return types.SimpleNamespace(supported_elements=list(elems))


class AsyncCap:
    """3.x 形态：元数据是协程。"""
    _supported_elements = ["text", "at", "reply", "img"]

    async def get_message_metadata(self):
        return meta(self._supported_elements)


class SyncCap:
    """理论上可能出现的同步形态。"""
    _supported_elements = ["text"]

    def get_message_metadata(self):
        return meta(["text", "img"])


class AsyncCapNoAttr:
    """外来/自定义能力：没有 _supported_elements，只能靠协程元数据。"""

    async def get_message_metadata(self):
        return meta(["text", "img", "file"])


class Adapter3:
    def __init__(self, cap):
        self._cap = cap

    def get_capability(self, _type):
        return self._cap


class Adapter2:
    """2.x 形态：没有 get_capability，只有 message_types。"""
    message_types = ["text", "at"]


class EmptyAdapter:
    pass


def no_never_awaited(fn):
    """执行 fn，返回 (返回值, 是否有 never-awaited 告警)。"""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        value = fn()
        del_holder = value
        del del_holder
        gc.collect()
        flag = any("never awaited" in str(w.message) for w in caught)
    return value, flag


def main():
    print(f"核心能力: IMCapability {'可用' if HAS_IMCAP else '不可用（E1–E3 SKIP）'}")

    if HAS_IMCAP:
        value, warned = no_never_awaited(
            lambda: qm.adapter_supported_elements(Adapter3(AsyncCap()))
        )
        check("E1 同步 helper 不产生 never-awaited 告警", not warned)
        check("E1 同步 helper 仍取到正确元素", value == ["text", "at", "reply", "img"], str(value))

        value, warned = no_never_awaited(
            lambda: qm.adapter_supported_elements(Adapter3(SyncCap()))
        )
        check("E2 同步元数据接口被正常调用", not warned and value == ["text", "img"], str(value))

        got = asyncio.run(qm.adapter_supported_elements_async(Adapter3(AsyncCap())))
        check("E3 异步 helper 正确 await 元数据", got == ["text", "at", "reply", "img"], str(got))
        got2 = asyncio.run(qm.adapter_supported_elements_async(Adapter3(SyncCap())))
        check("E3 异步 helper 兼容同步接口", got2 == ["text", "img"], str(got2))

        # E6：只能靠协程元数据的能力对象 —— 异步版必须真的 await 出来
        got6 = asyncio.run(qm.adapter_supported_elements_async(Adapter3(AsyncCapNoAttr())))
        check("E6 无能力声明时异步版 await 元数据", got6 == ["text", "img", "file"], str(got6))
        sync6, warned6 = no_never_awaited(
            lambda: qm.adapter_supported_elements(Adapter3(AsyncCapNoAttr()))
        )
        check("E6 同步版对该形态不告警、回退空表", not warned6 and sync6 == [], str(sync6))
    else:
        print("  SKIP  E1–E3（当前环境没有 core.adapter.capabilities）")

    v1, w1 = no_never_awaited(lambda: qm.adapter_supported_elements(Adapter2()))
    check("E4 2.x 形态同步取值", v1 == ["text", "at"] and not w1, str(v1))
    v2 = asyncio.run(qm.adapter_supported_elements_async(Adapter2()))
    check("E4 2.x 形态异步取值", v2 == ["text", "at"], str(v2))

    v3 = qm.adapter_supported_elements(EmptyAdapter(), fallback=["text"])
    check("E5 fallback 生效", v3 == ["text"], str(v3))
    v4 = asyncio.run(qm.adapter_supported_elements_async(EmptyAdapter()))
    check("E5 无 fallback 返回空表", v4 == [], str(v4))

    print(f"\nsupported_elements：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
