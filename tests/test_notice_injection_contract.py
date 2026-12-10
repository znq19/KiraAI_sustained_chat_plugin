# -*- coding: utf-8 -*-
"""通知注入契约测试（S/Z 共用）。

钉住 chat_enhance 通知注入所依赖的三条**框架契约**，将来升级 KiraAI 时一旦
其中任何一条变了，这里会先红，而不是等线上「通知没生效 / 请求崩了」才发现：

  C1  Prompt(content, name=, source=, render_template=, persist=) 在这些核心上可构造；
  C2  Prompt(persist=False) 插进 req.user_prompt 后，装配阶段仍会把它渲染进
      **最后一条 user 消息**（即真的被模型看到）；
  C3  注入前后 **system 提示词逐字节不变**（dynamic_prompt_position=latest_user
      与 system 两种配置都要成立），且该 Prompt 不会被落库谓词选中。

用法：
    python3 tests/test_notice_injection_contract.py --core /path/to/KiraAI
    KIRA_CORE=/path/to/KiraAI python3 tests/test_notice_injection_contract.py

没有核心路径时直接 SKIP（exit 0），不影响无框架的测试矩阵。
"""
import argparse
import hashlib
import importlib.util
import inspect
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parent

NOTICE = "[System: contract test notice]"
BRACE_NOTICE = "[System: contract test {{ foo }}]"


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--core", default=os.environ.get("KIRA_CORE", ""))
    ap.add_argument("--plugin", default=str(PLUGIN))
    return ap.parse_known_args()[0]


def h(text):
    return hashlib.sha1(text.encode()).hexdigest()[:12]


def main():
    args = parse_args()
    core = (args.core or "").strip()
    if not core or not os.path.isdir(os.path.join(core, "core")):
        print("SKIP: 未提供 KiraAI 核心路径（--core / KIRA_CORE），契约测试跳过")
        return 0

    sys.path.insert(0, core)
    os.chdir(core)
    os.makedirs(os.path.join(core, "data"), exist_ok=True)

    from core.prompt_manager import Prompt
    from core.provider.llm_model import LLMRequest

    # 插件侧 chat_enhance（它自己会 import core.plugin.logger）
    spec = importlib.util.spec_from_file_location(
        "contract_chat_enhance", Path(args.plugin) / "chat_enhance.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    engine = mod.ChatEnhanceEngine(None, {}, object())
    results = []

    def check(name, cond, detail=""):
        results.append(bool(cond))
        print(("  PASS  " if cond else "  FAIL  ") + name
              + (f" — {detail}" if detail and not cond else ""))

    def make_req():
        req = LLMRequest(messages=[], tool_set=None)
        req.system_prompt = [
            Prompt("ROLE", name="role", source="system"),
            Prompt("ENV {{ chat_env }}", name="chat_env", source="system",
                   render_template=True, chat_env="X"),
            Prompt("TIME {{ t }}", name="time", source="system", render_template=True, t="T"),
        ]
        req.user_prompt = [Prompt("hi", name="message", source="system", render_template=False)]
        return req

    def assemble(req, pos):
        params = inspect.signature(req.assemble_prompt).parameters
        if len(params) > 1:
            return req.assemble_prompt(pos, "system")
        return req.assemble_prompt(pos)

    # C1：签名可构造
    try:
        Prompt(NOTICE, name=mod.ChatEnhanceEngine.NOTICE_PROMPT_NAME or "enhance_notice",
                source="system", render_template=False, persist=False)
        check("C1 Prompt 接受 name/source/render_template/persist", True)
    except Exception as exc:  # noqa: BLE001
        check("C1 Prompt 接受 name/source/render_template/persist", False, f"{type(exc).__name__}: {exc}")
        return 1

    for pos in ("latest_user", "system"):
        base = make_req()
        assemble(base, pos)
        req = make_req()
        ok = engine._inject_notice(req, NOTICE)
        assemble(req, pos)
        last = req.messages[-1].content
        check(f"[{pos}] C2 通知进入最后一条 user 消息", ok and NOTICE in last, repr(last[-120:]))
        check(f"[{pos}] C2 通知不在 system 段", NOTICE not in req.messages[0].content)
        check(f"[{pos}] C3 system 提示词逐字节不变",
              h(base.messages[0].content) == h(req.messages[0].content),
              f"{h(base.messages[0].content)} -> {h(req.messages[0].content)}")
        # 框架落库谓词（core/workflow/src/im/stages/assemble.py 的同一条表达式）
        persisted = "".join(p.to_string() for p in req.user_prompt if getattr(p, "persist", True))
        check(f"[{pos}] C3 通知不落库", NOTICE not in persisted, repr(persisted))

    bad = make_req()
    engine._inject_notice(bad, BRACE_NOTICE)
    try:
        assemble(bad, "latest_user")
        check("C1 含 {{ }} 的通知不会让装配抛错", True)
    except Exception as exc:  # noqa: BLE001
        check("C1 含 {{ }} 的通知不会让装配抛错", False, f"{type(exc).__name__}: {exc}")

    print("\n契约测试：", f"{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
