# -*- coding: utf-8 -*-
"""chat_env 渲染契约：媒体提示追加不得把 Jinja 模板原样送进模型。

背景（3.x）：`filter_access_tools` 往 name="chat_env" 的 Prompt 追加
read_media/read_forward 提示后直接置 `render_template=False`。chat_env 本身是
`render_template=True` 的模板，跳过渲染就扁平化 ⇒ 模型收到
`- 当前平台：`{{ chat_env['platform'] }}`` 这种模板源码，真实会话信息全部丢失。

断言：
  R1 基线（不跑插件钩子）chat_env 正常渲染；
  R2 跑完整 on_llm_request 钩子链后，组装文本里没有 "{{"，且能看到真实平台/会话标题；
  R3 重复派发钩子不会重复追加提示；
  R4 群聊提示词（inject_group_prompt）仍追加在渲染后的内容之后。

用法：
    python3 tests/test_chat_env_render_contract.py --core /path/to/KiraAI
    KIRA_CORE=/path/to/KiraAI python3 tests/test_chat_env_render_contract.py
无核心路径时 SKIP（exit 0）。
"""
import argparse
import asyncio
import inspect
import os
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parent

CHAT_ENV = {
    "platform": "qq",
    "adapter": "napcat",
    "chat_type": "GroupMessage",
    "self_id": "10000",
    "session_title": "测试群",
    "session_description": "闲聊",
}


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--core", default=os.environ.get("KIRA_CORE", ""))
    ap.add_argument("--plugin", default=str(PLUGIN))
    return ap.parse_known_args()[0]


def main():
    args = parse_args()
    core = (args.core or "").strip()
    if not core or not os.path.isdir(os.path.join(core, "core")):
        print("SKIP: 未提供 KiraAI 核心路径（--core / KIRA_CORE），契约测试跳过")
        return 0

    sys.path.insert(0, core)
    os.chdir(core)
    os.makedirs(os.path.join(core, "data"), exist_ok=True)
    sys.path.insert(0, str(HERE))

    import core.prompts.agent_tmpl as T
    from core.agent.message import OpenAIMessage
    from core.prompt_manager import Prompt
    from core.provider.llm_model import LLMRequest
    from core.plugin import PluginContext, PluginManager

    try:
        from core.plugin.handlers import EventType, event_handler_reg
    except ModuleNotFoundError:      # 2.x
        from core.plugin.plugin_handlers import EventType, event_handler_reg

    import real_loader_test as rlt       # 复用它的桩 ctx（模块导入本身无副作用）

    results = []

    def check(name, cond, detail=""):
        results.append(bool(cond))
        print(("  PASS  " if cond else "  FAIL  ") + name
              + (f" — {detail}" if detail and not cond else ""))

    class Ev:
        def __init__(self, sid):
            self.sid = sid
            self.session = types.SimpleNamespace(sid=sid, session_description="闲聊")
            self.messages = []
            self.event_id = "evt-render-contract"
            self.adapter = types.SimpleNamespace(platform="qq", name="napcat")
            self.self_id = "10000"
            self.model_group = []

        def is_group_message(self):
            return True

        def is_stopped(self):
            return False

    def make_req():
        req = LLMRequest(messages=[OpenAIMessage(role="user", content="hi")], tool_set=None)
        req.system_prompt = [
            Prompt("ROLE", name="role", source="system"),
            Prompt(T.zh_templates["chat_env"], name="chat_env", source="system",
                   render_template=True, chat_env=CHAT_ENV),
            Prompt("TIME {{ t }}", name="time", source="system", render_template=True, t="T"),
        ]
        req.user_prompt = [Prompt("hi", name="message", source="system", render_template=False)]
        return req

    def assemble(req):
        params = inspect.signature(req.assemble_prompt).parameters
        if len(params) > 1:
            return req.assemble_prompt("latest_user", "system")
        return req.assemble_prompt("latest_user")

    def chat_env_prompt(req):
        for p in req.system_prompt or []:
            if getattr(p, "name", "") == "chat_env":
                return p
        return None

    async def run():
        ctx = rlt.build_ctx("3.0", PluginContext)
        mgr = PluginManager(ctx)
        ctx.plugin_mgr = mgr
        pid = await mgr.load_plugin_from_dir(Path(args.plugin), auto_install=False)
        inst = mgr.plugin_instances.get(pid) or mgr.get_plugin_inst(pid)

        acc = inst.media_recognizer.access
        acc.forward_tool_enabled = True          # 默认即 True，显式置位避免配置差异

        handlers = list(event_handler_reg.get_handlers(event_type=EventType.ON_LLM_REQUEST))

        base = make_req()
        assemble(base)
        base_text = "\n".join(str(m.content) for m in base.messages)
        check("R1 基线 chat_env 正常渲染", "当前平台：`qq`" in base_text and "{{" not in base_text)

        req = make_req()
        ev = Ev("qq:gm:render-contract")
        for h in handlers:
            try:
                await h.exec_handler(ev, req, types.SimpleNamespace())
            except Exception as exc:  # noqa: BLE001
                print("  INFO 钩子异常(忽略):", type(h).__name__, f"{type(exc).__name__}: {exc}")
        assemble(req)
        text = "\n".join(str(m.content) for m in req.messages)
        check("R2 无未渲染模板残留", "{{" not in text,
              repr([line for line in text.splitlines() if "{{" in line][:3]))
        check("R2 能看到真实平台", "当前平台：`qq`" in text)
        check("R2 能看到真实会话标题", "测试群" in text)
        check("R2 媒体提示仍在", "逐字复制完整值" in text)

        p = chat_env_prompt(req)
        n1 = (p.content or "").count("逐字复制完整值") if p is not None else -1
        for h in handlers:
            try:
                await h.exec_handler(ev, req, types.SimpleNamespace())
            except Exception:  # noqa: BLE001
                pass
        p = chat_env_prompt(req)
        n2 = (p.content or "").count("逐字复制完整值") if p is not None else -1
        check("R3 提示不重复追加", n1 == 1 and n2 == 1, f"{n1} -> {n2}")

        inst.group_chat_prompt = "【群规】不要刷屏"
        req2 = make_req()
        for h in handlers:
            try:
                await h.exec_handler(ev, req2, types.SimpleNamespace())
            except Exception:  # noqa: BLE001
                pass
        assemble(req2)
        text3 = "\n".join(str(m.content) for m in req2.messages)
        check("R4 群规追加且无模板残留",
              "【群规】不要刷屏" in text3 and "{{" not in text3 and "当前平台：`qq`" in text3)

        # R5 模板本身渲染失败（缺变量）时，必须退回旧行为：不抛错、降级发送
        broken = make_req()
        for p in broken.system_prompt:
            if getattr(p, "name", "") == "chat_env":
                p.content = "ENV {{ missing_var }}"
        crashed = None
        try:
            for h in handlers:
                try:
                    await h.exec_handler(ev, broken, types.SimpleNamespace())
                except Exception:  # noqa: BLE001
                    pass
            assemble(broken)
        except Exception as exc:  # noqa: BLE001
            crashed = exc
        check("R5 渲染失败不抛错（保持旧行为降级）", crashed is None,
              f"{type(crashed).__name__}: {crashed}" if crashed else "")
        if crashed is None:
            text5 = "\n".join(str(m.content) for m in broken.messages)
            check("R5 渲染失败时提示仍在", "逐字复制完整值" in text5)

    asyncio.run(run())
    print(f"\nchat_env 渲染契约：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
