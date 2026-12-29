"""通知批次绑定（不唤醒、不占批次条数）回归测试。

不依赖真实框架；用 tests/_stub。
"""
import asyncio
import importlib.util
import sys
import time
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
STUB = HERE / "_stub"
sys.path.insert(0, str(STUB))

SID = "qq:gm:999"

def load_chat(plugin_dir: Path, name: str):
    sys.path.insert(0, str(plugin_dir))
    spec = importlib.util.spec_from_file_location(name, plugin_dir / "chat_enhance.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

def check(label, cond, detail=""):
    print(("  PASS  " if cond else "  FAIL  ") + label + ((" — " + str(detail)) if detail and not cond else ""))
    return bool(cond)

def main():
    plugin_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
    mod = load_chat(plugin_dir, "chat_enhance_notice_test")
    ok = True

    class Ctx:
        def __init__(self):
            self.published = 0
        async def publish_notice(self, **kw):
            self.published += 1

    # 无 id 消息（poke 的 message_id 常为字符串 "None"）必须用对象身份区分
    a = SimpleNamespace(message_id="None")
    b = SimpleNamespace(message_id="None")
    ok &= check("message_id='None' 用对象身份区分", mod._notice_message_key(a) != mod._notice_message_key(b)
                and mod._notice_message_key(a).startswith("o:"))
    ctx = Ctx()
    merger = mod.NoticeMerger(SimpleNamespace(ctx=ctx))
    merger.queue(SID, "user_msgs notice", trigger_keys=("m:1",), kind="user_msgs")
    ok &= check("队列不 publish_notice（无兜底唤醒）", ctx.published == 0)
    ok &= check("通知对象无 _publish 路径", not hasattr(merger, "_publish"))
    ok &= check("批次不包含触发消息时丢弃", merger.drain(SID, {"m:2"}) == [])

    merger.queue(SID, "user_msgs notice", trigger_keys=("m:1",), kind="user_msgs")
    got = merger.drain(SID, {"m:1"})
    ok &= check("批次包含触发消息时搭车返回", len(got) == 1 and got[0]["text"] == "user_msgs notice")

    merger.queue(SID, "bot_speech notice", trigger_keys=(), kind="bot_speech", ttl=mod.NoticeMerger.SESSION_TTL)
    got = merger.drain(SID, {"m:999"})
    ok &= check("无触发消息的 session 通知短 TTL 可注入", len(got) == 1 and got[0]["text"] == "bot_speech notice")

    # 引擎 on_llm_request：真实批次包含触发消息 -> 注入 user_prompt；不发布
    engine = mod.ChatEnhanceEngine(SimpleNamespace(), {}, object())
    engine.merger.queue(SID, "batch notice", trigger_keys=("m:10",), kind="user_msgs")
    req = SimpleNamespace(user_prompt=[])
    event = SimpleNamespace(sid=SID, messages=[SimpleNamespace(message_id="10")])
    engine.on_llm_request(event, req)
    ok &= check("on_llm_request 注入 user_prompt", len(req.user_prompt) == 1 and req.user_prompt[0].content == "batch notice")
    ok &= check("注入后队列清空", not engine.merger._pending.get(SID))

    # 批次不包含触发消息 -> 不注入
    engine.merger.queue(SID, "stale notice", trigger_keys=("m:11",), kind="user_msgs")
    req2 = SimpleNamespace(user_prompt=[])
    event2 = SimpleNamespace(sid=SID, messages=[SimpleNamespace(message_id="12")])
    engine.on_llm_request(event2, req2)
    ok &= check("批次不匹配不注入且丢弃", len(req2.user_prompt) == 0 and not engine.merger._pending.get(SID))

    # 休眠起夜：pending -> 批次确认后才 awake
    d = mod.DormantState({"dormant_ranges": ["00:00-23:59"], "wake_keep_seconds": 300,
                          "dormant_whitelist_users": ["u1"]})
    now = time.time()
    ok &= check("起夜命中先进入 pending（不立即 awake）",
                d.try_wake(SID, now, user_id="u1", message_key="m:20") and not d.is_awake(SID, now))
    # 同一 pending 期间又一条提及：并入 key，不重复 wake_notice；后一条到达也能确认
    ok &= check("pending 多提及并入 key",
                d.try_wake(SID, now + 1, user_id="u1", message_key="m:22")
                and d.pending_wake_keys(SID) == {"m:20", "m:22"})
    ok &= check("pending 用后一条 key 也能确认",
                d.confirm_wake(SID, now + 1, "m:22") and d.is_awake(SID, now + 1))
    merger2 = mod.NoticeMerger(SimpleNamespace(ctx=ctx))
    merger2.queue("S2", "wake text", trigger_keys=("m:20",), kind="wake")
    merger2.extend_trigger_keys("S2", "wake", "m:22")
    ok &= check("wake 通知并入后一条 key 可搭车", len(merger2.drain("S2", {"m:22"})) == 1)

    d2 = mod.DormantState({"dormant_ranges": ["00:00-23:59"], "wake_keep_seconds": 300,
                           "dormant_whitelist_users": ["u1"]})
    d2.try_wake(SID, now, user_id="u1", message_key="m:21")
    d2.drop_pending_wake(SID)
    ok &= check("未搭车丢弃 pending 且不进入 awake", not d2.is_awake(SID, now))

    # wake_notice 随触发消息批次注入并提交 awake
    engine2 = mod.ChatEnhanceEngine(SimpleNamespace(), {"dormant_ranges": ["00:00-23:59"],
                                                        "dormant_whitelist_users": ["u1"]}, object())
    now2 = time.time()
    engine2.dormant.try_wake(SID, now2, user_id="u1", message_key="m:30")
    engine2.merger.queue(SID, engine2.dormant.wake_notice(SID), trigger_keys=("m:30",), kind="wake")
    req3 = SimpleNamespace(user_prompt=[])
    ev3 = SimpleNamespace(sid=SID, messages=[SimpleNamespace(message_id="30")])
    engine2.on_llm_request(ev3, req3)
    ok &= check("wake_notice 随真实批次注入并提交 awake",
                len(req3.user_prompt) == 1 and "woken up" in req3.user_prompt[0].content
                and engine2.dormant.is_awake(SID, now2))

    print("NOTICE_BATCH_SCOPE", "PASS" if ok else "FAIL")
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
