"""S/Z：3.5.1+ 会话轮次闸门（消息缓冲层积压合并）回归。

覆盖：
  G1 轮次进行中不 flush；轮次结束一次性 flush 缓冲消息
  G2 max_merge_messages 拆批：先推上限条数，余量下一轮结束再推
  G3 闸门关闭（旧框架/关闭队列合并）保持原行为
Run: python3 tests/test_turn_gate.py [<plugin_dir> ...]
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

SID = "qq:gm:427674145"
results = []


def check(label, cond, detail=""):
    results.append((label, bool(cond)))
    print(("  PASS  " if cond else "  FAIL  ") + label
          + ((" — " + str(detail)) if (detail and not cond) else ""))


class Cfg:
    def __init__(self, overrides=None):
        self.values = {
            "bot_config.agent.max_tool_loop": 2,
            "bot_config.agent.tool_call_timeout": 60,
            "bot_config.bot.max_buffer_messages": 5,
            "bot_config.bot.max_message_interval": 0.05,
        }
        self.values.update(overrides or {})

    def get_config(self, key, default=None):
        return self.values.get(key, default)

    def __getitem__(self, key):
        if key == "bot_config":
            return {"agent": {"max_tool_loop": 2, "tool_call_timeout": 60},
                    "bot": {"max_buffer_messages": 5, "max_message_interval": 0.05}}
        return {}


class Buf:
    def __init__(self):
        self.buffer = []
        self.lock = asyncio.Lock()

    def get_length(self):
        return len(self.buffer)


class Proc:
    def __init__(self, buf):
        self.buf = buf
        self.flushed = []

    def get_session_buffer_length(self, sid):
        return self.buf.get_length()

    async def flush_session_messages(self, sid, filter_fn=None):
        await asyncio.sleep(0)
        async with self.buf.lock:
            if filter_fn is None:
                picked = list(self.buf.buffer)
                self.buf.buffer.clear()
            else:
                picked, keep = [], []
                for item in self.buf.buffer:
                    (picked if filter_fn(item) else keep).append(item)
                self.buf.buffer[:] = keep
        if not picked:
            return False
        self.flushed.append((sid, [getattr(getattr(i, "message", i), "message_id", None)
                                   for i in picked]))
        return True


class Bus:
    def __init__(self):
        self.published = []

    async def publish(self, event):
        self.published.append(event)


class Ctx:
    def __init__(self, buf, proc):
        self.config = Cfg()
        self._buf = buf
        self.message_processor = proc
        self.event_bus = Bus()

    async def flush_session_messages(self, sid, **kw):
        return await self.message_processor.flush_session_messages(sid, **kw)

    def get_buffer(self, sid):
        return self._buf

    def get_plugin_data_dir(self):
        return Path("/tmp")


def load_main(plugin_dir: Path):
    for m in ("main", "queue_merge", "media_recognize", "media_access", "chat_enhance", "jev", "adaptive_merge"):
        sys.modules.pop(m, None)
    sys.path.insert(0, str(plugin_dir))
    spec = importlib.util.spec_from_file_location(f"main_gate_{plugin_dir.name}", plugin_dir / "main.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def make_plugin(mod, **basic):
    buf = Buf()
    proc = Proc(buf)
    ctx = Ctx(buf, proc)
    cfg = {
        "section_basic": {"merge_window_seconds": 0.05, "adaptive_merge_enabled": False,
                          "receive_unmentioned": True, **basic},
        "section_group_sustain": {},
        "section_dm_sustain": {},
        "section_media_recognition": {"enabled": False},
        "section_media": {},
    }
    plug = mod.DebouncePlugin(ctx, cfg)
    plug.merge_scheduler.turn_gate.enabled = True
    return plug, buf, proc


def _msg(mid, text="hi", mentioned=True):
    from core.chat import KiraIMMessage, MessageChain, User
    from core.chat.message_elements import Text
    m = KiraIMMessage(timestamp=0, sender=User("u1", "小明"), group=None,
                      message_id=str(mid), self_id="bot", chain=MessageChain([Text(text)]),
                      is_mentioned=mentioned)
    m._wake_pending = True
    return SimpleNamespace(message=m)


def _turn_end(sid=SID, eid="e1"):
    return SimpleNamespace(session=SimpleNamespace(sid=sid), event_id=eid)


async def g1_turn_gate(plugin_dir):
    mod = load_main(plugin_dir)
    plug, buf, proc = make_plugin(mod)
    plug.merge_scheduler.turn_gate.note_batch_entered(SID, "e1")
    buf.buffer.append(_msg("m1"))
    await plug.on_buffered(SID)
    await asyncio.sleep(0.2)
    ok0 = proc.flushed == [] and buf.get_length() == 1
    plug._on_turn_finished(_turn_end(SID, "e1"))
    await asyncio.sleep(0.2)
    ok1 = len(proc.flushed) == 1 and proc.flushed[0][1] == ["m1"] and buf.get_length() == 0
    await plug.terminate()
    return {"G1 轮次进行中不 flush（缓冲保留 1 条）": ok0,
            "G1 轮次结束一次性 flush 缓冲消息": ok1}


async def g2_split_by_max(plugin_dir):
    mod = load_main(plugin_dir)
    plug, buf, proc = make_plugin(mod)
    plug.merge_scheduler.max_merge_messages = 1
    plug.merge_scheduler.turn_gate.note_batch_entered(SID, "e1")
    buf.buffer.extend([_msg("m1"), _msg("m2")])
    await plug.on_buffered(SID)
    await asyncio.sleep(0.15)
    ok0 = proc.flushed == [] and buf.get_length() == 2
    plug._on_turn_finished(_turn_end(SID, "e1"))
    await asyncio.sleep(0.2)
    ok1 = len(proc.flushed) == 1 and proc.flushed[0][1] == ["m1"] and buf.get_length() == 1
    plug._on_turn_finished(_turn_end(SID, None))
    await asyncio.sleep(0.25)
    ok2 = len(proc.flushed) == 2 and proc.flushed[1][1] == ["m2"] and buf.get_length() == 0
    await plug.terminate()
    return {"G2 闸门开启时 2 条都留缓冲": ok0,
            "G2 首次 flush 只取 max_merge_messages=1 条": ok1,
            "G2 余量在下一轮结束推送": ok2}


async def g4_stopped_event_releases_gate(plugin_dir):
    mod = load_main(plugin_dir)
    plug, buf, proc = make_plugin(mod)
    class _StoppedEv:
        is_stopped = True
    plug.merge_scheduler.turn_gate.note_batch_entered(SID, "e-stop", _StoppedEv())
    buf.buffer.append(_msg("m1"))
    await plug.on_buffered(SID)
    await asyncio.sleep(0.25)
    ok = len(proc.flushed) == 1 and proc.flushed[0][1] == ["m1"]
    await plug.terminate()
    return {"G4 批次被外部 stop 后闸门自动释放并 flush": ok}


async def g3_disabled_legacy(plugin_dir):
    mod = load_main(plugin_dir)
    plug, buf, proc = make_plugin(mod)
    plug.merge_scheduler.turn_gate.enabled = False
    buf.buffer.append(_msg("m1"))
    await plug.on_buffered(SID)
    await asyncio.sleep(0.2)
    ok = len(proc.flushed) == 1 and proc.flushed[0][1] == ["m1"]
    await plug.terminate()
    return {"G3 闸门关闭（旧框架）按原窗口 flush": ok}


async def g5_session_deleted_cleanup(plugin_dir):
    mod = load_main(plugin_dir)
    plug, buf, proc = make_plugin(mod)
    plug.batch_started[SID] = True
    plug.batch_count[SID] = 3
    plug.session_events[SID] = asyncio.Event()
    task = asyncio.create_task(asyncio.sleep(10))
    plug.session_tasks[SID] = task
    plug._merge_last_at[SID] = 1.0
    await plug._on_session_deleted_cleanup(SimpleNamespace(payload={"session": SID}))
    await asyncio.sleep(0)
    ok = (SID not in plug.batch_started and SID not in plug.batch_count
          and SID not in plug.session_events and SID not in plug.session_tasks
          and SID not in plug._merge_last_at and task.cancelled())
    await plug.terminate()
    return {"G5 会话删除清理 per-sid 状态并取消 debounce 任务": ok}

SCENARIOS = [
    ("G1 轮次闸门延后 flush", g1_turn_gate),
    ("G2 闸门模式按上限拆批", g2_split_by_max),
    ("G3 关闭闸门保持旧行为", g3_disabled_legacy),
    ("G4 外部 stop 后闸门释放", g4_stopped_event_releases_gate),
    ("G5 会话删除清理 per-sid 状态", g5_session_deleted_cleanup),
]


async def main():
    dirs = [Path(d).resolve() for d in (sys.argv[1:] or [".."])]
    for d in dirs:
        print("=" * 78)
        print(f"### {d.name}")
        for name, fn in SCENARIOS:
            try:
                r = await fn(d)
                bad = [k for k, v in r.items() if v is False]
                check(name, not bad, r if bad else "")
            except Exception as e:
                import traceback
                traceback.print_exc()
                check(name, False, f"{type(e).__name__}: {e}")
    passed = sum(1 for _, ok in results if ok)
    print("TOTAL %d/%d passed" % (passed, len(results)))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
