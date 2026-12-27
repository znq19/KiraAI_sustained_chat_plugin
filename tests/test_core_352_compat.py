"""S/Z 核心 3.5.2 兼容回归：BufferedMsgShim / TurnGate / 媒体锚点 / 缓存刷新。

不依赖真实框架：用 tests/_stub，任何真核心/旧核心都能跑。
Run: python3 tests/test_core_352_compat.py [<plugin_dir> ...]
"""
import asyncio
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
STUB = HERE / "_stub"
sys.path.insert(0, str(STUB))

from core.chat import KiraIMMessage, MessageChain, Session, User, Group  # noqa: E402
from core.chat.message_elements import Image, Record, Sticker, Text  # noqa: E402
from core.chat.message_utils import KiraMessageBatchEvent  # noqa: E402

SID = "qq:gm:427674145"
results = []


def check(label, cond, detail=""):
    results.append((label, bool(cond)))
    print(("  PASS  " if cond else "  FAIL  ") + label
          + ((" — " + str(detail)) if (detail and not cond) else ""))


def load_module(plugin_dir: Path, filename: str, name: str):
    for m in ("queue_merge", "media_recognize", "media_access", "adaptive_merge"):
        sys.modules.pop(m, None)
    sys.path.insert(0, str(plugin_dir))
    spec = importlib.util.spec_from_file_location(name, plugin_dir / filename)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class Cfg:
    def get_config(self, key, default=None):
        return {"bot_config.agent.max_tool_loop": 2,
                "bot_config.agent.tool_call_timeout": 60,
                "bot_config.bot.max_buffer_messages": 5,
                "bot_config.bot.max_message_interval": 30}.get(key, default)

    def __getitem__(self, key):
        return {"agent": {"max_tool_loop": 2, "tool_call_timeout": 60},
                "bot": {"max_buffer_messages": 5, "max_message_interval": 30}} if key == "bot_config" else {}


class Bus:
    def __init__(self):
        self.published = []

    async def publish(self, event):
        self.published.append(event)


class Ctx:
    def __init__(self):
        self.config = Cfg()
        self.event_bus = Bus()


def msg(mid, text):
    return KiraIMMessage(timestamp=0, sender=User("1", "n"), group=Group("1", "g"),
                         message_id=str(mid), self_id="10000", chain=MessageChain([Text(text)]))


def batch(*msgs):
    try:
        sess = Session(adapter_name="qq", session_type="gm", peer_id=SID.split(":")[-1])
    except TypeError:
        sess = Session(adapter_name="qq", session_type="gm", session_id=SID.split(":")[-1])
    return KiraMessageBatchEvent(timestamp=0, session=sess, messages=list(msgs))


def test_shim_supported_elements(plugin_dir):
    qm = load_module(plugin_dir, "queue_merge.py", f"qm_shim_{plugin_dir.name}")
    # 模拟 3.5.2 批次事件（新字段名）
    be = SimpleNamespace(supported_elements=["text", "image"],
                         message_types=["text", "image"],
                         adapter=None, session=None,
                         is_group_message=lambda: True)
    shim = qm.BufferedMsgShim(msg(1, "a"), be)
    check("Shim 同时暴露 supported_elements / message_types",
          shim.supported_elements == ["text", "image"]
          and shim.message_types == ["text", "image"])
    # 模拟 3.5.2 publish_buffered_messages 读取 last_event.supported_elements
    try:
        _ = shim.supported_elements
        ok = True
    except Exception:
        ok = False
    check("Shim 可被 3.5.2 flush 读取 supported_elements（不抛错）", ok)


def test_turn_gate_state(plugin_dir):
    qm = load_module(plugin_dir, "queue_merge.py", f"qm_gate_{plugin_dir.name}")
    g = qm.TurnGate(stall_timeout=60, enabled=True)
    check("TurnGate 初始不阻塞", not g.is_active(SID))
    g.note_flush_pending(SID)
    check("flush 临时占位生效", g.is_active(SID))
    g.abort_flush_pending(SID)
    check("flush 失败撤销占位", not g.is_active(SID))
    g.note_batch_entered(SID, "e1")
    check("批次进入后阻塞", g.is_active(SID))
    check("事件 ID 不匹配的结束不清闸门", not g.note_turn_end(SID, "e2") and g.is_active(SID))
    check("事件 ID 匹配的结束清闸门", g.note_turn_end(SID, "e1") and not g.is_active(SID))
    g.note_batch_entered(SID, "e3")
    g.force(SID)
    check("force 标志可取出", g.take_force(SID) and not g.take_force(SID))
    g.clear(SID)
    check("clear 清空", not g.is_active(SID))
    # 过期：临时占位 TTL 很小
    old_ttl = g.PROVISIONAL_TTL
    g.PROVISIONAL_TTL = 0.01
    g.note_flush_pending(SID)
    time.sleep(0.03)
    check("临时占位超时自动释放", not g.is_active(SID))
    g.PROVISIONAL_TTL = old_ttl
    # 确认态 stall 超时
    g.stall_timeout = 0.02
    g.note_batch_entered(SID, "e4")
    time.sleep(0.04)
    check("确认态超时自动释放（stall 兜底）", not g.is_active(SID))


def test_scheduler_gate_mode(plugin_dir):
    qm = load_module(plugin_dir, "queue_merge.py", f"qm_sched_{plugin_dir.name}")
    sched = qm.BatchMergeScheduler(Ctx(), {"section_queue_merge": {"enabled": True}}, {})
    sched.turn_gate.enabled = True
    e1 = batch(msg(1, "a"))
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(sched.on_batch_message(e1))
        check("gate 模式不拦截批次（不 stop/不入 pending）",
              not e1.is_stopped and not sched._pending.get(SID)
              and sched.gate_blocks(SID))
        check("gate 模式记录轮次 event_id", sched.turn_gate._active[SID]["event_id"] == e1.event_id)
        loop.run_until_complete(sched.on_llm_response(e1, SimpleNamespace(tool_calls=None)))
        loop.run_until_complete(sched.on_step_result(e1))
        check("gate 模式不产生 pending 推送", not sched.ctx.event_bus.published)
        check("gate 轮次结束释放", sched.gate_note_turn_end(SID, e1.event_id)
              and not sched.gate_blocks(SID))
    finally:
        loop.close()


def test_gate_flush_filter(plugin_dir):
    qm = load_module(plugin_dir, "queue_merge.py", f"qm_filter_{plugin_dir.name}")
    sched = qm.BatchMergeScheduler(Ctx(), {"section_queue_merge": {
        "enabled": True,
        "max_merge_messages": 2,
        "max_merge_est_tokens": 0,
    }}, {})
    sched.turn_gate.enabled = True
    pred = sched.gate_flush_filter()
    events = [SimpleNamespace(message=msg(i, "x" * 10)) for i in range(5)]
    picked = [ev for ev in events if pred(ev)]
    check("max_merge_messages 过滤只取前 2 条", len(picked) == 2
          and picked[0].message.message_id == "0" and picked[1].message.message_id == "1")
    # token 上限
    sched2 = qm.BatchMergeScheduler(Ctx(), {"section_queue_merge": {
        "enabled": True, "max_merge_messages": 0, "max_merge_est_tokens": 10,
        "token_est_ratio": 2.0,
    }}, {})
    sched2.turn_gate.enabled = True
    pred2 = sched2.gate_flush_filter()
    events2 = [SimpleNamespace(message=msg(i, "x" * 20)) for i in range(4)]
    picked2 = [ev for ev in events2 if pred2(ev)]
    check("max_merge_est_tokens 超限停止（第一条仍保留）", len(picked2) == 1)


def test_media_fill_and_cache(plugin_dir):
    mr = load_module(plugin_dir, "media_recognize.py", f"mr_compat_{plugin_dir.name}")
    r = object.__new__(mr.ParallelMediaRecognizer)
    # 3.5.2 Sticker 官方空占位带 file_path
    s = "[Sticker , file_path: data/plugins_media_cache/abc.jpg]"
    out = r._fill_official_text(s, "Sticker", "猫猫表情", "data/plugins_media_cache/abc.jpg")
    check("3.5.2 Sticker 带路径空占位正确回填", out == "[Sticker 猫猫表情, file_path: data/plugins_media_cache/abc.jpg]", out)
    # 老格式仍兼容
    out_old = r._fill_official_text("[Sticker ]", "Sticker", "旧表情", "")
    check("旧格式 [Sticker ] 仍兼容", out_old == "[Sticker 旧表情]", out_old)
    # Image 不串图
    out_img = r._fill_official_text("[Image , file_path: p1][Image ]", "Image", "猫", "p1")
    check("Image 二次 replace 不污染第二张空图", out_img == "[Image 猫, file_path: p1][Image ]", out_img)
    # _fill_message_str 同时填 Image + Record（不短路）
    img = Image("p1", caption=None)
    img._pir_short_id = "img1"
    chain = [Text("[Record #noid_x: ]"), img]
    text = "[Record #noid_x: ]\n[Image , file_path: p1]"
    filled = r._fill_message_str(text, {"img1": "猫", "noid_x": "语音转写"}, {"img1": "p1"}, chain)
    check("图+语音同消息两者都回填",
          "[Image 猫, file_path: p1]" in filled and "[Record #noid_x: 语音转写]" in filled, filled)

    # file_path 安全白名单（路径穿越 / 特殊设备）
    check("file_path 拒绝 /dev/zero", mr.ParallelMediaRecognizer._safe_official_media_path("/dev/zero") is None)
    check("file_path 拒绝 ../ 穿越", mr.ParallelMediaRecognizer._safe_official_media_path("../../../../etc/passwd") is None)
    check("file_path 拒绝目录外绝对路径", mr.ParallelMediaRecognizer._safe_official_media_path("/etc/passwd") is None)

    # 缓存命中刷新 count/last_seen（3.5.2 清理规则依赖）
    calls = []
    class DB:
        async def get_image_desc_cache(self, md5):
            return {"md5": md5, "description": "一只猫", "count": 1, "last_seen": 0}
        async def update_image_desc_cache(self, md5, **kw):
            calls.append((md5, kw))
            return True
    r.ctx = SimpleNamespace(db=DB())
    got = asyncio.run(r._cache_get("abc"))
    check("缓存命中返回描述并刷新 count/last_seen", got == "一只猫"
          and calls and calls[0][1].get("count") == 2
          and calls[0][1].get("last_seen", 0) > 0)



def test_native_lazy_placeholder(plugin_dir):
    ma = load_module(plugin_dir, "media_access.py", f"ma_native_{plugin_dir.name}")
    mgr = object.__new__(ma.MediaAccessManager)
    mgr._message_entries = {}
    mgr._entries = {}
    mgr._known_path = lambda entry: ""
    mgr._path_suffix = lambda path: ""
    msg = SimpleNamespace(message_str="[Image attached, file_path: data/x.jpg]")
    elem = SimpleNamespace(_media_tool_lazy=True)
    mgr._message_entries[id(msg)] = ["i1234abcd"]
    mgr._entries["i1234abcd"] = {
        "kind": "Image", "elem": elem, "nested": False, "cache_path": "",
    }
    asyncio.run(mgr.render_lazy_message(msg))
    check("3.5.5 native 懒加载占位替换为可读取 ID",
          msg.message_str == "[Image #i1234abcd: 可读取]", msg.message_str)
    # 同消息多张惰性图：每个占位按顺序各自替换，不能把第一张覆盖成第二张
    msg2 = SimpleNamespace(message_str="[Image attached, file_path: a][Image attached, file_path: b]")
    mgr._message_entries[id(msg2)] = ["i1234abcd", "i5678efgh"]
    mgr._entries["i5678efgh"] = {
        "kind": "Image", "elem": SimpleNamespace(_media_tool_lazy=True),
        "nested": False, "cache_path": "",
    }
    asyncio.run(mgr.render_lazy_message(msg2))
    check("同消息多张惰性图不互相覆盖",
          msg2.message_str == "[Image #i1234abcd: 可读取][Image #i5678efgh: 可读取]",
          msg2.message_str)

def test_atomic_json_retry(plugin_dir):
    ma = load_module(plugin_dir, "media_access.py", f"ma_atomic_{plugin_dir.name}")
    tmpdir = tempfile.mkdtemp(prefix="atomic_test_")
    path = Path(tmpdir) / "x.json"
    orig = os.replace
    calls = {"n": 0}

    def flaky(src, dst):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise PermissionError(13, "拒绝访问")
        return orig(src, dst)

    os.replace = flaky
    try:
        ma.MediaAccessManager._atomic_json(path, {"ok": 1})
        data = json.loads(path.read_text(encoding="utf-8"))
        left = list(Path(tmpdir).glob("*.tmp"))
    finally:
        os.replace = orig
        shutil.rmtree(tmpdir, ignore_errors=True)
    check("Windows os.replace PermissionError 重试成功且无 tmp 残留",
          data == {"ok": 1} and not left, (calls, left))

SCENARIOS = [

    ("Shim 3.5.2 supported_elements", test_shim_supported_elements),
    ("TurnGate 状态机", test_turn_gate_state),
    ("Scheduler gate 模式", test_scheduler_gate_mode),
    ("gate 拆批过滤器", test_gate_flush_filter),
    ("媒体回填/缓存兼容", test_media_fill_and_cache),
    ("3.5.5 native 懒加载占位", test_native_lazy_placeholder),
    ("Windows 原子写重试", test_atomic_json_retry),
]


def main():
    dirs = [Path(d).resolve() for d in (sys.argv[1:] or [".."])]
    for d in dirs:
        print("=" * 78)
        print(f"### {d.name}")
        for name, fn in SCENARIOS:
            try:
                if asyncio.iscoroutinefunction(fn):
                    asyncio.get_event_loop().run_until_complete(fn(d))
                else:
                    fn(d)
            except Exception as e:
                import traceback
                traceback.print_exc()
                print(f"  ERR   {name}: {type(e).__name__}: {e}")
                results.append((name, False))
    passed = sum(1 for _, ok in results if ok)
    print("TOTAL %d/%d passed" % (passed, len(results)))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
