"""队列合并 / 积压处理调度器（v2.4）

设计要点（对齐方案文档 v2.3）：
- 只在"当前批次（in-flight）处理中"时拦截后续批次进 pending；
- 推送决策三分支（都在 in-flight 完成时执行，串行）：
    分支① 软合并：pending 消息总数 <= 软合并上限 且 <= 合并消息数上限 且估 token <= 上限 -> 提前合并（不等超时）
    分支② 超时合并：pending 攒批时间 >= max_merge_seconds -> 合并（无论消息数，超限拆批）；
                   =0 时恒成立（不攒批，当前批次完成即全量合并，拆批由各上限控制）
    分支③ 独立推送：都不满足 -> 只推第一个批次（1:1），其余留 pending 等下一轮
- 用"事件配对"判定 in-flight 完成（0 延迟，无 release_delay）：
    ON_LLM_RESPONSE 无 tool_calls = 最后一步（文本收尾）-> 标记 _final_marked；
    最后一步仍带 tool_calls（agent_step_index >= max_tool_loop）也标记 —— 该步工具
    执行完 agent 即结束（无最终文本收尾），提前标记让 tick/ON_STEP_RESULT 立即推送
    pending，避免等「in-flight 卡死兜底」（LLM 超时 + 工具超时，默认 180s）的长哑巴
    ON_STEP_RESULT（消息发送后触发）同 event_id 且已标记 -> 执行推送决策
- 自拦截防护：合并/重放批次打 _qm_self 自发布标记，on_batch_message 识别后无条件放行
  （不依赖 in-flight 匹配，对竞态/重复事件/重放路径免疫，防死循环）
- 推送决策双保险：on_step_result 传入 done_event_id，_push_pending 锁内确认 in-flight
  仍是本次完成事件才执行（hook 重复注册/事件重复广播时跳过，不误清 in-flight）
- 积压媒体限制（media_preprocess_enabled + media_preprocess_max_batches）：
    含媒体批次在 pending 已满上限时直接放行独立处理，避免媒体无限积压 + VLM/STT 重复预处理
- 调试日志开关（debug_log_enabled）：开启后打印放行/拦截/三分支/拆批等状态，便于排查
- 合并批次必须沿用原 KiraIMMessage 引用（并行识图 _pir_images 依赖，绝不克隆）
"""
from __future__ import annotations

import asyncio
import inspect
import time
from dataclasses import dataclass
from typing import Optional


# ── 双世代兼容（KiraAI 3.0 GA 弃用面，DEP-2/3）─────────────────────
# 事件类首字段：2.x = message_types；3.0 = supported_elements（旧名仍收但已弃用）。
def elements_kw(cls, value):
    """按当前框架事件类的字段名构造关键字参数（dataclasses 探测，不绑版本号）。"""
    try:
        from dataclasses import fields as _dc_fields
        names = {f.name for f in _dc_fields(cls)}
    except Exception:
        names = set()
    key = "supported_elements" if "supported_elements" in names else "message_types"
    return {key: value}


def _capability_elements(adapter):
    """3.x：从 IMCapability 同步读取支持的元素类型；拿不到返回 None。

    ⚠ 绝不调用协程方法：`IMCapability.get_message_metadata()` 在 3.x 全线是
    `async def`，同步上下文里直接调用会生成一个**永不 await 的协程对象**
    （RuntimeWarning: coroutine ... was never awaited + 对象泄漏），返回值也拿不到。
    这里优先读能力对象上的 `_supported_elements`（与元数据同源、构造时即填充），
    只在它不存在、且 `get_message_metadata` 确实是同步函数时才调用。
    """
    get_cap = getattr(adapter, "get_capability", None)
    if not callable(get_cap):
        return None
    try:
        from core.adapter.capabilities import IMCapability
    except Exception:      # 2.x 无此模块
        return None
    try:
        im = get_cap(IMCapability)
    except Exception:
        return None
    # ① 同步形态的元数据接口：保持旧语义，直接调用
    get_meta = getattr(im, "get_message_metadata", None)
    if callable(get_meta) and not inspect.iscoroutinefunction(get_meta):
        try:
            els = getattr(get_meta(), "supported_elements", None)
            if els is not None:
                return list(els)
        except Exception:
            pass
    # ② 3.x 协程形态：绝不调用，改读能力对象上的实时声明（与元数据同源）
    els = getattr(im, "_supported_elements", None)
    return list(els) if els is not None else None


def adapter_supported_elements(adapter, fallback=None):
    """双世代取适配器支持的元素类型（**同步**上下文用）。

    3.x 读 IMCapability 的实时声明；2.x 读 message_types。
    3.x 的元数据接口是协程，本函数不会调用它 —— 需要 await 的场合请用
    `adapter_supported_elements_async()`。
    """
    els = _capability_elements(adapter)
    if els is not None:
        return els
    els = getattr(adapter, "message_types", None)
    if els is not None:
        return list(els)
    return list(fallback or [])


async def adapter_supported_elements_async(adapter, fallback=None):
    """双世代取适配器支持的元素类型（**异步**上下文用，3.x 正确 await 元数据）。

    取值顺序与同步版保持一致：先拿「同步就能拿到」的（同步元数据接口 / 能力对象上的
    `_supported_elements`）；只有两者都缺时才 await 元数据协程 ——
    这样内置适配器（QQ / Discord / Telegram / WebChat / BiliBili / 微信）走的是
    纯本地读取，不会因为一次主动/定时任务而多一次异步调度或潜在 I/O。
    任何异常/接口缺失都退回同步实现，与旧行为等价，只是不再产生
    「coroutine was never awaited」告警。
    """
    els = _capability_elements(adapter)
    if els is not None:
        return els

    get_cap = getattr(adapter, "get_capability", None)
    if callable(get_cap):
        try:
            from core.adapter.capabilities import IMCapability
            get_meta = getattr(get_cap(IMCapability), "get_message_metadata", None)
            if callable(get_meta):
                meta = get_meta()
                if inspect.isawaitable(meta):
                    meta = await meta
                els = getattr(meta, "supported_elements", None)
                if els is not None:
                    return list(els)
        except Exception:
            pass
    return adapter_supported_elements(adapter, fallback)

from core.plugin import logger
from core.chat.message_utils import KiraMessageBatchEvent
from core.chat.message_elements import Image, Sticker, Record
from core.provider import LLMResponse


class BufferedMsgShim:
    """把批次里的 KiraIMMessage 包装成与「缓冲中 KiraMessageEvent」相同的访问形状
    （``.message`` / ``.supported_elements`` / ``.message_types`` / ``.adapter`` /
    ``.session`` / ``.is_group_message()``），
    使"从批次还原回会话缓冲"的消息与正常入队消息对后续 flush 完全等价。

    框架 flush_session_messages 只从缓冲元素上取这几个属性
    （``messages=[m.message for m in pending]``，adapter/session/supported_elements
    取最后一条，见 core/workflow/src/im/batching.py 与 core/message_manager.py），
    故 shim 足够。与 Midflight 插件的同名 shim 保持完全一致（含双世代字段名）。

    ⚠ 为什么需要它：批次是在框架 flush 时由 ``buffer.flush()`` 生成的（消息已被弹出缓冲），
    任何"掐掉批次"的插件如果不把消息还原回缓冲，就等于把它们彻底丢掉
    （既不会进 LLM、也不在缓冲里，之后任何一轮都看不到）。
    """

    __slots__ = ("message", "supported_elements", "message_types",
                 "adapter", "session", "_is_group")

    def __init__(self, message, batch_event):
        self.message = message
        # 双世代：3.0+ 字段名 supported_elements（2.x=message_types）。
        # 两个属性都必须暴露：3.5.x 的 publish_buffered_messages 只读
        # last_event.supported_elements；2.x 读 message_types。缺新名会在
        # flush 弹出缓冲后抛 AttributeError，导致整批消息丢失。
        _els = getattr(batch_event, "supported_elements", None)
        if _els is None:
            _els = getattr(batch_event, "message_types", None)
        _els = list(_els) if _els is not None else []
        self.supported_elements = _els
        self.message_types = _els
        self.adapter = getattr(batch_event, "adapter", None)
        self.session = getattr(batch_event, "session", None)
        try:
            self._is_group = bool(batch_event.is_group_message())
        except Exception:
            self._is_group = getattr(message, "group", None) is not None

    def is_group_message(self):
        return self._is_group


def restore_messages_to_buffer(ctx, sid: str, messages: list, batch_event=None) -> int:
    """把批次里的消息原样放回会话缓冲**头部**（保持顺序），返回还原条数。

    还原后由既有「前文」机制接管：调用方随后会 ``event.stop()``（本批不进 LLM），
    而插件侧 ``batch_started`` 已清 ⇒ ``_debounce_loop`` 的保险丝不会 flush，
    要等下次真实唤醒把「前文 + 唤醒批次」一起送出 —— 语义正是"只当上下文看，
    不引起回复"，与旧版"整批丢掉"相比只是不再丢内容。

    失败（拿不到 buffer 等）返回 0，由调用方决定是否仍要 stop。
    """
    msgs = [m for m in (messages or []) if m is not None]
    if not msgs or not sid:
        return 0
    try:
        buf = ctx.get_buffer(sid)
    except Exception:
        return 0
    if buf is None:
        return 0
    try:
        buf.buffer[:0] = [BufferedMsgShim(m, batch_event) for m in msgs]
        return len(msgs)
    except Exception:
        logger.exception("[QueueMerge] 批次消息还原回缓冲失败（这批消息会丢）")
        return 0


def framework_serializes_turns() -> bool:
    """检测框架是否对同一会话的批次轮次做串行化（KiraAI v3.5.1+ PR #540）。

    3.5.1 起 DefaultIMWorkflow.handle_batch_event 用 per-session asyncio.Lock 包住
    整条批次管线（Prepare→Finalize），同一会话的后续批次必须等上一轮结束才会
    进入 ON_IM_BATCH_MESSAGE。旧版“并发批次进入钩子 → stop 进 pending”的模型
    不再成立，队列合并必须改走消息缓冲层的轮次闸门。

    探测：优先看工作流类是否带 _get_session_lock / _session_turn_locks；
    取不到时退回版本号（>= 3.5.1）。
    """
    try:
        from core.workflow.src.im.workflow import DefaultIMWorkflow as _W
        if hasattr(_W, "_get_session_lock"):
            return True
        code = getattr(getattr(_W, "handle_batch_event", None), "__code__", None)
        if code is not None:
            names = set(code.co_names)
            if "_get_session_lock" in names or "_session_turn_locks" in names:
                return True
    except Exception:
        pass
    try:
        from core.config.default import VERSION as _V
        parts = []
        for part in str(_V).lstrip("vV").split(".")[:3]:
            digits = "".join(ch for ch in part if ch.isdigit())
            parts.append(int(digits) if digits else 0)
        while len(parts) < 3:
            parts.append(0)
        return tuple(parts) >= (3, 5, 1)
    except Exception:
        return False


class TurnGate:
    """3.5.1+ 会话轮次闸门：把积压合并从批次层前移到消息缓冲层。

    一轮未结束时阻止插件 flush 新批次，让消息留在 SessionBuffer；轮次结束
    （ON_FINAL_RESULT / 末步 stop / stall 兜底）后一次性 flush，得到包含全部
    积压消息的单一批次（按 max_merge_messages / max_merge_est_tokens / 媒体上限
    拆批）。只在事件循环线程内读写，无锁；所有状态按 sid 保存并在轮次结束、
    批次被拦停或超时后清理。
    """

    # 刚发布批次、还没进入 ON_IM_BATCH_MESSAGE 的临时占位有效期（秒）。
    # 正常路径毫秒级进入钩子；超过说明批次被别的插件在 Prepare 阶段拦停。
    PROVISIONAL_TTL = 10.0
    # 未配置 stall 超时时的保底（秒）
    DEFAULT_STALL = 180.0

    def __init__(self, stall_timeout: Optional[float] = None,
                 enabled: Optional[bool] = None):
        self.enabled = framework_serializes_turns() if enabled is None else bool(enabled)
        if stall_timeout is None:
            self.stall_timeout = self.DEFAULT_STALL
            return
        try:
            st = float(stall_timeout)
        except (TypeError, ValueError):
            st = 0.0
        # 0 显式表示「关闭兜底」（与 inflight_stall_timeout=0 语义一致）
        self.stall_timeout = max(0.0, st)
        # sid -> {"event_id": str|None, "since": monotonic}
        self._active: dict[str, dict] = {}
        self._force: set[str] = set()

    @staticmethod
    def _now() -> float:
        return time.monotonic()

    def _expired(self, sid: str, now: float) -> bool:
        st = self._active.get(sid)
        if st is None:
            return True
        limit = self.PROVISIONAL_TTL if st.get("event_id") is None else self.stall_timeout
        return limit > 0 and (now - st.get("since", now)) >= limit

    def is_active(self, sid: str) -> bool:
        if not self.enabled or not sid:
            return False
        st = self._active.get(sid)
        if st is None:
            return False
        # 批次在本轮更晚阶段被其它插件 stop（如 KSM 组队列 LOW 钩子）：不会再有
        # 收尾事件 → 立即放行闸门，避免等 stall 超时（180s）才释放会话
        ev = st.get("event")
        if ev is not None and getattr(ev, "is_stopped", False):
            self._active.pop(sid, None)
            return False
        now = self._now()
        if self._expired(sid, now):
            self._active.pop(sid, None)
            return False
        return True

    def active_event_id(self, sid: str) -> Optional[str]:
        """当前活动轮次的 event_id；无活动返回 None；临时 flush 占位返回 ""。"""
        if not self.enabled or not sid:
            return None
        st = self._active.get(sid)
        if st is None:
            return None
        ev = st.get("event")
        if ev is not None and getattr(ev, "is_stopped", False):
            self._active.pop(sid, None)
            return None
        if self._expired(sid, self._now()):
            self._active.pop(sid, None)
            return None
        return st.get("event_id") or ""

    def remaining(self, sid: str) -> float:
        if not self.enabled or not sid:
            return 0.0
        st = self._active.get(sid)
        if st is None:
            return 0.0
        limit = self.PROVISIONAL_TTL if st.get("event_id") is None else self.stall_timeout
        if limit <= 0:
            return 0.0
        return max(0.0, limit - (self._now() - st.get("since", self._now())))

    def note_flush_pending(self, sid: str) -> None:
        """调用 ctx.flush_session_messages 前占位，防止 flush 途中并发再 flush。"""
        if not self.enabled or not sid:
            return
        if len(self._active) > 512:
            self.prune_expired()
        st = self._active.get(sid)
        if st is None:
            self._active[sid] = {"event_id": None, "since": self._now()}
        elif st.get("event_id") is None:
            st["since"] = self._now()

    def abort_flush_pending(self, sid: str) -> None:
        """flush 未发布批次（空缓冲/异常）→ 撤销临时占位。"""
        if not self.enabled or not sid:
            return
        st = self._active.get(sid)
        if st is not None and st.get("event_id") is None:
            self._active.pop(sid, None)

    def note_batch_entered(self, sid: str, event_id: str, event=None) -> None:
        if not self.enabled or not sid:
            return
        st = {"event_id": event_id, "since": self._now()}
        if event is not None:
            st["event"] = event
        self._active[sid] = st

    def note_batch_stopped(self, sid: str, event_id: str | None = None) -> None:
        if not self.enabled or not sid:
            return
        st = self._active.get(sid)
        if st is None:
            return
        if event_id is None or st.get("event_id") in (None, event_id):
            self._active.pop(sid, None)

    def note_activity(self, sid: str) -> None:
        if not self.enabled or not sid:
            return
        st = self._active.get(sid)
        if st is not None and st.get("event_id") is not None:
            st["since"] = self._now()

    def note_turn_end(self, sid: str, event_id: str | None = None) -> bool:
        """轮次结束；返回 True 表示此前确实有活动轮次被本次释放。"""
        if not self.enabled or not sid:
            return False
        st = self._active.get(sid)
        if st is None:
            return False
        eid = st.get("event_id")
        if event_id is not None and eid is not None and eid != event_id:
            return False
        self._active.pop(sid, None)
        return True

    def force(self, sid: str) -> None:
        if self.enabled and sid:
            self._force.add(sid)

    def has_force(self, sid: str) -> bool:
        return sid in self._force

    def take_force(self, sid: str) -> bool:
        if sid in self._force:
            self._force.discard(sid)
            return True
        return False

    def drop_force(self, sid: str) -> None:
        self._force.discard(sid)

    def clear(self, sid: str) -> None:
        self._active.pop(sid, None)
        self._force.discard(sid)

    def prune_expired(self) -> None:
        """清理已过期/已 stop 的轮次残留（长跑多会话时防字典无界增长）。"""
        if not self.enabled or not self._active:
            return
        now = self._now()
        for _sid in list(self._active):
            st = self._active.get(_sid)
            if st is None:
                continue
            ev = st.get("event")
            if ev is not None and getattr(ev, "is_stopped", False):
                self._active.pop(_sid, None)
                continue
            if self._expired(_sid, now):
                self._active.pop(_sid, None)

    def clear_all(self) -> None:
        self._active.clear()
        self._force.clear()

    def snapshot(self) -> dict:
        return {"enabled": self.enabled, "active": len(self._active),
                "forced": len(self._force)}


@dataclass
class PendingBatch:
    """待推送批次（记录进入 pending 的时刻，用于超时合并判定）"""
    arrival_ts: float
    batch: KiraMessageBatchEvent


class BatchMergeScheduler:
    """队列合并调度器：作为 mixin 组件挂在聊天插件上，不引用插件私有状态。"""

    def __init__(self, ctx, plugin_cfg: dict, bot_cfg: dict):
        self.ctx = ctx
        sec = plugin_cfg.get("section_queue_merge", {})
        self.enabled = sec.get("enabled", True)
        self.max_merge_seconds = float(sec.get("max_merge_seconds", 0))
        # 宿主可选注入 AdaptiveMergePolicy；0 自动档才跟随，正数始终是手动覆盖。
        self.adaptive_policy = None
        self.max_merge_batches_limit = int(sec.get("max_merge_batches_limit", 0))
        self.max_merge_messages = int(sec.get("max_merge_messages", -1))
        self.max_merge_est_tokens = int(sec.get("max_merge_est_tokens", 0))
        self.token_est_ratio = float(sec.get("token_est_ratio", 2.0))
        self.short_merge_max_messages = int(sec.get("short_merge_max_messages", -1))
        self.media_preprocess_enabled = sec.get("media_preprocess_enabled", True)
        self.media_preprocess_max_batches = int(sec.get("media_preprocess_max_batches", 0))
        self.debug_log_enabled = sec.get("debug_log_enabled", False)
        # in-flight 卡死兜底：从"最后一次 LLM 响应活动"起超过该时长仍无动静，才强制推送
        # 积压批次（防"批次被拦截但收尾事件永远不来"导致的会话队列死锁）。
        # 说明：批次一旦放行就走原版同一管线，LLM 挂起由框架 httpx 超时兜底（错误响应仍会
        # 触发收尾事件、自动释放 pending），本兜底只覆盖"根本没有收尾事件"的异常路径
        # （非 provider 异常任务崩溃 / 被其它插件 stop / 任务被取消）。
        # 阈值 = LLM 超时 + 工具执行超时：两次 LLM 活动之间最多夹一轮工具执行（无心跳），
        # 故余量取 tool_call_timeout 而非写死，用户改了配置也能自动对齐。
        # 配置：-1=自动（默认 LLM timeout + tool_call_timeout，默认值）；0=不设置（关闭兜底，
        #       完全信任事件配对，LLM 挂起由框架 httpx 超时兜底）；正整数=手动覆盖
        stall_cfg = float(sec.get("inflight_stall_timeout", -1))
        llm_timeout = 120.0
        tool_timeout = 60.0
        try:
            pm = getattr(ctx, "provider_mgr", None)
            if pm is not None and hasattr(pm, "get_default_llm"):
                client = pm.get_default_llm()
                if client is not None:
                    mc = getattr(client.model, "model_config", None) or {}
                    llm_timeout = float(mc.get("timeout", 120) or 120)
            tc = ctx.config.get_config("bot_config.agent.tool_call_timeout")
            if tc:
                tool_timeout = float(tc)
        except Exception:
            pass
        if stall_cfg == 0:
            self.inflight_stall_timeout = 0.0  # 关闭兜底
        elif stall_cfg > 0:
            self.inflight_stall_timeout = stall_cfg
        else:
            self.inflight_stall_timeout = llm_timeout + tool_timeout  # -1 自动

        # 最大 agent 步数（与框架 message_manager 同源 bot_config.agent.max_tool_loop）：
        # 用于识别"最后一步仍带工具"的 LLM 响应（该步工具执行完 agent 即结束，
        # 无最终文本收尾，需要提前标记 final 让队列立即推送）。无效值回退 2（框架默认）。
        try:
            self.max_steps = int(ctx.config.get_config("bot_config.agent.max_tool_loop"))
        except (TypeError, ValueError):
            self.max_steps = 2

        # 保留 -1 自动档，实际值在每次合并决策时读取，避免 WebUI 改条数后
        # 主 buffer 与 QueueMerge 分别使用新旧快照。兼容顶层和 section_basic 配置。
        self._bot_cfg = dict(bot_cfg or {})
        basic = plugin_cfg.get("section_basic", {}) or {}
        if isinstance(basic, dict) and isinstance(basic.get("fields"), dict):
            basic = basic["fields"]
        if not isinstance(basic, dict):
            basic = {}
        recv_unmentioned = plugin_cfg.get(
            "receive_unmentioned", basic.get("receive_unmentioned", False))
        unmentioned_cap = int(plugin_cfg.get(
            "max_unmentioned_messages", basic.get("max_unmentioned_messages", 5)))
        self._unmentioned_cap = unmentioned_cap if recv_unmentioned else 0

        # per-sid 状态
        self._inflight: dict[str, str] = {}          # sid -> event_id（当前正在处理的批次）
        # sid -> 该批次的事件对象：用来判断"这一轮是不是已经被停掉/结束了"
        # （事件被 stop() 之后框架不会再有任何收尾事件 → 不能傻等 stall 兜底）
        self._inflight_event: dict[str, object] = {}
        self._inflight_since: dict[str, float] = {}  # sid -> 最近一次 LLM 活动时间（卡死兜底用）
        self._final_marked: set[str] = set()         # 该 sid 的 in-flight 批次已进入最后一步
        self._pending: dict[str, list[PendingBatch]] = {}   # sid -> 待推送队列
        self._lock = asyncio.Lock()
        self._merge_task: Optional[asyncio.Task] = None
        # 兜底节拍的唤醒信号（见 _ensure_task_locked / _tick_loop）：
        # 有 pending 时立刻唤醒重算截止点，空闲时按 _next_watch_delay 懒睡
        self._tick_wake = asyncio.Event()
        # 3.5.1+ 会话轮次闸门（与旧 pending 状态机互斥：gate_enabled 时走缓冲层合并）
        self.turn_gate = TurnGate(self.inflight_stall_timeout)

    # ================= 动态攒批窗口与条数上限 =================

    def _buffer_cap(self) -> int:
        value = self.ctx.config.get_config("bot_config.bot.max_buffer_messages", None)
        if value is None:
            value = self._bot_cfg.get("max_buffer_messages", 5)
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return 5

    def _max_merge_messages_allowed(self) -> int:
        if self.max_merge_messages == -1:
            return (self._unmentioned_cap + self._buffer_cap()) * 3
        return self.max_merge_messages

    def _short_merge_max_allowed(self) -> int:
        if self.short_merge_max_messages == -1:
            return self._buffer_cap()
        return self.short_merge_max_messages

    def _uses_dynamic_window(self) -> bool:
        policy = self.adaptive_policy
        return self.max_merge_seconds <= 0 and policy is not None and bool(policy.enabled)

    def _merge_seconds_for(self, sid: str) -> float:
        if self.max_merge_seconds > 0:
            return self.max_merge_seconds
        if self._uses_dynamic_window():
            return max(0.1, float(self.adaptive_policy.current_window(sid)))
        return 0.0

    # ================= 3.5.1+ 会话轮次闸门（缓冲层积压合并） =================

    @property
    def gate_enabled(self) -> bool:
        """3.5.1+ 且队列合并开关开启时，走消息缓冲层轮次闸门。"""
        gate = getattr(self, "turn_gate", None)
        return bool(self.enabled and gate is not None and gate.enabled)

    def gate_blocks(self, sid: str) -> bool:
        if not self.gate_enabled:
            return False
        return self.turn_gate.is_active(sid)

    def gate_active_event_id(self, sid: str):
        if not self.gate_enabled:
            return None
        return self.turn_gate.active_event_id(sid)

    def gate_remaining(self, sid: str) -> float:
        if not self.gate_enabled:
            return 0.0
        return self.turn_gate.remaining(sid)

    def gate_note_flush_pending(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.note_flush_pending(sid)

    def gate_abort_flush(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.abort_flush_pending(sid)

    def gate_note_batch_entered(self, sid: str, event_id: str, event=None) -> None:
        if self.gate_enabled:
            self.turn_gate.note_batch_entered(sid, event_id, event)

    def gate_note_batch_stopped(self, sid: str, event_id: str | None = None) -> None:
        if self.gate_enabled:
            self.turn_gate.note_batch_stopped(sid, event_id)

    def gate_note_activity(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.note_activity(sid)

    def gate_note_turn_end(self, sid: str, event_id: str | None = None) -> bool:
        if not self.gate_enabled:
            return False
        return self.turn_gate.note_turn_end(sid, event_id)

    def gate_force(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.force(sid)

    def gate_has_force(self, sid: str) -> bool:
        return bool(self.gate_enabled and self.turn_gate.has_force(sid))

    def gate_take_force(self, sid: str) -> bool:
        if not self.gate_enabled:
            return False
        return self.turn_gate.take_force(sid)

    def gate_drop_force(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.drop_force(sid)

    def gate_clear(self, sid: str) -> None:
        if self.gate_enabled:
            self.turn_gate.clear(sid)

    def gate_pending_sids(self) -> set:
        if not self.gate_enabled:
            return set()
        return set(self.turn_gate._active) | set(self.turn_gate._force)

    def gate_clear_all(self) -> None:
        try:
            self.turn_gate.clear_all()
        except Exception:
            pass

    def _event_has_media(self, item) -> bool:
        """单个缓冲事件/消息是否含图片、表情或语音。"""
        msg = getattr(item, "message", item)
        if getattr(msg, "_pir_media", None) or getattr(msg, "_pir_images", None):
            return True
        for elem in getattr(msg, "chain", None) or []:
            if isinstance(elem, (Image, Sticker, Record)):
                return True
        return False

    def _estimate_event_tokens(self, item, ratio: float) -> int:
        msg = getattr(item, "message", item)
        text = getattr(msg, "message_str", None) or ""
        if not text:
            parts = []
            for elem in getattr(msg, "chain", None) or []:
                t = getattr(elem, "text", None)
                if t:
                    parts.append(str(t))
                else:
                    cap = getattr(elem, "caption", None)
                    if cap:
                        parts.append(str(cap))
            text = "".join(parts)
        try:
            return int(len(text) / ratio) if ratio > 0 else 0
        except Exception:
            return 0

    def gate_flush_filter(self):
        """gate 模式按上限生成 flush 过滤谓词；无上限时返回 None（不拆批）。

        保留配置语义：max_merge_messages（消息数）、max_merge_est_tokens（估算 token）、
        media_preprocess_max_batches（单批含媒体消息数）。余下消息留在缓冲，等下一轮
        结束后的闸门 flush 继续发送（等价旧 pending 拆批后留待下轮）。
        """
        max_msgs = self._max_merge_messages_allowed()
        if self.max_merge_batches_limit > 0:
            # 3.5.1+ 闸门模式下“批次”已被缓冲合并成一批；把批次数上限折算为
            # 消息数上限（每批约 max_buffer_messages 条），避免该配置静默失效。
            try:
                _batch_msgs = self.max_merge_batches_limit * max(1, self._buffer_cap())
                max_msgs = min(max_msgs, _batch_msgs) if max_msgs else _batch_msgs
            except Exception:
                pass
        max_tokens = self.max_merge_est_tokens
        media_limit = self.media_preprocess_max_batches if self.media_preprocess_enabled else 0
        if not max_msgs and not max_tokens and not media_limit:
            return None
        ratio = max(1.0, float(self.token_est_ratio or 2.0))
        state = {"count": 0, "tokens": 0, "media": 0, "closed": False}

        def _pred(event) -> bool:
            try:
                if state["closed"]:
                    return False
                if max_msgs and state["count"] >= max_msgs:
                    state["closed"] = True
                    return False
                has_media = self._event_has_media(event)
                if media_limit and has_media and state["media"] >= media_limit:
                    state["closed"] = True
                    return False
                toks = self._estimate_event_tokens(event, ratio) if max_tokens else 0
                if max_tokens and state["count"] > 0 and state["tokens"] + toks > max_tokens:
                    state["closed"] = True
                    return False
                state["count"] += 1
                state["tokens"] += toks
                if has_media:
                    state["media"] += 1
                return True
            except Exception:
                return state["count"] == 0

        return _pred

    # ================= 调试日志 =================

    def _log(self, sid: str, msg: str):
        """debug_log_enabled 开启时打印队列合并状态日志（info 级别，便于排查）。"""
        if self.debug_log_enabled:
            logger.info(f"[QueueMerge] {sid} {msg}")

    # ================= 钩子（由宿主插件的 @on.xxx 转发调用） =================

    async def on_batch_message(self, event: KiraMessageBatchEvent, *_):
        """ON_IM_BATCH_MESSAGE：主入口，放行 or 拦截入队。"""
        if not self.enabled:
            return
        sid = event.session.sid
        if self.gate_enabled:
            # 3.5.1+：框架已用 per-session 轮次锁串行批次，不会再有并发批次
            # 进入钩子。这里只登记“本会话有一轮在跑”，积压由 main 的缓冲闸门
            # 留在 SessionBuffer 里，轮次结束后合并 flush。
            self.turn_gate.note_batch_entered(sid, event.event_id, event)
            return
        _push_now = None
        async with self._lock:
            # 自己推送的（合并/重放）批次：_qm_self 自发布标记直接放行（双保险，
            # 不依赖 in-flight 匹配——异步窗口/重复事件下 in-flight 可能已被误清）。
            # 同时恢复 in-flight 跟踪，确保收尾事件能触发下一轮推送决策。
            # 外部批次（core trigger/flush 创建）extra 默认 None，判空后再取标记（与 S 版对齐）
            if event.extra and event.extra.get("_qm_self"):
                self._inflight[sid] = event.event_id
                self._inflight_event[sid] = event
                self._inflight_since[sid] = time.time()
                self._log(sid, f"自发布批次 {event.event_id} 直接放行（_qm_self）")
                return
            if self._inflight.get(sid) == event.event_id:
                # 兼容旧路径：in-flight 匹配也放行（无 _qm_self 标记的历史批次）
                return
            if sid in self._inflight or self._pending.get(sid):
                # 积压媒体限制：pending 中已积压的含媒体批次达到上限时，
                # 新到的含媒体批次直接放行独立处理（媒体及时识别，不无限积压/重复 VLM）
                if (self.media_preprocess_enabled and self.media_preprocess_max_batches > 0
                        and self._has_media(PendingBatch(time.time(), event))
                        and self._count_media_batches(self._pending.get(sid, [])) >= self.media_preprocess_max_batches):
                    self._log(sid, f"媒体批次超积压上限({self.media_preprocess_max_batches})，直接放行独立处理 {event.event_id}")
                    return
                # 已有批次处理中 / 已有积压 -> 拦截进 pending
                self._pending.setdefault(sid, []).append(PendingBatch(time.time(), event))
                event.stop()
                pend_n = len(self._pending[sid])
                self._log(sid, f"拦截批次 {event.event_id} 进 pending（pending={pend_n}）")
                self._ensure_task_locked()
                # ★ 若当前 in-flight 其实**已被 stop**（停止词 / 交棒 / 批他插件在批次
                #   阶段掐停）：它不会再有任何收尾事件，别让这批消息等下一次兜底节拍，
                #   锁外立刻走推送决策（0 延迟）。真正的校验仍在 _push_pending 锁内
                #   （in-flight 必须仍是它），所以这里只是"提前叫醒"，不会误推。
                _inflight_eid = self._inflight.get(sid)
                if _inflight_eid and self._is_stopped(self._inflight_event.get(sid)):
                    _push_now = _inflight_eid
            else:
                # 空闲 -> 放行
                self._inflight[sid] = event.event_id
                self._inflight_event[sid] = event
                self._inflight_since[sid] = time.time()
                self._log(sid, f"放行批次 {event.event_id}")
        # 锁外推送（_push_pending 自己取锁；锁内调用会死锁）
        if _push_now:
            self._log(sid, f"in-flight {_push_now} 已被 stop，立即推送 pending（不等节拍）")
            await self._push_pending(sid, _push_now)

    async def on_llm_response(self, event: KiraMessageBatchEvent, resp: LLMResponse, *_):
        """ON_LLM_RESPONSE：任何响应都刷新 in-flight 活动计时（LLM 慢但活着 = 不判卡死）；
        无 tool_calls = 该批次最后一步（文本收尾）-> 标记；
        最后一步仍带 tool_calls（agent_step_index >= max_tool_loop）-> 工具执行完 agent
        即结束（无最终文本收尾），同样标记，避免等卡死兜底（默认 180s）才推送 pending。"""
        if not self.enabled:
            return
        sid = event.session.sid
        if self.gate_enabled:
            self.turn_gate.note_activity(sid)
            return
        async with self._lock:
            if self._inflight.get(sid) == event.event_id:
                self._inflight_since[sid] = time.time()  # 活动心跳（含工具中间步）
                if not resp.tool_calls:
                    self._final_marked.add(sid)
                    self._log(sid, f"批次 {event.event_id} 进入最后一步（文本收尾）")
                elif self._is_last_step(resp):
                    self._final_marked.add(sid)
                    self._log(sid, f"批次 {event.event_id} 最后一步仍带工具，提前标记收尾")

    async def on_step_result(self, event: KiraMessageBatchEvent, *_):
        """ON_STEP_RESULT：最后一步消息已发送完（事实 #9）-> 执行推送决策（0 延迟）。

        ⚠️ done_event_id 校验：KiraAI EventBus.publish 只是异步入队，hook 分发在
        dispatch() 消费循环异步执行；hook 重复注册（热重载累积）时 ON_STEP_RESULT 会
        对同一 event 广播多次。无校验时第二次调用会无条件清 _inflight，导致刚发布的
        合并批次到达 on_batch_message 时匹配不上、被误判为外部批次拦截进 pending，
        与 ContextCondensation 等阻塞型插件共存时稳定复现队列死锁。"""
        if not self.enabled:
            return
        sid = event.session.sid
        if self.gate_enabled:
            self.turn_gate.note_activity(sid)
            return
        need_push = False
        async with self._lock:
            # 锁内只判定；真正的二次校验在 _push_pending 锁内再做（双保险）
            # 本轮被谁 stop() 了（停止词 / 其它插件掐停）：框架此后**不会**再有
            # ON_LLM_RESPONSE 或工具边界，_final_marked 永远不会置位 —— 不能傻等
            # inflight_stall_timeout（默认约 180s），当场就推 pending。
            if self._inflight.get(sid) == event.event_id and (
                    sid in self._final_marked or self._is_stopped(event)):
                need_push = True
        if need_push:
            await self._push_pending(sid, event.event_id)

    async def on_final_result(self, event: KiraMessageBatchEvent, final_result=None, *_):
        """ON_FINAL_RESULT（框架 v2.34.4 起真正派发，KiraAI #308）：一轮 agent 执行结束的
        **权威信号**（agent 循环结束、消息已发出、记忆未写入；被 stop 的轮照样派发）。

        只为兜底推送 pending，覆盖 ON_STEP_RESULT 覆盖不到的一条路径：
        最后一步发送在 `AFTER_XML_PARSE` 阶段被 stop → `send_llm_text` 提前 `return False`
        → **ON_STEP_RESULT 根本不会派发** → `_final_marked` 早已置位却没人来推 →
        in-flight 挂着、pending 干等 stall 超时（默认约 180s）。

        幂等：`_push_pending` 锁内要求 in-flight 仍是本事件才执行；正常一轮（ON_STEP_RESULT
        已推过）此时 in-flight 已换成新批次 → 直接跳过；没有 pending 时也只清 in-flight
        （本轮确实结束了，清掉是正确的）。"""
        if not self.enabled:
            return
        try:
            sid = event.session.sid
        except Exception:
            return
        if self.gate_enabled:
            # 轮次结束由宿主 main 统一处理（释放闸门 + 合并 flush 缓冲）
            return
        if self._inflight.get(sid) != event.event_id:
            return
        self._log(sid, f"ON_FINAL_RESULT 兜底：本轮 {event.event_id} 结束，检查 pending")
        await self._push_pending(sid, event.event_id)

    @staticmethod
    def _is_stopped(event) -> bool:
        """该批次事件是否已经被 stop()（= 这一轮不会再有任何收尾事件）。

        框架的钩子循环/消费者只看 `event.is_stopped` 就 break，被停掉的那一轮不会再有
        ON_LLM_RESPONSE / ON_TOOL_RESULT / ON_STEP_RESULT —— 单靠 _final_marked 判断
        "已收尾"会让 in-flight 一直挂着，pending 只能等 stall 兜底（默认约 180s）。
        """
        try:
            return bool(getattr(event, "is_stopped", False))
        except Exception:
            return False

    def _current_max_steps(self) -> int:
        """每次现读 max_tool_loop（与框架同源；WebUI 改配置无需重载）。"""
        try:
            value = self.ctx.config.get_config("bot_config.agent.max_tool_loop")
            if value is not None:
                return int(value)
        except Exception:
            pass
        return int(getattr(self, "max_steps", 2) or 2)

    def _is_last_step(self, resp: LLMResponse) -> bool:
        """agent_step_index 是否已达最大步数（框架最后一步）。

        框架 agent_executor 每步写入 llm_resp.agent_step_index = step_index（1 起），
        最后一步 == max_tool_loop；该步即使仍带 tool_calls，工具执行完 agent 也会结束
        （无最终文本收尾），故需提前标记。旧框架/其它调用方缺该字段时返回 False，
        自动退回原行为（等卡死兜底），不出错。
        """
        idx = getattr(resp, "agent_step_index", None)
        try:
            return idx is not None and int(idx) >= self._current_max_steps()
        except (TypeError, ValueError):
            return False

    # ================= 推送决策（三分支，串行） =================

    async def _push_pending(self, sid: str, done_event_id: str):
        """锁内决策 + 状态更新，锁外 publish。

        ⚠️ done_event_id 双保险：_decide_and_apply_locked 会无条件清 _inflight，
        只有 in-flight 仍是本次完成事件时才允许执行；重复/过期广播直接跳过，不误清状态。
        """
        to_publish = None
        async with self._lock:
            if self._inflight.get(sid) != done_event_id:
                self._log(sid, f"忽略过期完成事件 {done_event_id}（in-flight={self._inflight.get(sid)}）")
                return
            to_publish = self._decide_and_apply_locked(sid)
        if to_publish is not None:
            n_msgs = len(to_publish.messages)
            self._log(sid, f"发布批次 {to_publish.event_id}（{n_msgs} 条消息，来自 {len(to_publish.extra.get('merged_from', []))} 个来源）")
            await self.ctx.event_bus.publish(to_publish)

    def _decide_and_apply_locked(self, sid: str) -> Optional[KiraMessageBatchEvent]:
        """三分支推送决策（须持有 _lock）：返回要发布的合并批次，状态已更新。"""
        pending = self._pending.pop(sid, [])
        self._inflight.pop(sid, None)
        self._inflight_event.pop(sid, None)
        self._inflight_since.pop(sid, None)
        self._final_marked.discard(sid)
        if not pending:
            return None

        total_msgs = sum(len(pb.batch.messages) for pb in pending)
        est_tokens = self._estimate_tokens(pending)
        merge_seconds = self._merge_seconds_for(sid)
        short_merge_max = self._short_merge_max_allowed()
        max_merge_messages = self._max_merge_messages_allowed()

        # 分支① 软合并：小积压提前合并（消息数 <= 软合并上限 且 <= 合并消息数上限 且 token 不超）
        if (total_msgs <= short_merge_max
                and total_msgs <= max_merge_messages
                and (self.max_merge_est_tokens == 0 or est_tokens <= self.max_merge_est_tokens)):
            self._log(sid, f"软合并：{len(pending)}批次/{total_msgs}条（≤软合并上限{short_merge_max}）")
            to_merge, rest = self._split_by_limits(pending)
        # 分支② 超时合并：攒批到点合并（无论消息多少，超限拆批）
        elif time.time() - pending[0].arrival_ts >= merge_seconds:
            waited = time.time() - pending[0].arrival_ts
            self._log(sid, f"超时合并：攒批 {waited:.1f}s ≥ {merge_seconds:.2f}s，{len(pending)}批次/{total_msgs}条")
            to_merge, rest = self._split_by_limits(pending)
        # 动态自动档：未到窗口且不满足软合并时，整组 pending 继续等待；
        # 不走旧的“先单推第一批”分支，否则动态攒批窗口形同虚设。
        elif self._uses_dynamic_window() and time.time() - pending[0].arrival_ts < merge_seconds:
            self._pending[sid] = pending
            self._log(sid, f"动态攒批等待：{len(pending)}批次/{total_msgs}条，窗口 {merge_seconds:.2f}s")
            return None
        # 分支③ 独立推送：只推第一个批次（1:1），其余留 pending 等下一轮
        else:
            self._log(sid, f"独立推送：第1个批次（{len(pending[0].batch.messages)}条），其余 {len(pending) - 1} 个留 pending")
            to_merge, rest = [pending[0]], pending[1:]

        if rest:
            self._log(sid, f"拆批/留存：本次合 {len(to_merge)} 批次，{len(rest)} 批次留待下轮")
            self._pending[sid] = rest
        else:
            self._pending.pop(sid, None)
        merged = self._build_merged_batch(to_merge)
        self._inflight[sid] = merged.event_id
        self._inflight_event[sid] = merged
        self._inflight_since[sid] = time.time()
        return merged

    async def drop_sustain_pending(self, sid: str, hit_ids) -> int:
        """把 pending 中「仅由持续命中消息触发」的批次**退成前文**（持续对话停窗时调用）。

        判定：批次内所有 mentioned 消息的 message_id 都在 hit_ids 中 → 该批次的
        触发完全来自持续命中，不应在 AI 已终止本轮后再引起一次回复；
        含真实唤醒消息（@/唤醒词/引用回复，mentioned 但不在 hit_ids）或不含任何
        mentioned 消息的批次一律保留不动。

        ⚠ 与旧实现的关键区别：这些批次的**消息**已经被框架 flush 出会话缓冲
        （flush_session_messages → buffer.flush() 弹出全部）——旧实现只丢弃批次，
        等于把这批消息**直接丢掉**（既不会进 LLM、也不会进后续上下文，旧注释已承认）。
        现在改为：批次照旧不进 LLM（不引起回复），但批次里的消息**原样放回会话缓冲头部**
        → 退成「前文」，随下次真实唤醒一起送进 LLM。因此也**不再取消媒体预取**
        （这批会进上下文，识别结果依然有用；结果按 md5 进缓存，不会白烧）。

        只动 pending，不触碰 _inflight / _final_marked，不影响推送决策状态机。
        返回处理的批次数。
        """
        if not hit_ids:
            return 0
        to_restore: list[tuple] = []      # [(batch_event, [msgs])]
        async with self._lock:
            pending = self._pending.get(sid)
            if not pending:
                return 0
            kept: list[PendingBatch] = []
            dropped = 0
            for pb in pending:
                msgs = getattr(pb.batch, "messages", None) or []
                mentioned = [m for m in msgs if getattr(m, "is_mentioned", False)]
                if mentioned and all(getattr(m, "message_id", None) in hit_ids for m in mentioned):
                    dropped += 1
                    to_restore.append((pb.batch, msgs))
                    self._log(sid, f"停窗积压批次 {pb.batch.event_id} 的 {len(msgs)} 条消息转前文（不回一轮）")
                else:
                    kept.append(pb)
            if dropped:
                if kept:
                    self._pending[sid] = kept
                else:
                    self._pending.pop(sid, None)
        # 锁外还原（与 _push_pending 的"锁内决策、锁外发布"同范式）
        for batch_event, msgs in to_restore:
            restore_messages_to_buffer(self.ctx, sid, msgs, batch_event)
        return dropped

    # ================= 阈值防护 =================

    def _split_by_limits(self, pending: list[PendingBatch]):
        """按 批次数 / 媒体批次 / 消息数 / token 上限拆批，返回 (to_merge, rest)。"""
        to_merge: list[PendingBatch] = []
        rest: list[PendingBatch] = []
        total_msgs = 0
        total_tokens = 0
        media_batches = 0
        max_merge_messages = self._max_merge_messages_allowed()
        for pb in pending:
            msgs = len(pb.batch.messages)
            toks = self._estimate_tokens([pb])
            has_media = self._has_media(pb)
            if (self.max_merge_batches_limit and len(to_merge) >= self.max_merge_batches_limit):
                rest.append(pb)
                continue
            if (self.media_preprocess_enabled and self.media_preprocess_max_batches
                    and has_media and media_batches >= self.media_preprocess_max_batches):
                rest.append(pb)
                continue
            if max_merge_messages and total_msgs + msgs > max_merge_messages:
                rest.append(pb)
                continue
            if self.max_merge_est_tokens and total_tokens + toks > self.max_merge_est_tokens:
                rest.append(pb)
                continue
            to_merge.append(pb)
            total_msgs += msgs
            total_tokens += toks
            if has_media:
                media_batches += 1
        if not to_merge and pending:
            # 极端：第一个批次自身就超限 -> 仍合并它（1:1 语义，宁可超限不可丢/死循环）
            to_merge = [pending[0]]
            rest = pending[1:]
        return to_merge, rest

    def _estimate_tokens(self, batches: list[PendingBatch]) -> int:
        """粗略估算 token：文本字符数 / 估算系数。"""
        try:
            ratio = max(1.0, float(self.token_est_ratio or 2.0))
        except (TypeError, ValueError):
            ratio = 2.0
        total = 0
        for pb in batches:
            for m in pb.batch.messages:
                msg_str = getattr(m, "message_str", None) or ""
                total += int(len(msg_str) / ratio)
        return total

    def _has_media(self, pb: PendingBatch) -> bool:
        for m in pb.batch.messages:
            # 三重判定，任一命中即视为含媒体：
            #   1) _pir_media   —— 本插件 stage1 的暂存索引（图片/表情）
            #   2) _pir_images  —— 并行识图插件（PIR）的暂存索引
            #   3) chain 元素   —— 保底：图片/表情**仍留在 chain 中**（stage1 只设 caption，
            #                      不替换元素）；而语音 Record 在 stage1 会被替换成 Text
            #                      标识符，此时靠 (1) 命中。
            if getattr(m, "_pir_media", None):
                return True
            if getattr(m, "_pir_images", None):
                return True
            for elem in getattr(m, "chain", []) or []:
                if isinstance(elem, (Image, Sticker, Record)):
                    return True
        return False

    def _count_media_batches(self, pending: list[PendingBatch]) -> int:
        """统计 pending 中含媒体元素的批次数（积压媒体限制用）。"""
        return sum(1 for pb in pending if self._has_media(pb))

    # ================= 批次构造 =================

    def _build_merged_batch(self, batches: list[PendingBatch]) -> KiraMessageBatchEvent:
        """合并批次构造：必须沿用原 KiraIMMessage 引用（绝不克隆），属性取最后一批。"""
        msgs = []
        for pb in batches:
            msgs.extend(pb.batch.messages)
        last = batches[-1].batch
        _last_els = getattr(last, "supported_elements", None)
        if _last_els is None:
            _last_els = getattr(last, "message_types", None)
        merged = KiraMessageBatchEvent(
            **elements_kw(KiraMessageBatchEvent, _last_els),
            timestamp=int(time.time()),
            adapter=last.adapter,
            session=last.session,
            messages=msgs,
            # 必须继承原批次的 model_group（框架：自定义模型组，未设则回退默认 LLM）。
            # 不继承会让「会话级模型组」的批次被合并后静默改用默认模型。
            model_group=list(getattr(last, "model_group", None) or []),
            extra={**(getattr(last, "extra", None) or {}),
                   "merged_from": [b.batch.event_id for b in batches],
                   "_qm_self": True},  # 自发布标记：on_batch_message 识别后无条件放行
        )
        return merged

    # ================= 兜底 tick（仅 in-flight 卡死） =================

    # 空闲（没有任何 pending）时的懒轮询间隔（纯保险，不再固定 0.5s 空转）
    IDLE_WATCH_INTERVAL = 5.0
    # 发现"in-flight 已被 stop"时的最短复查间隔
    STOPPED_RECHECK_INTERVAL = 0.05

    def _ensure_task_locked(self):
        if self._merge_task is None or self._merge_task.done():
            self._merge_task = asyncio.create_task(self._tick_loop())
        # 有新 pending：立刻叫醒兜底节拍重算截止点（不会因此晚处理）
        try:
            self._tick_wake.set()
        except Exception:
            pass

    def _next_watch_delay(self) -> float:
        """下一次兜底检查还要睡多久——贴着**最近的截止点**，而不是固定 0.5s 空转。

        - 没有任何 pending → 懒睡 IDLE_WATCH_INTERVAL（最后一道保险）；
        - 有 pending 且 in-flight 已被 stop → STOPPED_RECHECK_INTERVAL（尽快处理，
          与事件驱动路径互为保险）；
        - 否则取「卡死兜底剩余时间」与「攒批窗口剩余时间」的较小值。

        `_tick` 本身的判断逻辑完全不变，只是被叫醒的时机更准：既不空转，
        也不会比旧版（每 0.5s 必醒）晚处理任何已知路径。
        """
        if not self._pending:
            # 无 pending 但存在"in-flight 已 stop"的悬挂会话时，尽快醒来清场
            # （_tick 的清场分支），否则懒睡 IDLE_WATCH_INTERVAL
            for sid, eid in self._inflight.items():
                if eid and self._is_stopped(self._inflight_event.get(sid)):
                    return self.STOPPED_RECHECK_INTERVAL
            return self.IDLE_WATCH_INTERVAL
        now = time.time()
        delay = self.IDLE_WATCH_INTERVAL
        for sid, pending in self._pending.items():
            if not pending:
                continue
            if self._inflight.get(sid) and self._is_stopped(self._inflight_event.get(sid)):
                return self.STOPPED_RECHECK_INTERVAL
            candidates = []
            if (self._inflight.get(sid) and sid not in self._final_marked
                    and self.inflight_stall_timeout > 0):
                candidates.append(
                    self.inflight_stall_timeout - (now - self._inflight_since.get(sid, now))
                )
            merge_seconds = self._merge_seconds_for(sid)
            if merge_seconds > 0:
                candidates.append(merge_seconds - (now - pending[0].arrival_ts))
            if candidates:
                delay = min(delay, max(self.STOPPED_RECHECK_INTERVAL, min(candidates)))
        return delay

    async def _tick_loop(self):
        while True:
            try:
                self._tick_wake.clear()
                try:
                    await asyncio.wait_for(self._tick_wake.wait(),
                                           timeout=self._next_watch_delay())
                except asyncio.TimeoutError:
                    pass
                await self._tick()
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("[QueueMerge] tick loop error")
                await asyncio.sleep(0.5)

    async def _tick(self):
        to_publish = []
        async with self._lock:
            now = time.time()
            # 清场：in-flight 已被 stop 但该 sid 无 pending（如批次被 KSM 组锁拦停后
            # 悬挂）——不会再来任何收尾事件，等到下一条消息/stall 兜底才清会白压会话
            # 状态（多一跳延迟）。走与 on_batch/收尾路径相同的 _decide_and_apply_locked
            # 清理逻辑（无 pending 时只清 in-flight 状态，返回 None 不推送）
            for sid in list(self._inflight):
                if self._pending.get(sid):
                    continue                       # 有 pending 的走下面的推送决策
                ev = self._inflight_event.get(sid)
                if ev is not None and self._is_stopped(ev):
                    self._log(sid, "in-flight 已 stop 且无 pending，清场释放会话状态")
                    self._decide_and_apply_locked(sid)
            for sid in list(self._pending):
                pending = self._pending.get(sid)
                if not pending:
                    continue
                inflight = self._inflight.get(sid)
                if inflight and self._is_stopped(self._inflight_event.get(sid)):
                    # 本轮已经被停掉（停止词 / 其它插件掐停）：不会再有任何收尾事件，
                    # 不必等 stall 兜底，直接走下面的推送决策
                    self._log(sid, "in-flight 已被 stop，不等 stall 直接推送 pending")
                elif inflight and sid not in self._final_marked:
                    # in-flight 仍在处理（未到最后一步）
                    # 卡死判定：自最后一次 LLM 活动（on_llm_response 心跳，含工具中间步）
                    # 起超过 inflight_stall_timeout 仍无动静 —— LLM 挂起/任务崩溃/被其他插件
                    # stop 都会让收尾事件永远不来，此时强制清场推送 pending 防队列死锁。
                    # 配置 0（不设置）时 timeout=0，恒不判定。
                    stalled = (
                        self.inflight_stall_timeout > 0
                        and now - self._inflight_since.get(sid, now) >= self.inflight_stall_timeout
                    )
                    if not stalled:
                        # 只有用户显式设置的固定正数保留旧的“在飞也强制推送”语义。
                        # 动态自动窗口到点仅表示 merge-ready，绝不制造并发 LLM 批次。
                        if (not self._uses_dynamic_window() and self.max_merge_seconds > 0
                                and now - pending[0].arrival_ts >= self.max_merge_seconds):
                            self._log(sid, "超时兜底：in-flight 未收尾且攒批到点，强制推送 pending")
                        else:
                            continue
                    else:
                        self._log(sid, f"in-flight 卡死兜底（>{self.inflight_stall_timeout:.0f}s 无收尾），强制推送 pending")
                else:
                    # in-flight 已收尾 / 空闲：直接推送 pending（无防抖等待，
                    # 消息缓冲合并由框架 debounce 层负责）
                    pass
                merged = self._decide_and_apply_locked(sid)
                if merged is not None:
                    to_publish.append(merged)
        for merged in to_publish:
            n_msgs = len(merged.messages)
            self._log(merged.session.sid, f"发布批次 {merged.event_id}（{n_msgs} 条）")
            await self.ctx.event_bus.publish(merged)

    # ================= 生命周期 =================

    async def shutdown(self):
        """terminate 时调用：pending 以【全新 batch】按 sid 合并重发（新 event_id、干净 stop 状态），
        取消 tick。可重入。

        ⚠️ 必须用全新 batch 对象：KiraMessageBatchEvent._is_stopped 一旦 stop() 置 True 无法复位，
        event_id 也只在构造时生成。原对象（is_stopped=True）重进 ON_IM_BATCH_MESSAGE 管线后，
        钩子循环执行第一个钩子就会判停并 return，消息永远不会再被处理（热重载丢消息根因）。
        """
        task = None
        to_publish: list[PendingBatch] = []
        async with self._lock:
            task = self._merge_task
            self._merge_task = None
            for sid, pend in self._pending.items():
                to_publish.extend(pend)
                for pb in pend:
                    self._log(sid, f"shutdown 重发 pending 批次 {pb.batch.event_id}")
            self._pending.clear()
            self._inflight.clear()
            self._inflight_event.clear()
            self._inflight_since.clear()
            self._final_marked.clear()
        try:
            self.turn_gate.clear_all()
        except Exception:
            pass
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        # 按 sid 分组，每 sid 合并为一个全新批次发布
        by_sid: dict[str, list[PendingBatch]] = {}
        for pb in to_publish:
            by_sid.setdefault(pb.batch.session.sid, []).append(pb)
        for sid, pend in by_sid.items():
            try:
                fresh = self._build_merged_batch(pend)
                self._log(sid, f"shutdown 重发合并批次 {fresh.event_id}（{len(pend)} 批次 / {len(fresh.messages)} 条）")
                await self.ctx.event_bus.publish(fresh)
            except Exception:
                logger.exception("[QueueMerge] shutdown republish failed")
