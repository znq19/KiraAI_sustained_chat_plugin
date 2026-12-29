"""聊天增强引擎（s/z 新版本共享）：存在感节流 / 骚扰感知化 / 休眠状态机 / 通知合并

设计规格：融合版设计规格v3.md
- 存在感节流：双窗口 bot 发言占比 → k_prob 调节系数 + 存在感评分（评分补正概率触发）
- 骚扰感知化：戳/at/关键词/引用频率检测 → System 通知 → bot 用 XML tag 决策屏蔽
- 休眠状态机：dormant_ranges 休眠时段 + 起夜概率 + 维持期（续窗/一次性/次数/主动续窗限制）
- 通知合并：per-session 挂起队列，on_llm_request 时统一注入；绑定触发消息，只在真实批次中搭车，绝不 publish_notice 唤醒

宿主插件（s/z main.py）实例化本引擎，并在钩子里调用对应方法。
"""

from __future__ import annotations

import asyncio
import random
import re
import time
from collections import defaultdict, deque
from typing import Optional

from core.plugin import logger

try:
    from core.chat import MessageChain
    from core.chat.message_elements import Text as _Text
    from core.chat.message_elements import Reply as _Reply
except Exception:
    MessageChain = None
    _Text = None
    _Reply = None

try:
    from core.prompt_manager import Prompt as _Prompt
except Exception:
    _Prompt = None


def _notice_message_key(message) -> str:
    """通知搭车键：优先 message_id；无 id 的消息用对象身份兜底。"""
    mid = getattr(message, "message_id", None)
    if mid is not None and str(mid).strip().lower() not in ("", "none", "null"):
        return f"m:{mid}"
    return f"o:{id(message)}"


def _safe_int(v, default: int) -> int:
    """安全整数转换：None/非法类型/非法值回退默认。"""
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _safe_float(v, default: float) -> float:
    """安全浮点转换：None/非法类型/非法值回退默认。"""
    try:
        return float(v)
    except (TypeError, ValueError):
        return default

_NUM_SEP_RE = re.compile(r"[,，;；、\s]+")


def _flatten_values(values) -> list:
    """把「分值」列表拍平成纯数字（字符串）列表。

    WebUI 的分值字段是**标签输入**（TagInput：输入一个按回车加一个标签），正常用法
    是一个标签一个数字；但用户也可能在一个标签里写成 "10,5" / "10 5" / "10、5"。
    这里按常见分隔符拆开，避免 `float("10,5")` 失败后静默回退成默认值造成困惑。
    仅对**分值**做此处理——关键词不拆（词本身可能含空格，如 "iPhone 15"）。
    """
    out = []
    for v in (values or []):
        if isinstance(v, (int, float)):
            out.append(v)
            continue
        for part in _NUM_SEP_RE.split(str(v).strip()):
            if part:
                out.append(part)
    return out


def _pair_keywords(words, values, default_value: float = 5.0) -> list:
    """把「关键词列表」与「分值列表」配对成 [(word, value), ...]。

    配对规则（用户约定）：
      · values 为空            → 全部使用 default_value；
      · values 少于 words      → 最后一个分值**沿用**给后面的词
                                 （如 words=[A,B,C] + values=[10,5] → A=10, B=5, C=5）；
      · values 多于 words      → **多余的分值忽略**（如 words=[A] + values=[10,5] → 只取 A=10）；
      · values 只有一个数      → 该数作用于全部词。
    关键词统一小写做子串匹配（与宿主 _check_stop_keywords / waking_words 口径一致）。
    """
    ws = [str(w).strip().lower() for w in (words or []) if str(w).strip()]
    vs = [_safe_float(v, default_value) for v in _flatten_values(values)]
    out = []
    for i, w in enumerate(ws):
        v = (vs[i] if i < len(vs) else vs[-1]) if vs else default_value
        out.append((w, v))
    return out


def _debug_enabled(logger) -> bool:
    """这个 logger 现在会不会真的输出 DEBUG 行（拿不准就 False）。

    ★ 不能写 `logger.DEBUG`：`DEBUG` 是标准库 `logging` **模块**上的常量，
      **logger 实例没有**这个属性 ⇒ `AttributeError`。
      线上（2026-10-13 20:04，KiraAI v2.16.1）就是这样：
      `chat_enhance.py:970` 抛出异常后，`on_im_message` **从这一行整条中断** ——
      它后面的骚扰检测 / 休眠判定全被跳过（不只是少打一行日志）。

    这里用标准库语义 `isEnabledFor(DEBUG)`；若这个 logger 没有该 API，或调用抛错，
    保守返回 False（判错的最坏后果只是少打一行 debug 明细，绝不影响功能）。
    """
    try:
        import logging as _logging
        if hasattr(logger, "isEnabledFor"):
            return bool(logger.isEnabledFor(_logging.DEBUG))
        level = getattr(logger, "level", None)
        if isinstance(level, int):
            return level <= _logging.DEBUG
    except Exception:  # noqa: BLE001
        return False
    return False


def _is_self_message(event) -> bool:
    """判定事件是否为 bot 自己的发言（群聊/私聊一致）。

    适配器会把 bot 自己发出的消息也作为普通消息事件送达（例如 NapCat 的
    reportSelfMessage），其特征是 message.self_id == sender.user_id。
    宿主 handle_msg 已整条 discard 这类消息；此处再判一次作为兜底，
    确保「评分加减关键词」永远不会被 bot 自己的发言计分。
    """
    try:
        msg = getattr(event, "message", None)
        self_id = getattr(msg, "self_id", None)
        sender = getattr(msg, "sender", None)
        uid = getattr(sender, "user_id", None) if sender is not None else None
        if self_id in (None, "") or uid in (None, ""):
            return False
        return str(self_id) == str(uid)
    except Exception:
        return False


def _poke_raw(event):
    """取 poke notice 的原始字段（兼容 event.raw_message / message.raw_message）。

    Returns:
        原始 dict（仅当确实是 notify/poke）；否则 None。
    """
    raw = getattr(event, "raw_message", None)
    if raw is None:
        raw = getattr(getattr(event, "message", None), "raw_message", None)
    if not isinstance(raw, dict):
        return None
    if raw.get("notice_type") != "notify" or raw.get("sub_type") != "poke":
        return None
    return raw


def _poke_actor(event) -> str:
    """戳一戳的**真正发起者**。

    三家协议端字段语义不同（2026-11-18 实机核对 SnowLuma 源码）：
      · SnowLuma 私聊：user_id = peerUin（会话对端，不是发起者）、
                       sender_id = senderUin（发起者）、target_id = 被戳者
      · NapCat / LLOneBot 私聊：user_id = 发起者（无 sender_id）
      · 群聊三家一致：user_id = 发起者
    所以**只在非群聊**时优先取 sender_id；取不到返回空串（调用方回落旧逻辑）。

    Args:
        event: 消息事件。

    Returns:
        发起者 QQ 字符串；非 poke 或取不到时为空串。
    """
    raw = _poke_raw(event)
    if not raw:
        return ""
    actor = raw.get("user_id") or ""
    if not raw.get("group_id"):
        actor = raw.get("sender_id") or actor
    return str(actor) if actor not in (None, "") else ""


def _event_self_id(event) -> str:
    """取事件所属 bot 的 QQ（多级兜底，取不到返回空串）。"""
    candidates = [
        getattr(event, "self_id", ""),
        getattr(getattr(event, "message", None), "self_id", ""),
        getattr(getattr(getattr(event, "adapter", None), "bot", None), "self_id", ""),
    ]
    for v in candidates:
        s = str(v or "")
        if s and s != "None":
            return s
    return ""


# ---------------------------------------------------------------------------
# 存在感节流
# ---------------------------------------------------------------------------

class PresenceThrottle:
    """双窗口 bot 发言占比统计 + k_prob 调节系数 + 存在感评分 + 闲时判定。

    统计口径（n 版双窗口保留）：条数窗口（最近 N 条）与时间窗口（最近 M 分钟）
    任一满足即统计。时间线按会话维护，7 天无活动自动回收。
    """

    def __init__(self, cfg: dict):
        self.window_size = max(2, _safe_int(cfg.get("presence_window_size"), 20))
        self.decay_minutes = max(0.0, _safe_float(cfg.get("presence_decay_minutes"), 10))
        self.target_ratio = max(0.01, min(0.99, _safe_float(cfg.get("presence_target_ratio"), 0.3)))
        self.k_min = max(0.01, _safe_float(cfg.get("presence_k_min"), 0.2))
        self.k_max = max(self.k_min, _safe_float(cfg.get("presence_k_max"), 2.0))
        self.score_threshold = max(0.0, _safe_float(cfg.get("score_threshold"), 60.0))
        self.idle_bonus = max(0.0, _safe_float(cfg.get("idle_bonus_score"), 15.0))
        # 闲时相对判定倍数：静默时长 > 该会话历史平均 × 倍数 才算闲时（默认 1.5）
        self.idle_bonus_ratio = max(0.0, _safe_float(cfg.get("idle_bonus_ratio"), 1.5))
        self.force_suppress = bool(cfg.get("force_suppress", False))
        self.score_gate_enabled = bool(cfg.get("score_gate_enabled", True))
        # 累计加分（评分补正用）：用户消息 +1，bot 回复 -5，攒到阈值补触发一次后清零
        self.score_increment = max(0.0, _safe_float(cfg.get("score_increment"), 1.0))
        self.score_penalty = max(0.0, _safe_float(cfg.get("score_penalty"), 5.0))
        self.score_cap = max(1.0, _safe_float(cfg.get("score_cap"), 100.0))
        # 评分加减关键词（用户自定义）：命中加分词 / 减分词时直接作用于累计分
        # 分值配对规则见 _pair_keywords（values 不足沿用最后一个、多余忽略）
        self._kw_boost = _pair_keywords(
            cfg.get("score_boost_words"), cfg.get("score_boost_values"), 5.0
        )
        self._kw_penalty = _pair_keywords(
            cfg.get("score_penalty_words"), cfg.get("score_penalty_values"), 5.0
        )
        # sid -> deque[(ts, is_bot)]，容量 512
        self._timeline: dict[str, deque] = defaultdict(lambda: deque(maxlen=512))
        # sid -> 平均静默间隔（秒），用于闲时相对判定
        self._idle_avg: dict[str, float] = defaultdict(float)
        self._last_ts: dict[str, float] = {}
        # sid -> 累计分（评分补正用）
        self._scores: dict[str, float] = defaultdict(float)

    # ---- 记录 ----

    def note_incoming(self, sid: str, ts: float, is_bot: bool = False) -> None:
        tl = self._timeline[sid]
        prev = self._last_ts.get(sid)
        if prev is not None and ts > prev:
            gap = ts - prev
            avg = self._idle_avg[sid]
            # 指数滑动平均（α=0.2），对突发不敏感
            self._idle_avg[sid] = avg * 0.8 + gap * 0.2 if avg else gap
        self._last_ts[sid] = ts
        tl.append((ts, is_bot))
        # 累计加分：用户消息 +score_increment，bot 回复 -score_penalty（下限 0）
        if is_bot:
            self._scores[sid] = max(0.0, self._scores[sid] - self.score_penalty)
        else:
            self._scores[sid] = min(self.score_cap, self._scores[sid] + self.score_increment)

    def note_bot_reply(self, sid: str, ts: float) -> None:
        self.note_incoming(sid, ts, is_bot=True)

    def apply_keyword_score(self, sid: str, text: str):
        """按配置的加减分关键词对文本计分，直接作用于该会话的累计分。

        规则：
          · 大小写不敏感的子串匹配（文本统一 lower 后匹配小写关键词）；
          · 同一个词在一条消息里出现多次**只计一次**；
          · 加分词命中 + 对应分值，减分词命中 − 对应分值，同一条消息可同时命中两类；
          · 结果受 score_cap 上限与 0 下限约束（与 note_incoming 同一口径）。
        返回 (delta, hits)；hits 为 [(词, 实际增减分), ...]，未配置/未命中返回 (0.0, [])。
        """
        if not text or (not self._kw_boost and not self._kw_penalty):
            return 0.0, []
        low = text.lower()
        delta = 0.0
        hits = []
        for w, v in self._kw_boost:
            if w in low:
                delta += v
                hits.append((w, v))
        for w, v in self._kw_penalty:
            if w in low:
                delta -= v
                hits.append((w, -v))
        if delta:
            self._scores[sid] = max(0.0, min(self.score_cap, self._scores[sid] + delta))
        return delta, hits

    # ---- 统计 ----

    def _recent(self, sid: str, now: float) -> list:
        tl = self._timeline[sid]
        if self.decay_minutes > 0:
            cutoff = now - self.decay_minutes * 60
            return [e for e in tl if e[0] >= cutoff]
        return list(tl)

    def ratio(self, sid: str, now: float) -> float:
        """bot 发言占比（双窗口任一满足即统计）。"""
        recent = self._recent(sid, now)
        if not recent:
            return 0.0
        bot = sum(1 for _, b in recent if b)
        return bot / len(recent)

    def k_prob(self, sid: str, now: float) -> float:
        """调节系数：回得少（占比低）→ >1 提高概率；回得多 → <1 降低。"""
        r = self.ratio(sid, now)
        k = 1.0 - (r - self.target_ratio) / self.target_ratio
        return max(self.k_min, min(self.k_max, k))

    def score(self, sid: str, now: float) -> float:
        """累计分：用户消息 +1、bot 回复 -5 累积，用于评分补正判定。"""
        return self._scores.get(sid, 0.0)

    def consume_score(self, sid: str) -> None:
        """触发后清零累计分（触发即清分，防同一批消息重复触发）。"""
        self._scores.pop(sid, None)

    def idle_bonus_ok(self, sid: str, now: float) -> bool:
        """静默时长高于该会话历史平均 → 闲时加分（相对判定，活跃群/死群标准不同）。"""
        prev = self._last_ts.get(sid)
        if prev is None:
            return False
        gap = now - prev
        avg = self._idle_avg.get(sid, 0.0)
        return avg > 0 and gap > avg * self.idle_bonus_ratio

    # ---- 回收 ----

    def prune(self, keep_sids: set, max_idle_seconds: float = 7 * 24 * 3600.0) -> int:
        now = time.time()
        dropped = 0
        for sid in list(self._timeline.keys()):
            if sid in keep_sids:
                continue
            last = self._last_ts.get(sid, 0.0)
            if now - last > max_idle_seconds:
                self._timeline.pop(sid, None)
                self._idle_avg.pop(sid, None)
                self._last_ts.pop(sid, None)
                self._scores.pop(sid, None)
                dropped += 1
        return dropped


# ---------------------------------------------------------------------------
# 骚扰感知化（戳/at/关键词/引用）
# ---------------------------------------------------------------------------

class HarassDetector:
    """频率检测 + XML 决策 + 屏蔽。

    每类骚扰独立配置（窗口/阈值/默认屏蔽时长/允许 bot 自设/最大时长/累计范围/开关）。
    屏蔽键：(sid, user_id, kind) 或 (sid, '*', kind)（all 累计/全局）。
    """

    KINDS = ("poke", "at", "keyword", "reply")

    def __init__(self, cfg: dict, plugin):
        self._plugin = plugin
        self._load(cfg)
        # sid -> kind -> deque[(ts, user_id)]
        self._counts: dict[str, dict[str, deque]] = defaultdict(
            lambda: {k: deque(maxlen=256) for k in self.KINDS}
        )
        # (sid, user_id, kind) -> until_ts
        self._ignored: dict[tuple, float] = {}
        # (sid, kind) -> 最近触发者（达阈值时记录，供 user|duration:N 无 ID 时反查）
        self._last_trigger_user_map: dict[tuple, str] = {}
        self._prune_task: Optional[asyncio.Task] = None

    def _load(self, cfg: dict) -> None:
        self._conf = {}
        for kind in self.KINDS:
            sec = cfg.get(f"section_{kind}", {}) or {}
            if isinstance(sec, dict) and isinstance(sec.get("fields"), dict):
                sec = sec["fields"]
            # Z 版 schema 使用带前缀键（poke_enabled/at_threshold/…）；统一归一化。
            pre = f"{kind}_"
            if isinstance(sec, dict) and any(str(k).startswith(pre) for k in sec):
                sec = {
                    "enabled": sec.get(pre + "enabled", kind in ("poke", "at")),
                    "window_seconds": sec.get(pre + "window_seconds", 60),
                    "threshold": sec.get(pre + "threshold", 5 if kind == "keyword" else 3),
                    "default_duration": sec.get(pre + "default_duration", 180),
                    "allow_bot_duration": sec.get(pre + "allow_bot_duration", True),
                    "max_duration": sec.get(pre + "max_duration", 300),
                    "scope": sec.get(pre + "scope", "per_user"),
                }
            self._conf[kind] = {
                "enabled": bool(sec.get("enabled", kind in ("poke", "at"))),
                "window": max(1.0, _safe_float(sec.get("window_seconds"), 60)),
                "threshold": max(1, _safe_int(sec.get("threshold"), 3)),
                "default_duration": max(1, _safe_int(sec.get("default_duration"), 180)),
                "allow_bot_duration": bool(sec.get("allow_bot_duration", True)),
                "max_duration": max(0, _safe_int(sec.get("max_duration"), 300)),
                "scope": sec.get("scope", "per_user"),
            }
        # 完整拉黑（<ignore>all / 全量拉黑）独立时长，不再借用 poke 配置
        all_sec = cfg.get("section_ignore", {}) or {}
        if isinstance(all_sec, dict) and isinstance(all_sec.get("fields"), dict):
            all_sec = all_sec["fields"]
        self._all_conf = {
            "default_duration": max(1, _safe_int(all_sec.get("default_duration"), 180)),
            "allow_bot_duration": bool(all_sec.get("allow_bot_duration", True)),
            "max_duration": max(0, _safe_int(all_sec.get("max_duration"), 300)),
        }
        # 额外信号独立配置（user_msgs/bot_speech/session_msgs 不再兜落 poke 配置）
        self._extra_conf = {
            "allow_bot_duration": bool(cfg.get("extra_allow_bot_duration", True)),
            "max_duration": _safe_int(cfg.get("extra_max_duration"), 300),
            "default_duration": _safe_int(cfg.get("extra_default_duration"), 180),
        }
        # 作用域/白名单（全局，所有类型共用）：
        # scope_sessions 非空时仅对这些会话检测（空=全部）；白名单命中不检测
        self._scope_sessions = set(str(x) for x in (cfg.get("harass_scope_sessions") or []))
        self._whitelist_users = set(str(x) for x in (cfg.get("harass_whitelist_users") or []))
        self._whitelist_sessions = set(str(x) for x in (cfg.get("harass_whitelist_sessions") or []))

    def reload(self, cfg: dict) -> None:
        """热更新检测/屏蔽配置；保留已有计数与屏蔽状态。"""
        self._load(cfg)

    # ---- 检测 ----

    def check(self, sid: str, kind: str, user_id: str, now: float) -> Optional[str]:
        """记录一次事件；达阈值返回通知文本，未达返回 None。"""
        conf = self._conf.get(kind)
        if not conf or not conf["enabled"]:
            return None
        # 作用域/白名单：会话不在作用域内、或用户/会话在白名单 → 不检测
        if self._scope_sessions and sid not in self._scope_sessions:
            return None
        if user_id in self._whitelist_users or sid in self._whitelist_sessions:
            return None
        if self.is_ignored(sid, user_id, kind, now):
            return None
        counts = self._counts[sid][kind]
        counts.append((now, user_id))
        # 窗口内计数（scope=all 时按会话累计，per_user 时按用户累计）
        cutoff = now - conf["window"]
        if conf["scope"] == "all":
            n = sum(1 for ts, _ in counts if ts >= cutoff)
        else:
            n = sum(1 for ts, u in counts if ts >= cutoff and u == user_id)
        if n < conf["threshold"]:
            return None
        # 达阈值：记录最近触发者（供 user|duration:N 无 ID 时反查），清空窗口计数避免重复触发
        self._last_trigger_user_map[(sid, kind)] = user_id
        self._counts[sid][kind] = deque(maxlen=256)
        return self._build_notice(kind, user_id, n, conf)

    def _build_notice(self, kind: str, user_id: str, n: int, conf: dict) -> str:
        dur = conf["default_duration"]
        max_dur = conf["max_duration"] if conf["allow_bot_duration"] else dur
        dur_txt = f" (max {max_dur}s)" if conf["allow_bot_duration"] and max_dur > dur else ""
        if kind == "poke":
            # 只有 poke_ignore 独立标签（只挡戳一戳）
            return (
                f"[System: User {user_id} {kind} you {n} times in {int(conf['window'])}s. "
                f"Reply with <poke_ignore>user:{user_id}|duration:{dur}</poke_ignore> to ignore this user's poke, "
                f"<poke_ignore>all|duration:{dur}</poke_ignore> to ignore everyone's poke, "
                f"or <poke_ignore>none</poke_ignore> to do nothing. "
                f"Ignore lasts {dur}s by default{dur_txt}.]"
            )
        # at/keyword/reply 都走 <ignore>（type 指定信号；只注册了 ignore 标签）
        return (
            f"[System: User {user_id} {kind} you {n} times in {int(conf['window'])}s. "
            f"Reply with <ignore>user:{user_id}|type:{kind}|duration:{dur}</ignore> to ignore this user, "
            f"<ignore>all|type:{kind}|duration:{dur}</ignore> to ignore everyone, "
            f"or <ignore>none</ignore> to do nothing. "
            f"Ignore lasts {dur}s by default{dur_txt}.]"
        )

    # ---- 屏蔽 ----

    def is_whitelisted(self, sid: str, user_id: Optional[str] = None) -> bool:
        """白名单豁免：用户或会话在白名单中则不做任何检测/屏蔽。"""
        if sid in self._whitelist_sessions or (sid == "*" and "*" in self._whitelist_sessions):
            return True
        if user_id is not None and user_id in self._whitelist_users:
            return True
        return False

    def is_ignored(self, sid: str, user_id: str, kind: str, now: float) -> bool:
        if user_id is not None and self.is_whitelisted(sid, user_id):
            return False
        # 全局屏蔽（所有会话所有用户）
        if self._ignored.get(("*", "*", kind), 0.0) > now:
            return True
        # 会话级屏蔽（该会话所有用户）
        if self._ignored.get((sid, "*", kind), 0.0) > now:
            return True
        # 用户级屏蔽
        if self._ignored.get((sid, user_id, kind), 0.0) > now:
            return True
        return False

    def is_blocked(self, sid: str, user_id: str, now: float) -> bool:
        """拉黑语义：该用户/会话是否有「非 poke」的未过期屏蔽（含全局/会话级）。

        与 is_ignored 的区别：is_ignored 按 kind 精确匹配（检测跳过用）；
        is_blocked 不看 kind——只要该用户/会话被屏蔽过（无论 poke/at/keyword/
        reply 还是额外信号），其消息就完全不进 LLM（宿主 handle_msg 入口调用）。

        白名单豁免：harass_whitelist_users / harass_whitelist_sessions 中的用户/会话
        不受任何屏蔽影响（消息照常进入 LLM）。
        """
        # 白名单豁免（先于屏蔽检查）
        if user_id in self._whitelist_users or sid in self._whitelist_sessions:
            return False
        # O(1) 查表：只查 global/session × all/user × 非 poke 类型，避免每条消息
        # 线性扫描整张 _ignored（活跃群可积累到数百上千条）
        kinds = (*self.KINDS, "user_msgs", "bot_speech", "session_msgs")
        for s in ("*", sid):
            for uid in ("*", user_id):
                for kind in kinds:
                    if kind == "poke":
                        # poke 屏蔽只挡戳一戳（通知事件），不拉黑普通消息
                        continue
                    if self._ignored.get((s, uid, kind), 0.0) > now:
                        return True
        return False

    def apply_ignore(self, sid: str, user_id: str, kind: str, duration: int) -> str:
        """执行屏蔽。user_id='*' 表示该会话内所有用户；sid='*' 表示全局（所有会话）。
        kind='all' 时展开为全部 4 类（poke/at/keyword/reply）。返回结果文本。"""
        # 完整拉黑（all）使用 section_ignore 的独立时长/钳制；
        # 额外信号（user_msgs/bot_speech/session_msgs）用独立 extra 配置；
        # 其余单项（poke/at/keyword/reply）用各自配置。
        if kind == "all":
            conf = self._all_conf
        elif kind in ("user_msgs", "bot_speech", "session_msgs"):
            conf = self._extra_conf
        else:
            conf = self._conf.get(kind) or self._conf.get("poke", {})
        if duration < 0:
            # -1 = 永久屏蔽——但有最大时长限制时不允许永久：
            # "-1 意为无限"，被钳到最大允许值；未启用上限（max<=0）才真正永久。
            # allow_bot_duration=False（bot 不允许自设时长）时 -1 同样无效，按默认时长。
            if not conf.get("allow_bot_duration", True):
                duration = conf.get("default_duration", 180)
                until = time.time() + duration
            elif conf.get("max_duration", 0) > 0:
                duration = conf["max_duration"]
                until = time.time() + duration
            else:
                until = float("inf")
        else:
            # allow_bot_duration=False：bot 不允许自设时长，强制用默认时长
            # （配置语义：仅允许使用默认屏蔽时长，忽略 bot 建议值）
            if not conf.get("allow_bot_duration", True):
                duration = conf.get("default_duration", 180)
            elif duration <= 0:
                duration = conf.get("default_duration", 180)
            if conf.get("allow_bot_duration", True) and conf.get("max_duration", 0) > 0:
                duration = min(duration, conf["max_duration"])
            until = time.time() + duration
        if kind == "all":
            # 拉黑语义：all = 全部形式（含 poke）——该用户/会话消息完全不进 LLM
            kinds = self.KINDS
        else:
            kinds = (kind,)
        for k in kinds:
            self._ignored[(sid, user_id, k)] = until
        if sid == "*":
            scope_txt = "all sessions, all users"
        elif user_id == "*":
            scope_txt = f"session {sid}, all users"
        else:
            scope_txt = f"user {user_id} in {sid}"
        # -1 = 永久（until=inf），返回文本显示"永久"避免误导
        if duration < 0:
            dur_txt = "永久"
        else:
            dur_txt = f"{duration} 秒"
        return f"已屏蔽 {scope_txt} 的 {kind} 唤醒 {dur_txt}"

    def apply_ignore_from_tag(self, sid: str, kind: str, value: str) -> str:
        """解析 XML tag 值：user|duration:N / all|duration:N / none。

        额外信号通知格式 <ignore>user:{uid}|type:{kind}|duration:N</ignore>：
        - user:{uid}：内嵌具体用户 ID（无需反查最近触发者）
        - type:{kind}：指定信号类型（user_msgs/session_msgs…），缺省沿用 tag 的 kind
        """
        value = (value or "").strip()
        if not value or value.lower() == "none":
            return ""
        parts = [p.strip() for p in value.split("|")]
        target = parts[0].lower()
        duration = 0
        uid_inline = None
        kind_inline = kind
        # parts[0] 可为 user:{uid}（额外信号通知格式）或 user/all（旧格式）
        if target == "all":
            uid_inline = "*"
        elif target.startswith("user:"):
            uid_inline = target[5:] or None
        for p in parts[1:]:
            if p.startswith("duration:"):
                try:
                    duration = int(p.split(":", 1)[1])
                except (ValueError, IndexError):
                    duration = 0
            elif p.startswith("type:"):
                kind_inline = p.split(":", 1)[1].strip() or kind
            elif p.startswith(("user_id:", "uid:")):
                uid_inline = p.split(":", 1)[1].strip() or None
        if kind_inline != "all" and kind_inline not in (
            "poke", "at", "keyword", "reply", "user_msgs", "bot_speech", "session_msgs"
        ):
            return f"（未知屏蔽类型 {kind_inline}，未屏蔽）"
        if uid_inline is not None:
            return self.apply_ignore(sid, uid_inline, kind_inline, duration)
        if target == "user":
            # user 需要具体用户 ID：tag 里没带时用最近触发者
            uid = self._last_trigger_user(sid, kind_inline)
            if uid is None:
                return "（无法确定目标用户，未屏蔽）"
            return self.apply_ignore(sid, uid, kind_inline, duration)
        return ""

    def _last_trigger_user(self, sid: str, kind: str) -> Optional[str]:
        if kind == "all":
            # 未指定 type 的通用 user：取该会话最近一次触发者（按 deque 最新时间戳）
            best_uid, best_ts = None, -1.0
            for _k, _dq in (self._counts.get(sid) or {}).items():
                try:
                    for _ts, _u in _dq:
                        if _ts > best_ts:
                            best_ts, best_uid = _ts, _u
                except Exception:
                    continue
            if best_uid:
                return best_uid
            for (_s, _k), _u in reversed(list(self._last_trigger_user_map.items())):
                if _s == sid:
                    return _u
            return None
        # 优先用达阈值时记录的最近触发者（窗口已清空，deque 里可能没有）
        uid = self._last_trigger_user_map.get((sid, kind))
        if uid:
            return uid
        counts = self._counts.get(sid, {}).get(kind)
        if counts:
            for ts, u in reversed(list(counts)):
                return u
        return None

    def unblock_count(self, sid: str, user_id: str, kinds) -> int:
        """逐类解除屏蔽，返回实际移除条数（会话级用 user_id="*"）。"""
        removed = 0
        for k in kinds:
            key = (sid, user_id, k)
            if key in self._ignored:
                self._ignored.pop(key, None)
                removed += 1
        return removed

    def unblock(self, sid: str, user_id: str, kind: str) -> str:
        kinds = self.KINDS if kind == "all" else (kind,)
        removed = self.unblock_count(sid, user_id, kinds)
        if removed:
            return f"已解除 {user_id} 的 {kind} 屏蔽"
        return f"未找到 {user_id} 的 {kind} 屏蔽"

    def list_ignored(self, sid: str) -> str:
        now = time.time()
        rows = []
        for (s, uid, kind), until in self._ignored.items():
            # 全局屏蔽（s="*"）对所有会话可见
            if (s == sid or s == "*") and until > now:
                scope = "全局" if s == "*" else (f"会话{s}" if uid == "*" else f"用户{uid}")
                if until == float("inf"):
                    remain = "永久"
                else:
                    remain = f"{int(until - now)}s"
                rows.append(f"{scope} {kind} 剩余 {remain}")
        return "当前屏蔽: " + ("; ".join(rows) if rows else "无")

    def prune(self) -> None:
        now = time.time()
        for key in [k for k, v in self._ignored.items() if v <= now]:
            self._ignored.pop(key, None)
        # 回收 7 天无活动的检测计数（_counts / _last_trigger_user_map），防长期运行内存增长
        for sid in list(self._counts.keys()):
            last = 0.0
            for dq in self._counts[sid].values():
                if dq:
                    last = max(last, dq[-1][0])
            if now - last > 7 * 24 * 3600:
                self._counts.pop(sid, None)
                for key in [k for k in self._last_trigger_user_map if k[0] == sid]:
                    self._last_trigger_user_map.pop(key, None)


# ---------------------------------------------------------------------------
# 休眠状态机
# ---------------------------------------------------------------------------

class DormantState:
    """dormant_ranges 休眠时段 + 起夜概率 + 维持期（续窗/一次性/次数/主动续窗限制）。"""

    def __init__(self, cfg: dict):
        self.ranges = self._parse_ranges(cfg.get("dormant_ranges", []))
        self.wake_prob = max(0.0, min(1.0, _safe_float(cfg.get("dormant_wake_probability"), 0.3)))
        self.keep_mode = cfg.get("wake_keep_mode", "renew")
        self.keep_seconds = max(1.0, _safe_float(cfg.get("wake_keep_seconds"), 300))
        self.max_rounds = _safe_int(cfg.get("wake_max_rounds"), -1)
        self.max_extensions = _safe_int(cfg.get("wake_max_extensions"), -1)
        # 作用域/白名单：scope_sessions 非空时仅这些会话休眠（空=全部）；白名单命中不休眠
        self._scope_sessions = set(str(x) for x in (cfg.get("dormant_scope_sessions") or []))
        self._whitelist_users = set(str(x) for x in (cfg.get("dormant_whitelist_users") or []))
        self._whitelist_sessions = set(str(x) for x in (cfg.get("dormant_whitelist_sessions") or []))
        # sid -> 唤醒到期时间戳
        self._awake_until: dict[str, float] = {}
        # sid -> 已互动次数 / 已续窗次数
        self._rounds: dict[str, int] = defaultdict(int)
        self._extensions: dict[str, int] = defaultdict(int)
        # sid -> pending wake（等待该提及消息真正进入 LLM 批次才提交 awake 状态）
        self._pending_wake: dict[str, dict] = {}

    @staticmethod
    def _parse_ranges(raw) -> list:
        """解析休眠时段：HH:MM-HH:MM，支持跨午夜，可多条。"""
        out = []
        if not raw:
            return out
        for line in raw:
            if isinstance(line, str):
                line = line.strip()
            else:
                continue
            if "-" not in line:
                continue
            a, b = line.split("-", 1)
            a, b = a.strip(), b.strip()
            try:
                ah, am = (int(x) for x in a.split(":"))
                bh, bm = (int(x) for x in b.split(":"))
            except (ValueError, IndexError):
                continue
            # 范围校验：小时 0-23，分钟 0-59
            if not (0 <= ah <= 23 and 0 <= am <= 59 and 0 <= bh <= 23 and 0 <= bm <= 59):
                continue
            out.append((ah * 60 + am, bh * 60 + bm))
        return out

    def in_dormant(self, now_hhmm: str, sid: str = None) -> bool:
        """当前是否在休眠时段内（sid 用于作用域/白名单判断，None 时仅按时段）。"""
        if not self.ranges:
            return False
        if sid is not None:
            if self._scope_sessions and sid not in self._scope_sessions:
                return False
            if sid in self._whitelist_sessions:
                return False
        now_min = int(now_hhmm[:2]) * 60 + int(now_hhmm[3:5])
        for start, end in self.ranges:
            if start == end:
                continue
            if start < end:
                if start <= now_min < end:
                    return True
            else:  # 跨午夜
                if now_min >= start or now_min < end:
                    return True
        return False

    def try_wake(self, sid: str, now: float, user_id: str = None,
                 message_key: str = None) -> bool:
        """休眠期内被提及：起夜概率判定。命中只登记 pending wake，等真实批次确认后再提交。

        白名单用户/会话不受休眠限制：直接命中。
        """
        if self.is_awake(sid, now):
            return True
        if sid in self._pending_wake:
            if message_key:
                self._pending_wake[sid].setdefault("message_keys", set()).add(message_key)
            return True
        hit = False
        if user_id is not None and user_id in self._whitelist_users:
            hit = True
        elif random.random() < self.wake_prob:
            hit = True
        if not hit:
            return False
        self._pending_wake[sid] = {"message_keys": {message_key} if message_key else set(), "created_at": now}
        return True

    def has_pending_wake(self, sid: str) -> bool:
        return sid in self._pending_wake

    def pending_wake_keys(self, sid: str):
        item = self._pending_wake.get(sid)
        return set(item.get("message_keys") or ()) if item else set()

    def pending_wake_key(self, sid: str):
        keys = self.pending_wake_keys(sid)
        return next(iter(keys)) if keys else None

    def confirm_wake(self, sid: str, now: float, message_key: str = None) -> bool:
        """真实 LLM 批次确认包含唤醒消息：正式提交 awake 维持期。"""
        item = self._pending_wake.get(sid)
        if item is None:
            return False
        keys = item.get("message_keys") or set()
        if message_key and keys and message_key not in keys:
            return False
        self._pending_wake.pop(sid, None)
        self._awake_until[sid] = now + self.keep_seconds
        self._rounds[sid] = 0
        self._extensions[sid] = 0
        return True

    def drop_pending_wake(self, sid: str) -> None:
        self._pending_wake.pop(sid, None)

    def is_awake(self, sid: str, now: float) -> bool:
        return self._awake_until.get(sid, 0.0) > now

    def note_reply(self, sid: str, now: float) -> None:
        """bot 回复：续窗型续期；次数 +1。"""
        if sid not in self._awake_until:
            return
        self._rounds[sid] += 1
        if self.keep_mode == "renew":
            self._awake_until[sid] = now + self.keep_seconds

    def can_reply(self, sid: str) -> bool:
        """次数限制：-1 不限；0 或已达上限则不可再互动。"""
        if self.max_rounds < 0:
            return True
        return self._rounds.get(sid, 0) < self.max_rounds

    def extend(self, sid: str, now: float) -> str:
        """主动续窗：受次数限制（-1 无限，0 不能续）。"""
        if self.max_extensions == 0:
            return "（续窗已禁用）"
        if self.max_extensions > 0 and self._extensions.get(sid, 0) >= self.max_extensions:
            return f"（已达续窗上限 {self.max_extensions} 次）"
        self._extensions[sid] += 1
        self._awake_until[sid] = now + self.keep_seconds
        return f"已续窗（第 {self._extensions[sid]} 次，剩余 {int(self.keep_seconds)}s）"

    def wake_notice(self, sid: str) -> str:
        """唤醒通知：告知 bot 可回复状态。"""
        mode_txt = "renew" if self.keep_mode == "renew" else "once"
        rounds_txt = f"up to {self.max_rounds} more rounds" if self.max_rounds >= 0 else "unlimited rounds"
        ext_txt = ""
        if self.max_extensions != 0:
            ext_txt = f" Reply <wake_extend>yes</wake_extend> to extend (max {self.max_extensions})." \
                if self.max_extensions > 0 else \
                " Reply <wake_extend>yes</wake_extend> to extend."
        return (
            f"[System: You were woken up (dormant probability hit). You may reply. "
            f"You will stay awake for {int(self.keep_seconds)}s (mode: {mode_txt}), "
            f"{rounds_txt}.{ext_txt} Output <msg/> to stay silent.]"
        )

    def prune(self, keep_sids: set) -> None:
        now = time.time()
        for sid in list(self._awake_until.keys()):
            if sid in keep_sids:
                continue
            if now - self._awake_until[sid] > 7 * 24 * 3600:
                self._awake_until.pop(sid, None)
                self._rounds.pop(sid, None)
                self._extensions.pop(sid, None)
        for sid in list(self._pending_wake.keys()):
            try:
                if now - float(self._pending_wake[sid].get("created_at", 0)) > 1800:
                    self._pending_wake.pop(sid, None)
            except Exception:
                self._pending_wake.pop(sid, None)


# ---------------------------------------------------------------------------
# 通知合并
# ---------------------------------------------------------------------------

class NoticeMerger:
    """per-session 挂起队列 + 真实 LLM 请求注入。

    通知只随已存在的真实 LLM 请求注入（on_llm_request），绝不 publish_notice /
    产生新的 IM 事件，因此不会成为额外唤醒。每条通知带触发消息 key，只在当前
    批次仍包含触发消息时“搭车”；不在批次里就丢弃。无触发消息的会话状态通知
    （bot_speech / notify_unblock）用短 TTL。
    """

    MAX_PENDING = 32
    MAX_AGE = 1800.0
    SESSION_TTL = 300.0

    def __init__(self, plugin, merge_seconds=1.5):
        self._plugin = plugin
        # 保留给现有配置/测试读取（窗口不再用于 publish 兜底）。
        self._merge_seconds = merge_seconds
        self._pending: dict[str, list] = defaultdict(list)

    def queue(self, sid: str, text: str, trigger_keys=None, kind: str = "", ttl: float = 0.0) -> None:
        keys = tuple(str(k) for k in (trigger_keys or ()) if k)
        if not ttl:
            ttl = self.SESSION_TTL if not keys else self.MAX_AGE
        item = {
            "text": text,
            "keys": keys,
            "kind": kind,
            "created": time.time(),
            "ttl": float(ttl),
        }
        try:
            _preview = str(text).replace("\n", " ")[:160]
            logger.info(
                f"[Enhance] 通知已触发并挂起 session={sid} kind={kind or 'notice'} "
                f"trigger={len(keys)}（不唤醒，随下次真实批次注入）: {_preview}"
            )
        except Exception:
            pass
        items = self._pending[sid]
        items.append(item)
        if len(items) > self.MAX_PENDING:
            del items[:-self.MAX_PENDING]

    def extend_trigger_keys(self, sid: str, kind: str, key: str) -> None:
        """同一批里后续提及消息到达：把新触发 key 并入已有通知，避免重复 wake_notice。"""
        if not key:
            return
        for item in self._pending.get(sid, []):
            if item.get("kind") != kind:
                continue
            keys = list(item.get("keys", ()))
            if key not in keys:
                keys.append(key)
                item["keys"] = tuple(keys)

    def requeue(self, sid: str, items) -> None:
        """注入失败时按原通知对象放回队列（保留触发 key）。"""
        if not items:
            return
        cur = self._pending[sid]
        for item in items:
            cur.append(item)
        if len(cur) > self.MAX_PENDING:
            del cur[:-self.MAX_PENDING]

    def _window(self, sid: str) -> float:
        try:
            value = self._merge_seconds(sid) if callable(self._merge_seconds) else self._merge_seconds
            return max(0.1, float(value))
        except Exception:
            return 1.5

    def drain(self, sid: str, batch_keys=None) -> list:
        """取走并过滤挂起通知；只返回应随本次真实批次注入的通知对象。"""
        items = self._pending.pop(sid, [])
        now = time.time()
        keys_set = set(batch_keys or ())
        out = []
        for item in items:
            try:
                if now - float(item.get("created", 0)) > float(item.get("ttl", self.MAX_AGE)):
                    continue
                tk = item.get("keys") or ()
                if tk:
                    if not keys_set or not (set(tk) & keys_set):
                        continue
                out.append(item)
            except Exception:
                continue
        return out

    def prune(self, now: float = None) -> None:
        now = time.time() if now is None else now
        for sid in list(self._pending.keys()):
            items = self._pending.get(sid) or []
            keep = []
            for item in items:
                try:
                    if now - float(item.get("created", 0)) <= float(item.get("ttl", self.MAX_AGE)):
                        keep.append(item)
                except Exception:
                    pass
            if keep:
                if len(keep) > self.MAX_PENDING:
                    keep = keep[-self.MAX_PENDING:]
                self._pending[sid] = keep
            else:
                self._pending.pop(sid, None)

    async def shutdown_async(self) -> None:
        """异步关闭：清理未注入挂起通知（不发布、不唤醒）。"""
        dropped = sum(len(v) for v in self._pending.values())
        if dropped:
            logger.debug(f"[Enhance] shutdown 丢弃未注入挂起通知 {dropped} 条")
        self._pending.clear()

    def shutdown(self) -> None:
        self._pending.clear()

# ---------------------------------------------------------------------------
# 引擎总装
# ---------------------------------------------------------------------------

class ChatEnhanceEngine:
    """宿主插件实例化本引擎，并在钩子里调用对应方法。"""

    def __init__(self, ctx, cfg: dict, plugin, merge_seconds: float = 1.5):
        self.ctx = ctx
        self.plugin = plugin
        self.presence = PresenceThrottle(cfg)
        self.dm_presence_enabled = bool(cfg.get("dm_presence_enabled", True))
        _dm_cfg = {
            "presence_window_size": _safe_int(cfg.get("dm_presence_window_size"), 10),
            "presence_decay_minutes": _safe_float(cfg.get("presence_decay_minutes"), 10),
            "presence_target_ratio": _safe_float(cfg.get("dm_presence_target_ratio"), 0.7),
            "presence_k_min": _safe_float(cfg.get("dm_presence_k_min"), 0.5),
            "presence_k_max": max(_safe_float(cfg.get("dm_presence_k_min"), 0.5),
                                  _safe_float(cfg.get("dm_presence_k_max"), 2.0)),
            "score_threshold": _safe_float(cfg.get("dm_score_threshold"), 30),
            "score_increment": _safe_float(cfg.get("dm_score_increment"), 2),
            "score_penalty": _safe_float(cfg.get("dm_score_penalty"), 3),
            "score_cap": _safe_float(cfg.get("dm_score_cap"), 50),
            "idle_bonus_score": _safe_float(cfg.get("dm_idle_bonus_score"), 15),
            "idle_bonus_ratio": _safe_float(cfg.get("dm_idle_bonus_ratio"), 1.5),
        }
        # 评分加减关键词：群聊/私聊**共用同一份**配置（用户约定），
        # 故显式注入 dm 子配置，否则私聊 PresenceThrottle 读不到。
        for _k in ("score_boost_words", "score_boost_values",
                   "score_penalty_words", "score_penalty_values"):
            if _k in cfg:
                _dm_cfg[_k] = cfg[_k]
        self.dm_presence = PresenceThrottle(_dm_cfg) if self.dm_presence_enabled else self.presence
        self.mentioned_dm_score_gate_deny = bool(cfg.get("mentioned_dm_score_gate_deny", False))
        self.mentioned_dm_score_gate_boost = bool(cfg.get("mentioned_dm_score_gate_boost", False))
        # 额外信号独立配置注入（HarassDetector.apply_ignore 特判用）
        cfg = dict(cfg)
        cfg["extra_allow_bot_duration"] = bool(cfg.get("extra_allow_bot_duration", True))
        cfg["extra_max_duration"] = _safe_int(cfg.get("extra_max_duration"), 300)
        cfg["extra_default_duration"] = _safe_int(cfg.get("extra_default_duration"), 180)
        self.harass = HarassDetector(cfg, plugin)
        self.dormant = DormantState(cfg)
        self.merger = NoticeMerger(plugin, merge_seconds)
        # 评分门总开关（引擎侧读取；此前只在 PresenceThrottle 里赋值，引擎读它会 AttributeError）
        self.score_gate_enabled = bool(cfg.get("score_gate_enabled", True))
        self.score_threshold = _safe_float(cfg.get("score_threshold"), 60.0)
        # 评分补正：门槛过滤 + 补偿触发 独立控制（三个通路各自独立）
        self.score_gate_deny = bool(cfg.get("score_gate_deny", False))
        self.score_gate_boost = bool(cfg.get("score_gate_boost", False))
        self.sustain_score_gate_deny = bool(cfg.get("sustain_score_gate_deny", False))
        self.sustain_score_gate_boost = bool(cfg.get("sustain_score_gate_boost", False))
        self.dm_sustain_score_gate_deny = bool(cfg.get("dm_sustain_score_gate_deny", False))
        self.dm_sustain_score_gate_boost = bool(cfg.get("dm_sustain_score_gate_boost", False))
        self.force_suppress = bool(cfg.get("force_suppress", False))
        # 评分补正：提及消息（@/关键词/引用）独立控制
        self.mentioned_score_gate_deny = bool(cfg.get("mentioned_score_gate_deny", False))
        self.mentioned_score_gate_boost = bool(cfg.get("mentioned_score_gate_boost", False))
        # 额外信号（user_msgs/session_msgs 群聊与私聊都可检测，各自独立开关/参数：
        # 群聊走 detect_user_msgs/session_msgs + user/session_msgs_* 参数；
        # 私聊走 dm_detect_* + dm_* 参数，默认关。bot_speech 仅群聊。）
        self.detect_user_msgs = bool(cfg.get("detect_user_msgs", False))
        self.detect_session_msgs = bool(cfg.get("detect_session_msgs", False))
        self.dm_detect_user_msgs = bool(cfg.get("dm_detect_user_msgs", False))
        self.dm_detect_session_msgs = bool(cfg.get("dm_detect_session_msgs", False))
        self.detect_bot_speech = bool(cfg.get("detect_bot_speech", False))
        self.user_msgs_window = max(1.0, _safe_float(cfg.get("user_msgs_window_seconds"), 60))
        self.user_msgs_threshold = max(1, _safe_int(cfg.get("user_msgs_threshold"), 10))
        self.session_msgs_window = max(1.0, _safe_float(cfg.get("session_msgs_window_seconds"), 60))
        self.session_msgs_threshold = max(1, _safe_int(cfg.get("session_msgs_threshold"), 20))
        self.dm_user_msgs_window = max(1.0, _safe_float(cfg.get("dm_user_msgs_window_seconds"), 60))
        self.dm_user_msgs_threshold = max(1, _safe_int(cfg.get("dm_user_msgs_threshold"), 10))
        self.dm_session_msgs_window = max(1.0, _safe_float(cfg.get("dm_session_msgs_window_seconds"), 60))
        self.dm_session_msgs_threshold = max(1, _safe_int(cfg.get("dm_session_msgs_threshold"), 20))
        self.bot_speech_window = max(1.0, _safe_float(cfg.get("bot_speech_window_seconds"), 300))
        self.bot_speech_threshold = max(1, _safe_int(cfg.get("bot_speech_threshold"), 10))
        # 额外信号默认屏蔽时长（通知里建议 bot 使用的 duration；独立于各骚扰类别的 default_duration）
        self.extra_default_duration = max(1, _safe_int(cfg.get("extra_default_duration"), 180))
        # 额外信号独立钳制配置（不再兜落 poke 配置）
        self.extra_allow_bot_duration = bool(cfg.get("extra_allow_bot_duration", True))
        self.extra_max_duration = max(0, _safe_int(cfg.get("extra_max_duration"), 300))
        # bot_speech 检测后：通知教会话级拉黑标签（输入=拉黑当前会话）；关闭则仅提醒
        self.bot_speech_block_session = bool(cfg.get("bot_speech_block_session", True))
        self._extra_counts: dict[str, dict[str, deque]] = defaultdict(
            lambda: {k: deque(maxlen=512) for k in ("bot_speech", "user_msgs", "session_msgs")}
        )
        self._prune_task: Optional[asyncio.Task] = None

    def _get_presence(self, is_dm: bool = False) -> "PresenceThrottle":
        """返回群聊（self.presence）或私聊（self.dm_presence）的 PresenceThrottle。"""
        if is_dm and self.dm_presence_enabled:
            return self.dm_presence
        return self.presence

    # ---- 生命周期 ----

    def start(self) -> None:
        if self._prune_task is None or self._prune_task.done():
            self._prune_task = asyncio.create_task(self._prune_loop())

    async def _prune_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(3600)
                # 各组件内部按 7 天闲置判断回收，活跃会话（最近有活动）天然保留
                self.presence.prune(set())
                if self.dm_presence_enabled:
                    self.dm_presence.prune(set())
                self.dormant.prune(set())
                self.harass.prune()
                self.merger.prune()
                # 额外信号计数回收：按 deque 最新时间戳 7 天淘汰
                for sid2 in list(self._extra_counts.keys()):
                    for k2, dq in self._extra_counts[sid2].items():
                        if dq and time.time() - dq[-1][0] > 7 * 86400:
                            self._extra_counts.pop(sid2, None)
                            break
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("[Enhance] prune loop error")

    async def shutdown(self) -> None:
        if self._prune_task and not self._prune_task.done():
            self._prune_task.cancel()
            try:
                await asyncio.wait_for(self._prune_task, timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        await self.merger.shutdown_async()

    # ---- 消息入口（宿主 handle_msg 调用） ----

    def _build_extra_notice(self, kind: str, user_id: str, n: int, window: float, threshold: int) -> str:
        """额外信号通知。时长建议动态取配置允许的最大值（extra_max_duration，未启钳制时
        回落 extra_default_duration）；不教 -1（永久仅在 hint 中说明，避免绕过钳制）。
        完整拉黑的建议时长取 section_ignore（与单项 extra 配置分离）。
        bot_speech 且 bot_speech_block_session 开启：建议会话级拉黑标签（<ignore>all|...>），
        输入即拉黑当前会话；关闭则仅提醒。user_msgs/session_msgs 仍教定向/全拉黑两选项。
        """
        label = {"user_msgs": f"user {user_id} sent", "session_msgs": "this session received",
                 "bot_speech": "you spoke"}[kind]
        dur = self.extra_max_duration if self.extra_max_duration > 0 else self.extra_default_duration
        all_conf = self.harass._all_conf
        all_dur = (all_conf["max_duration"]
                   if all_conf["allow_bot_duration"] and all_conf["max_duration"] > 0
                   else all_conf["default_duration"])
        if kind == "bot_speech":
            if self.bot_speech_block_session:
                return (
                    f"[System: you spoke {n} messages in {int(window)}s (threshold {threshold}). "
                    f"Reply with <ignore>all|duration:{all_dur}</ignore> to block this session "
                    f"(all messages stop entering the LLM, restore after {all_dur}s), "
                    f"or <ignore>none</ignore> to do nothing.]"
                )
            return (
                f"[System: you spoke {n} messages in {int(window)}s (threshold {threshold}). "
                f"Consider slowing down and only reply when mentioned.]"
            )
        return (
            f"[System: {label} {n} messages in {int(window)}s (threshold {threshold}). "
            f"Reply with <ignore>user:{user_id}|type:{kind}|duration:{dur}</ignore> to block "
            f"this user\'s {kind} for {dur}s, or <ignore>user:{user_id}|duration:{all_dur}</ignore> "
            f"to fully block for {all_dur}s, or <ignore>none</ignore> to do nothing.]"
        )

    def on_im_message(self, event) -> None:
        """在宿主 handle_msg 中调用：存在感记录 + 骚扰检测 + 休眠判定。"""
        # 系统/通知事件不计入统计：bot 自己的通知、主动回复/定时任务等系统触发事件
        # 不是用户发言——计入会压低存在感占比（更话痨）、误触骚扰通知、休眠期被
        # try_wake 叫醒。poke 戳一戳除外（真实用户互动，骚扰检测需要）
        if self._is_system_event(event):
            return
        sid = event.session.sid
        now = time.time()
        current_key = _notice_message_key(event.message)
        is_dm = not getattr(event, "is_group_message", lambda: True)()
        self._get_presence(is_dm).note_incoming(sid, now, is_bot=False)

        # 评分加减关键词（用户自定义）：命中加分词/减分词时直接补正累计分。
        # 仅统计**用户**消息——bot 自己的发言不计分（宿主 handle_msg 已整条丢弃
        # 自己的消息，此处 _is_self_message 再兜底一次）。文本口径与既有
        # sustain_stop_keywords / waking_words 一致：仅消息自身的顶层 Text。
        if not _is_self_message(event):
            try:
                _text = "".join(
                    e.text for e in (event.message.chain or []) if _Text is not None and isinstance(e, _Text)
                )
            except Exception:
                _text = ""
            if _text:
                _delta, _hits = self._get_presence(is_dm).apply_keyword_score(sid, _text)
                if _delta and _debug_enabled(logger):
                    _detail = " ".join(f"{w}{'+' if d > 0 else ''}{d:g}" for w, d in _hits)
                    logger.debug(
                        f"[Enhance] 关键词计分 {sid}: {_delta:+g}（{_detail}）"
                        f" → 累计 {self._get_presence(is_dm).score(sid, now):g}"
                    )

        # 骚扰检测（戳/at/关键词/引用）
        kind = self._detect_kind(event)
        if kind:
            user_id = self._sender_id(event)
            notice = self.harass.check(sid, kind, user_id, now)
            if notice:
                self.merger.queue(sid, notice, trigger_keys=(current_key,), kind="harass")

        # 额外信号（user_msgs/session_msgs 群聊与私聊都可检测，各自独立开关/参数：
        # 群聊走 detect_user_msgs/session_msgs + user/session_msgs_* 参数；
        # 私聊走 dm_detect_* + dm_* 参数，默认关。bot_speech 仅群聊。）
        uid = self._sender_id(event)
        if is_dm:
            if self.dm_detect_user_msgs and not self.harass.is_whitelisted(sid, uid) and not self.harass.is_ignored(sid, uid, "user_msgs", now):
                dq = self._extra_counts[sid]["user_msgs"]
                dq.append((now, uid, current_key))
                n = sum(1 for ts, u, _k in dq if ts >= now - self.dm_user_msgs_window and u == uid)
                if n >= self.dm_user_msgs_threshold:
                    keys = tuple({k for ts, u, k in dq if ts >= now - self.dm_user_msgs_window and u == uid})
                    dq.clear()
                    self.merger.queue(sid, self._build_extra_notice("user_msgs", uid, n, self.dm_user_msgs_window, self.dm_user_msgs_threshold), trigger_keys=keys, kind="user_msgs")
            if self.dm_detect_session_msgs and not self.harass.is_whitelisted(sid, uid) and not self.harass.is_ignored(sid, uid, "session_msgs", now):
                dq = self._extra_counts[sid]["session_msgs"]
                dq.append((now, uid, current_key))
                n = sum(1 for ts, _u, _k in dq if ts >= now - self.dm_session_msgs_window)
                if n >= self.dm_session_msgs_threshold:
                    keys = tuple({k for ts, _u, k in dq if ts >= now - self.dm_session_msgs_window})
                    dq.clear()
                    self.merger.queue(sid, self._build_extra_notice("session_msgs", uid, n, self.dm_session_msgs_window, self.dm_session_msgs_threshold), trigger_keys=keys, kind="session_msgs")
        else:
            if self.detect_user_msgs and not self.harass.is_whitelisted(sid, uid) and not self.harass.is_ignored(sid, uid, "user_msgs", now):
                dq = self._extra_counts[sid]["user_msgs"]
                dq.append((now, uid, current_key))
                n = sum(1 for ts, u, _k in dq if ts >= now - self.user_msgs_window and u == uid)
                if n >= self.user_msgs_threshold:
                    keys = tuple({k for ts, u, k in dq if ts >= now - self.user_msgs_window and u == uid})
                    dq.clear()
                    self.merger.queue(sid, self._build_extra_notice("user_msgs", uid, n, self.user_msgs_window, self.user_msgs_threshold), trigger_keys=keys, kind="user_msgs")
            if self.detect_session_msgs and not self.harass.is_whitelisted(sid, uid) and not self.harass.is_ignored(sid, uid, "session_msgs", now):
                dq = self._extra_counts[sid]["session_msgs"]
                dq.append((now, uid, current_key))
                n = sum(1 for ts, _u, _k in dq if ts >= now - self.session_msgs_window)
                if n >= self.session_msgs_threshold:
                    keys = tuple({k for ts, _u, k in dq if ts >= now - self.session_msgs_window})
                    dq.clear()
                    self.merger.queue(sid, self._build_extra_notice("session_msgs", uid, n, self.session_msgs_window, self.session_msgs_threshold), trigger_keys=keys, kind="session_msgs")

        # 休眠判定：休眠期内被提及 → 起夜概率
        _just_woken = False
        if self.dormant.in_dormant(self._now_hhmm(), sid):
            mentioned = getattr(event.message, "is_mentioned", False) or event.is_mentioned
            if mentioned and not self.dormant.is_awake(sid, now):
                _had_pending = self.dormant.has_pending_wake(sid)
                if self.dormant.try_wake(sid, now, user_id=self._sender_id(event), message_key=current_key):
                    if not _had_pending:
                        self.merger.queue(sid, self.dormant.wake_notice(sid), trigger_keys=(current_key,), kind="wake")
                    else:
                        self.merger.extend_trigger_keys(sid, "wake", current_key)
                    _just_woken = True
                else:
                    # 起夜未命中：休眠期内不触发（宿主据此决定是否抑制）
                    event._enhance_dormant_blocked = True

        # 强制通路超额抑制：占比超标时被唤醒降级为评分门槛（分值到了才回）。
        # 刚被休眠唤醒的消息（起夜命中）是明确用户意图，不受存在感抑制
        if not _just_woken and self.force_suppress and not is_dm and self.presence.ratio(sid, now) > self.presence.target_ratio:
            mentioned = getattr(event.message, "is_mentioned", False) or event.is_mentioned
            if mentioned and self.presence.score(sid, now) < self.presence.score_threshold:
                event._enhance_force_suppressed = True

    # 系统触发事件的 sender.user_id（宿主构造的主动回复/定时任务/系统消息）：
    # 不算用户发言，不计入存在感/骚扰/休眠统计
    _SYSTEM_SENDER_IDS = {"system_proactive_dm", "system_scheduled", "system_message"}

    def _is_system_event(self, event) -> bool:
        """系统/通知事件判定：系统 sender（含 system_ 前缀）或无内容的系统通知。

        poke 戳一戳（is_notice 但 sub_type=poke）通常算"真实用户互动"——
        骚扰检测与存在感统计需要它。**但 bot 自己的戳除外**：
        SnowLuma 私聊 poke 的 `user_id` 是会话对端、发起者在 `sender_id`，
        旧逻辑会把"bot 主动戳人"记成"该用户戳了一下"（存在感/骚扰计数虚增）。
        """
        try:
            sender = getattr(getattr(getattr(event, "message", None), "sender", None), "user_id", "")
            sender = str(sender or "")
            if sender in self._SYSTEM_SENDER_IDS or sender.startswith("system_"):
                return True
            if getattr(event, "is_notice", False):
                if _poke_raw(event) is not None:
                    actor = _poke_actor(event)
                    self_id = _event_self_id(event)
                    # bot 自己戳的（任何会话）→ 系统事件，整条跳过统计
                    if actor and self_id and actor == self_id:
                        return True
                    return False
                return True
        except Exception:
            pass
        return False

    def _detect_kind(self, event) -> Optional[str]:
        """识别事件类型：戳/at/关键词/引用。"""
        # 系统触发事件（主动回复/定时任务/系统消息）：不参与骚扰判定（不计 at、不 try_wake）
        try:
            sender = getattr(getattr(getattr(event, "message", None), "sender", None), "user_id", "")
            sender = str(sender or "")
            if sender in self._SYSTEM_SENDER_IDS or sender.startswith("system_"):
                return None
        except Exception:
            pass
        # 戳一戳：notice 事件（bot 自己的戳不算用户互动）
        if getattr(event, "is_notice", False):
            if _poke_raw(event) is not None:
                actor = _poke_actor(event)
                self_id = _event_self_id(event)
                if actor and self_id and actor == self_id:
                    return None
                return "poke"
            return None
        # 私聊消息：框架（qq.py 私聊路径）is_mentioned 写死 True（私聊=天然提及，
        # 无 @ 概念），at/关键词/引用检测对私聊无意义——会把正常私聊误判成骚扰。
        # 只保留上述 poke 检测，其余 kind 对私聊一律不检测。
        if not getattr(event, "is_group_message", lambda: True)():
            return None
        # 引用回复
        for m in getattr(event.message, "chain", []):
            if _Reply is not None and isinstance(m, _Reply):
                return "reply"
        # at / 关键词（宿主 handle_msg 已标记 _wake_source 区分来源）
        if getattr(event.message, "is_mentioned", False) or getattr(event, "is_mentioned", False):
            src = getattr(event, "_wake_source", None)
            if src == "keyword":
                return "keyword"
            return "at"
        return None

    @staticmethod
    def _sender_id(event) -> str:
        # poke：发起者在 sender_id/正确字段里（私聊 user_id 是会话对端）
        try:
            actor = _poke_actor(event)
            if actor:
                return actor
        except Exception:
            pass
        try:
            return str(event.message.sender.user_id)
        except Exception:
            return "unknown"

    @staticmethod
    def _now_hhmm() -> str:
        return time.strftime("%H:%M")

    # ---- LLM 请求（宿主 on_llm_request 调用）：注入合并通知 ----

    NOTICE_PROMPT_NAME = "enhance_notice"

    def _inject_notice(self, req, text: str) -> bool:
        """把合并通知作为**纯文本、不落库**的 Prompt 放进**最新用户消息**。

        为什么不再改写 system_prompt 的 chat_env：
          1. chat_env 是 render_template=True 的 Jinja 模板。直接 `p.content += text`
             等于把通知当模板源码渲染；通知里一旦出现 `{{ }}` / `{%` / `{#`（引用内容、
             第三方注入、未来本地化文案），3.x 的 StrictUndefined 会抛错，**整次请求失败**
             （2.x 用 str.format + try/except，只会有静默改字/吞字，不会崩）。
          2. 用户把 dynamic_prompt_position 设成 system 时，改 chat_env 就是改
             **系统提示词**——请求最前面的前缀，改动点之后（含全部历史）本轮都不再命中；
             放进 user_prompt 后，任何配置下 system prompt 都逐字不变。
          3. 语义上通知是「本轮新发生的事」，跟着最新用户消息走最自然。

        persist=False 与旧行为一致（框架重定位 chat_env 时同样置 persist=False）：
        通知只属于本次请求，不写进会话历史。
        位置：插到 user_prompt 最前 —— 框架随后会把 `<system_reminder>` 动态块插到
        更前面，最终顺序是「<system_reminder>…</system_reminder> → 通知 → 用户消息」，
        与旧的「提醒块里的 chat_env 通知 → 用户消息」保持同一阅读顺序。
        """
        try:
            prompts = getattr(req, "user_prompt", None)
            if prompts is None:
                return False
            if _Prompt is not None:
                prompt = _Prompt(
                    text,
                    name=self.NOTICE_PROMPT_NAME,
                    source="system",
                    render_template=False,
                    persist=False,
                )
            else:
                # 框架模块不可用（纯桩测试环境）：给等价鸭子对象
                prompt = type("_NP", (), {
                    "name": self.NOTICE_PROMPT_NAME,
                    "source": "system",
                    "content": text,
                    "persist": False,
                    "render_template": False,
                    "to_string": lambda s: (s.content or "") + "\n",
                })()
            prompts.insert(0, prompt)
            # 低位复核标记：第三方插件可能在更低优先级重建 user_prompt（见 ensure_notice）
            try:
                setattr(req, "_enhance_notice_text", text)
            except Exception:
                pass
            return True
        except Exception:
            return False

    def on_llm_request(self, event, req) -> None:
        sid = getattr(event, "sid", None) or getattr(getattr(event, "session", None), "sid", None)
        if sid is None:
            return
        sid = str(sid)
        batch_keys = {_notice_message_key(m) for m in (getattr(event, "messages", None) or [])}
        items = self.merger.drain(sid, batch_keys)
        # 休眠起夜：只有唤醒消息真的在当前批次里才提交 awake；否则丢弃 pending。
        if self.dormant.has_pending_wake(sid):
            pks = self.dormant.pending_wake_keys(sid)
            matched = pks & batch_keys
            if matched:
                self.dormant.confirm_wake(sid, time.time(), next(iter(matched)))
            else:
                self.dormant.drop_pending_wake(sid)
        if not items:
            return
        text = "\n".join(n.get("text", "") for n in items if n.get("text"))
        if self._inject_notice(req, text):
            return
        # 注入失败：按原通知对象放回队列（保留触发 key），等下次请求
        logger.warning("[Enhance] 通知注入最新用户消息失败，放回队列")
        self.merger.requeue(sid, items)

    def ensure_notice(self, req) -> None:
        """低位复核（宿主在低于第三方重建者的优先级调用，幂等）。

        KSM 会话合并(-50) / CC 上下文压缩(-51) 等插件会在更低的优先级重建
        `req.messages` / `req.user_prompt`；重建会把本轮刚插进去的通知一起抹掉。
        这里按 on_llm_request 时记录的内容补一次，避免「有通知但模型没看到」。
        没有通知的请求 `_enhance_notice_text` 为空 → 直接返回，零成本。
        """
        text = getattr(req, "_enhance_notice_text", None)
        if not text:
            return
        try:
            for p in getattr(req, "user_prompt", []) or []:
                if getattr(p, "content", None) == text:
                    return
        except Exception:
            return
        if not self._inject_notice(req, text):
            logger.warning("[Enhance] 通知复核补注入失败（本轮通知丢失）")

    # ---- LLM 响应（宿主 on_llm_response 调用）：存在感记录 + 维持期 ----

    def on_llm_response(self, event, resp, silent: bool = False) -> None:
        """LLM 最终文本回复：存在感记录 + 休眠维持期。

        ★ silent=True 表示本轮是**静默轮**（bot 只输出空 msg，什么都没发出去）：
          此时不计"bot 发言"、不推进休眠维持期计数 —— 静默不是发言。
          （旧实现无条件计一次，让空 msg 停窗的轮次也被当成发言扣分/续期。）
        """
        if silent:
            return
        sid = getattr(event, "sid", None)
        if sid is None:
            return
        sid = str(sid)
        now = time.time()
        is_dm = not getattr(event, "is_group_message", lambda: True)()
        self._get_presence(is_dm).note_bot_reply(sid, now)
        self.dormant.note_reply(sid, now)

    # ---- 消息发送（宿主 on.message_sent 调用）：bot 自身发言条数检测 ----

    def on_message_sent(self, event) -> None:
        """**每发送一条消息**调用一次（含一次回复里的多个 <msg> 分段）。

        ⚠ 这里**只**做 bot_speech 条数检测 —— 它是按「条」设计的（设计如此）：
          时间窗内 bot 自己发出的消息条数达阈值 ⇒ 通知 bot"你说太多了"，
          并按 bot_speech_block_session 决定是否教它 <ignore>all|duration:N</ignore>
          把当前会话静音。

        ⚠ 刻意**不**在这里调 note_bot_reply：存在感时间线按「轮」记更符合语义，
          且 on_llm_response 已按轮记过（并已排除静默轮）。两条通路都记会重复计数
          （一次回复发 3 段 = 3 条发送事件）。
        """
        try:
            sid = str(event.session.sid)
        except Exception:
            return
        is_dm = not getattr(event, "is_group_message", lambda: True)()
        # bot_speech 额外信号（仅群聊：私聊 bot 发言频率由自身主动逻辑控制；
        # 私聊对应开关 dm_* 不适用于 bot 自身发言）
        if not self.detect_bot_speech or is_dm:
            return
        now = time.time()
        if self.harass.is_whitelisted(sid) or self.harass.is_ignored(sid, "bot", "bot_speech", now):
            return
        self._extra_counts[sid]["bot_speech"].append((now, "bot", ""))
        n = sum(1 for ts, _u, _k in self._extra_counts[sid]["bot_speech"] if ts >= now - self.bot_speech_window)
        if n >= self.bot_speech_threshold:
            self._extra_counts[sid]["bot_speech"].clear()
            self.merger.queue(sid, self._build_extra_notice("bot_speech", "bot", n, self.bot_speech_window, self.bot_speech_threshold), trigger_keys=(), kind="bot_speech", ttl=NoticeMerger.SESSION_TTL)

    # ---- 评分补正（宿主概率触发处调用） ----

    def score_gate(self, sid: str, prob_hit: bool, scope: str = "default", is_dm: bool = False) -> bool:
        """评分补正：返回是否应触发（累计加分机制）。

        三个通路（default/sustain/dm_sustain）各有 deny（门槛过滤）和 boost（补偿触发）独立开关。
        默认全关 → 评分系统未激活，原样返回概率命中结果。

        deny  概率命中 + 评分不足 → 作废（分数保留继续攒）
        boost 概率未命中 + 评分够 → 强制触发（必补），触发后清零
        deny+boost 同时开启 → 两者都生效（分不够拦、分够了补）
        """
        if not self.score_gate_enabled:
            # 评分门总开关：关闭后评分系统完全不介入（忽略所有 门槛过滤/补偿触发 设置）
            return prob_hit
        deny, boost = self._score_gate_flags(scope)
        if not deny and not boost:
            return prob_hit
        now = time.time()
        presence = self._get_presence(is_dm)
        if presence.score_threshold <= 0:
            return prob_hit
        score = presence.score(sid, now)
        # 闲时加分：静默超该会话历史平均 × idle_bonus_ratio 时 +idle_bonus
        idle_added = 0.0
        if presence.idle_bonus > 0 and presence.idle_bonus_ok(sid, now):
            score += presence.idle_bonus
            idle_added = presence.idle_bonus
        if prob_hit and score < presence.score_threshold:
            # 概率命中 + 评分不足 → deny 开启时拦下
            if deny:
                logger.info(
                    f"[Enhance] 评分补正({scope}{'|DM' if is_dm else ''} {sid}): "
                    f"概率命中但评分不足 → 抑制触发 deny=on "
                    f"(评分 {score:.1f}{f'(含闲时+{idle_added:.0f})' if idle_added else ''} < 阈值 {presence.score_threshold:.0f})"
                )
                return False
        if score >= presence.score_threshold:
            # 评分够 → boost 开启时（或 deny+boost 同时开）触发并清零
            if boost:
                presence.consume_score(sid)
                logger.info(
                    f"[Enhance] 评分补正({scope}{'|DM' if is_dm else ''} {sid}): "
                    f"评分达标 → 补触发 boost=on（概率未命中也算）"
                    f"(评分 {score:.1f}{f'(含闲时+{idle_added:.0f})' if idle_added else ''} ≥ 阈值 {presence.score_threshold:.0f}，已清零)"
                )
                return True
        logger.debug(
            f"[Enhance] 评分补正({scope}{'|DM' if is_dm else ''} {sid}): "
            f"评分不介入结果（概率命中={prob_hit}，评分 {score:.1f}，阈值 {presence.score_threshold:.0f}）"
        )
        return prob_hit

    def _score_gate_flags(self, scope: str) -> tuple[bool, bool]:
        """返回 (deny, boost) 用于给定 scope。"""
        if scope == "sustain":
            return self.sustain_score_gate_deny, self.sustain_score_gate_boost
        elif scope == "dm_sustain":
            return self.dm_sustain_score_gate_deny, self.dm_sustain_score_gate_boost
        elif scope == "mentioned":
            return self.mentioned_score_gate_deny, self.mentioned_score_gate_boost
        elif scope == "mentioned_dm":
            return self.mentioned_dm_score_gate_deny, self.mentioned_dm_score_gate_boost
        return self.score_gate_deny, self.score_gate_boost

    def k_prob(self, sid: str, is_dm: bool = False) -> float:
        return self._get_presence(is_dm).k_prob(sid, time.time())

    # ---- 评分快照/回补（JEV confirm 否决后还原 boost 消耗的评分） ----

    def score_snapshot(self, sid: str, is_dm: bool = False) -> float:
        """评分快照（原始累计分，不含闲时加分）：JEV 复核前存档。"""
        return self._get_presence(is_dm).score(sid, time.time())

    def score_restore(self, sid: str, snapshot: float, is_dm: bool = False) -> None:
        """评分回补：JEV 否决把 boost 已消耗的清零还原——**单调不减**（max 语义，
        否决期间新消息攒的分不丢）。仅在当前分低于快照时回补差值。"""
        try:
            presence = self._get_presence(is_dm)
            cur = presence._scores.get(sid, 0.0)
            if cur < snapshot:
                presence._scores[sid] = float(snapshot)
        except Exception:
            pass

    def idle_bonus(self, sid: str) -> float:
        is_dm = False  # caller doesn't have context; group fallback
        p = self._get_presence(is_dm)
        return p.idle_bonus if p.idle_bonus_ok(sid, time.time()) else 0.0
