# KiraAI_sustained_chat_plugin/可持续聊天 v2.9.4

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/znq19/KiraAI_sustained_chat_plugin)

# — 让 AI 真“主动”起来

> 这不是一个普通的聊天优化插件，而是一套完整的“社交主动性引擎”。


想象一下：你的 AI 不再是只会被动回答的机器，而是会主动找你聊天、在群聊中自然接话、甚至定时关心你的数字伙伴。

但这一切都有一个前提：**不会刷屏、不会烦人**。插件通过多维度的频率控制机制，让 AI 在保持存在感的同时，始终得体自然。

---

## ✨ 核心亮点

### 1. 群聊持续对话 —— AI 不再高冷，但绝不刷屏

**传统 bot**：被 @ 了才回复，回复完就消失，群里再热闹也与它无关。

**本插件**：AI 回复后，会在一段时间内“在场”。群友接着聊，AI 有一定概率再次介入，就像群里的真实成员一样自然。

最关键的是：**插件通过三层机制保证 AI 不会刷屏**——

| 控制层 | 机制 |
|--------|------|
| **概率控制** | 每条非唤醒消息只以 `sustain_reply_probability`（默认 50%）的概率触发回复 |
| **窗口控制** | 只有 AI 回复后的 `sustain_window_seconds` 窗口内的消息才有机会触发 |
| **次数控制** | `max_sustain_replies` 限制一次唤醒后最多连续回复的次数（可设 -1 无限） |

```yaml
# 一个典型场景
周武: @Shana 你吃饭了吗？
Shana: 吃了！主人今天吃的什么呀？
周武: 我吃了牛肉面
[30秒内的这条消息通过判断并符合Kira原版缓冲机制，AI 可主动接话]
Shana: 牛肉面！听起来好香，我也想吃！
[之后 AI 不会再继续接话，除非再次触发或用户再次@]
```

- ✅ 可配置窗口时间、回复概率、最大连续回复次数
- ✅ 支持 `per_message`（每条消息独立判断）和 `per_round`（窗口内只判断一次）两种模式
- ✅ 支持停止关键词（用户/AI说“别聊了”即可终止）
- ✅ 支持群聊作用域白名单/黑名单（`sustain_allowed_sessions` / `sustain_denied_sessions`），精准控制哪些群启用
- ✅ **判定时机可配置**（`sustain_judge_timing`，默认 `either`）：LLM 处理期间与回复后两个时机都判定，也可只选其一或重叠时一轮只判一次
- ✅ **停止即真停**：AI 空消息 / 停止词（或用户停止词、达上限）终止本轮后，LLM 请求兜底开窗不再重开窗口，停窗前已命中的积压消息也不再追加回复，直到下次真实唤醒（@/唤醒词/引用回复）

> **为什么需要「判定时机」？**
>
> 持续窗口只在 AI 回复后打开时，若 AI 正在处理一条消息（LLM 请求 + 工具循环可能持续数十秒），期间群友发来的消息全部进入缓冲队列——如果之后没有新消息触发 flush，这些消息就永远不会被处理，AI 会“错过”群里的对话。
>
> `sustain_judge_timing` 控制判定时机：
> - `both`：LLM 处理期间（含工具循环）与回复后两个时机都判定，消息不丢且接话自然
> - `either`（默认）：任一时机判定，窗口重叠时一轮只判一次（per_round 下严格保持“一轮只判一次”）
> - `llm_processing`：仅 LLM 处理期间判定，回复后不开判定窗
> - `after_reply`：仅 LLM 回复后判定，处理期间消息只缓冲不判定（持续感最强，本插件传统行为但处理期间消息可能正好错过）

---

### 2. 私聊持续对话 —— AI 会主动找你，但绝不会骚扰

**传统 bot**：私聊中，用户发一句，AI 回一句，用户不发就不回，像一台机器。

**本插件**：AI 回复后，若用户在设定时间内没有新消息，AI 会根据概率主动发起一条新消息。

同样地，**插件通过多层控制确保不会过度骚扰**：

| 控制层 | 机制 |
|--------|------|
| **随机窗口** | 每次等待时间在 `dm_sustain_window_range`（如 `30s/10s`）内随机，避免规律性骚扰 |
| **概率控制** | 超时后只以 `dm_sustain_reply_probability`（默认 30%）的概率触发主动回复 |
| **次数控制** | `dm_max_sustain_replies` 限制连续主动回复次数 |
| **重试控制** | `per_retry` 模式下，`dm_max_retry_attempts` 限制失败后最多重试次数 |
| **停止关键词** | 用户/AI消息含停止词终止窗口 |
| **私聊独立存在感节流** | `dm_presence_enabled`（默认开）：私聊有独立的 k_prob 调节系数与评分参数（窗口 10 条、目标占比 0.7、阈值 30、加分 2 扣分 3），默认值更适合一对一节奏，也可关掉与群聊共享 |

```yaml
# 私聊场景
用户: 今天好累啊
AI: 辛苦了主人，要不要休息一下？
[30 秒后用户没说话]
AI: 对了主人，我刚刚看到一个好笑的视频，想不想看？
[之后如果没有用户响应，AI 不再继续打扰，除非用户再次主动发起对话]
```

- ✅ 可配置等待时间（支持 `30s/10s` 这样的随机范围，显得更自然）
- ✅ 支持 `per_round`（只尝试一次）和 `per_retry`（失败后继续重试，最多 N 次）
- ✅ 支持白名单/黑名单，精准控制哪些私聊启用
- ✅ 可自定义“主动触发提示词”，让 AI 知道如何开口
- ✅ 私聊和群聊的持续对话互相独立，互不干扰

---

### 3. 定时主动任务 —— AI 会“想起来”找你，并阅读上下文

**传统 bot**：只能在用户触发时响应，从未主动“想起”过任何事情。

**本插件**：AI 可以定时（间隔或 Cron 表达式）在指定会话中主动发送消息，就像它自己“想起来”了一样。

**关键能力**：定时任务在执行前会**读取会话的历史记录**（默认最近 10 条消息），确保 AI 说的话**与当前上下文相关**，而不是生硬的模板消息。

```yaml
# 一个有趣的用法
定时任务: 每 2 小时在群里问一句“有人在吗？”
效果: AI 像群里的活跃成员一样，时不时冒个泡，但因为间隔较长，不会造成刷屏
```

| 控制层 | 机制 |
|--------|------|
| **间隔控制** | 支持随机间隔（如 `5m/30s`，4.5~5.5 分钟），避免固定节奏被识破 |
| **数量控制** | `scheduled_max_per_round` 限制每轮最多向多少个会话发送 |
| **会话随机** | 从 `scheduled_sessions` 中随机抽取，避免每次都同一批 |
| **上下文读取** | 执行前读取最近 N 条历史记录，确保发言相关性 |

- ✅ 支持间隔式（如 `5m/30s`，表示 4.5~5.5 分钟随机触发）
- ✅ 支持 Cron 表达式（如 `0 9 * * *`，每天 9 点）
- ✅ 可配置会话列表、每次随机抽取数量（避免所有群同时发）
- ✅ **执行前读取会话历史记录**（`scheduled_context_count` 可配置），确保发言有上下文依据
- ✅ 若会话无历史，可自动从 OneBot API 拉取最近消息作为初始上下文（`scheduled_fetch_history`）
- ✅ 可自定义提示词和工具黑名单

---

### 4. 细粒度的消息处理控制

插件内置了强大的消息预处理能力，对KiraAI默认聊天插件进行优化，让你精确控制 AI 能看到什么：

| 功能 | 说明 |
|------|------|
| **图片控制** | 仅唤醒消息识图 / 按概率识图 / 限制每张消息最多保留图片数 |
| **语音控制** | 群聊仅唤醒消息识别 / 私聊需引用才识别 / 限制最大识别时长 |
| **转发消息控制** | 仅唤醒消息展开转发内容 / 全部替换为 [转发消息] |
| **非唤醒消息缓冲** | 非唤醒消息是否作为上下文 / 最大缓存条数 |

---

### 5. 私聊 & 定时任务的工具黑名单

**痛点**：定时任务或私聊主动触发时，AI 可能会调用某些不该用的工具（如修改数据库、发送外部请求等）。

**解决方案**：为私聊持续对话和定时任务分别独立配置工具黑名单，支持 `partial`（包含关键词即禁用）和 `exact`（完全匹配才禁用）两种模式。

```json
"dm_tool_blacklist": ["memory_add", "github_search"],
"dm_tool_blacklist_mode": "partial"
```

---

### 6. 无需重启，实时生效

所有配置在 WebUI 中修改后，插件会自动重新加载，无需重启 KiraAI。

---

### 7. 新版内置：回复更快、更省 token

除了“主动社交”，这个版本还内置了两项让日常对话更顺滑的能力：

| 能力 | 效果 |
|------|------|
| **动态消息合并** | 按近期同用户发言间隔自动调整安静窗口；near-miss 补偿减少“刚回复又来一句”，默认不低于用户基准 |
| **队列合并（积压处理）** | LLM 处理慢、消息爆发时，同一会话的积压批次自动合并为一次推送，**上下文只发送一次、LLM 调用次数大幅减少——更省 token**，回复更聚焦 |
| **并行媒体识别** | 图片 VLM 与语音 STT **并行预处理**，积压批次排队期间媒体即识别完成，推送时零等待——**回复更快**，看图听音不卡顿（v2.5.18 修复调度竞态后**真正生效**，见更新日志） |

```yaml
# 消息爆发场景示例（开启队列合并后）
用户连发: 消息1 / 消息2 / 消息3（LLM 正在处理上一条）
→ 三条消息合并为一个批次，一次 LLM 调用统一回应
→ 而不是三次调用、三段上下文重复发送（更省 token）
```

- ✅ 队列合并 `max_merge_seconds=0` 为自动档：动态合并开启时跟随当前窗口，关闭时恢复“当前批次完成即合并推送”；正数仍为手动固定值（`section_queue_merge`）
- ✅ 并行媒体识别可配最大并行图片数/语音数、兼容并行识图插件分工（`section_media_recognition`）
- ✅ 两个新模块均默认开启、可独立关闭，关闭后行为与旧版完全一致
- ✅ **媒体识别填充 file_path**（v2.3.2）：识别后的图片标识符带本地文件路径（`[Image #id: 描述, file_path: data/temp/xxx.jpg]`），对齐原版 `message_format_to_text` 行为，LLM 可直接用路径做图生图/上传等操作

### 8. 存在感节流 —— 回少提高、回多降低，永远得体

**痛点**：bot 在群里太活跃会刷屏惹人烦，太安静又像消失。固定概率无法感知群里的“热闹程度”。

**本插件**：实时统计最近 N 条消息里 bot 的发言占比，动态调节触发概率——**回少了提高、回多了降低**，让 bot 始终保持在目标占比附近。

| 控制项 | 机制 |
|--------|------|
| **占比统计** | 取最近 `presence_window_size`（默认 20）条消息计算 bot 发言占比，可加时间衰减（`presence_decay_minutes`，默认 10 分钟） |
| **调节系数 k_prob** | 占比高于 `presence_target_ratio`（默认 0.3）则降概率，低于则提概率；系数钳制在 `presence_k_min`（0.2）~ `presence_k_max`（2.0）之间 |
| **闲时加分** | 静默时长高于该会话历史平均时加分（`idle_bonus_score`，默认 15），活跃群/死群标准不同 |
| **评分补正** | 拆为两个独立模式：`score_gate_deny`（门槛过滤：评分不足时阻止概率命中，分继续攒）+ `score_gate_boost`（补偿触发：评分达标时强制补发，触发后清零）。三条通路各自独立控制（section_presence / section_group_sustain / section_dm_sustain） |
| **强制通路超额抑制** | `force_suppress` 开启后，bot 发言占比过高时，即使被唤醒也降级为评分门槛（分值到了才回） |

```yaml
# 一个典型场景
群里很热闹，bot 已经连回了好几条 → 占比升高 → k_prob 调低 → 触发概率下降
群里冷清，bot 很久没说话 → 占比降低 + 闲时加分 → k_prob 调高 → 更容易接话
```

- ✅ 所有主动触发（群聊持续对话、私聊主动、定时任务）都受存在感节流约束
- ✅ 调节系数实时计算，无需重启，WebUI 改配置即生效

---

### 9. 骚扰感知化 —— bot 会“察觉”被骚扰，并主动屏蔽

**痛点**：有人疯狂戳一戳、连续 @、刷关键词、反复引用唤醒，bot 只能被动回应，无法拒绝。

**本插件**：检测到骚扰信号后，通过 **System 通知** 告知 bot，bot 用 **XML tag** 自主决策是否屏蔽、屏蔽谁、屏蔽多久。

| 信号 | 检测方式 | 决策 tag |
|------|----------|----------|
| **戳一戳** | 时间窗内被戳次数达阈值 | `<poke_ignore>` |
| **连续 at** | 时间窗内被 @ 次数达阈值 | `<ignore>…\|type:at</ignore>` |
| **连续关键词** | 时间窗内命中唤醒词次数达阈值 | `<ignore>…\|type:keyword</ignore>` |
| **引用唤醒** | 时间窗内被引用回复次数达阈值 | `<ignore>…\|type:reply</ignore>` |

**XML tag 语法**（值 `user:QQ|type:信号|duration:N` / `all|type:信号|duration:N` / `none`）：

```xml
<poke_ignore>user:10001|duration:180</poke_ignore>          <!-- 只屏蔽某用户戳一戳 180 秒 -->
<ignore>user:10001|type:at|duration:300</ignore>              <!-- 拉黑某用户（含 at）300 秒 -->
<ignore>all|type:keyword|duration:300</ignore>                <!-- 拉黑所有人 300 秒 -->
<ignore>none</ignore>                                         <!-- 不屏蔽 -->
```

- ✅ 默认屏蔽 180 秒（`default_duration`），bot 可自设时长（`allow_bot_duration`），钳制到最大 300 秒（`max_duration`）
- ✅ 各信号独立开关、独立窗口/阈值/累计范围（`per_user` 按单用户 / `all` 按会话）
- ✅ **manage_ignore 工具**：bot 可主动调用 `block` / `unblock` / `list` 管理屏蔽名单
- ✅ 屏蔽名单持久化，重启不丢

---

### 10. 休眠时段 —— bot 也会“睡觉”，起夜有概率

**痛点**：深夜群里没人，bot 却还在定时任务/持续对话里冒泡，显得很“假”。

**本插件**：配置休眠时段后，休眠期内 bot 不主动触发；被提及（@/唤醒词/戳一戳）时按**起夜概率**决定是否推送给 LLM。

| 控制项 | 机制 |
|--------|------|
| **休眠时段** | `dormant_ranges` 列表，格式 `HH:MM-HH:MM`，`start>end` 表示跨午夜（如 `23:00-08:00`）；默认空 = 全天活跃 |
| **起夜概率** | `dormant_wake_probability`（默认 0.3），休眠期内被提及推送给 LLM 的概率 |
| **维持模式** | `wake_keep_mode`：`renew`（续窗型，LLM 最后回复完再没人找才计时）/ `once`（一次性型，唤醒后计时到点结束） |
| **维持时长** | `wake_keep_seconds`（默认 300 秒），唤醒后保持可聊的时长 |
| **互动上限** | `wake_max_rounds`（默认 -1 不限），唤醒后最大互动次数 |
| **主动续窗** | `wake_max_extensions`（默认 -1 无限），bot 主动续窗次数上限（0 不能续） |

```yaml
# 一个典型场景
休眠时段: 23:00-08:00
深夜 1 点有人 @bot → 按起夜概率 30% 决定是否回应
回应后进入维持期（renew 模式，300 秒）→ 期间可正常聊
维持期结束 → 回到休眠，不再主动冒泡
```

- ✅ 休眠期内所有主动触发（持续对话、私聊主动、定时任务）全部静默
- ✅ 起夜概率、维持模式、续窗限制均可配，bot 不会在深夜刷屏

---

### 11. 通知合并 —— 骚扰通知不刷屏，一次 LLM 调用全处理

**痛点**：多个骚扰信号同时触发时，若每个都单独通知，会瞬间刷屏。

**本插件**：per-session 挂起队列，通知先进队列，`on_llm_request` 时**统一注入**（一次 LLM 调用处理所有通知）；通知绑定触发消息，只有当前真实批次仍包含触发消息时才搭车注入，不在批次里就丢弃；**绝不 publish_notice 单独唤醒**。

- ✅ 同一会话的多个通知合并为一条，不刷屏
- ✅ 有真实 LLM 请求且触发消息仍在批次时随请求注入；无请求/不在批次则丢弃，不唤醒、不占批次条数

---

### 12. queue_merge 升级为 z 版 + 补回 drop_sustain_pending

**自拦截防护双保险**：合并/重放批次打 `_qm_self` 自发布标记，`on_batch_message` 识别后无条件放行；推送决策用 `done_event_id` 双保险，锁内确认 in-flight 才执行——对一切竞态路径（tick、shutdown 重发、重复广播）免疫自拦截。

**补回 `drop_sustain_pending`**：持续对话停止时，丢弃 pending 中「仅由持续命中消息触发」的积压批，避免停止后仍被积压消息复活。

---

### 13. JEV 触发决策（可选）—— 机械概率之外的一层"语义裁判"，几分钱一万次

**痛点**：主动概率/持续命中/空 msg 停窗都是**机械逻辑**（掷骰×节流×评分门槛）——该停的时候灵，但"停了之后该不该重新开口""这条消息值不值得接"这类**语义判断**，规则永远做不好；而每次都问主 LLM 又太贵。

**本插件（v2.7.0 新增）**：接入 [JEV（TypeSafe System-One）](https://typesafe.ai/) 决策模型——它不生成文本，只对给定消息输出「reply/wait + 置信度」，**输入 $0.042/MTok、输出免费、延迟 70~500ms**（约为生成式小模型的 1/10~1/100 成本）。参与点全部可选、默认关闭：

- **空停守望（群聊，一次性）**：bot 停窗后，只对随后形成的**第一批**消息（顺延到点 / 满 `max_buffer_messages` 即推）交 JEV 判一次"该不该重新开口"。判定 state = **本批判断对象 + 截至本批之前的最近上下文**（默认 10 条，含 bot 自己的真实发言；不含本批/更新消息/notice/未送达/bot 回声），避免只送两条导致「还有一件事」失去先行语。reply ⇒ 解闩并把消息送进 LLM 重新聊起；wait/弃权/失败 ⇒ 维持沉默并**结束本次守望**。判完即解除，不会继续判后续新批次；等下次真实唤醒（或再次停窗）才重新武装。守望范围可选：仅空消息后 / +AI 停止词后（默认）/ +用户停止词后
- **私聊空停守望（`jev_dm_watch_enabled`，默认关）**：私聊空 msg 停窗后，只对**下一批用户消息**判一次；reply ⇒ 正常接话；wait/弃权/失败 ⇒ 本批不送 LLM、消息留前文，下一条用户消息照常唤醒。开启后优先于 `dm_retry_on_empty`，避免双触发
- **主动概率 / 持续命中 / 私聊主动的 confirm·boost**：掷骰命中后 JEV 复核（可否决）、未命中时 JEV 补判（可拉起），confirm_boost 双向
- **评分互洽**：JEV 否决时把评分门 boost 已清的分**回补到快照**（单调不减，期间新攒的分不丢）；弃权/失败/熔断一律回退机械逻辑——JEV 挂了，行为和没装它一模一样
- **零阻塞**：全部后台任务执行，消息管线从头到尾不等网络

**模型配置**：两种注册方式二选一（也可都配，按「llm 组 → 决策组」顺序回退）：
- **3.1.1+ 推荐**：在「设置 → 提供商」添加内置 **TypeSafe** 提供商（接口地址 `https://api.typesafe.ai/v1` 或中转），加一个叫 `jev-latest` 的 **decision** 模型 → 回插件在「JEV 决策模型组」里多选；
- **OpenAI 兼容中转**：把 JEV 注册成 **OpenAI** 提供商（base_url 带 `/v1`），加一个 `jev-latest` 的 llm 模型 → 在「JEV 模型组」里多选。

两组都自动继承地址/密钥，每组 ≤10 档、两组合并成一条有序回退链（合计 ≤20 档）。旧版手动填地址/密钥/模型名已移除，旧值忽略。没有 JEV 渠道？`jev_backend=aux_llm` 直接拿你 webui 里已注册的**任意小模型**当判官（生成式路径，延迟秒级、输入输出都计费，配置页有明示）。

⚠ 提示词（守望/群聊触发/私聊三套）与最低置信度均可自定义；消息内容会发给 JEV 提供商（可为中转站），介意勿开。

---

## 🎛️ 配置概览

| 模块 | 功能 |
|------|------|
| `section_basic` | 唤醒词、非唤醒消息缓冲、群聊主动发言、**群聊主动概率评分/概率调节**、**禁言静默感知（`mute_guard_enabled`，默认关）** |
| `section_media` | 图片/语音/转发消息的识别与过滤 |
| `section_group_sustain` | 群聊持续对话（窗口、概率、模式、停止词） |
| `section_dm_sustain` | 私聊持续对话 + **私聊独立存在感节流参数** + **评分补正/概率调节开关** |
| `section_scheduled` | 定时主动任务（间隔/Cron、会话列表、工具黑名单、提示词） |
| `section_queue_merge` | 队列合并/积压处理（积压批次合并推送，更省 token） |
| `section_media_recognition` | 并行媒体识别（图片 VLM + 语音 STT 并行预处理，回复更快）；内含**避免重复识图（省 token）**开关：避免触发原有 VLM 重复识别、浪费 token，默认开，如确有兼容需要可关闭 |
| `section_presence` | 存在感节流 + **提及消息评分（群聊/私聊）** |
| `section_poke` / `section_at` / `section_keyword` / `section_reply` | 骚扰感知化（戳/at/关键词/引用检测 + XML 决策屏蔽） |
| `section_ignore` | 完整拉黑（`<ignore>all` / 全量拉黑）的独立默认/最大时长与 bot 自设开关，不再借用戳一戳配置；支持热更新 |
| `section_dormant` | 休眠时段（起夜概率 + 维持期 + 主动续窗限制） |
| `section_jev` | JEV 触发决策（可选 · 默认关）：群聊空停守望（一次性）/ 私聊空停守望（默认关）/ 概率与持续命中复核补触发 / 私聊主动复核；判定附带上下文条数、人格注入、三套可自定义提示词；模型下拉借道 webui 提供商（有序回退链），支持小模型判官后端 |

---

## ⚙️ 时间表达式说明

| 写法 | 含义 |
|------|------|
| `30s/10s` | 等待 20~40 秒（随机） |
| `1min/30s` | 等待 30~90 秒（随机） |
| `5m/30s` | 等待 4.5~5.5 分钟（随机） |
| `1h/15m` | 等待 45~75 分钟（随机） |
| `30s` | 固定等待 30 秒 |

---

## 📦 依赖

```txt
croniter>=1.3.0
```

用于 Cron 表达式解析，安装 `pip install croniter`。

---

## 🚀 快速开始

0. 直接安装即可——本插件会自动检测并停用功能重叠的插件（框架内置 `default-chat`、独立 `anti-harass`）；若 `default-chat` 已配置唤醒词且本插件唤醒词为空，会自动迁移过来（不覆盖你自己填写的唤醒词）
1. 将本插件文件夹放入 `data/plugins/`
2. 在 WebUI 插件设置中配置需要的功能
3. 重启 KiraAI 或禁用/启用插件使配置生效
4. AI 将开始拥有“主动社交”能力！

---

## 💡 设计哲学

这个插件的核心理念是：**AI 应该根据人设有主动的不仅是对话的能力**。

通过群聊持续对话、私聊主动聊天、定时主动任务三个维度的能力组合，AI 可以：

- 在群聊中像真人一样“在场”（持续对话）
- 在私聊中像朋友一样“关心你”（主动触发）
- 在特定时间“想起来”找你（可随机的定时任务）

三者叠加，AI 就从一个被动的工具，变成了一个**主动的数字伙伴**。

**最重要的是**：所有主动行为都受到**多维度频率控制**，确保 AI 有存在感但不烦人，主动但不骚扰——这才是“活”的 AI 应有的样子。

---

## 🙏 致谢

本插件的存在感节流（回少提高/回多降低）、休眠时段（起夜概率 + 维持期）等机制，在设计上参考并致敬了 **NoriEngine Chat**（[skyzhishui/kira-ai-plugin-noriengine-chat](https://github.com/skyzhishui/kira-ai-plugin-noriengine-chat)）的评分引擎思路——它率先用"存在感抑制 + 时段调度"让 KiraAI 在群聊中也有了心跳包的感受，监听全局消息成为可能，融合版在此基础上把语义判断交还给 LLM，规则只做节流与状态管理。感谢 skyzhishui 的先行探索。

---

## 📝 版本信息

- 兼容 KiraAI：v2.29.6+（插件图标需 v2.30.0+）；**同时兼容 3.0（含 v3.0.0-rc.1 / rc.2）**
- 作者：KiraAI + znq19

<details>
<summary>更新日志</summary>

### v2.9.4

- **通知触发日志**：防骚扰 / 额外信号 / 休眠起夜等通知生成并挂起时打一条 INFO（`[Enhance] 通知已触发并挂起 session=... kind=... trigger=N（不唤醒，随下次真实批次注入）`），让用户知道触发了但不会唤醒 LLM；轮次合并/丢弃等详细日志仍在调试日志里。

### v2.9.3

- **防骚扰 / 休眠通知不再成为额外唤醒**：移除通知合并的短窗口 `publish_notice(is_mentioned=True)` 兜底；所有通知只随已存在的真实 LLM 请求注入 `req.user_prompt`（`persist=False, render_template=False`），不产生 IM 事件、不占批次消息条数、不落库、不出现在 QQ。
- **通知按批次“搭车”**：每条通知绑定触发消息 key（`message_id`，无 id 时用对象身份），仅当当前 flush 批次仍包含触发消息时才注入，否则丢弃；`user_msgs` / `session_msgs` 在阈值触发时收集窗口内消息 key，不再跨很久之后的请求带旧通知。
- **`wake_notice` 批次绑定**：起夜命中只登记 pending wake 与 `wake_notice(trigger=唤醒消息)`，真实批次到达 `on_llm_request` 时才提交 awake 维持期；未搭车则丢弃 pending，不留假 awake。`wake_extend` / `note_reply` 保持静默续窗，无额外续窗通知。
- **会话状态通知**：`bot_speech` 等无触发消息的通知使用 5 分钟短 TTL，仍不唤醒；pending 上限 32/会话、过期清理；注入失败按原对象回队保留触发 key；`ensure_notice` 低位复核保留。
- 版本 2.9.2 → 2.9.3

### v2.9.3

- **适配 KiraAI v3.5.5 `on.im_batch_received`（批次进入会话锁前）**：新增特性探测的早期钩子（旧框架无该钩子时零注册）。空闲批次先预约轮次闸门，避免同会话并发批次绕过合并；轮次进行中若有其它插件在锁外直接 flush/trigger 的批次，在 received 阶段 `stop()` 并把原始消息按序还原回 `SessionBuffer`，等本轮结束统一合并（原型：外部 flush 场景 3 次 LLM 请求 → 2 次）。`dm_watch` 私聊守望与停窗迟到批次也前移到 received 阶段提前拦截，保留原 `on.im_batch_message` 路径作为 3.5.1–3.5.4 回退。
- **修复 Windows 持久化 `PermissionError` 与任务异常刷屏**：`media_access` 原子写增加进程内锁、唯一临时名（pid+线程+时间）与 `os.replace` 重试（WinError 5/32/33 指数退避），`_persist_message` 同时登记 forward id 防并发写同一文件；后台任务 done 回调取走异常并 warning，不再出现 `Task exception was never retrieved`。
- **修复 3.5.5 native 占位符懒加载**：`[Image attached, file_path: ...]` / `[Sticker attached, file_path: ...]` 可正确替换为 `[Image #id: 可读取, file_path: ...]`；同时修复同消息多张惰性图被后续 entry 重复覆盖成同一 ID 的旧问题。
- 版本 2.9.1 → 2.9.2

### v2.9.1

- **修复：开启「顺延调试日志」后，轮次闸门等待日志每秒刷屏**
  - 现象：KiraAI 3.5.1+ 一轮 LLM 较慢时，日志连续出现 `[Debounce] 轮次进行中，等待闸门 session=...`（每秒一条，持续数十秒），只是调试日志刷屏，不影响消息合并本身。
  - 根因：轮次闸门等待循环为了尽快感知批次被其它插件 stop，每 ≤1s 醒来复查一次；旧实现把这条调试日志写在轮询里，每醒一次打一条，新消息唤醒也会再打。
  - 修法：仅在进入等待时打一条（`轮次进行中，消息暂留缓冲等待轮次结束`），轮次结束/闸门释放后只再打一条「合并结束」；不再随 1s 轮询或新消息重复刷屏。轮次闸门逻辑、1s 外部 stop 感知、合并/拆批/超时兜底行为均不变。
- 版本 2.9.0 → 2.9.1

### v2.9.0

- **适配 KiraAI v3.5.1+（PR #540 同会话轮次串行）：队列合并改走消息缓冲层轮次闸门**
  - 背景：3.5.1 起 `DefaultIMWorkflow.handle_batch_event` 用 per-session 锁包住整个批次管线（Prepare→Finalize），后续批次要等上一轮结束才进入 `ON_IM_BATCH_MESSAGE`，旧版“并发批次 stop 进 pending”的队列合并永远不会触发（实测 3 个积压批次从 2 次 LLM 请求退化为 4 次）。
  - 修法：新增 `TurnGate`（自动探测 3.5.1+ 框架；旧框架保持原 queue_merge 路径不变）。轮次未结束时不再 flush 新批次，消息留在 `SessionBuffer`；轮次结束（`ON_FINAL_RESULT` / stop / stall 兜底）后一次性 flush 合并，支持按 `max_merge_messages` / `max_merge_est_tokens` / `media_preprocess_max_batches` 拆批、余量下一轮续推。与 Midflight 工具边界注入协同：消息留在缓冲，Midflight 可直接 drain，不产生额外 LLM 请求。
  - 同时修复：`BufferedMsgShim` 缺 `supported_elements` 导致 3.5.2 flush 抛 AttributeError/消息丢失；批次在钩子链后段被别的插件 stop 时闸门自动感知释放，避免 180s 死等；历史队列合并 tick 异常退出/上限读取/extra 覆盖等健壮性问题。
- **媒体 3.5.2 兼容与健壮性**
  - 3.5.2 的 Sticker 渲染已带 `, file_path:`，修复表情包空占位锚点不匹配（此前 VLM 付费识别但描述永远进不了 prompt）；Image 多图回填不再串图；同消息「图 + 语音」不再因 Image 回填短路漏掉语音；stage3 锚点同步支持 Sticker 路径。
  - 媒体识别阶段等待预取任务加超时上限并在超限时取消由 stage2 接力（避免最坏阻塞数分钟）；预取信号量获取限时 + 下载独立并发上限；`_native_mode()` 传入会话 sid，消除会话级 capability 覆盖分叉；`_record_md5`/`_persist_media` path 型读盘移出事件循环；媒体能力缓存预热 + 缓存命中刷新 count/last_seen；媒体缓存清理覆盖识别器侧索引。
  - 修复 `media_timeout=0` 无下限、`_round_media` 按本批精确清理（不误抹并发新消息）、`_stage1_pending` 不再 256 静默漏登记、`_media_path` 下载限时；**file_path 读取安全**：空占位按路径兜底只允许 data 目录内、常规文件、<=16MB（防任意本地文件读取/特殊设备 DoS）；会话删除清理识别器侧索引。
- **其它修复与优化**
  - Z 版补齐 `@on.message_sent`（`detect_bot_speech` 系列配置此前是死配置）；失败发送不再计入 bot_speech（两版）。
  - S 版私聊主动/定时任务改用跨代 Session 构造（3.5.2 `peer_id` / 旧版 `session_id`），消除弃用告警并兼容旧框架；ON_LOADED 互斥复查（default-chat / Z / anti-harass / NoriEngine Chat / 多样决策自动停用，加载顺序无关）。
  - 自适应合并窗口：剪枝节流 + LRU 淘汰（避免满 2048 后每条消息 O(n log n) 排序）；骚扰屏蔽查询 O(1)；通知合并关闭改为异步等待；`forward_raw` 内联 JSON 大小上限；`max_tool_loop` 动态读取。
- 互操作修正：`ignore` / `wake_extend` / `poke_ignore` 标签改注册为 root（仍兼容 `<msg>` 内使用），模型按 README/提示词输出根级控制标签时也能正常执行；`on_llm_response` 排在 `xml_tag_fixer` 之后，空消息/停止词判定基于修复后的 XML；与 Midflight 1.5.0 的工具边界注入、停止词、幽灵清扫全路径实机联调通过。
- 回归：新增 `tests/test_core_352_compat.py`（Shim/闸门/媒体锚点/缓存/路径安全，26 项）与 `tests/test_turn_gate.py`（缓冲层合并/拆批/旧行为/外部 stop/会话删除清理，5 项）；真实 KiraAI 3.5.2 验证：消息爆发合并 1 次 LLM、慢 LLM 积压 3 条合并为 1 次第二批（共 2 次）、Midflight 工具边界注入零额外请求、S/Z + 63 个市场插件功能矩阵 62/63 完整退出，kira_daily_report 场景本身 LLM=1（沙箱缺 Playwright Node 仅停止阶段超时）。
- 版本 2.8.9 → 2.9.0

### v2.8.9

- **修复：3.x 下主动私聊 / 定时任务构造合成事件时，`IMCapability.get_message_metadata()` 被同步调用**
  - 现象：日志刷 `RuntimeWarning: coroutine 'QQIMCapability.get_message_metadata' was never awaited`（`main.py` 的两处 `KiraMessageEvent(...)` 构造）。
  - 根因：`queue_merge.adapter_supported_elements()` 写成同步函数，却直接 `get_cap(IMCapability).get_message_metadata()`。3.x 全线该方法是 `async def` ⇒ 拿到的是**协程对象**，既没 await（告警 + 对象泄漏），`getattr(meta, "supported_elements")` 也必然取不到值。
  - 影响面：框架自带适配器（QQ/…）有 deprecated 的 `adapter.message_types` 兜底，元素列表仍正确，**只是噪音**；但**没有该属性的适配器**（第三方/自定义）会拿到空列表 → 该轮不注册任何标签（`<text>` 等全部失效）→ 模型输出解析为空 → **主动私聊/定时任务这一轮发不出消息**。
  - 修法：`queue_merge` 拆成两个入口 ——
    - `adapter_supported_elements()`（同步）：**绝不调用协程方法**；同步形态的元数据接口照旧调用，协程形态改读能力对象上的 `_supported_elements`（与元数据同源、构造时即填充），再退 `message_types`；
    - `adapter_supported_elements_async()`（新增）：异步上下文正确 `await` 元数据（`inspect.isawaitable` 兼容同步返回）。
    宿主两处合成事件改用 `await adapter_supported_elements_async(adapter)`。
  - 回归：新增 `tests/test_supported_elements.py`（9 项：同步路径不出告警、同步/协程两种元数据接口、异步 helper、2.x 形态、fallback），`KIRA_CORE` 指向真实核心时覆盖 E1–E3，否则自动 SKIP；2.29.6 / 3.4.2 均通过。
- 版本 2.8.8 → 2.8.9

### v2.8.8

- **修复：媒体工具开启时 chat_env 被提前扁平化，模型收到未渲染的 Jinja 模板**（历史遗留，自媒体提示注入起就存在）。
  - 现象：`filter_access_tools` 往 `name="chat_env"` 的 Prompt 追加 `read_media`/`read_forward` 提示后直接把 `render_template=False`，跳过了渲染。3.x 下模型实际收到「- 当前平台：{{ chat_env['platform'] }}」这类模板源码，当前平台 / 适配器 / 会话标题 / 会话描述全部丢失；`read_forward` 默认开启，因此**默认配置即命中**。2.x 的 Prompt 无此开关（始终 `str.format`），不受影响。
  - 修法：**先渲染再追加**（仅当 `render_template=True` 时才 `p.to_string()` → 剥掉 `end` → 追加提示 → 置 `render_template=False`）。只有真正走过 `to_string()` 的分支才追加过 `end`，才需要剥；2.x 没有该属性（始终 `str.format`），原样保留 `content`，实测与修复前逐字节一致。模板自身渲染失败（缺变量）时退回**修复前行为**（追加提示 + 关渲染），本轮照常发出，不让修复把「能发消息」变成「请求抛错」。与群聊提示词的既有修法同构。
  - 影响面：只改提示文本内容（恢复真实会话信息），不动消息顺序 / 落库 / 工具 schema / 通知注入位置。
  - 回归：新增 `tests/test_chat_env_render_contract.py`（9 项：基线渲染、钩子链后无 `{{` 残留、真实平台 / 会话标题、提示不重复、群规共存、**模板渲染失败时退回旧行为不抛错**），2.29.6 / 3.4.2 均通过。
- 版本 2.8.7 → 2.8.8

### v2.8.7

- **通知注入改道**：合并通知（poke/at/keyword/reply/额外信号/休眠唤醒）不再拼进 `chat_env` 的 Jinja 模板源码，改为 `req.user_prompt.insert(0, Prompt(..., name="enhance_notice", render_template=False, persist=False))`，随最新用户消息送达；落点＝`<system_reminder>` 之后、用户正文之前。
- **为什么**：① `chat_env` 是 `render_template=True`，拼字符串等于把通知当模板源码——3.x 的 StrictUndefined 下，通知里出现 `{{ }}`/`{%`/`{#` 会直接抛错让整次请求失败（实测复现；2.x 用 str.format + try/except，只会去转义不会崩）；② `dynamic_prompt_position=system` 时改 `chat_env` 就是改系统提示词，改到哪断到哪；③ 不再依赖第三方插件对 `chat_env` 的处理顺序（例如媒体提示是否已把它扁平化）。
- **不变**：通知文案、触发阈值、合并、`persist=False` 不落库，全部保持原样（短窗口 publish 兜底已移除）；实测 10 个核心（2.29.6 / 2.34.8 / 3.0.0 / 3.0.1 / 3.1.2 / 3.2.0 / 3.3.0 / 3.4.0 / 3.4.1 / 3.4.2）装配后 system 提示词逐字节不变。
- **新增**：`tests/test_notice_injection_contract.py`（10 项契约断言：Prompt 签名、通知进入最后一条 user 消息、system 不变、不落库、含 `{{ }}` 不抛错），无核心路径时自动 SKIP；宿主新增 `@on.llm_request(priority=-90)` 低位复核，防 KSM/CC 重建 `user_prompt` 后通知丢失。
- 版本 2.8.6 → 2.8.7

### v2.8.6

- **SnowLuma 嵌套卡片兜底**：XML/lightApp 卡片同时尝试 `m_resid`、`m_fileName`、`meta.detail.resid`；兼容 `&quot;`/JSON 转义；`get_forward_msg` 失败时按 `id`/`res_id` 参数回退，仍失败再用父消息 `get_msg` 找 forward 段。普通 XML/JSON 卡片仍原样保留，不误伤。
- **回归**：新增 SnowLuma XML `m_resid` 失败回退 `m_fileName`、LightApp JSON `meta.detail.resid` 两个用例；S/Z 全量套件通过；真实 KiraAI 3.3/3.4 加载 10/10。
- 版本 2.8.5 → 2.8.6

### v2.8.5

- **深层合并转发补全（KiraAI 3.3.0 / 3.4.0 通用）**：现场日志 `read_forward(depth=2)` 返回「还可下钻0层」且嵌套内容消失。根因不在 3.3/3.4 的插件接口，而在框架 QQ 适配器：嵌套 `forward` 段用「内层消息的 message_id」再调 `get_forward_msg`（协议端要求记录 resId，NapCat 明确报「内层消息无法获取」），且完全不看 `forward.data.content` 与 NapCat 的 `{type:"node", data:{...}}` 包裹。2.8.0 起改为「保留原树 + read_forward 下钻」后，框架没建出的嵌套层就不会再被 `_flatten_forwards` 拍平，于是表现为升级后丢嵌套。
- **修法（不修改框架）**：新增 `forward_raw.py`，按协议端原始报文补全插件自己的轻量树。支持 `data.content` 内联节点、`data.id`/`res_id`/`forward_id`、NapCat node 包裹、node 段嵌套、`xml viewMultiMsg` 卡片（`m_resid`/`m_fileName`）；原框架解析结果、媒体 ID、首轮预览全部保留，只补缺失层。
- **安全边界**：单棵树总预算 12s、单次请求 8s、最多 32 次拉取、2000 个节点、深度上限 64；循环引用/超深/拉取失败只返回明确占位，不阻塞消息链路。补全失败保留原树，60 秒后可重试；媒体仍按需 `read_media`，不改变 prompt/工具 schema/缓存前缀。
- **NapCat 兜底**：框架整体丢弃顶层 forward（node 包裹导致 `TypeError`）时，插件会补一条 `[Forward #…｜可用 read_forward(…) 查看]` 预览并生成可读取记录，不再整段消失。
- **完整拉黑（all）独立配置 + 热更新**：`<ignore>all` / `manage_ignore(block_type=all)` 的默认时长、是否允许 bot 自设、最大时长改由独立 `section_ignore` 控制，不再回落到戳一戳配置；`HarassDetector.reload()` + 消息入口/标签/工具调用前读取当前插件配置，WebUI 改完无需重启，已有计数与屏蔽状态保留。
- **按需媒体设置联动修复**：语音按需工具开启时，`voice_recognition_only_on_mention` / `voice_private_need_mention` 跳过的普通语音保留 Record 供 `read_media`；但 `voice_max_duration` 超限的长语音**始终占位 `[长语音 X秒]`**，不自动/按需 STT、不提供 read_media，后台落盘成功时占位附带 `file_path`。native 模式补上 `image_recognition_probability`，超限图片在图片工具开启时保留元素而不是直接换成占位；工具关闭时维持原占位行为。
- **回归**：新增 `tests/test_forward_raw.py`（33 项断言：内联 content、id 嵌套、部分解析续钻、LLOneBot content、NapCat 包裹、顶层 XML 卡片、SnowLuma XML/JSON 卡片回退、node 层、循环、深度、失败保留、嵌套媒体、重启恢复、XML 卡片、引用补全）；`test_media_access` 等全量套件通过；真实 KiraAI 3.3.0 / 3.4.0 加载 10/10，真实适配器端到端 SnowLuma/NapCat/LLOneBot 三种形态均可读到嵌套正文。 新增 `tests/test_ignore_all_config.py`（6 项：all 独立默认/钳制/热更新/单项隔离）；`test_media_tool_pipeline` 增加按需语音/超长语音/native 仅唤醒/概率/超限、长语音占位/路径/不可读共 16 项。
- 版本 2.8.4 → 2.8.5

### v2.8.4

- **定时历史行改为完整官方消息头**：`_fetch_history_from_api` 现在输出 `[时间] [message_id: X] [group_name: G group_id: G user_nickname: N, group_nickname: C, user_id: U] | 正文`（私聊为 `[时间] [message_id: X] [user_nickname: N, user_id: U] | 正文`），与内置 `kira-ai` 的格式化口径一致。群名通过一次 `get_group_info` 补查；失败则省略 `group_name` 字段，由 KSM 用会话标题补，不猜假名。
- **为什么**：KSM 的来源判定要求群名/群号/昵称/user_id 齐全；只有昵称+名片的部分头部会被判为“缺字段”，从而丢掉群名或补不齐 user_id。完整头部让 KSM 只需补 `[session: sid]`，跨会话合并后群名、群号、发言人、QQ 号全部可见。
- **安全**：昵称/群名片压成单行；名字含 `[` / `]` 时把方括号与 `|` 转全角，换行或 `]|` 都不会伪造新行。不修改 system prompt / 工具 schema / 主对话格式化，缓存前缀不变。
- **回归**：`test_history_speaker_format.py` 扩到 7 项（完整头部 / 同名去重 / 私聊 / 空昵称 / 空身份 / 换行注入 / 群名查询失败）；真实框架加载 10/10。
- 版本 2.8.3 → 2.8.4

### v2.8.3

- **3.3.0 群昵称对齐**：JEV 决策上下文（本批消息 / 缓冲回落 / 消息档案）不再只写一个昵称，改为与官方群消息一致的身份字段 `user_nickname: N, group_nickname: C`；群名片与昵称相同时自动去重，私聊不输出群名片。
- **定时任务历史**：`get_group_msg_history` 同时读取 `sender.card`，群历史按同一口径输出昵称 + 群名片；私聊不带群名片，`sender` 非 dict 也不会异常。
- **边界**：消息档案表（`message_history`）没有群名片列，档案路径只能给 `user_nickname`，其余路径正常；不修改任何 system prompt 或工具 schema，主对话的缓存前缀保持不变。
- **回归**：`test_jev_decisions` 增加名片 / 同名 / 私聊 / 无名片 / 换行注入五种断言；新增 `test_history_speaker_format.py`（6 项）并加入 `run_tests.py`；真实框架 3.3.0 加载 10/10。
- 版本 2.8.2 → 2.8.3

### v2.8.2

- **戳一戳归属修正（bot 自己的戳不再算用户互动）**：SnowLuma 私聊 poke notice 的 `user_id` 是**会话对端**（不是发起者），真正发起者在 `sender_id`（NapCat/LLOneBot 私聊与群聊仍是 `user_id`）。旧逻辑把所有 poke 当"真实用户互动"，且发起者取 `message.sender.user_id` ⇒ **bot 主动戳人会被记成"该用户戳了一下"**：存在感 +1、骚扰 poke 计数 +1，攒够阈值还会误发"少戳点"提醒。
- **修法**：新增 `_poke_actor()` 统一解析发起者（非群聊优先 `sender_id`）；发起者 == `self_id` 时整条按系统事件跳过（不记存在感、不参与骚扰/额外信号统计）；`_sender_id()` 对 poke 也返回真实发起者。用户戳 bot / 用户戳用户 / 禁言等 notice / 普通消息行为**完全不变**。
- **回归**：新增 `tests/test_poke_actor.py`（12 项，SnowLuma·NapCat·群聊三种字段形态 + 非 poke notice + 普通消息），并加入 `tests/run_tests.py` 套件；真实框架加载 10/10 通过。
- 版本 2.8.1 → 2.8.2

### v2.8.1

- **媒体 ID 缩短并消除前缀歧义**：新媒体/Forward 默认使用类型前缀 + 8 位 hex；完整哈希与身份索引持久化，前 8 位碰撞时逐两位扩展，绝不覆盖已有条目。旧 12 位 ID 继续可读，重启和重复投递后扩展 ID 不漂移。工具说明要求逐字复制 `#` 后的完整 ID，避免把开头的 `id` 误当标签删除。
- **错误分类与自纠**：`invalid_id`、`not_found`、`source_unavailable`、`batch_limit`、`invalid_cursor` 等状态明确分离，不再把一切查不到都报成“媒体过期”。格式错误和未知 ID 可附当前批次最多 8 个合法候选，仅供模型核对，不自动选择或读取。
- **会话与批量安全**：媒体和 Forward 强制校验会话归属，跨会话统一 `not_found`；媒体去重后每次最多 16 个、Forward 最多 8 个，超限在执行识别前整体拒绝。非法 cursor 不再静默回到第一页。
- **重启恢复修正**：顶层已知路径也写入目录；新增独立 `history_occurrence`，修复 Forward 后顶层媒体的历史序号错位；嵌套 URL/base64/data_url/path 均可真实写入内容哈希缓存。轻量 Forward 树先落盘，再异步补媒体路径。临时目录已有字节仅本地复制到稳定内容缓存，纯按需不触发额外网络下载；目录回写任务去重。
- **生命周期治理**：运行时媒体/Forward 热条目有界，消息改弱引用并校验对象身份，避免 Python `id(message)` 复用串入旧索引；轻量目录按每会话 2048、全局 16384 条及核心历史年龄清理，并使用原子快照与目录 mtime 做启动增量校验，近期与并发读取条目受保护。删除会话只清理其目录，不直接删除可能被其他会话共享的媒体字节；shutdown 最多等待 3 秒完成目录落盘。
- **兼容与缓存**：不改变原生 `media_refs`、预取/自动呈现、并行读取和 `file_path` 语义；不向 system prompt 动态注入 ID，工具 schema 保持稳定。新增截图精确回归、强制碰撞、跨会话、真实三类型恢复、LRU/会话删除/关闭等 43 项专项测试。
- 版本 2.8.0 → 2.8.1

### v2.8.0

- **动态消息合并默认开启**：以 WebUI `max_message_interval`（或插件自定义值）为基准，学习近期同发送者消息间隔；响应优先/均衡/合并优先分别使用 P60/P75/P90。常规目标逐批平滑，上一批 timeout 后同用户迅速补充会触发有过期时间的 near-miss 补偿。
- **默认不越过用户基准**：窗口上限自动为基准 3 倍、单批最长等待自动为基准 4 倍，均可手动覆盖；“允许低于基准值”默认关，开启后可用最低动态窗口（默认基准 50%）限制下调范围。样本、状态均有界，无模型调用、无 I/O、无轮询。
- **统一合并计时**：主 buffer、持续对话/空停守望的消息批、NoticeMerger 和 QueueMerge 的 `max_merge_seconds=0` 自动档跟随当前窗口；180 秒持续有效期、私聊主动/重试、休眠、发送节流及卡死兜底不跟随。动态队列到点只标记 merge-ready，不打断仍在运行的批次。
- **两项记忆参数开放**：学习样本半衰期和 near-miss 补偿有效期均为 480 秒，可在基础设置调整；有效期设 0 可单独关闭补偿，样本权重和临时修正不会永久主导当前窗口。
- **配置热更新**：`-1` 自动基准、fixed 0 模式、通知合并及 `max_buffer_messages` 均按需读取当前 WebUI 值；主 buffer、守望和 QueueMerge 的两个 `-1` 自动条数上限同步更新。调小条数不会裁剪已有消息；在飞计时调大可在原截止点继续等待，调小在下一条消息立即重算（无核心 configChanged 时最迟旧截止点）。
- **缓存与兼容**：不修改 Prompt、消息顺序、模型组或媒体管线；同一输入批次的请求内容保持不变。保留纯前文保险丝、条数满即推、停窗/JEV 和 QueueMerge 既有语义。
- **媒体按需读取**：可选图片/表情与语音工具化；统一 `read_media` 批量接续缓存、预取和当前/历史媒体。VLM 返回真实描述，native 返回 media_refs 真图。私聊/群聊独立自动呈现开关，默认每类 1 个；图片与语音分别计数，@/引用/关键词唤醒直接呈现。
- **Forward 分层读取**：默认开启并保留原树，首轮逐节点显示发送者和 Image/Sticker/Record/Forward 占位；`read_forward` 支持逐层、默认最多4层（可调至64）、depth=-1 整子树和 cursor 分页。目录持久化但不重复保存媒体字节。
- **read_file 正常化**：删除 known-media 空占位拦截与 `guard_read_file_wait`；缓存命中返回真实描述，未命中正常读取/识别。
- **批量并行与路径完整**：`read_forward` 支持多 ID 和记录内媒体并行，多记录独立 cursor；`media_tool_prefetch_enabled` 默认开，关闭后受控 VLM/STT 纯工具触发。占位、预览和工具结果继续携带可用 `file_path`。
- 版本 2.7.6 → 2.8.0

### v2.7.6

- **空停守望改为一次性判定（按用户对齐要求）**：停窗后只判随后形成的**第一批**消息
  （顺延到点 / 满 `max_buffer_messages` 即推）；reply ⇒ 解闩送 LLM，wait/弃权/失败 ⇒
  维持停窗并**立即结束本次守望**，不再冷却后反复判后续批次；等下次真实唤醒或再次停窗
  才重新武装。`jev_watch_cooldown` 保留字段但不再生效（配置页 hint 已注明）。
- **满即推修复**：守望任务在第一次等待前就检查 `max_buffer_messages` 标记，满批立即判，
  不再白等一整个合并窗口。
- **私聊空停守望（新开关 `jev_dm_watch_enabled`，默认关）**：私聊空 msg 停窗后，
  只对**下一批用户消息**交 JEV 判一次：reply ⇒ 正常接话；wait/弃权/失败 ⇒ 本批不送
  LLM、消息留在前文，下一条用户消息照常唤醒。判完即解除；开启后优先于
  `dm_retry_on_empty`，避免“先主动重试、又守望”双触发。默认关 = 旧行为不变。
- **判定输入收口（本批 + 截至本批的上下文）**：删除 3.x「最近 20 条消息档案整体覆盖
  state」逻辑，改为「本批判断对象 + 截至本批之前的有限上下文（默认 10 条，含 bot 自己
  的真实发言）」。上下文用本批最早一条消息的档案 cursor 精确定位，**不含本批、不含判定
  期间新到的消息、不含 notice/未送达/bot 回声**；只用于理解「还有一件事」这类指代，不会让 JEV
  反复判旧批次。2.x/无档案时回落会话缓冲前文。新增 `jev_context_messages` 可调
  （0=只送本批）。
- **aux LLM 判官修复**：`LLMResponse.status=error` 按失败处理；解析改为「最后一个 JSON
  块 + 严格整行 reply/wait」，不再用子串关键词兜底（错误文本/解释文字不再被误判）；
  判定标准与 JEV 共用 `TRIGGER_CRITERIA`，两条后端不漂移。
- **日志可读性**：JEV/aux 的模型组解析、回退链、判定结果全部输出「模型名 (提供商名)」，
  不再打印 `provider:model` 的 uuid；JEV 结果额外带 `via 模型@主机`。
- **其他修复**：JEV 惰性 `httpx.AsyncClient` 在插件终止时关闭（热重载不再泄漏）；
  延迟判定增加竞态守卫（判定期间真唤醒/停窗/消息被 flush ⇒ 放弃本次触发）；
  持续命中的 JEV 触发补齐 `is_mentioned`（停窗后的命中批才能被正确识别/拦截）；
  停窗只拦「纯持续命中」批次；**无 mentioned 的主动概率批次不拦**——主动发言是
  独立通路，也是“别的唤醒”，不能被持续停窗误杀（审查后刻意保留原行为）；
  **禁言感知（新开关 `mute_guard_enabled`，默认关）**：开启后才解析 QQ增强的
  `[System …禁言了你N秒]` / 解除禁言 notice，禁言期间关闭持续窗口/守望/私聊主动，
  且不武装空停守望；没收到通知时用发送失败（`result.ok=False` + “禁言/发言频率/1200”）
  兜底静默 60s，解除通知会提前清除；默认关 = 完全旧行为（含失败发送计 bot_speech）；
  群聊额外提示词改为“先渲染 chat_env，再纯文本追加”，避免用户文本中的 `{}`
  被 Jinja 当模板解析，同时保留原 chat_env 块/顺序/缓存行为。
- **与 Z 版互斥**：检测到 `default-chat（z）` 已加载时自动停用 Z；Z 版检测到
  `sustained-chat` 已启用时也会自动停用自己（S 为完整版，优先级更高），
  避免双重防抖/重复处理。
- 测试：新增/更新守望一次性、满即推、判定输入=本批+上下文、aux 严格解析、可读日志、
  纯持续命中批拦截/主动批放行、禁言 notice/发送失败兜底、私聊空停守望等用例；全量回归通过
  （含真实 KiraAI 3.1.2 加载）。
- 版本 2.7.5 → 2.7.6

### v2.7.5

- **适配 KiraAI 3.1.1 新增的 TypeSafe 决策模型提供商**：框架把决策模型放在 provider 的
  `model_config.decision` 分组，而配置页一个模型字段只能绑定一个 `model_type`（框架限制）⇒
  新增独立的多选「JEV 决策模型组（TypeSafe · 3.1.1+）」，与原有「JEV 模型组（OpenAI 兼容）」
  按「llm 组 → 决策组」合并成同一条有序回退链。两组都留空 = 旧行为逐字节不变。
- **移除旧版手动 JEV 连接配置**：`jev_base_url` / `jev_api_key` / `jev_model_name` 不再出现在设置页；
  旧值一律**忽略**（启动日志会提示），请改用「提供商 + JEV 模型组」。
- **修复图片识别日志显示内部 uuid**：`[MediaRecognize:*] Describing image using …` 在 3.x 打印的是
  `model_id`（uuid），改为优先人类可读的 `model_name`；2.x 无 `model_name` 时回落 `model_id`，旧行为不变。
- 测试：新增决策模型组链路/空值等价/日志模型名用例；既有全套件全绿
- 版本 2.7.4 → 2.7.5

### v2.7.4

- **JEV 判定层对齐官方 jev 插件的优点（借鉴自 xxynet/kira-ai-plugin-jev，设计目的整体不变）**：
  - **人格注入判定**（新开关 `jev_persona_inject`，默认开）：每次判定把当前人格（名字+内容）
    放进判定上下文——「在叫 bot 吗」这类判断更准；关闭=旧行为
  - **3.0 起会话窗口改读消息档案**（`ctx.message_history`），**范围与缓冲完全一致**
    （只判外来消息：bot 自己的发言与 notice 排除），窗口更深；读不到/2.x 回落缓冲渲染（旧行为），
    渲染直接复用 `_render_msgs_for_jev`（输出形态与缓冲逐字一致）
  - 判定指令末尾固定追加注入防护句（会话内容是不可信数据）
  - **httpx 原生异步投递**（两代框架都自带 httpx）：零线程零堵塞；桩环境无 httpx 时
    回退 urllib+线程池（旧路径原样保留）；实例级替换 `_post_sync` 的定制契约不变
  - HTTP 失败日志带可操作提示（401=API Key 无效 / 429=限流 / 529=过载 …）
- 测试：新增 `tests/test_jev_ga_upgrade.py`（19 项：人格开关/档案窗口/回落/注入防护/httpx
  路径与回退链/错误提示）；既有全套件全绿
- 版本 2.7.3 → 2.7.4

### v2.7.3

  - 兼容 KiraAI 3.0 GA 弃用面：`ctx.message_processor.flush_session_messages/handle_im_message` 改走官方新路径（`ctx.flush_session_messages` / `ctx.event_bus.publish`，两代等价）；合成事件构造改双世代字段探测。
  - 测试桩补齐 ctx 级委托（镜像真 PluginContext）；2.x/3.0 GA 全套件通过。

### v2.7.2

- **修复「禁言感知丢失」：被禁言 / 解除禁言通知被入口的「忽略机器人自己的消息」过滤器整条丢弃**（用户日志实证）。
  适配器构造 notice 事件时 `sender.user_id` 取的就是 notice 里的 `user_id`，而「bot 自己被禁言」
  这条通知（`group_ban`，`self_id == user_id`）的 `user_id` **正是 bot 自己** ⇒
  `message.self_id == sender.user_id` 成立 ⇒ 入口第一道过滤器 `event.discard()` 把它丢掉，
  QQ增强 注入的 `[System …禁言了你120秒]` 永远进不了 LLM。线上表现：bot 被禁言 120 秒后
  仍回答用户「我刚才一直正常说话，没收到任何 notification」。
- 修法（**最小改动，只加一个例外**）：`not getattr(event, "is_notice", False)` ——
  **notice 事件不参与「自己的消息」判定**。安全依据：
  ① notice 本就不进存在感/评分/骚扰统计（`chat_enhance._is_system_event()` 对 notice 直接 return），
  放行不会污染统计；② 无内容的通知仍由紧随其后的「空通知事件过滤」丢弃（该设计保持不变）；
  ③ bot 自己**发的**群消息（`is_notice=False`）照旧丢弃，对象区分不变。
- 新增套件 `tests/test_mute_notice_perception.py`（已登记进 `tests/run_tests.py`）：
  真框架 + 真加载器 + 真插件代码，2.x 与 3.0-rc.2 双世代各 11 项断言 ——
  修复前，被禁言 / 解除禁言通知的策略是 `discard`（复现线上）；修复后落点为 `buffer`
  （进会话缓冲 ⇒ LLM 下一批就能看到）；自己消息回声 / 空通知 / 普通用户消息三项行为不变。
- 版本 v2.7.1 → v2.7.2

### v2.7.1

- **修复线上报错：`logger.DEBUG` 不存在 ⇒ `on_im_message` 整条中断**（KiraAI v2.16.1 实测）：
  `chat_enhance.py` 里 `if _delta and logger.DEBUG:` —— `DEBUG` 是标准库 **`logging` 模块**上的常量，
  **logger 实例没有**这个属性 ⇒ `AttributeError`。异常从 `on_im_message` 冒出去 ⇒
  该函数**从这一行整条中断**：它后面的**骚扰检测 / 休眠判定全被跳过**（用户侧静默失效，
  只在日志里留一条 ERROR）。触发条件：用户消息命中**加分词/减分词**（`_delta != 0`）——
  只要配了关键词就会反复出现。
- 改为 `_debug_enabled(logger)`：标准库语义 `isEnabledFor(logging.DEBUG)`；
  这个 logger 没有该 API、或调用抛错 ⇒ **保守返回 False**（判错的最坏后果只是少打一行
  debug 明细，**绝不影响功能**）。
- 新增套件 `tests/test_logger_level_guard.py`（已登记进 `tests/run_tests.py`）：
  AST 静态扫描（源码里不得出现把日志级别当属性用的写法）、`_debug_enabled` 的四种边界
  （真 logger / 桩 logger / 调用抛错 / 陌生对象）、以及**真 `on_im_message` 端到端**
  （命中加分词的消息不得抛异常，且分数确实被补正）。反向验证：把该套件跑在修前代码上
  会复现线上报错（`\'_Logger\' object has no attribute \'DEBUG\'`）。
- 版本 v2.7.0 → v2.7.1

### v2.7.0

- **修复「真实唤醒被空 msg 停窗连坐丢弃」（用户日志实证）**：LLM 处理期间到达的
  @/关键词/引用/戳等真实唤醒消息，在上一批 LLM 返回空消息停窗时会被防抖层误清
  批次状态 → 顺延保险丝永不 flush → 该消息永远滞留缓冲（既不回也不进后续任何一轮）。
  现在停窗/窗口超时清理前会扫描缓冲：**含真实唤醒的在途批次保留照常顺延 flush，
  且本轮不落停窗闩**（停窗只作用于旧轮）；QueueMerge 层批次入口遇真唤醒对称解闩放行。
  纯持续命中批次的撤销/转前文语义逐字不变（有对照测试钉死）。
- **修复「评分降级整链丢弃」（潜伏崩溃）**：评分不足降级提及消息时对两代框架的
  只读 property `event.is_mentioned` 赋值必抛 AttributeError → 整条消息被静默丢弃。
  改写 `event.message.is_mentioned` 后该分支真正生效。
- **新增 JEV 触发决策（可选，默认全关 = 旧行为）**：空停守望（停窗后新消息批交 JEV
  判续窗）+ 主动概率/持续命中/私聊主动的 confirm/boost/confirm_boost；评分否决回补；
  模型走 webui 提供商下拉多选（有序回退链）+ 手动兜底；`aux_llm` 后端可用任意已注册
  小模型当判官。全部后台执行零阻塞，熔断/弃权一律回退机械逻辑。详见「核心亮点 13」。
- **VLM 守卫修复**：`desc_img` 接管完全绕行表情包库文件（`data/sticker/`）——此前内置
  「默认表情包」插件在 webui 手动添加/扫描表情包时的入库描述会被聊天口径拦截（缓存错配 /
  空串永久写入 / 超时缩水）；聊天时媒体识别的守卫语义零变化。包装清单补齐 3.0 的渲染模块
  （`core.workflow.src.im.message_formatter`），3.0 下 F1 渲染恢复缓存短路 + 超时兜底。
- **3.0 rc1 兼容**：`get_effective_capabilities` 异步化 ⇒ 同步读点探测协程即关、切缓存
  通道（每条消息的守卫钩子异步预热，30s TTL；旧世代定型后零成本短路）；
  `fetch_memory/write_memory` 移除 ⇒ 定时任务拉历史与私聊 JEV 判定文本改走双世代助手
  （2.x 同步 to_thread；rc1 `get_session`/`update_session`）。全部按**特征识别**（duck
  typing）实现，无版本号判定，未来 3.x 形态变化自动适配。

### v2.6.0

- **修复「引用 bot 图片 → 回复卡住、要等下一批一起触发」（根因级）**
  - **现象**（用户日志）：用户引用回复 bot 自己发的图片后 bot 长时间不回，该消息
    被压到下一次 @ 才连同后续消息一起进 LLM（实测压了 5 分 16 秒）。
  - **根因**：框架要等**全部 ON_IM_MESSAGE 钩子跑完**才把消息真正放进会话缓冲
    （`core/message_manager.py`），而旧版在 `handle_msg`（钩子链中途）就确立批次并
    启动顺延；stage1 对**引用图**（URL 型）的预处理（下载×2+DB）一旦慢于顺延窗口，
    顺延到点时缓冲还是空的 → 批次被误判为「已被外部消费」清掉 → 唤醒消息沦为
    孤儿前文，永远没人 flush。
  - **修法（Fix 1）**：批次确立与顺延启动/重置统一移到 `@on.message_buffered`
    （框架 buffer.add 后立即派发）——以「消息真正进缓冲」为唯一武装点，竞态根除；
    停窗后迟到的持续命中消息在缓冲层同样不确立批次（与 QueueMerge 同判定）。
  - **修法（Fix 2/3）**：stage1 重活（下载/落盘/md5/缓存查询）**全部移出钩子链**，
    改为后台登记任务（stage2/stage3/预取开跑前等它收尾，语义同 v2.5.18 调用点修复）；
    URL 型媒体全程只下载一次（先落盘再从字节算 md5）。ON_IM_MESSAGE 对任何媒体消息
    不再产生网络/DB/磁盘等待，[message] 日志与进缓冲即时完成，识别与顺延窗口并行。
- **规范对齐**：schema 已废弃的 `type:"enum"`（11 处）全部改为 `string`+`options`
  （配置值不受影响）。注：QueueMerge 的 ON_FINAL_RESULT 兜底推送在 KiraAI **v2.34.4+**
  才真正触发，旧版本自动退回 stall 超时兜底（功能可用、延迟略高），core_version 维持
  `>=2.29.6` 不变。

### v2.5.22

- **修复「AI 已是空 msg 却停不了窗」——判据从「整串」改为「可见输出」**
  - **现象**（用户日志）：bot 已输出空消息，`stop_on_ai_empty` 开着却不停窗，反复重开窗口：
    ```
    [message] LLM -> qq:gm:…: <reasoning>
    …无关消息保持沉默不刷屏，继续空msg。
    </reasoning>
    <msg />
    [plugin] [accel] 一轮结束 … steps=1
    ```
  - **根因**：旧判据 `_is_empty_msg` 用
    `^\s*<msg\s*/>\s*$|^\s*<msg>\s*</msg>\s*$` —— 该正则**本身已正确覆盖两种写法**
    （自闭合 `<msg />` / 空对 `<msg></msg>`，写法覆盖是刻意设计的），但两个 `^…$` 把
    **整串原始输出**框死。而本插件默认提示词要求推理写在同级前面
    （`<reasoning>…</reasoning>`）⇒ 两条分支**同时失配** ⇒ 默认配置下该通路
    **永不触发**（`steps=1` 证明确实走到了停止判定分支，只是判否）。
    真只有空 msg 时本来就能停 —— 是前置的伪 reasoning 标签把判据带偏了。
  - **修复**：`_is_empty_msg` → `is_silent_output`：先用 `visible_output()` 剥掉思考过程，
    再 `ET.fromstring` **结构化**判断「有没有真的发出东西」，不再堆正则
    （对属性/嵌套/多段/空白天然正确，不必为每种写法各加一条正则）。
  - **空 msg 写法覆盖**：原设计两种全部保住，并补齐旧版漏掉的——
    空白子元素 `<msg><text></text></msg>`、多段全空、空 msg + `<ignore>` 等 root 标签、
    空响应 `''`、纯空白、以及**任意写法 + 前置 reasoning**。
  - **口径对齐框架真实产出**：`<text>` 空白**不产出元素**（算空）；
    其它标签（at/reply/poke/img/record/…）空值**也会真的发出一条消息**
    （算非空，保守 —— 绝不误停一个其实发出了 at/poke 的轮次）。
  - **保守边界**：畸形/截断一律判「非静默」（宁可窗口多开一轮，绝不因解析失败误杀窗口，
    且旧行为也是 False ⇒ 畸形输入零回归）。
- **同一口径污染停止词（连带修复）**：停止词判定原本也吃含 reasoning 的整串，
  而默认停止词（不说了 / 不想理 / 晚安 / 再见…）**恰恰最常出现在推理里**
  （模型在解释「他们道晚安了」「这人我不想理」）⇒ 会**误停**。
  现改用同一套 `visible_output()`：只看「说了什么」，不看「想了什么」。
- **接线 bot 发言条数检测（`detect_bot_speech`，防 bot 自己刷屏）**
  - `ChatEnhanceEngine.on_message_sent` 此前**全仓零调用**（方法存在但没注册钩子），
    导致该检测**从未生效**（配置页可见、README 未宣传的未完成残留）。
  - 现注册 `@on.message_sent(priority=LOW)` 转调；**按「条」计数**（设计如此）：
    一次回复里的每个 `<msg>` 分段各算一条（框架对每个 MessageChain 派发一次
    ON_MESSAGE_SENT），窗口内达阈值即通知 bot「你说太多了」。
  - 同时去掉该方法里与 `on_llm_response` **重复**的 `note_bot_reply`：存在感时间线
    按「轮」记更符合语义，按条再记一次会双倍计数（一次回复发 3 段 = 3 条发送事件）。
- **静默轮不再被当成一次「bot 发言」**：`enhance.on_llm_response` 原在 `ai_text` 提取
  **之前**无条件调用，导致 bot 输出空 msg（什么都没发出去）的轮次也被计一次发言
  （存在感扣分 + 休眠维持期次数 +1）。现移到 `ai_text` 之后并传静默标志，
  静默轮直接跳过 —— 静默不是发言。
- **提示词默认值畸形修复**：`dm_proactive_prompt` 的 schema 版含**孤立 `</msg>`**
  （无开头标签）且与代码版**不一致**；它会被 `Text(...)` 当作**用户消息**发给模型，
  既是畸形标签样板又泄漏「这是主动触发」。两处统一为合法写法
  （`直接发送 <msg/> 保持沉默`），并以守护测试锁死一致性。
- **回归测试** `tests/test_empty_stop.py`（T1~T9，49 断言）：日志原文回归、空 msg
  多写法全集、非静默不误停、`visible_output` 剥离口径、停止词不读 reasoning、
  `message_sent` 接线、静默轮不计发言、schema 默认值一致，以及**行为级反向验证**
  （旧判据在这些用例上 8/8 漏判）。
  端到端：同一段日志文本，旧代码窗口保持打开（连续次数 2 不变、`stopped` 未置位），
  新代码 `_stop_sustain_round` 被调用、窗口关闭。
- 版本 v2.5.21 → v2.5.22

### v2.5.21

- **guard 已知媒体收口（read_file 双重付费堵漏）**
  - **现象**（用户日志）：LLM 循占位文本里的 file_path 用 read_file 补读图片 → 框架
    `_describe_image_file` 直接调 desc_img（不看 caption），旧 guard 在插件索引未命中时
    放行原函数 → **框架 VLM 付费识别一次、插件 stage3 又识别一次**（日志里
    `[llm] Describing image using …` 与 `[MediaRecognize:stage3]` 同时出现）。
  - **修复**：插件管线见过的媒体指纹全部登记在案（`_known_md5` cap 4096 /
    `_known_phash` cap 2048，有界 FIFO）——stage1 预填充/语音替换、到达即落盘
    （顺手 dHash）、识别成功后四处登记。guard 拦截 read_file 对**已知媒体**的补读：
    该媒体正在识别时最多短等 `guard_read_file_wait`（默认 8s，0=不等）拿真描述返回，
    等不到返回空占位（识别由插件流水线负责）——**绝不再触发第二次付费 VLM**。
  - **刻意不拦截**：用户配置「不识别」的媒体（_media_skip 分支不登记，保持省 VLM
    意图，read_file 放行原函数）；从未见过的工作区文件照常放行——**read_file 对任意
    文件的可用性不变**。
- **预取占槽饥饿修复**
  - **现象**（用户日志）：60s 超时的在途项长时间占满预取信号量（vlm_prefetch_max_parallel=4），
    新预取「预取启动」到「Describing」排队 69s+ 才开始识别。
  - **修复**：预取独立超时 `vlm_prefetch_timeout`（默认 30s，clamp 到 [5s, media_timeout]，
    新增配置项）——预取是锦上添花的后台优化，给它更短的预算；stage2/stage3 关键路径
    仍吃完整 media_timeout。在途预取任务上限 `vlm_prefetch_max_queue`（默认 16，新增
    配置项）——超限跳过新预取且**不置 _done**，媒体仍由 stage2 正常接力识别，不漏图。
- **回归测试** `tests/test_guard_known_media.py`（T1~T6）：已知 md5/phash 拦截且原函数
  零调用、未知图片放行、在途短等拿真描述、队列上限跳过不置 _done、预取独立超时实际生效。
- 版本 v2.5.20 → v2.5.21（与 z 版 v1.8.12 同步；`media_recognize.py` 两版逐字节一致）

### v2.5.20

- **VLM 泄露收口（多层堵漏）**
  - **PIR/native guard 竞态占位**：官方 VLM 保护网（`guard_captions`）即使检测到 PIR 接管 /
    原生多模态直传，也照占 `caption=""` 再返回 —— PIR「已加载但 handler 未摘除」的竞态窗口里
    若放行留 `None`，框架渲染就会付费识图；`_pir_active()` 同步化（纯内存查注册表），消除旧版
    异步判定的误判窗口。
  - **缓存 last_seen upsert 修复**：`_cache_set` 改为先 `update_image_desc_cache(md5, description=…,
    last_seen=now)`、未命中/失败才 `add` —— 旧实现固定 `add(last_seen=0)`：① `last_seen=0` 次日必被
    框架清理规则删掉；② 主键冲突静默失败，同图重复写永远写不进。
  - **占位污染免疫**：`_PLACEHOLDER_DESCS` 统一收口 "(未识别)/（已过期）/（识别超时）/（下载失败）"，
    `_is_valid_desc` 拒绝进持久缓存，`_cache_get` 读取侧再过滤一遍（框架渲染失败分支写进库的
    占位一律视为未命中）。
  - **框架 desc_img 安全接管**：initialize 时对 `core.message_manager` /
    `core.plugin.builtin_plugins.agent.main` / `core.utils.common_utils` 三处 `desc_img` 引用做
    **幂等包装** —— 先查插件 md5/dHash 描述索引（命中零 VLM），未命中调原函数并套
    `wait_for(media_timeout)`，异常/超时按原契约返回 `""`；terminate 时还原。**纯插件侧改动，
    无需升级框架；包装是幂等的，插件卸载即还原，不改变 read_file 语义。**
- **图片过期免疫**
  - **到达即落盘**：url 型图片/语音在 stage1 即持久化到插件自有目录 `data/plugins_media_cache/`
    并设置本地路径（不改 `file`/`file_type`，native 模式与框架渲染完全不受影响）——URL 过期后
    识别/渲染/read_file 全链仍可用；自有目录不受框架 temp_monitor 60s 保护期误删影响。
  - **URL 失效重取**：下载失败时凭 stage1 登记的 message_id 经适配器 `get_msg` 重取新 URL
    （napcat 会刷新 rkey）重试一次，能力不存在时静默跳过。
- **超时分拆与失败分类**：URL 下载吃独立的 `download_timeout`（默认 15s，新增配置项），
  不再吃光整个 `media_timeout`；VLM 推理仍由外层 `wait_for(media_timeout)` 兜底。
  失败分类返回 "（下载失败）/（识别超时）" 占位，日志来源统一 `[MediaRecognize:prefetch|stage2|stage3]`
  前缀，下载慢与识别慢在日志里可区分。
- **预取并发隔离**：预取走独立信号量 `vlm_prefetch_max_parallel`（默认 4，新增配置项），
  不再占用 stage2/stage3 关键路径的会话级/全局级信号量（防预取风暴挤占兜底识别）。
- **媒体缓存治理**：`media_cache_enabled`（默认开）/ `media_cache_ttl_hours`（默认 24h）/
  `media_cache_max_mb`（默认 512MB，LRU 淘汰最旧）三个新增配置项；后台清理任务懒启动、
  terminate 时取消；在飞/待识别条目引用的文件受保护不删（另有 10 分钟宽限期）。
- **系统/通知消息不计入存在感与骚扰检测**：`system_*` sender（主动回复/定时任务/系统消息）
  与无内容的通知事件不再压低存在感占比、不再误触骚扰通知、休眠期不再被其叫醒；
  poke 戳一戳除外（真实用户互动，骚扰检测需要）。
- **跨会话 ignore 竞态修复**：`<ignore>/<wake_extend>` tag 的会话上下文改为按 sid 精确匹配
  （`_ignore_ctx` dict + `_RESP_SID` contextvar 透传当前响应所属会话 + 60s 过期清理）——
  旧实现单一 `_last_ignore_sid` 标量，多会话并发回复时 A 会话的 `<ignore>` 可能错作用到 B
  （跨会话错拉黑）。
- **性能**：stage1 媒体预填充 gather 并行（原串行 await 下载+查库，k 张图推迟 flush k 倍）；
  stage3 抢救并行化；path 型 md5 / PIL 重编码 / 语音读盘等 IO/CPU 操作全部移出事件循环
  （`asyncio.to_thread`）；定时任务的 `write_memory`（SQLite 同步 IO）同样移出事件循环。
- **队列清场**：in-flight 已被 stop 且无 pending 的悬挂会话由兜底节拍立即清理推送，
  不再白压会话状态多等一跳。
- 裸 `create_task` 全部挂 `_bg_tasks` 强引用（防 GC 提前回收导致预取/清理任务静默中断）。
- **回归测试** `tests/test_media_fixes.py`（19 断言）：T1 占位污染免疫、T2 缓存 upsert
  带活 last_seen（先 update 后 add 调用序）、T3 PIR 竞态窗口 guard 仍占位 `caption=""`。
- 版本 v2.5.19 → v2.5.20（与 z 版 v1.8.11 同步；`media_recognize.py` / `queue_merge.py` /
  `chat_enhance.py` 两版逐字节一致）

### v2.5.19

- **修复：预取作用域写宽 —— "没进批次"的围观图也被预取（白烧 VLM）**
  - **现象**（用户日志）：群里没人 @ 它的图片/表情，到达瞬间就 `预取启动 1 项` +
    `Describing image using …`；那段窗口 bot 一条都没回 —— 这些图**既没进批次、也不会被送进 LLM**，
    识别成本全白付（样本里 4 次预取、1 次还超时 60s，基本 100% 浪费）。
  - **根因**：v2.5.13 起的调用点把"**已进缓冲**"当成了"**会被送进 LLM**"——对**前文阶段**
    （唤醒之前、只作上下文、窗口满会被弹掉）的消息也打了预取标记；该调用点此前被钩子顺序
    竞态打死（预取从未真正跑过），竞态修复后它"活"了 → 作用域问题第一次显形。
  - **修复（两步）**：
    1. **收紧标记**：只有"确定会被送进 LLM"的消息才预取 —— 批次已开启（本条属本批）／唤醒消息／
       本条自己触发主动回复被 `flush()` 推出；**前文阶段不再预取**（真被带上时由 stage2 现场识别）。
    2. **起批预热**：唤醒**起批**那一刻，把缓冲里已有的「前文」交给预取 worker 一起识别 ——
       它们会随本批送进 LLM（唤醒后前文锁定、不再裁剪），而"起批 → 顺延到点"正是等待窗口
       → **既不浪费、也不丢"进批次即识别"的提速**。
  - **判定语义不变**：`_media_skip`（仅唤醒识别／概率未中／超上限）依旧不预取、不识别；
    结果池与在飞任务照旧去重（不会重复烧 VLM）；stage2/stage3 全不动。
  - **日志文案改准确**：`预取启动 N 项（sid，进批次即识别 / 起批预热前文，…）`（原来一律写"消息已进批次"，
    对前文消息是误导）。
  - **回归测试** `tests/test_prefetch_scope.py`（5 场景，用**真实 `handle_msg` + stage1** 驱动）：
    P1 前文图不预取（**在修复前的代码上 FAIL = 反向验证**）、P2 起批预热（本条 + 前文一起识别）、
    P3 批次内非唤醒图仍预取、P4 主动命中被推出时补标记、P5 对照（仅唤醒识别语义不变）。
  - 另：测试桩 `Session` 补 `__str__`（与框架一致返回 sid —— 宿主用 `ctx.get_buffer(str(event.session))`
    取缓冲，缺它会取到错的键）。
- 版本 v2.5.18 → v2.5.19（与 z 版 v1.8.10 同步；`media_recognize.py` 两版逐字节一致）

### v2.5.18

- **提速：去掉兜底节拍的固定 0.5s 等待（改为按截止点睡 + 事件唤醒）**
  - **背景**：QueueMerge 的兜底节拍原来是每 0.5s 盲目醒来做同一件事。它唯一"能被感知"的场景是：
    当前 in-flight 已被别的插件 stop（停止词 / 交棒 / 批次阶段被掐停）后，新到的批次被拦进
    pending，却要等下一拍（≤0.5s）才被推送。（v2.5.16 的停轮检测、v2.5.18 新增的
    `ON_FINAL_RESULT` 兜底已覆盖多数此类情况，这里补的是最后一条边。）
  - **修复**：
    1. 拦截批次进 pending 时，若 in-flight **已被 stop** → **锁外立即走推送决策**
       （0 延迟，实测 <5ms；真正的校验仍在 `_push_pending` 锁内，不会误推）；
    2. `_tick_loop` 不再固定 `sleep(0.5)`：改为 `wait_for(唤醒事件, timeout=_next_watch_delay())` ——
       空闲懒睡 5s；in-flight 已停时 0.05s 复查；其余贴「卡死兜底剩余 / 攒批窗口剩余」的较小值；
       拦截时 `_ensure_task_locked()` 会 set 唤醒事件 → 立刻重算，不会因此晚处理。
       `_tick` 的判断逻辑**一字未动**（只改"什么时候醒来"）。
  - **安全性**：正常收尾路径（step_result / final_result 推送）行为不变；空闲时只是把
    "每 0.5s 一次空转"换成"最多 5s 一次空转"。
  - **回归测试** `tests/test_queue_timing.py`（5 场景）：Q1 立即推送（旧代码上失败=反向验证）、
    Q2 正常轮仍等收尾、Q3 节拍按截止点计算、Q4 有 pending 立即唤醒、Q5 收尾推送不变。
- **修复「真·媒体预处理（预取）」实际未生效 —— 识别一直要等批次被推送**（用户反馈："批次内收到图没有秒启动识别，而是在等开始推批次"）
  - **根因（钩子顺序竞态）**：预取在 `handle_msg`（**先注册**的 im_message 钩子）里 `schedule_prefetch()`，而 `_pir_media` 要等 stage1 `on_media_rec_im`（**后注册**）跑完才写入 —— `create_task` 的预取 worker 会在 stage1 的第一次真正 await（`_cache_get` → 数据库查询；URL 图还要下载）时抢跑，读到**空媒体表**后 `return`（一次性任务，不重试）→ 预取形同虚设，识别只能等批次被推送时的 stage2。被其它插件拦截、stage2 根本不跑的批次（如"随时插话"Midflight 的流入），新图甚至会**永远停在空占位**（只有缓存命中救得回来）。
  - **修复**：`handle_msg` 里只打 `_batch_entered` 标记（消息确定进批次），真正的调度挪到 **stage1 末尾**（媒体登记进 `_pir_media` 之后）。**判定完全不变**：仍只预取 stage1 认定为"待识别"的媒体（`_media_skip` = 仅唤醒识别/概率未中/超限 一律不预取），缓存命中依旧零 VLM——按用户确认，**只改启动时机，不改识别判定**。
  - **效果**：消息一进批次（顺延/防抖窗口、队列排队窗口、上一轮还在跑的空窗）就开始识别，放行时 stage2 直接命中结果池；被拦截流入的消息也能带上描述而不是空占位。
  - **新增 `[MediaRecognize] 预取启动 N 项` 日志**：线上可直接确认"进批次即识别"生效。
  - **回归测试** `tests/test_prefetch_timing.py`（7 场景，含"旧顺序 0 次 VLM"的反向验证）。**在 v2.5.17 上 A/E 失败**（预取 0 次 VLM），本版全过。
- **修复「子代理（SubAgent）跑任务时主聊天的统计/窗口被带偏」**：子代理插件用**携带真实会话 sid 的桩事件**派发 `ON_LLM_RESPONSE`（为了让 file 插件等按会话作用域的管控对子代理与主 AI 一致），本插件会把它当成主 bot 的最终回复——**存在感时间线 +1、扣分**，S 版还会误开/误停持续对话窗口（子代理汇报里出现"再见/拜拜"就直接停窗）。
  - **修复**：`ON_LLM_REQUEST` 登记"框架真实批次"（这个钩子只有框架自己会派发，任何自造桩事件都不会经过），`on_llm_response` 只处理登记过的事件；若桩事件带显式标记（`extra["_subagent_stub"]` / `is_subagent_stub`，子代理插件 v1.1.3 起提供）也直接跳过。真实批次 100% 经过 `ON_LLM_REQUEST` ⇒ **主流程零影响**（判定异常时按"真实批次"放行，宁可照旧工作也不误伤）。
  - **回归测试** `tests/test_foreign_event.py`（G1-G3）：**在 v2.5.17 上 G1/G3 失败**（存在感被污染），本版通过。
- **接入框架 v2.34.4 的 `ON_FINAL_RESULT` 兜底**（KiraAI #308，该钩子此前只定义、从未派发）：QueueMerge 的最后一步发送若在 `AFTER_XML_PARSE` 阶段被 stop，`send_llm_text` 提前 return ⇒ **`ON_STEP_RESULT` 不会派发** ⇒ pending 只能干等 stall（默认约 180s）。现在该钩子一到就补一次推送决策（幂等：in-flight 不匹配 / 无 pending 时无副作用）。`tests/test_foreign_event.py` G4/G5 覆盖。
- 版本 v2.5.17 → v2.5.18（与 z 版 v1.8.9 同步；`queue_merge.py` / `media_recognize.py` 两版逐字节一致）

### v2.5.17
- **紧急修复：官方 VLM 保护网实际未生效（`guard_captions` 漏 `await`）**
  - **问题**：v2.5.16 新增的保护网钩子 `guard_official_vlm` 调用 `guard_captions()` 时**漏了 `await`**——`guard_captions` 是协程，不同步 `await` 就**一行都不会执行**。运行时只留下一条 `RuntimeWarning: coroutine 'ParallelMediaRecognizer.guard_captions' was never awaited`（不抛异常、不影响其它逻辑），所以表现为：**保护网完全失效，官方付费识图照旧发生**，日志里该冒 `[llm] Describing image using …` 还是会冒
  - **修复**：补上 `await`。一个词的改动，但它是保护网能不能跑起来的开关
  - **为什么 v2.5.16 的测试没发现**：原测试是**直接 `await p.guard_captions(...)`**，绕过了真正出问题的钩子 `guard_official_vlm`，所以永远绿。本次新增 `tests/test_guard_await.py` 补上这条缝：
    - **运行时**：通过**真实钩子** `guard_official_vlm` 调用，断言 `caption is None` 的图片/表情真被占成 `""`、已有描述不被动、且**没有 `never awaited` 警告**（bug 时三项全挂）
    - **静态**：AST 扫全部 async 方法名，找出任何"被当同步调用"（未 `await` / 未包装 / 未收集）的点——这类 bug 不会再溜过去
  - 附带逐行核对了 S 版全部 5 处同名方法（`enhance.*` / `merger.shutdown` 等）的调用点，确认**仅此一处**漏 `await`
- 版本 v2.5.16 → v2.5.17

### v2.5.16
- **新增「官方 VLM 保护网」**（`guard_framework_vlm`，默认开）：框架自己那条付费识图链路被彻底堵住
  - **问题**：官方 VLM 全项目只有一个触发条件 —— `ele.caption is None`，而它的**渲染发生在所有批次钩子之前**（`message_manager.handle_im_batch_message` 先渲染批次、后派发 `ON_IM_BATCH_MESSAGE`）。也就是说 QueueMerge 的拦截、Midflight 的拦截、本模块 stage2/stage3 的抢救**全都发生在"钱已经花掉"之后**。只要有一条消息的图片没被预置 caption（第三方插件抢先 `stop()`、钩子顺序异常、stage1 异常……），官方就会付费识图，**事后无法挽回**（日志表现为突然冒出 `[llm] Describing image using …`）
  - **修复**：新增最早执行的钩子（`on.im_message` **SYS_HIGH**，早于所有 HIGH 钩子）`guard_captions()` —— 只做一件事：把链上 `caption is None` 的图片/表情**占成空串**（官方空占位 `[Image ]` / `[Sticker ]`）
  - **只占位，不做别的**：不暂存 `_pir_media`、不预取、不发起任何识别、不改任何消息策略（不 buffer/discard/stop）、不删不换元素；识别仍由 `handle_msg` + stage1 在 HIGH 按「仅唤醒识别/概率/超限」决定，**省 VLM 语义完全不变**；只在 caption **是 None** 时写 `""`，**绝不覆盖已有描述**；PIR 接管图片 / 原生多模态模式下一律不碰（与 stage1 跳过条件一致）；「启用并行媒体识别」关闭时不生效（那种配置下本来就该由框架识图）
  - **兼容性**：框架里 `caption is None` 只用在官方识图那一个判断上；本插件全程用 `(caption or "")`，**空串与 None 完全等价** ⇒ 自己的行为零变化。唯一影响：依赖「`caption is None` = 框架还没识图」这一信号的第三方插件，会看到该字段被提前占位（关掉本开关即可恢复原状）
- **修复「bot 自己发的图/表情被当成识别对象」**：框架的钩子循环**只在 `stop()` 时中断，`discard()` 不中断**（`core/message_manager.py`），所以宿主按"机器人自身消息"`discard()` 之后，stage1 **照样会执行**——把 bot 自己那条消息里的图片/表情设成待识别并登记进本回合暂存索引。而 stage3 判断"这条媒体在不在请求里"用的是**文本锚点**，官方空占位的锚点是**通配**的（`Sticker` 是 `[Sticker ]`，无路径无 id；`Image` 落盘失败是 `[Image ]`）⇒ 只要请求里存在任意一个未识别表情包的空占位，暂存索引里**所有** caption 为空的表情包都会被命中，**包括 bot 自己那张**：白跑一次 VLM，还会把它的描述与 `file_path` 填进**用户那张**的空占位（张冠李戴）
  - **修复**：stage3 抢救新增**准入条件** `_batch_media_ids(event)` —— 只有**元素确实出现在本批次消息链里**（键与 stage1 同源，取 `elem._pir_short_id`）的媒体才允许被抢救；通配文本锚点不再能单独作为"这条在请求里"的证据
- **修复「停窗后持续命中批次被整批掐掉 ⇒ 消息直接丢失」**：`_stop_sustain_round()`（AI 空消息 / AI 停止词 / 用户停止词 / 达上限）之后迟到的「纯持续命中」批次，会在两处被处理 —— ① `on_queue_merge_batch` 里**静默** `event.stop()`（debug 级日志）；② `QueueMerge.drop_sustain_pending()` 丢弃 pending 里的同类批次
  - **问题**：这两处的批次，消息**已经被框架 flush 出会话缓冲**（`flush_session_messages` 会先 `buffer.flush()` 把缓冲弹空）⇒ 只掐不还原就等于**彻底丢消息**：既不会进 LLM、也不在缓冲里，**之后任何一轮都看不到**。`_stop_sustain_round` 注释写的"消息仍在缓冲，上下文不丢"只对**还没 flush** 的批次成立，`_debounce_loop` 的保险丝挡不住"已满即推 / 顺延到点已经 flush"的那些（旧版 `drop_sustain_pending` 的注释其实自己也承认了这一点）
  - **修复**：语义**不变**（仍然不回一轮），但把批次里的消息**原样放回会话缓冲头部**（新增 `restore_messages_to_buffer()`，shim 形状与缓冲内 `KiraMessageEvent` 完全一致）→ 退成「前文」，等下次真实唤醒随批次一起送进 LLM。`drop_sustain_pending()` 同样改为「摘掉批次 + 还原消息」，并**不再取消媒体预取**（这批会进上下文，识别结果依然有用）
  - **举例**：群里 bot 回了空消息 ⇒ 停窗；用户接着说"明天我要请假" ⇒ 旧版这句从上下文里消失（下次有人 @bot 时它完全不知道），现在这句留在前文里，下次唤醒时 bot 看得到
  - 只影响 S 版（Z 版没有持续对话）；`queue_merge.py` 两版保持逐字节一致
- 版本 v2.5.15 → v2.5.16

### v2.5.15
- **修复「第三方插件重建的媒体副本」触发官方 VLM（付费）**：会话合并 / 上下文压缩类插件在 `on_llm_request` 用历史重建请求时，会把被回复消息的媒体**重新下载成另一个临时文件**（`download_10.jpg` → `download_11.jpg`）——此刻链上已无对应元素，空占位只以**文本**形式嵌在 `Reply.content` 里，元素级兜底拿不到元素 → 框架 `if ele.caption is None` 成立 → 官方 VLM 付费调用
- **修复**：新增**文本级兜底** `_fill_empty_official_by_path()`（置于 `if not need: return` 之前）——按空占位里的 `file_path` 取**文件内容 md5** 查描述缓存（与框架 `hash_image()` 的 path 分支同口径），命中**就地替换**文本；md5 不同（重压缩 / 改尺寸）用 **dHash 感知哈希（汉明距离 ≤2）** 兜底；**只做缓存命中补齐、不发起任何新识别**（拿不到元素就拿不到"跳过标记"）
- **效果**：同图换文件名 / 重压缩副本 / 嵌在回复 `content` 内三种形态全部补齐，**0 次新增 VLM**
- 版本 v2.5.14 → v2.5.15

### v2.5.14
- **关键修复**：媒体识别回填被后续插件覆盖
- **根因**：本插件的媒体兜底（stage3）注册在 `Priority.HIGH`（最先执行），而 **KSM 会话合并(-50)** / **CC 上下文压缩(-51)** 等插件会在 `on_llm_request` 里**重建 `req.messages`** —— 我们在它们之前回填，结果被整体覆盖，请求里仍是空占位 `[Image , file_path: p]` / `[Sticker ]`（表现为"看不见图"）。
- **修复**：媒体 stage3 优先级改为 **-60（最后一个执行）**，确保回填落在最终请求文本上；同时保留写回 `elem.caption`，任何后续重渲染也带着描述。
- 版本 v2.5.13 → v2.5.14

### v2.5.13
- **修复空占位「看不见图」+ 真·媒体预处理（预取）**
- **官方怎么做的**：框架 render 里 `if ele.caption is None: desc_img(...)` —— 只要媒体要渲染进 LLM 请求就识别（内置聊天插件从不碰 media）。「跳过识别」是本插件独有的省钱机制。
- **真·预处理（本次新增）**：消息**确定进入批次**（`event.buffer()`）时立刻在后台预取它的媒体 —— 而这段时间正是「上一个批次的 LLM 还在跑 / 本批次在队列里排队」的空窗。放行时 stage2 直接从结果池命中，**本批次关键路径零识别开销**（实测放行后 VLM=0）。被 `discard()` 的消息走不到 buffer ⇒ 不预取、不浪费。私聊同样生效。
  > ⚠ 更正（v2.5.18）：该调度点在 `handle_msg`（先注册的钩子）里，会被 stage1 的钩子顺序竞态打死（worker 抢跑时媒体表还是空的，读到空即退出且不重试）——**本条直到 v2.5.18 才真正生效**，详见 v2.5.18 更新日志。
- **尊重「仅唤醒识别」**：非唤醒消息的媒体（`_media_skip_reason=mention`）、概率未中、超出每消息上限的，**既不预取也不兜底**——空占位是这些开关的既定代价，不是 bug。
- **兜底只救「本该识别却没补上」的**：`on_llm_request` 时仍无描述、且**没有跳过标记**的媒体（stage2 没跑 / md5 键变化 / 批次被第三方插件截断）→ 现场补识别并回填 prompt 与 `caption`。
- **引用链**：唤醒消息里 `Reply.chain` 上的媒体按唤醒处理 → 会识别（「引用那条带图消息 + 叫我」能看图）。
- **顺带修复**：兜底把 `Sticker` 误判为音频走了 STT 分支（应与 stage2 的 `type in ("Image","Sticker")` 一致走 VLM）。
- **不需要任何新配置。**
- 版本 v2.5.12 → v2.5.13

### v2.5.12
- **追加修复（媒体空占位兜底 + 合并批次模型组）**
- **新增「官方空占位」兜底抢救**：此前只能在 LLM 请求前抢救 `[Image #id: ]` 形式的标识符，而图片/表情包实际渲染成官方空占位 `[Image , file_path: p]` / `[Sticker ]`——一旦 stage2 因异常或第三方插件（如批次级拦截插件）**stop 掉批次**而未回填，这类空占位会被原样送进 LLM（表现为"看不见图"），且**没有任何兜底**。现在 stage1 就把待识别索引登记到会话回合表，stage3 在 LLM 请求前反查「caption 仍为空」的媒体并现场补齐。
- **合并批次继承 `model_group`**：此前合并批次未继承原批次的自定义模型组，配置了会话级模型组的批次经队列合并后会**静默改用默认模型**。
- 版本 v2.5.11 → v2.5.12

### v2.5.11
- **新增「评分加减关键词」+ 自己消息过滤修正**
- **评分加减关键词**（存在感节流区新增 4 项配置）：自定义「加分关键词 / 减分关键词」，命中的用户消息直接给累计分加减分，从而影响评分补正的触发。**只统计用户消息，bot 自己的发言一律不计分。**
  - 词与分值都是**标签输入**（输入一个按回车 = 一个标签），按**标签顺序一一对应**：第 1 个分值对第 1 个关键词。
  - 配对规则：只填 1 个分值 → 所有词都用它；分值标签少于词数 → **最后一个分值沿用给后面的词**；多于词数 → **多余的忽略**；留空 → 默认 5。
  - 容错：分值标签里写成 `10,5`／`10 5`／`10、5` 会自动拆成两个分值，不必纠结写法。
  - 大小写不敏感子串匹配；同一个词在一条消息里出现多次**只计一次**；加分词与减分词可同时命中。
  - 结果受「评分上限」与 0 下限约束，与既有累计分同一池子。群聊/私聊**共用同一份**配置。
- **修正机器人自己发言的过滤**：原过滤**只对私聊生效**；群聊里 bot 自己的消息（适配器可能作为普通消息送达，如 NapCat 的 `reportSelfMessage`）会被当成用户消息——存在感占比、累计评分、额外信号、骚扰检测被自身发言污染，且与发送事件重复计数。现在**群聊/私聊一致丢弃**（z 版此前完全没有该过滤，一并补上）。bot 自身发言的正确统计口径是发送事件（`on.message_sent` 的 `bot_speech`），不受影响。
- 版本 v2.5.10 → v2.5.11

### v2.5.10
- **媒体识别修复（“VLM 跑了却看不见图”）**
- **修复识别结果被静默丢弃**（关键）：框架在批次处理时会先**压缩图片**（`compress_image_element` 置 `media.md5 = None`），渲染时又**重新 `hash_image()`**，导致元素 md5 与 stage1 记录的键不再一致。此前 stage2 从 `elem.md5` 反推查找键 → 查不到 → 识别结果被静默丢弃，LLM 只收到空的 `[Image , file_path: ...]`。现在 stage1 会把键钉在元素上（`_pir_short_id`），stage2 优先使用它；md5 / `noid_` 兜底保留兼容。
- **修复会话级能力判定分叉**：框架按「会话级生效能力」（`session_mgr.get_effective_capabilities`，会话覆盖优先于全局）解析 `image_recognition.mode` / `desc_prompt`，而此前本插件只读全局 `bot_config`。一旦某会话单独覆盖过配置就会出现：全局 native + 会话 vlm → 我们跳过、框架自己识图；全局 vlm + 会话 native → 我们照常识图而框架走原生直传、**本次 VLM 完全白跑**。现已严格对齐框架口径（VLM 描述词同样跟随会话级 `desc_prompt`）。
- **识图日志可观测**：VLM 调用此前完全静默，无法与框架自身的识图日志区分。现使用专用日志器 `MediaRecognize`（**紫色**，与框架 `llm` / 并行识图插件 `parallel_vlm` 同款配色），输出与官方同款文案 `Describing image using <model> (<provider>)`。
- 版本 v2.5.9 → v2.5.10

### v2.5.9
- **稳定性与接管完善**
- **自动接管默认聊天插件**：检测到框架内置 `default-chat` 已加载时，自动停用并**迁移其唤醒词**（仅迁移 `waking_words`，本插件已填写唤醒词则不迁移、不覆盖）。避免两者同时启用造成的双重防抖/buffer（顺延延迟翻倍、批次计数错乱）。独立防骚扰插件（`anti-harass`）同样自动停用。
- **修复 VLM 泄露**（评分门控降级）：消息被 `proactive_score_gate_deny` 判定为“不触发”而从唤醒降级为围观时，此前已按唤醒口径保留的待识别图片会被继续送 VLM/STT——消息最终不进入 LLM，识别成本全部白付。现在降级时会同步回补非唤醒口径的媒体标记，识别成本为 0。
- **通知合并任务自清理**：`_flush_later` 结束后主动释放自身引用，避免已完成 Task 对象按会话累积。
- 清理 `_debounce_loop` 中的重复 `break` 死代码。
- 版本 v2.5.7 → v2.5.9

### v2.5.7
- **媒体管线重构（与 **Plus-One 复读插件**完美兼容 + 官方格式对齐）**
- **Image/Sticker 元素不再替换删除**——表情包元素保留 → Plus-One 能正确复读表情包；图片元素保留 → 纯图片消息天然不参与复读。识别结果通过预置官方 `caption` 表达，渲染为官方 `[Image 描述, file_path: ...]` / `[Sticker 描述]`（表情包增强附带 file_path）。
- **仅唤醒识别/媒体预处理完整保留**：非唤醒媒体预置空 caption（官方空占位 `[Image , file_path: ...]` / `[Sticker ]`），零 VLM 调用、LLM 仍知道有媒体；唤醒消息才并行 VLM/STT。
- **自动互斥接管**（默认开）：检测到并行识图插件（PIR）自动禁用，图片识别完全由本插件接管；同样自动停用框架内置 `default-chat`、独立 `anti-harass`，以及 Z 版 `default-chat（z）`（详见 v2.5.9 说明）。
- **原生多模态不截断**：`max_images_per_message` 在 native 模式下自动跳过（图片全直传，框架压缩控制 token），转发/语音策略照旧。
- **native 超限占位**：native 模式超限图片替换为 `[Image attached]` 占位拦直传（省 token，LLM 仍知道有图）；Sticker 永不占位（复读优先）。
- **唤醒消息图片上限**（`max_images_per_message_mentioned`，默认 0 = 不限制）：唤醒消息超限图片同样占位省 token。
- **native 仅唤醒识别生效**：仅唤醒开时非唤醒图片占位拦直传、唤醒图片保留直传（LLM 直接看图）。
- **native 表情包跟随仅唤醒**（`native_sticker_follow_mention`，默认开，受上级仅唤醒开关门控）：非唤醒表情包占位 `[Sticker attached]` 省 token；注意开启后 Plus-One 复读表情包会不正确（复读占位文本），酌情关闭以保复读。
- 群聊提示词默认文案同步迁移为官方占位符格式（仅替换两个字样，安全原子写回）。
- 版本 v2.5.6 → v2.5.7

### v2.5.6
- **-1 永久不再绕过钳制**：设置最大时长限制（max_duration/extra_max_duration>0）后，bot 输入 -1 按最大允许值执行（不再永久）；仅未启用上限时 -1 才真正永久；allow_bot_duration=False 时 -1 也强制默认时长。hint 已同步更新
- **白名单豁免**：`harass_whitelist_users` / `harass_whitelist_sessions` 中的用户/会话不受任何屏蔽影响（消息照常进入 LLM）——原先白名单仅挡检测不挡屏蔽
- **额外信号独立钳制配置**：user_msgs / bot_speech / session_msgs 不再兜落 poke 配置，新增 `extra_max_duration`（默认 300，0=不钳制）/ `extra_allow_bot_duration`（默认开）——bot 自设时长钳到上限，关闭则强制默认时长
- **通知动态教"允许最大值"**：额外信号通知里建议的 duration 动态取 `extra_max_duration`（未启钳制回落 `extra_default_duration`）；不再教 `-1`（永久仅在 hint 中说明，避免绕过钳制）
- **bot_speech 开关**：新增 `bot_speech_block_session`（默认开）——检测到 bot 发言过多时，通知教会话级拉黑标签 `<ignore>all|duration:N</ignore>`（输入 = 拉黑当前会话，所有消息停止进入 LLM，N 秒后自动恢复）；关闭则仅提醒（bot 自觉）
- **hint 补全**：`<ignore>` / `<poke_ignore>` 标签描述补"-1 表示永久"
- 版本 v2.5.5 → v2.5.6

### v2.5.5
- **过滤空通知事件（QQ 戳一戳别人等系统通知）**：框架会把所有 notice（poke 别人 / 运气王 / 头衔 / 荣誉 / 进退群 / 管理员等）以"message_id=None、零内容"的消息事件广播给插件（v2.34 在插件链之后才拦截空链，插件层副作用已先发生）——此前空事件会进入存在感评分（+3）、前文缓冲、主动概率判定（刷"评分补正"日志）、顺延重置（刷"顺延开始"日志），并在顺延到点时清空残留批次状态，导致后续真实消息丢失触发时机（"卡住"）
- 修复后：`is_notice` 且消息链完全为空 → 丢弃（群聊/私聊一致），不进评分/前文/判定/顺延/骚扰统计；**有内容的事件全部保留**——poke bot（框架构造 `[Poke …戳了戳你]` 文本）、bot 被禁言 / 新成员进群（qq-enhance 等插件先增强后 chain 非空）、`[System: …]` 系统提示、图片/语音/贴纸/文本消息
- **兼容性**：过滤只依赖 `event.is_notice` + `message.chain` 两个框架核心字段；`event.discard()` 不设 is_stopped，不中断其他插件处理链；任何"先增强"插件（priority > HIGH）自动兼容（增强后 chain 非空 → 保留）
- 版本 v2.5.2 → v2.5.5

### v2.5.2
- **停窗撤销在途批次**：`_stop_sustain_round`（空消息/停止词/达上限停窗）现在会清理 batch_started/batch_count——仍在顺延等待中的"持续命中批次"不再被 flush（保险丝拦截），消息留在前文缓冲等下次真唤醒/概率命中时随前文一起送出
- **背景**：持续命中 → 空消息停止 → 顺延到点的时序下，已命中的消息会被"补刀"再次送进 LLM（空回复循环的余波）；修复后停止语义彻底——bot 闭口后不再误触发
- **安全性**：只清插件侧批次状态，不碰框架 session buffer——消息不丢（前文保留）、不卡回复（保险丝轻量拦截）、不影响真唤醒/满即推/队列合并（drop_sustain_pending 管 QueueMerge 层，本修复管 _debounce_loop 层，双层互补）
- **验证**：命中→停止→顺延到点 flush=0（被拦）；真唤醒后前文（含被撤销消息）完整带出
- 版本 v2.5.1 → v2.5.2

### v2.5.1
- **修复空消息无限重开循环**：`sustain_retry_on_empty` / `dm_retry_on_empty` 开启时，AI 空消息**不再无条件重开窗口**——改为先检查评分（含 bot 本次回复扣分后），**评分不足阈值 → 停止窗口**，评分达标才重开等评分补上再触发
- **背景**：持续对话概率=1 时，空消息 + 评分不足（1:1 对话下评分恒低）会造成"空消息→重开窗口→下条必命中→又空消息"的无限循环（日志连续次数无限累加）
- **验证**：评分 12 → bot 空回复 -5 → 7≥5 重开 ✓；评分 6 → bot 空回复 -5 → 1<5 停止 ✓
- 窗口超时逻辑复核无影响（群聊 `_end_sustain_window` / 私聊 `_dm_sustain_loop` 正常）
- 版本 v2.5.0 → v2.5.1

### v2.5.0
- **顺延误触发修复**：非唤醒消息只在**批次已开启**（有真唤醒/持续命中）时才重置顺延计时器；无唤醒来历的非唤醒消息只作为前文缓冲，绝不启动顺延/flush
- **flush 保险丝**：`_debounce_loop` flush 前校验批次唤醒来历，无唤醒来历跳过 flush（前文保留等下次真唤醒）
- **评分/概率/k_prob 判定全链路日志**：`[Enhance] 评分补正(...)`（deny 抑制 / boost 补触发 / 清零，info 级）+ 持续判定/积极概率/私聊判定的"概率×k_prob→有效概率、随机值、评分门"（debug 级）
- **poke 屏蔽拦截**：被屏蔽用户的戳一戳事件不进 LLM（poke 单屏蔽只挡戳，不拉黑普通消息）
- **manage_ignore duration 动态提示**：工具参数描述中的默认时长取自当前配置真实值（不写死）
- 版本 v2.4.9 → v2.5.0

### v2.4.9
- **消息缓冲模型重构（前文+批次）**：与原版语义对齐并修复丢消息——
  - `max_unmentioned_messages`：唤醒消息**之前**的非唤醒前文上限（超限弹最老前文，唤醒出现后前文锁定不裁剪）
  - `max_buffer_messages`：**从首个唤醒消息起**（含它）进入 buffer 的消息数，达到即满即推；批次内唤醒/普通消息一视同仁（不重置）
  - 推送内容 = 前文 + 批次全部；未满即推则顺延到点推送
- **修复丢消息**：原版"总 buffer 满即推"只数唤醒前存量、且非唤醒到达先裁剪可能弹掉唤醒——现按"前文上限 + 批次计数"模型，唤醒消息随批次完整送出，不再被裁剪丢弃
- 版本 v2.4.8 → v2.4.9

### v2.4.8
- **修复非唤醒消息不重置顺延**：之前 merge_window_seconds 顺延只被唤醒消息重置，非唤醒消息（receive_unmentioned）到达后计时器不重置——导致顺延形同"首条唤醒消息后固定 N 秒"。现在非唤醒消息也会重置计时器，真正实现"最后一条消息到达后 N 秒无新消息才 flush"
- 版本 v2.4.7 → v2.4.8

### v2.4.7
- **消息合并顺延默认启用**：`merge_window_seconds` 默认 -1（自动取 WebUI 设置值），新装/升级后立刻体现合并顺延特性
- **顺延调试日志**：`section_basic.debug_log_enabled`（默认关），开启后打印顺延开始/重置/结束日志，便于排查合并时机
- **清理死代码**：`queue_merge.py` 中未使用的 `merge_window_seconds` 字段移除（积压队列合并仍由 `max_merge_seconds` 超时控制）
- 版本 v2.4.6 → v2.4.7

### v2.4.6
- **队列合并防抖修复**：`_push_pending` 防抖等待移到锁外（之前 await 在锁内阻塞队列处理 + 防抖重置不生效）
- 版本 v2.4.6 → v2.4.6

### v2.4.6
- **修复：消息合并间隔顺延移到 buffer 层**：之前被错误实现在队列合并层导致 pending 合并前傻等，现移至框架 debounce 层实现真正的防抖重置（新消息到达重置倒计时）
- 版本 v2.4.4 → v2.4.6

### v2.4.4
- **私聊独立存在感节流**：`dm_presence_enabled`（默认开），私聊有独立评分/k_prob 参数（窗口 10 条、目标占比 0.7、阈值 30、加分 2 扣分 3）
- **概率调节独立开关**：`proactive_k_prob_enabled`（默认开）、`sustain_k_prob_enabled`（默认关）、`dm_k_prob_enabled`（默认关）
- **评分补正细化**：`proactive_score_gate_deny/boost`（section_basic，默认开）+ `sustain_score_gate_deny/boost`（默认关）+ `dm_sustain_score_gate_deny/boost`（默认关）+ `mentioned_score_gate_deny/boost`（群聊提及，默认关）+ `mentioned_dm_score_gate_deny/boost`（私聊提及，默认关）
- **提及消息评分**：`mentioned_score_gate_deny/boost`（群聊）和 `mentioned_dm_score_gate_deny/boost`（私聊），默认全关
- 版本 v2.4.2 → v2.4.4

### v2.4.2
- 拉黑语义：屏蔽=该用户/会话所有消息不再进入（含戳一戳/at/关键词/引用/刷屏）；poke 单独屏蔽只挡戳一戳
- 累计评分：用户消息 +1、bot 回复 -5，攒到阈值补触发一次后清零（必补）
- tick 防抖：修复积压批次被单独发布不合并的问题
- XML 合并：at/keyword/reply 通知改用 `<ignore>user:<id>|type:<kind>|duration:N</ignore>`（自 v2.9.0 起；旧 at_ignore/kw_ignore/reply_ignore 未注册标签已不再提示）
**存在感节流（`section_presence`）**
- 统计最近 N 条消息的 bot 发言占比，动态调节触发概率：回少提高、回多降低（k_prob 调节系数，钳制在 `presence_k_min`~`presence_k_max`）
- 评分补正（`score_gate_deny` + `score_gate_boost`）：门槛过滤与补偿触发独立控制，三条通路各自独立（section_presence / section_group_sustain / section_dm_sustain）
- 闲时加分（`idle_bonus_score`）：静默时长高于会话历史平均时加分
- 强制通路超额抑制（`force_suppress`）：bot 发言占比过高时，被唤醒也降级为评分门槛
**骚扰感知化（`section_poke` / `section_at` / `section_keyword` / `section_reply`）**
- 戳一戳 / 连续 at / 连续关键词 / 引用唤醒 频率检测 → System 通知 → bot 用 XML tag 决策屏蔽
- tag：`<poke_ignore>` / `<at_ignore>` / `<kw_ignore>` / `<reply_ignore>`，值 `user|duration:N` / `all|duration:N` / `none`
- 默认屏蔽 180s，bot 可自设时长钳制到 300s；`manage_ignore` 工具可主动管理（block/unblock/list）
**休眠时段（`section_dormant`）**
- `dormant_ranges` 休眠时段 list，默认空 = 全天活跃；起夜概率 `dormant_wake_probability`
- 维持期 `wake_keep_mode`（renew/once）+ `wake_keep_seconds` + `wake_max_rounds` + `wake_max_extensions` 主动续窗限制
**通知合并**
- per-session 挂起队列，`on_llm_request` 统一注入；通知绑定触发消息，仅随包含触发消息的真实批次搭车，不在批次则丢弃（无 publish 兜底）
**queue_merge 升级为 z 版**
- `_qm_self` 自发布标记 + `done_event_id` 双保险，对竞态路径免疫自拦截
- 补回 `drop_sustain_pending`：持续对话停止时丢弃仅由持续命中消息触发的积压批
- 版本 v2.3.4 → v2.4.2

### v2.3.4
**修复热重载后子模块不更新（AttributeError）**
- 框架热重载只重新 import `main.py`，`sys.modules` 中缓存的同目录子模块（`queue_merge` / `media_recognize`）不会更新，导致新版 main.py 调用子模块新增方法（如 `drop_sustain_pending`）时热重载后报 `AttributeError`
- `main.py` 导入子模块前对已缓存模块执行 `importlib.reload`，热重载即可加载子模块最新代码；首次加载无行为变化，reload 失败静默忽略
- 注意：从 ≤v2.3.3 升级本次仍需**完整重启一次**（清掉旧模块缓存），之后热重载即可正常生效
- 版本 v2.3.3 → v2.3.4

### v2.3.3
**修复持续对话停止后被「兜底开窗」复活**
- **根因**：AI 输出空消息 / 命中停止词（或用户停止词、达上限）停窗时窗口与计数被清零，但两点让停止形同虚设：① 停窗前已命中（被标记为唤醒）的积压批次仍留在 QueueMerge pending 中，放行后照常触发一次 LLM 回复；② 该批次的 LLM 请求又触发兜底开窗（连续次数 0），开启全新一轮，连锁产生更多与停止意图相悖的回复
- **修复**：
  1. 新增「本轮已终止」标志：上述停止路径置位，LLM 请求兜底开窗检测到后不再开窗，直到下次真实唤醒（@/唤醒词/引用回复）解除
  2. 持续命中时记录 message_id，用于区分「持续命中触发」与「真实唤醒」；停窗时丢弃 pending 中「仅由持续命中消息触发」的积压批（含真实唤醒消息的批次保留）；停窗后姗姗来迟的纯持续命中批次（debounce 尚未 flush）在批次入口直接拦截
- 覆盖 both / either / llm_processing / after_reply 四种判定时机（after_reply 无兜底开窗问题，但共享积压批清理）；per_message / per_round 同时生效
- 被丢弃批次的消息仍保留在会话缓冲中作为上下文，仅少一次回复，不丢上下文
- 兼容说明：若某适配器消息无 `message_id` 字段，积压批清理自动退化为不生效（不报错、不影响其他逻辑）
- 版本 v2.3.2 → v2.3.3

### v2.3.2
**媒体识别填充 file_path，对齐原版图片路径**
- 并行媒体识别把 Image/Sticker 替换为标识符后，LLM 拿不到本地文件路径，图生图/上传等工具找不到文件。现在 stage1（缓存命中）/ stage2（识别完成）/ stage3（历史兜底）都会对媒体调用 `to_path()` 落盘并转 `data/` 相对路径，填充为 `[Image #id: 描述, file_path: data/temp/xxx.jpg]`，对齐原版 `message_format_to_text` 行为
- 路径获取失败时降级为旧格式（不带 file_path）；`#id` 前缀保留，stage3 兜底正则、队列合并重放 `_done` 跳过逻辑不受影响
- Record 原版也不带路径，行为不变；File/Video 未被替换，仍走框架原逻辑，不动
- native 多模态模式行为不变（原版 native 也是 `[Image attached]` 不带路径）
- 版本 v2.3.1 → v2.3.2

### v2.3.1
**修复媒体识别填充崩溃（bad escape）**
- `_fill_text` / `_fill_chain` 的 `re.sub` 改为 `str.replace`：`re.sub` 的 replacement 是模板字符串，VLM/STT 返回的描述含反斜杠序列（如 Windows 路径 `C:\Users\...` 的 `\U`、`\x`）时抛 `re.PatternError: bad escape`，stage2 整批媒体识别崩溃。占位符是精确字面量，`str.replace` 无转义问题
- 版本 v2.3.0 → v2.3.1

### v2.3.0
**群聊持续对话：作用域控制 + 判定时机可配置**
> ⚠️ **升级提醒**：默认判定时机为 `either`（LLM 处理期间 + 回复后都判，窗口重叠时一轮只判一次），老用户升级后，AI 处理消息期间群友的发言也会触发持续回复（此前只有回复后才判）。如果觉得 bot 变吵，可将 `sustain_judge_timing` 设为 `after_reply` 恢复旧行为。
- **群聊作用域白名单/黑名单**（`sustain_allowed_sessions` / `sustain_denied_sessions`）：白名单非空时仅白名单内群生效；白名单为空时排除黑名单。格式如 `qq:gm:123456`，与私聊黑白名单语义一致
- **判定时机**（`sustain_judge_timing`，默认 `either`）：`both` 两个时机都判定；`either` 窗口重叠时一轮只判一次；`llm_processing` 仅 LLM 处理期间判定（回复后立即关闭兜底窗）；`after_reply` 仅回复后判定。LLM 处理期间兜底开窗覆盖处理中到达的消息——此前这些消息只进缓冲，无新消息触发 flush 时永远不会被处理（AI 会“错过”群聊）。窗口已存在时完全不动（不刷新不关闭），由 AI 最终回复按 timing 策略续期
- **修复长 LLM 处理绕过 max_sustain_replies**：窗口超时清理保留连续计数（count 只在真实唤醒时清零），工具循环超过窗口时长不再导致计数归零
- 作用域检查同时应用于消息判定与 AI 回复开窗，黑白名单外的群完全不受持续对话影响；群被移出作用域时顺带清理残留的窗口/计数状态
- 新增插件图标（`icon.png`，manifest 增加 `icon` 字段，遵循 KiraAI 最新 manifest 图标规范）
> 💡 **注意**：`per_message` 模式 + 高回复概率 + 长工具循环的组合下，LLM 处理期间兜底开窗可能连续命中积压消息（每条命中都会触发一次回复），如不希望这样，建议降低 `sustain_reply_probability` 或改用 `llm_processing` / `after_reply` 时机。
- 版本 v2.2.5 → v2.3.0

### v2.2.5
**兼容 KiraAI v2.31.0 原生多模态（native 模式）**
- 运行时检测 `bot_config.capabilities.image_recognition.mode == "native"`：图片保留在消息链中，由框架原生多模态直传模型（官方图片压缩 + kira_image_ref 持久化引用），本插件只做音频 STT，不再走 VLM 描述
- stage1 / stage2 / stage3 三阶段均跳过图片处理；非唤醒消息图片仍按「非唤醒不识别」策略替换为占位（省 token 设计不变）
- 默认 `vlm_description` 模式行为完全不变
- 版本 v2.2.4 → v2.2.5

### v2.2.4
**最后一步带工具即时收尾 + provider 全挂不误开窗**
- **队列合并不再哑 3 分钟**：agent 在最大步数（`max_tool_loop`）仍返回工具调用时，该步工具执行完即结束、无最终文本收尾。此前 `_final_marked` 只认“无 tool_calls 的文本收尾”，此类批次只能等「批次卡死超时」兜底（默认 LLM 超时 + 工具超时 ≈ 180s）才推送 pending，期间新消息全部被拦截（bot 哑 3 分钟，不丢消息）。现在 `on_llm_response` 通过 `resp.agent_step_index >= max_tool_loop` 识别“最后一步仍带工具”，同样标记收尾，由 tick / ON_STEP_RESULT 立即推送
- **provider 全挂时不再误开持续窗口**：框架在所有模型失败时返回 `[ProviderError] ...` 错误文本（无 tool_calls、直接收尾）。此前持续对话判定会把它当成正常 AI 回复而重新开窗，在 provider 恢复前反复主动触发。现在识别该前缀后静默结束，不开窗
- 兼容性：旧框架响应缺 `agent_step_index` 字段时自动退回原行为（等卡死兜底），不出错
- 版本 v2.2.3 → v2.2.4

### v2.2.3
**队列合并自拦截死锁修复（与 ContextCondensation 等阻塞型插件共存时稳定复现）**
- **根因**：`BatchMergeScheduler._push_pending()` 调用的 `_decide_and_apply_locked()` 会**无条件清空 `_inflight[sid]`**（即使 pending 为空）；而 KiraAI `EventBus.publish()` 只是**异步入队**（`asyncio.Queue.put`，见 `core/event_bus.py`），发布后的合并批次要等事件循环调度才到达 `on_batch_message`。在这个异步窗口内，若同一会话再次触发 `_push_pending`（ON_STEP_RESULT 重复广播、插件 hook 重复注册、tick 竞争等——`core/message_manager.py::send_llm_text()` 在 Agent 每一步都会触发 ON_STEP_RESULT），会把刚发布的合并批次的 inflight 标记清掉，导致该批次到达 `on_batch_message` 时匹配不上 `_inflight`，被误判为外部批次 `event.stop()` 拦截进 pending，会话队列永久死锁
- **日志特征**：`进入最后一步（文本收尾）` 打印两次（同 event_id）；`发布批次 xxx` 后紧跟 `拦截批次 xxx 进 pending（pending=1）`；之后新消息全部 `拦截进 pending` 且数量只增不减
- **修复**：
  1. `_push_pending(sid, done_event_id)` 增加完成批次校验：锁内先确认 `_inflight[sid]` 仍是本次完成的 event_id 才执行推送决策，重复/并发事件直接跳过，不再误清 in-flight 状态
  2. `_build_merged_batch` 为合并批次打 `_qm_self` 自发布标记，`on_batch_message` 识别后无条件放行并恢复 inflight 跟踪——双保险，对一切竞态路径（含 tick、shutdown 重发）免疫自拦截
- 版本 v2.2.2 → v2.2.3

### v2.2.2
**队列稳定性修复 + 媒体并发控制增强**
- **修复热重载丢消息**：插件终止时积压批次（pending）改为按会话合并为**全新批次**重发（新 event_id、干净 stop 状态）。原实现直接重发原事件对象，而框架 `_is_stopped` 一旦置位无法复位，重进管线会被再次拦停，消息永久丢失
- **新增「批次卡死超时」兜底（`section_queue_merge.inflight_stall_timeout`）**：当前批次自最后一次 LLM 响应起超过阈值仍无动静（LLM 挂起 / 异常崩溃导致收尾事件缺失）时，强制推送积压批次，避免会话队列死锁。默认 `0`=自动跟随默认 LLM 模型超时 + 60s 余量；LLM 慢但每轮有响应不会被误判
- **媒体识别并发限流改为三级**（`section_media_recognition`）：批次级（`max_parallel_images` / `max_parallel_audios`，单批突发保护）+ 会话级（`vlm/stt_max_parallel_per_session`）+ 全局级（`vlm/stt_max_parallel_global`），固定获取顺序无死锁
- **媒体「最多识别一次」**：同一消息内的每个图片/语音成功或失败后标记已处理，队列合并重发时不再重复调用 VLM/STT（防限流/429 风暴）
- **并行识图插件兼容增强**：`compat_mode=auto` 改为运行时实时检测并行识图插件加载状态（热重载/启停即时生效）；媒体积压放行判定同时识别本插件与并行识图插件的暂存属性
- 跨会话状态修复：媒体暂存索引按会话分层，多会话并发处理不再串扰
- 版本 v2.2.1 → v2.2.2

### v2.2.1
**STT 兼容修复**
- 适配新版 KiraAI：`ctx.llm_api.speech_to_text` 已废弃，改为 `provider_mgr.get_default_stt()` + `core.utils.common_utils.speech_to_text`，修复语音识别失效问题
- 版本 v2.2.0 → v2.2.1

### v2.2.0
**队列合并 / 积压处理（`section_queue_merge`）—— 更省 token**
- LLM 处理慢、消息爆发时，同一会话的积压批次自动合并为一次推送，上下文只发送一次、LLM 调用次数大幅减少
- 三分支推送决策：软合并（小积压提前合）/ 超时合并（攒批到点必合，默认 0=不攒批）/ 独立推送（都不满足时 1:1）
- 事件配对即时释放（ON_LLM_RESPONSE + ON_STEP_RESULT），无额外等待延迟；工具中间步不误触发
- 阈值防护：单次合并批次数 / 消息条数（-1 自动）/ 估计 token / 媒体批次上限，超限拆批留待下轮
- 开启调试日志（`debug_log_enabled`）可查看每个批次的放行/拦截/合并决策
**并行媒体识别（`section_media_recognition`）—— 回复更快**
- 图片 VLM 与语音 STT 并行预处理（同一 gather 混合并行，图片/语音独立限流），积压批次排队期间媒体即识别完成，推送时零等待
- 三阶段标识符架构：stage1 拍平嵌套转发并替换媒体为标识符（阻止框架串行识别）、stage2 并行识别填充、stage3 历史兜底
- STT 缓存复用框架 `image_desc_cache` 表（音频 md5 去重），重复语音零重复识别
- 兼容并行识图插件（`compat_mode=auto`：装了插件图片归它、本模块只做音频；不装则全权接管）
- VLM 描述词跟随 WebUI 配置（`bot_config.capabilities.image_recognition.desc_prompt`）
- 版本 v2.1.0 → v2.2.0

### v2.1.0
**语音时长限制修复**
- 修复 `voice_max_duration` 对机器人自己的语音消息无效的问题：当用户引用机器人发出的语音时，该语音缺少 `duration` 元数据，导致时长限制被绕过
- 新增 `_get_record_duration`：优先读取元数据 `duration`，缺失时自动从音频原始字节估算时长
- 新增音频时长估算能力：支持 WAV（通过 `wave` 模块解析帧头）和 MP3（通过首个有效帧头码率推算）两种格式
- 新增 `_record_bytes`：统一从 base64 / data_url / 本地路径三种来源提取音频原始字节
- 现在所有语音消息（含机器人自己的语音被引用）都受 `voice_max_duration` 约束，超长语音统一替换为 `[长语音 N秒]`
- 版本 v2.0.3 → v2.1.0

### v2.0.3
**群聊持续对话**
- 修复最大持续回复次数（`max_sustain_replies`）不计数的问题：命中后误调用整状态清理，导致计数被立刻清零
- 命中后改为仅关闭窗口并**保留计数**，AI 回复后再开新窗；达上限后不再开窗
- 真实唤醒（@ / 唤醒词）时重置连续计数，避免上一轮 max 卡死
- 明确 `per_message` / `per_round` 语义：两者命中后均关窗再开新窗；差别仅在未命中时是否继续判断后续消息
**私聊持续对话**
- 修复 `dm_max_sustain_replies` 只增不减、达上限后永久不再开窗的问题
- 用户真实发言时重置主动次数；主动触发成功时正确累加并保留计数
- 系统主动消息不再被误判为用户消息而清掉计数
- 日志补充当前主动次数 / 上限，便于排查
**框架对齐与其它修复**
- 对照官方 `core` 修复工具黑名单过滤：`ToolSet.tools` 为 `BaseTool` 实例，不再按 OpenAI function dict 解析
- `ON_LLM_RESPONSE` 跳过含 `tool_calls` 的中间步，仅在最终文本回复时处理持续窗口
- 修复转发消息开关逻辑：`forward_recognition_only_on_mention=false` 时正确保留全部转发
- 定时任务构造群聊事件时补全 `Group`，避免 `is_group_message()` 误判
- 时间表达式兼容 `1min` / `mins` 等写法；修正 `sustain_tasks` 初始化方式
- 补全被截断的 `_limit_media_count` 方法，修复插件无法加载的语法错误

</details>

---

**让 AI 不再被动，从这开始。**
