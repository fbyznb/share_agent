# 异步聊天链路

`POST /post/chat` 接收 `userId、conversationId、question、postId、version` 表单或查询参数，返回 `text/event-stream`。原 GET 路径仍兼容。当前采用单 JVM 的 `ConcurrentHashMap<requestId, SseEmitter>`；Web 请求与聊天 MQ 消费者必须运行在同一应用实例中。

## 执行顺序

1. 生成 UUID requestId，注册 SSE。会话归属校验使用传入的 userId，尚未引入登录认证。
2. 短事务中锁定会话，读取本轮开始前的历史快照，仅追加本轮用户消息，再向现有 `outbox` 插入 `event_type='ChatTask'` 的记录。`eventId` 由聊天与 SKU 共用的 `common.id.EventIdGenerator` 生成，作为 `outbox.event_id`；`requestId` 仍为 UUID，用于关联 SSE。Outbox JSON 包含两个 ID、原五个参数、旧历史快照和用户消息 ID；任一步失败一起回滚。
3. 返回 SseEmitter，HTTP 响应保持打开。入口不调用模型，也不直接发送 MQ。
4. Canal 只处理 `outbox` 的 INSERT。`event_type='ChatTask'` 时将原始 payload JSON 转发到 `chat_tasks`；其他事件继续以 Outbox 信封发往 `canal_outbox`。RocketMQ 确认 SEND_OK 后才确认 Canal 批次，后续状态或 payload 的 UPDATE 不会重新发布任务。
5. 消费者同步执行 executeChat：建立模型上下文 → 改写问题 → 长期记忆规划及检索 → 一次模型调用生成 semantic_query 与 keywords → 双路召回、融合、重排 → 最终流式回答。规划判断不需要文章检索时跳过 RAG。
6. 回答片段按 requestId 推送。生成完成后，在同一事务中向 `message` 追加助手消息、将助手消息 ID 写入 Outbox payload 的 `assistantMessageId`，并将 `outbox.status` 置为 `2`（回答完成）。完整答案只保存于 `message`；随后发送 get_long_memory，发送成功后推送 done、关闭 SSE。
7. 消费者等待上述步骤结束，显式返回 CONSUME_SUCCESS。异常返回 RECONSUME_LATER，最多重消费 3 次，之后由 RocketMQ 死信机制处理。
8. 长期记忆消费者使用旧历史与本轮原始问题抽取记忆，再对已保存消息维护滚动摘要；不会再次追加本轮 user/assistant。滚动摘要与 `outbox.status=4`（记忆完成）在同一数据库事务中提交，已标记完成的记忆事件会跳过。旧五字段的 `get_long_memory` 载荷仍兼容。

## 数据库与 Canal

聊天链路复用现有 `outbox`、`message`、`chat` 表，不新增表或列，也不执行聊天建表脚本。Outbox 使用现有五列：

| 列 | 聊天事件用途 |
|---|---|
| `event_id` | BIGINT 事件主键，对应任务中的 `eventId` |
| `payload` | ChatTask JSON；回答完成后补入 `assistantMessageId` |
| `status` | 聊天任务及记忆处理状态 |
| `retry_count` | 未完成任务的失败次数 |
| `event_type` | 固定为 `ChatTask` |

仅 `event_type='ChatTask'` 使用以下状态值，不改变 SKU 等其他业务事件的状态含义：

| status | 含义 |
|---|---|
| 0 | 待执行 |
| 1 | 执行中 |
| 2 | 回答完成，助手消息已保存 |
| 3 | 本次执行失败，可由 MQ 重试 |
| 4 | 回答和记忆处理均完成 |

`retry_count` 不是 MQ 的重投计数：它只在尚未完成回答的任务执行失败时递增。回答完成后补发记忆消息失败，不会将状态从 2 或 4 回退，也不会增加该计数。

MySQL 应开启 binlog 并使用 ROW 格式。Canal 服务端的过滤配置与客户端订阅都应包含现有 `outbox`。客户端默认订阅：

```text
share_agent\.outbox
```

如果已有 `CANAL_SUBSCRIPTION` 环境变量，确认其覆盖 `outbox`，它会覆盖默认值。数据库名不是 share_agent 时相应替换。使用已有 Canal destination 与持久订阅位点，不要重置位点跳过已提交任务。

RocketMQ 需要可用的 `chat_tasks`、`get_long_memory` 主题。聊天消费组为 `chat_tasks_consumer_group`，新组从最早可用位点消费；已完成任务通过数据库状态去重。多实例部署前需另外实现 SSE 事件路由。

旧实验版本生成的聊天任务如果缺少 `eventId`，无法自动按新协议消费。升级时需核对旧任务及其已保存消息，迁移为带有效共享 Outbox 事件 ID 的新协议记录，并通过保留的发布链路重投；避免将已经完成的问答当作新任务再次生成。带 `requestId` 但缺少 `eventId` 的旧实验记忆事件也需要迁移。这与仍兼容的、不带任务标识的旧五字段 `get_long_memory` 事件不同。

## SSE 协议

事件的 data 为 JSON：

| event | data | 前端处理 |
|---|---|---|
| meta | `{"requestId":"UUID"}` | 保存本次问答任务 ID |
| delta | `{"content":"回答片段"}` | 追加到当前回答 |
| done | `{"requestId":"UUID"}` | 标记回答完成并结束读取 |
| error | `{"requestId":"UUID","message":"..."}` | 标记本次流失败，后台可能继续重试 |

连接期间定时发送 SSE 注释作为心跳。POST 使用 fetch 读取响应流，解析时应处理跨网络块的事件边界，不能把每个网络块直接当作一个事件。

客户端断开、超时或发送失败会移除本地 emitter，已入库任务继续执行并保存答案。本次未提供事件重放或重新连接端点；重复调用 chat 会创建新任务，不能用重新提交相同问题代替恢复连接。

## 超时与重复消费

- `chat.consumer.concurrency`：任务并发数，默认 4；每批消费 1 条，消费超时 30 分钟。
- `chat.answer-timeout-seconds`：最终回答流等待上限，默认 600 秒；同步模型调用还受模型客户端自身超时约束。
- `chat.sse.timeout-millis`：SSE 请求超时，默认 900000 毫秒。
- `chat.sse.heartbeat-millis`：心跳间隔，默认 15000 毫秒。

同一 JVM 内同一 requestId 不会并发执行；该限制不提供跨实例执行锁。助手消息、payload 中的助手消息关联 ID 与回答完成状态 2 在同一数据库事务提交；状态 2 和 4 都视为回答已完成。如果完成后发送记忆消息失败，MQ 重试从 `message` 读取已保存答案并补发记忆事件，不重新生成答案。若生成中途失败，任务会重新生成，但此前连接已收到 error 并关闭，不会把两次尝试的片段拼接在同一条流中。

长期记忆 SQL 写入与 Elasticsearch 向量写入不具备跨库原子事务；即使使用状态 4 跳过已成功事件，也不能承诺部分失败后的重试只产生一次副作用。重试仍依赖原有匹配和更新逻辑。原始对话持久化已与这部分维护解耦。
