package post.chat;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import post.memory.DatabaseChatMemoryRepository;
import post.model.Message;
import post.mq.ChatTask;

/** 复用现有 outbox；助手消息与对应事件的完成状态在同一事务提交。 */
@Repository
public class ChatTaskRepository {
    // 仅适用于 event_type=ChatTask，不改变其他业务事件的状态含义。
    private static final String EVENT_TYPE = ChatTask.class.getSimpleName();
    private static final int PENDING = 0;
    private static final int RUNNING = 1;
    private static final int COMPLETED = 2;
    private static final int FAILED = 3;
    private static final int MEMORY_PROCESSED = 4;
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final DatabaseChatMemoryRepository messages;

    public ChatTaskRepository(JdbcTemplate jdbc, ObjectMapper objectMapper,
                              DatabaseChatMemoryRepository messages) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.messages = messages;
    }

    /** 调用方必须处于入口事务内；锁住会话以原子取得历史并追加本轮用户消息。 */
    public void lockConversation(Long userId, Long conversationId, Long postId) {
        List<Long> ids = jdbc.query("""
                select id from `chat`
                where id = ? and user_id = ? and post_id = ? for update
                """, (rs, row) -> rs.getLong("id"), conversationId, userId, postId);
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("会话不存在或与用户、文章不匹配");
        }
    }

    public void insert(ChatTask task) {
        if (task.eventId() == null || task.eventId() <= 0) {
            throw new IllegalArgumentException("聊天事件 ID 必须为正数");
        }
        try {
            jdbc.update("""
                    insert into outbox (event_id, payload, status, retry_count, event_type)
                    values (?, ?, ?, 0, ?)
                    """, task.eventId(), objectMapper.writeValueAsString(task), PENDING, EVENT_TYPE);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("聊天任务序列化失败", exception);
        }
    }

    public TaskState find(Long eventId) {
        OutboxState state = load(eventId, false);
        ChatTask task = readTask(state.payload());
        if (!eventId.equals(task.eventId())) {
            throw new IllegalStateException("聊天任务载荷与事件 ID 不一致");
        }
        String answer = null;
        if (isCompleted(state.status())) {
            long assistantMessageId = state.payload().path("assistantMessageId").asLong(0);
            if (assistantMessageId <= 0) {
                throw new IllegalStateException("已完成聊天事件缺少助手消息 ID");
            }
            answer = jdbc.queryForObject("""
                    select content from message where id = ? and conversation_id = ? and role = 'assistant'
                    """, String.class, assistantMessageId, task.conversationId());
        }
        return new TaskState(task, statusName(state.status()), answer, state.retries());
    }

    public void markRunning(Long eventId) {
        int updated = jdbc.update("""
                update outbox set status = ?
                where event_id = ? and event_type = ? and status not in (?, ?)
                """, RUNNING, eventId, EVENT_TYPE, COMPLETED, MEMORY_PROCESSED);
        if (updated != 1) {
            throw new IllegalStateException("聊天任务无法开始执行: " + eventId);
        }
    }

    @Transactional
    public void complete(ChatTask task, String answer) {
        OutboxState state = load(task.eventId(), true);
        ChatTask saved = readTask(state.payload());
        if (!task.eventId().equals(saved.eventId())
                || !task.assistantMessageId().equals(saved.assistantMessageId())) {
            throw new IllegalArgumentException("聊天任务与已保存的事件不匹配");
        }
        if (isCompleted(state.status())) {
            return;
        }
        Long assistantMessageId = messages.append(String.valueOf(saved.conversationId()), List.of(
                new Message(saved.conversationId(), saved.version(), "assistant", answer))).get(0).id();
        // 只记录关联 ID，完整回答仍由现有 message 表保存。
        state.payload().put("assistantMessageId", assistantMessageId);
        jdbc.update("""
                update outbox set status = ?, payload = ? where event_id = ? and event_type = ?
                """, COMPLETED, state.payload().toString(), saved.eventId(), EVENT_TYPE);
    }

    public void markFailed(Long eventId) {
        // 失败详情由消费者记录日志；现有 retry_count 统计未完成任务的失败次数。
        jdbc.update("""
                update outbox set status = ?, retry_count = retry_count + 1
                where event_id = ? and event_type = ? and status not in (?, ?)
                """, FAILED, eventId, EVENT_TYPE, COMPLETED, MEMORY_PROCESSED);
    }

    public boolean isMemoryProcessed(Long eventId) {
        Integer status = jdbc.queryForObject(
                "select status from outbox where event_id = ? and event_type = ?",
                Integer.class, eventId, EVENT_TYPE);
        if (status == null || !isCompleted(status)) {
            throw new IllegalStateException("聊天回答尚未完成，无法更新记忆: " + eventId);
        }
        return status == MEMORY_PROCESSED;
    }

    public void markMemoryProcessed(Long eventId) {
        int updated = jdbc.update("""
                update outbox set status = ? where event_id = ? and event_type = ? and status in (?, ?)
                """, MEMORY_PROCESSED, eventId, EVENT_TYPE, COMPLETED, MEMORY_PROCESSED);
        if (updated != 1) {
            throw new IllegalStateException("无法完成任务记忆更新: " + eventId);
        }
    }

    private OutboxState load(Long eventId, boolean forUpdate) {
        String sql = "select payload, status, retry_count from outbox where event_id = ? and event_type = ?";
        List<OutboxState> rows = jdbc.query(sql + (forUpdate ? " for update" : ""), (rs, row) -> {
            try {
                if (!(objectMapper.readTree(rs.getString("payload")) instanceof ObjectNode payload)) {
                    throw new IllegalStateException("聊天任务载荷必须是 JSON 对象");
                }
                return new OutboxState(payload, rs.getInt("status"), rs.getInt("retry_count"));
            } catch (JsonProcessingException exception) {
                throw new IllegalStateException("聊天任务反序列化失败", exception);
            }
        }, eventId, EVENT_TYPE);
        if (rows.isEmpty()) {
            throw new IllegalArgumentException("聊天事件不存在: " + eventId);
        }
        return rows.get(0);
    }

    private ChatTask readTask(ObjectNode payload) {
        ObjectNode task = payload.deepCopy();
        task.remove("assistantMessageId");
        try {
            return objectMapper.treeToValue(task, ChatTask.class);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("聊天任务反序列化失败", exception);
        }
    }

    private boolean isCompleted(int status) {
        return status == COMPLETED || status == MEMORY_PROCESSED;
    }

    private String statusName(int status) {
        return switch (status) {
            case PENDING -> "PENDING";
            case RUNNING -> "RUNNING";
            case COMPLETED, MEMORY_PROCESSED -> "COMPLETED";
            case FAILED -> "FAILED";
            default -> throw new IllegalStateException("未知聊天事件状态: " + status);
        };
    }

    private record OutboxState(ObjectNode payload, int status, int retries) { }

    public record TaskState(ChatTask task, String status, String answer, int retries) { }
}
