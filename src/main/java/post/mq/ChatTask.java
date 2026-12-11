package post.mq;

import java.util.List;
import post.model.Message;

/** 一次问答任务。历史快照在本轮用户消息写入前取得。 */
public record ChatTask(
        Long assistantMessageId,
        Long userId,
        Long conversationId,
        String question,
        Long postId,
        Integer version,
        List<Message> conversationMemory,
        Long userMessageId,
        Long eventId
) {
    public ChatTask {
        conversationMemory = conversationMemory == null ? List.of() : List.copyOf(conversationMemory);
    }
}
