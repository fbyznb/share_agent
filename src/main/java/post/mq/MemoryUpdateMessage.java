package post.mq;

import java.util.List;

import post.model.Message;

/**
 * 一轮完整对话的记忆更新数据。原始消息已由聊天任务保存，事件只维护记忆。
 */
public record MemoryUpdateMessage(
        Long conversationId,
        Integer version,
        String question,
        String answer,
        List<Message> conversationMemory,
        Long assistantMessageId,
        Long userMessageId,
        Long eventId
) {
    public MemoryUpdateMessage {
        conversationMemory = conversationMemory == null ? List.of() : List.copyOf(conversationMemory);
    }
}
