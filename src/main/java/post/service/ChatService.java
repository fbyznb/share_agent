package post.service;


import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import post.mq.ChatTask;

public interface ChatService {
    Long createConversation(Long userId, Long postId);
    SseEmitter chat(Long userId, Long conversationId, String question, Long postId, Integer version);
    void executeChat(ChatTask task);
    void saveVectorStore(String content,Integer version,long postId);
}
