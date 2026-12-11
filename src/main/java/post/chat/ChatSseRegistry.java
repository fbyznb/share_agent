package post.chat;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** 同一 JVM 内的连接注册表。连接关闭不取消已持久化的问答任务。 */
@Component
public class ChatSseRegistry {
    private final ConcurrentHashMap<String, SseEmitter> emitters = new ConcurrentHashMap<>();
    private final long timeoutMillis;

    public ChatSseRegistry(@Value("${chat.sse.timeout-millis:900000}") long timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
    }

    public SseEmitter register(String assistantMessageId) {
        SseEmitter emitter = new SseEmitter(timeoutMillis);
        if (emitters.putIfAbsent(assistantMessageId, emitter) != null) {
            throw new IllegalStateException("SSE assistantMessageId 已注册: " + assistantMessageId);
        }
        emitter.onCompletion(() -> emitters.remove(assistantMessageId, emitter));
        emitter.onError(error -> emitters.remove(assistantMessageId, emitter));
        emitter.onTimeout(() -> {
            emitters.remove(assistantMessageId, emitter);
            emitter.complete();
        });
        // 在任务可被 Canal 消费前排入首个事件；事务失败时不会返回此 emitter。
        send(assistantMessageId, emitter, "meta", Map.of("assistantMessageId", assistantMessageId));
        return emitter;
    }

    public SseEmitter find(String assistantMessageId) {
        return emitters.get(assistantMessageId);
    }

    public boolean send(String assistantMessageId, SseEmitter emitter, String event, Object data) {
        if (emitter == null || emitters.get(assistantMessageId) != emitter) {
            return false;
        }
        try {
            emitter.send(SseEmitter.event().name(event).data(data));
            return true;
        } catch (IOException | IllegalStateException exception) {
            emitters.remove(assistantMessageId, emitter);
            emitter.completeWithError(exception);
            return false;
        }
    }

    public void complete(String assistantMessageId) {
        SseEmitter emitter = emitters.remove(assistantMessageId);
        if (emitter != null) {
            emitter.complete();
        }
    }

    public void fail(String assistantMessageId, Throwable error) {
        SseEmitter emitter = emitters.get(assistantMessageId);
        send(assistantMessageId, emitter, "error", Map.of("assistantMessageId", assistantMessageId,
                "message", "本次执行失败，任务将按后台重试策略处理"));
        complete(assistantMessageId);
    }

    @Scheduled(fixedDelayString = "${chat.sse.heartbeat-millis:15000}")
    public void heartbeat() {
        emitters.forEach((id, emitter) -> {
            try {
                emitter.send(SseEmitter.event().comment("keep-alive"));
            } catch (IOException | IllegalStateException exception) {
                emitters.remove(id, emitter);
                emitter.completeWithError(exception);
            }
        });
    }
}
