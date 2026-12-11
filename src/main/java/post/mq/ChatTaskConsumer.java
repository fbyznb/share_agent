package post.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQPushConsumerLifecycleListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import post.service.ChatService;

import java.util.List;

/** 同一 JVM 中执行问答任务；执行和持久化完成后才确认 MQ 消息。 */
@Component
@RocketMQMessageListener(
        topic = "chat_tasks",
        consumerGroup = "chat_tasks_consumer_group",
        consumeMode = ConsumeMode.CONCURRENTLY,
        messageModel = MessageModel.CLUSTERING,
        consumeThreadNumber = 4,
        consumeThreadMax = 4,
        consumeTimeout = 30,
        maxReconsumeTimes = 3
)
public class ChatTaskConsumer implements RocketMQListener<ChatTask>,
        RocketMQPushConsumerLifecycleListener, MessageListenerConcurrently {

    private static final Logger LOGGER = LoggerFactory.getLogger(ChatTaskConsumer.class);

    private final ChatService chatService;
    private final ObjectMapper objectMapper;
    private final int concurrency;

    public ChatTaskConsumer(
            ChatService chatService,
            ObjectMapper objectMapper,
            @Value("${chat.consumer.concurrency:4}") int concurrency
    ) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("chat.consumer.concurrency must be positive");
        }
        this.chatService = chatService;
        this.objectMapper = objectMapper;
        this.concurrency = concurrency;
    }

    @Override
    public void onMessage(ChatTask task) {
        chatService.executeChat(task);
    }

    @Override
    public void prepareStart(DefaultMQPushConsumer consumer) {
        consumer.setConsumeMessageBatchMaxSize(1);
        consumer.setConsumeThreadMin(concurrency);
        consumer.setConsumeThreadMax(concurrency);
        // 新消费组也处理已经投递的任务，不能跳过启动前的 Outbox 消息。
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.registerMessageListener(this);
    }

    @Override
    public ConsumeConcurrentlyStatus consumeMessage(
            List<MessageExt> messages,
            ConsumeConcurrentlyContext context
    ) {
        if (messages == null || messages.isEmpty()) {
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        }

        try {
            for (MessageExt message : messages) {
                ChatTask task = objectMapper.readValue(message.getBody(), ChatTask.class);
                if (task == null) {
                    throw new IllegalArgumentException("Chat task payload is null");
                }
                // 必须等待完整回答和持久化，不能 subscribe() 后立即返回成功。
                onMessage(task);
            }
            // PushConsumer 的显式 ACK 是监听器返回值，不是异步 acknowledge()。
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        } catch (Exception ex) {
            MessageExt first = messages.get(0);
            LOGGER.warn("Chat task failed; retry later: msgId={}, reconsumeTimes={}",
                    first.getMsgId(), first.getReconsumeTimes(), ex);
            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
        }
    }
}
