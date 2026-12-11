package post.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.RejectedExecutionException;

/**
 * 长期记忆多 memory_key 并行召回的线程池。
 */
@Configuration(proxyBeanMethods = false)
public class MemoryRecallExecutorConfig {

    @Bean("memoryRecallExecutor")
    public ThreadPoolTaskExecutor memoryRecallExecutor(
            @Value("${memory.recall.executor.core-size:4}") int coreSize,
            @Value("${memory.recall.executor.max-size:8}") int maxSize,
            @Value("${memory.recall.executor.queue-capacity:16}") int queueCapacity
    ) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(coreSize);
        executor.setMaxPoolSize(maxSize);
        executor.setQueueCapacity(queueCapacity);
        executor.setKeepAliveSeconds(60);
        executor.setThreadNamePrefix("memory-recall-");
        executor.setRejectedExecutionHandler((task, threadPool) -> {
            if (threadPool.isShutdown()) {
                throw new RejectedExecutionException("memoryRecallExecutor 已关闭");
            }
            task.run();
        });
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(10);
        return executor;
    }
}
