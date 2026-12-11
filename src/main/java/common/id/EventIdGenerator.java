package common.id;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 所有写入共享 Outbox 的业务在同一 JVM 内共用雪花序列。 */
@Component
public class EventIdGenerator {
    private static final long SNOWFLAKE_EPOCH = 1735689600000L;
    private static final long SEQUENCE_MASK = 0xFFFL;
    private static final int WORKER_ID_SHIFT = 12;
    private static final int TIMESTAMP_SHIFT = 22;

    private final long workerId;
    private long lastTimestamp = -1L;
    private long sequence;

    public EventIdGenerator(@Value("${sku.id.worker-id:0}") long workerId) {
        if (workerId < 0 || workerId > 1023) {
            throw new IllegalArgumentException("SKU worker id must be between 0 and 1023");
        }
        this.workerId = workerId;
    }

    public synchronized long nextId() {
        long timestamp = System.currentTimeMillis();
        if (timestamp < lastTimestamp) {
            throw new IllegalStateException("System clock moved backwards");
        }

        if (timestamp == lastTimestamp) {
            sequence = (sequence + 1) & SEQUENCE_MASK;
            if (sequence == 0) {
                timestamp = waitUntilNextMillis(lastTimestamp);
            }
        } else {
            sequence = 0;
        }

        lastTimestamp = timestamp;
        return ((timestamp - SNOWFLAKE_EPOCH) << TIMESTAMP_SHIFT)
                | (workerId << WORKER_ID_SHIFT)
                | sequence;
    }

    private long waitUntilNextMillis(long timestamp) {
        long current;
        do {
            current = System.currentTimeMillis();
        } while (current <= timestamp);
        return current;
    }
}
