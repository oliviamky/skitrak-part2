import com.rabbitmq.client.Channel;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

public class BatchAckState {

    private final Channel channel;
    private int pendingCount = 0;
    private long lastDeliveryTag = 0;
    private volatile boolean individualOnly = false;
//    private final int batchAckSize = Integer.parseInt(System.getenv().getOrDefault("BATCH_ACK_SIZE", "1"));

    BatchAckState(Channel channel) {
        this.channel = channel;
    }

    synchronized void ack(long deliveryTag, AtomicLong ackCalls, AtomicLong consumedTotal, int batchAckSize) throws IOException {
        if (batchAckSize == 1 || individualOnly) {
            pendingCount = 0;
            sendAck(deliveryTag, 1, false,consumedTotal,ackCalls);
            return;
        }

        pendingCount++;
        lastDeliveryTag = deliveryTag;

        if (pendingCount >= batchAckSize) {
            flush(ackCalls,consumedTotal);
        }
    }

    synchronized void flush(AtomicLong ackCalls, AtomicLong consumedTotal) throws IOException {
        if (individualOnly) {
            pendingCount = 0;
            return;
        }

        if (pendingCount > 0) {
            sendAck(lastDeliveryTag, pendingCount, true,consumedTotal,ackCalls);
            pendingCount = 0;
        }
    }

    synchronized void nack(long deliveryTag, AtomicLong consumedTotal, AtomicLong ackCalls) throws IOException {
        flush(ackCalls,consumedTotal);

        try {
            channel.basicNack(deliveryTag, false, false);
        } catch (IOException | RuntimeException e) {
            individualOnly = true;
            throw e;
        }
    }

    private void sendAck(long tag, int count, boolean multiple, AtomicLong consumedTotal, AtomicLong ackCalls)
            throws IOException {
        try {
            channel.basicAck(tag, multiple);
            consumedTotal.addAndGet(count);
            ackCalls.incrementAndGet();
        } catch (IOException | RuntimeException e) {
            individualOnly = true;
            throw e;
        }
    }

    public void disableBatching() {
        individualOnly = true;
    }

    public boolean isIndividualOnly() {
        return individualOnly;
    }
}