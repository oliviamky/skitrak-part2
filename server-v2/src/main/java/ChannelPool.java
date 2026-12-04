import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

// Required: pool and reuse channels — do NOT open one per publish.
public class ChannelPool implements AutoCloseable{
    //Global channel pool
    private static final String EXCHANGE_NAME = "skitrak.exchange";
    private static final int POOL_COUNT = Integer.parseInt(System.getenv().getOrDefault("CHANNEL_POOL_SIZE", "64"));
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final int channelCount;
    private final BlockingQueue<Channel> pool;
    private final Connection connection;

    public ChannelPool() throws Exception{
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getProperty("rabbitmq.host", "localhost"));
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);
        factory.setRequestedHeartbeat(30);
        this.channelCount = POOL_COUNT;
        this.pool = new ArrayBlockingQueue<>(channelCount);
        this.connection = factory.newConnection();
        try {
            init();
        } catch (IOException | TimeoutException | RuntimeException e) {
            close();
            throw e;
        }
    }

    /*
        Create one connection, precreate channels
    */
    public void init() throws IOException, TimeoutException {
        try(Channel setupChannel = connection.createChannel()){
            setupChannel.exchangeDeclare(EXCHANGE_NAME, "topic", true);
            DeadLetterQueue.setup(setupChannel);
            for (int i = 1; i <= 10; i++) {
                String routingKey = "resort." + i;
                setupChannel.queueDeclare(routingKey, true, false, false, null);
                setupChannel.queueBind(routingKey, EXCHANGE_NAME, routingKey);
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        for(int i = 0; i < channelCount; i++){
            pool.add(createChannel());
        }
    }

    public Channel borrowChannel() throws InterruptedException, IOException {
        if (closed.get()) {
            throw new IOException("RabbitMQ ChannelPool is closed");
        }
        Channel channel = pool.poll(5, TimeUnit.SECONDS);
        if (closed.get()) {
            abortQuietly(channel);
            throw new IOException("RabbitMQ ChannelPool is closed");
        }
        if (channel == null) {
            throw new IOException("Timed out waiting for RabbitMQ channel");
        }
        if (channel.isOpen()) {
            return channel;
        }
        Channel replacement;
        try {
            replacement = createChannel();
        } catch (IOException | RuntimeException e) {
            abortQuietly(channel);
            throw new IOException("Failed to recreate RabbitMQ channel", e);
        }
        if (closed.get()) {
            abortQuietly(replacement);
            abortQuietly(channel);
            throw new IOException("RabbitMQ ChannelPool closed during replacement");
        }
        abortQuietly(channel);
        return replacement;
    }

    public void returnChannel(Channel channel) throws IOException {
        if (channel == null) {
            return;
        }
        if (closed.get()) {
            abortQuietly(channel);
            return;
        }
        if (!pool.offer(channel)) {
            abortQuietly(channel);
            throw new IOException("RabbitMQ channel pool is full");
        }
        if (closed.get() && pool.remove(channel)) {
            abortQuietly(channel);
        }
    }

    private Channel createChannel() throws IOException {
        Channel channel = connection.createChannel();
        if (channel == null) {
            throw new IOException("Failed to create RabbitMQ channel");
        }
        try {
            channel.confirmSelect();
            return channel;
        } catch (IOException | RuntimeException e) {
            try {
                channel.abort();
            } catch (IOException ignored) {
            }
            throw e;
        }
    }

    private void abortQuietly(Channel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.abort();
        } catch (IOException | RuntimeException e) {
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        Channel channel;
        while ((channel = pool.poll()) != null) {
            abortQuietly(channel);
        }
        connection.abort();
    }

}