import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.rabbitmq.client.*;
import model.QueueMessage;
import model.SkierNode;
import util.ConsumerLag;
import util.TimeMetric;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

public class ConsumerPool implements AutoCloseable {

    private static final Logger logger = Logger.getLogger(ConsumerPool.class.getName());
    private static final int MAX_RETRIES = 3;
    private static final int RESORT_COUNT = 10;
    private static final int MIN_THREADS = 10;
    private static final int BROADCAST_CHANNEL_COUNT = 5;
    private static final boolean DYNAMIC_SCALING = Boolean.parseBoolean(System.getenv().getOrDefault("DYNAMIC_SCALING", "true"));
    private static final int THREAD_COUNT = Integer.parseInt(System.getenv().getOrDefault("CONSUMER_THREADS", "10"));
    private final int maxThreads;
    private final ThreadPoolExecutor consumerPool;

    private final List<Channel> channels = new ArrayList<>();
    private Channel monitorChannel;
    private Connection connection;
    private AutoScale autoScale;
    private AsyncLeaderboardBroadcast leaderboardPublisher;

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong receivedTotal = new AtomicLong(0);
    private final AtomicLong consumedTotal = new AtomicLong(0);
    private final AtomicLong recoveryStarted = new AtomicLong();
    private final AtomicLong recoveryCompleted = new AtomicLong();
    private final LongAdder workerBusyNanos = new LongAdder();
    private final int prefetchCount = Integer.parseInt(System.getenv().getOrDefault("PREFETCH_COUNT", "50"));
    private final int batchAckSize = Integer.parseInt(System.getenv().getOrDefault("BATCH_ACK_SIZE", "1"));
    private final AtomicLong ackCalls = new AtomicLong(0);
    private final List<BatchAckState> ackStates = new ArrayList<>();
    private final ScheduledExecutorService ackScheduler = Executors.newSingleThreadScheduledExecutor();

    private static final long ACK_FLUSH_MS = 50;
    private static final long SHUTDOWN_TIMEOUT_MS = 30_000;

    private final List<String> consumerTags = new ArrayList<>();
    private final List<CountDownLatch> cancelCompleted = new ArrayList<>();
    private final TimeMetric jsonSerialization = new TimeMetric();

    private static final Gson gson = new Gson();
    private final Aggregator aggregator;
    private final ConsumerLag consumerLag = new ConsumerLag();
    private boolean startAttempted = false;

    public ConsumerPool(int maxThreads) {
        if (maxThreads < MIN_THREADS) {
            throw new IllegalArgumentException("maxThreads must be >= 5");
        }
        if (prefetchCount < 1 || prefetchCount > 65535) {
            throw new IllegalArgumentException("Invalid prefetch count");
        }
        if (batchAckSize < 1 || batchAckSize > prefetchCount) {
            throw new IllegalArgumentException("Invalid batch ACK size");
        }
        aggregator = new Aggregator();
        this.maxThreads = maxThreads;
        AtomicInteger threadId = new AtomicInteger(0);
        int initialThreads = DYNAMIC_SCALING ? MIN_THREADS : maxThreads;
        consumerPool = new ThreadPoolExecutor(initialThreads, maxThreads,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), task -> new Thread(task,
                "consumer-" + threadId.incrementAndGet())){
            private final ThreadLocal<Long> taskStart = new ThreadLocal<>();
            @Override
            protected void beforeExecute(Thread thread, Runnable task) {
                super.beforeExecute(thread, task);
                taskStart.set(System.nanoTime());
            }

            @Override
            protected void afterExecute(Runnable task, Throwable error) {
                try {
                    Long start = taskStart.get();
                    if (start != null) {
                        workerBusyNanos.add(System.nanoTime() - start);
                    }
                } finally {
                    taskStart.remove();
                    super.afterExecute(task, error);
                }
            }
        };
    }

    public void start(ConnectionFactory factory) throws IOException, TimeoutException {
        boolean initStarted = false;
        try{
            synchronized (this){
                if (started.get()) {
                    throw new IllegalStateException("ConsumerPool already started");
                }
                if (closed.get()) {
                    throw new IllegalStateException("ConsumerPool already closed");
                }
                if(startAttempted){
                    throw new IllegalStateException("ConsumerPool already started");
                }
                startAttempted = true;
                initStarted = true;
                factory.setAutomaticRecoveryEnabled(true);
                factory.setTopologyRecoveryEnabled(true);
                if (!DYNAMIC_SCALING) {
                    consumerPool.prestartAllCoreThreads();
                }
                this.connection = factory.newConnection(consumerPool);
                if (connection instanceof Recoverable) {
                    Recoverable recoverable = (Recoverable) connection;
                    recoverable.addRecoveryListener(new RecoveryListener() {
                        @Override
                        public void handleRecoveryStarted(Recoverable r) {
                            long count = recoveryStarted.incrementAndGet();
                            logger.info("CONSUMER_RECOVERY_STARTED count=" + count);
                        }
                        @Override
                        public void handleRecovery(Recoverable r) {
                            long count = recoveryCompleted.incrementAndGet();
                            logger.info("CONSUMER_RECOVERY_COMPLETED count=" + count);
                        }
                    });
                }
                leaderboardPublisher = new AsyncLeaderboardBroadcast(BROADCAST_CHANNEL_COUNT);
                for (int i = 0; i < RESORT_COUNT; i++) {
                    Channel channel = connection.createChannel();
                    channel.basicQos(prefetchCount);
                    channels.add(channel);
                }
                for (int resortId = 1; resortId <= RESORT_COUNT; resortId++) {
                    Channel channel = channels.get(resortId - 1);
                    String queueName = "resort." + resortId;
                    channel.queueDeclarePassive(queueName);
                    int finalResortId = resortId;
                    BatchAckState ackState = new BatchAckState(channel);
                    ackStates.add(ackState);

                    channel.addShutdownListener(signal -> {
                        if (!signal.isInitiatedByApplication()) {
                            ackState.disableBatching();
                        }
                    });
                    DeliverCallback callback = (consumerTag, delivery) -> {
                        receivedTotal.incrementAndGet();
                        long receivedAtMs = System.currentTimeMillis();
                        long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                        QueueMessage swipe;
                        try {
                            long start = System.nanoTime();
                            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
                            swipe = gson.fromJson(json, QueueMessage.class);
                            jsonSerialization.record(start, System.nanoTime());
                            validate(swipe, queueName, finalResortId);
                            try {
                                long publishedAtMs = Instant.parse(swipe.getTimestamp()).toEpochMilli();
                                consumerLag.record(receivedAtMs - publishedAtMs);
                            } catch (DateTimeParseException e) {
                                consumerLag.record(-1);
                                logger.log(Level.WARNING, "Invalid event timestamp", e);
                            }
                        } catch (JsonParseException | IllegalArgumentException | IllegalStateException e) {
                            logger.log(Level.WARNING, "Invalid message; rejecting: " + queueName, e);
                            try {
//                                channel.basicNack(deliveryTag, false, false);
                                ackState.nack(deliveryTag, consumedTotal, ackCalls);
                            } catch (IOException | RuntimeException nackError) {
                                logger.log(Level.SEVERE, "NACK failed", nackError);
                            }
                            return;
                        }
                        boolean processed = retryThreeTimes(swipe, queueName);

                        try {
                            if (processed) {
                                ackState.ack(deliveryTag, ackCalls,
                                        consumedTotal, batchAckSize);
                            } else {
                                ackState.nack(deliveryTag, consumedTotal, ackCalls);
                            }
                        } catch (IOException | RuntimeException e) {
                            logger.log(Level.SEVERE,
                                    "ACK/NACK failed; delivery state uncertain", e);
                        }
                    };
                    CountDownLatch cancelDone = new CountDownLatch(1);
                    DefaultConsumer consumer = new DefaultConsumer(channel) {
                        @Override
                        public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties,
                                                   byte[] body) throws IOException {
                            callback.handle(consumerTag, new Delivery(envelope, properties, body));
                        }
                        @Override
                        public void handleCancelOk(String consumerTag) {
                            cancelDone.countDown();
                        }
                        @Override
                        public void handleCancel(String consumerTag) {
                            logger.warning("Consumer cancelled: " + consumerTag);
                            cancelDone.countDown();
                        }
                    };
                    String consumerTag = channel.basicConsume(queueName, false, consumer);
                    consumerTags.add(consumerTag);
                    cancelCompleted.add(cancelDone);
                }
                if (batchAckSize > 1) {
                    ackScheduler.scheduleWithFixedDelay(() -> {
                        for (BatchAckState state : ackStates) {
                            try {
                                state.flush(ackCalls,consumedTotal);
                            } catch (IOException | RuntimeException e) {
                                logger.log(Level.WARNING, "ACK flush failed", e);
                            }
                        }
                    }, ACK_FLUSH_MS, ACK_FLUSH_MS, TimeUnit.MILLISECONDS);
                }
                monitorChannel = connection.createChannel();
                started.set(true);
                autoScale = new AutoScale(this, monitorChannel);
                autoScale.start();
                logger.info("ConsumerPool started: channels=" + channels.size() +
                        ", registrations=" + consumerTags.size() +
                        ", initialThreads=" + getConfiguredThreads() +
                        ", maxThreads=" + maxThreads +
                        ", prefetch=" + prefetchCount +
                        ", dynamicScaling=" + DYNAMIC_SCALING +
                        ", poolSize=" + getPoolSize() +
                        ", batchAckSize=" + batchAckSize);
            }
        } catch (IOException | TimeoutException | RuntimeException e){
            if(initStarted){
                try{
                    close();
                } catch (Exception cleanupError){
                    e.addSuppressed(cleanupError);
                }
            }
            throw e;
        }

    }

    public boolean isDynamicScalingEnabled() {
        return DYNAMIC_SCALING;
    }

    public int getConfiguredThreads() {
        return consumerPool.getCorePoolSize();
    }

    public int getPoolSize() {
        return consumerPool.getPoolSize();
    }

    public int getActiveThreads() {
        return consumerPool.getActiveCount();
    }

    public int getMaxThreads() {
        return maxThreads;
    }

    public long getReceivedTotal(){
        return receivedTotal.get();
    }

    public long getConsumedTotal(){
        return consumedTotal.get();
    }

    private void validate(QueueMessage swipe, String queueName, int resortId) {
        if (swipe == null || !String.valueOf(resortId).equals(swipe.getResortID())) {
            throw new IllegalArgumentException("Invalid resortID for " + queueName);
        }
        if (swipe.getEventID() == null || swipe.getEventID().isEmpty() || swipe.getDayID() == null ||
                swipe.getDayID().isEmpty() || swipe.getSkierID() == null || swipe.getSkierID().isEmpty() ||
                swipe.getVertical() <= 0) {
            throw new IllegalArgumentException("Invalid swipe event");
        }
    }

    public boolean retryThreeTimes(QueueMessage swipe, String queueName) {
        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            try {
                boolean needsBroadcast = aggregator.processEvent(swipe);
                if (needsBroadcast) {
                    TopN topN = aggregator.getLeaderboard(swipe.getResortID(), swipe.getDayID());
                    if (topN == null) {
                        throw new IllegalStateException("Leaderboard missing");
                    }
                    List<SkierNode> rankings = topN.getRankings();
                    leaderboardPublisher.publish(swipe.getResortID(), swipe.getDayID(), rankings)
                            .get(6, TimeUnit.SECONDS);
                    Aggregator.markConfirmed(swipe.getEventID());
                }
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.log(Level.WARNING, "Processing interrupted", e);
                return false;
            } catch (IllegalArgumentException e) {
                logger.log(Level.SEVERE, "Invalid event: " + queueName, e);
                return false;
            } catch (ExecutionException | TimeoutException e) {
                logger.log(Level.WARNING, "Publisher failed, attempt " + (attempt + 1), e);
            } catch (RuntimeException e) {
                logger.log(Level.WARNING, "Processing failed, attempt " + (attempt + 1), e);
            }
        }
        return false;
    }

    public synchronized void scaleThreads(int nextSize) {
        if (!started.get() || closed.get()) {
            throw new IllegalStateException("ConsumerPool is not running");
        }
        if (!DYNAMIC_SCALING) {
            throw new IllegalStateException("Dynamic scaling is disabled");
        }
        if (nextSize < MIN_THREADS || nextSize > maxThreads) {
            throw new IllegalArgumentException("Invalid thread count: " + nextSize);
        }
        int before = consumerPool.getCorePoolSize();
        if (before == nextSize) {
            return;
        }
        consumerPool.setCorePoolSize(nextSize);
        logger.info("SCALE: " + before + " -> " + nextSize + " callback threads");
    }

    public void printTimingStats(boolean complete) {
        logger.info("TIMING_SUMMARY_STARTED");
        logger.info(consumerLag.summary());
        logger.info(jsonSerialization.summary("JSON_DESERIALIZATION"));
        logger.info(aggregator.verticalTimingSummary());
        logger.info(aggregator.topNTimingSummary());
        logger.info(aggregator.resortLockTimingSummary());
        logger.info("BATCH_ACK_METRICS ackCalls=" + ackCalls.get()
                + " fallbackChannels=" + ackStates.stream()
                .filter(BatchAckState::isIndividualOnly).count());
        String status = complete ? "FINAL" : "INCOMPLETE";
        logger.info(String.format("CONSUMER_%s_STATS received=%d consumed=%d " + "processed=%d aggregationFailures=%d",
                status, receivedTotal.get(), consumedTotal.get(), aggregator.getProcessedCount(),
                aggregator.getAggregationFailures()));
        logger.info("TIMING_SUMMARY_COMPLETED");
    }

    @Override
    public void close() throws IOException {
        synchronized (this) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
        }
        logger.info("Starting graceful shutdown");
        boolean autoScalerTerminated = true;
        if (autoScale != null) {
            autoScale.close();
            autoScalerTerminated = autoScale.isTerminated();
            if (!autoScale.isTerminated()) {
                logger.warning("AutoScaler has not terminated");
            }
        }

        boolean drained = consumerTags.size() == RESORT_COUNT && cancelCompleted.size() == RESORT_COUNT;
        for (int i = 0; i < consumerTags.size(); i++) {
            try {
                channels.get(i).basicCancel(consumerTags.get(i));
            } catch (Exception e) {
                drained = false;
                logger.log(Level.WARNING, "Consumer cancel failed", e);
            }
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_TIMEOUT_MS);
        if (drained) {
            for (CountDownLatch latch : cancelCompleted) {
                long remaining = deadline - System.nanoTime();
                try {
                    if (remaining <= 0 || !latch.await(remaining, TimeUnit.NANOSECONDS)) {
                        drained = false;
                        break;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    drained = false;
                    break;
                }
            }
        }
        if (drained) {
            logger.info("Consumer callbacks drained");
        } else {
            logger.warning("Graceful drain incomplete; " + "unacked messages may be redelivered");
        }
        ackScheduler.shutdown();

        try {
            if (!ackScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                ackScheduler.shutdownNow();
                drained = false;
            }
        } catch (InterruptedException e) {
            ackScheduler.shutdownNow();
            Thread.currentThread().interrupt();
            drained = false;
        }

        if (drained) {
            for (BatchAckState state : ackStates) {
                try {
                    state.flush(ackCalls,consumedTotal);
                } catch (IOException | RuntimeException e) {
                    drained = false;
                    logger.log(Level.WARNING, "Final ACK failed", e);
                }
            }
        }

        for (Channel channel : channels) {
            try {
                if (channel.isOpen()) {
                    if (drained) {
                        channel.close();
                    } else {
                        channel.abort();
                    }
                }
            } catch (Exception e) {
                drained = false;
                logger.log(Level.WARNING, "Channel close failed", e);
                try {
                    channel.abort();
                } catch (Exception ignored) {
                }
            }
        }
        if (monitorChannel != null) {
            try {
                monitorChannel.close();
            } catch (Exception e) {
                logger.log(Level.WARNING, "Monitor close failed", e);
                monitorChannel.abort();
            }
            monitorChannel = null;
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception e) {
                logger.log(Level.WARNING, "Connection close failed", e);
                connection.abort();
            }
            connection = null;
        }
        consumerPool.shutdown();
        boolean terminated = false;
        boolean forcedShutdown = false;
        try {
            terminated = consumerPool.awaitTermination(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (!terminated) {
                forcedShutdown = true;
                logger.warning("Executor timeout; forcing shutdown");
                consumerPool.shutdownNow();
                terminated = consumerPool.awaitTermination(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            forcedShutdown = true;
            consumerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }

        boolean publisherClosed = true;
        if (leaderboardPublisher != null) {
            try {
                leaderboardPublisher.close();

                if (terminated) {
                    leaderboardPublisher = null;
                }
            } catch (Exception e) {
                publisherClosed = false;
                logger.log(Level.SEVERE, "Publisher close failed", e);
            }
        }
        channels.clear();
        consumerTags.clear();
        cancelCompleted.clear();
        started.set(false);
        boolean complete = drained && terminated && !forcedShutdown && publisherClosed && autoScalerTerminated;
        if (!terminated) {
            logger.severe("Consumer executor has not terminated");
        }
        try {
            printTimingStats(complete);
        } catch (RuntimeException e) {
            logger.log(Level.SEVERE, "Timing summary failed", e);
        }
        if (complete) {
            logger.info("Graceful shutdown completed");
        } else {
            logger.warning("Shutdown completed with incomplete drain " + "or unconfirmed executor termination");
        }
    }

    public int getQueuedTasks() {
        return consumerPool.getQueue().size();
    }

    public long getCompletedTasks() {
        return consumerPool.getCompletedTaskCount();
    }

    public int getLargestPoolSize() {
        return consumerPool.getLargestPoolSize();
    }

    public long getWorkerBusyNanos() {
        return workerBusyNanos.sum();
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getProperty("rabbitmq.host", "localhost"));
        factory.setPort(5672);
        factory.setUsername(System.getenv().getOrDefault("RABBITMQ_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBITMQ_PASSWORD", "guest"));
        factory.setRequestedHeartbeat(30);
        ConsumerPool pool = new ConsumerPool(THREAD_COUNT);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                pool.close();
            } catch (IOException e) {
                e.printStackTrace();
            }}, "consumer-shutdown-hook"));
        try {
            pool.start(factory);
        } catch (Exception e) {
            pool.close();
            throw e;
        }
        new CountDownLatch(1).await();
    }

}
