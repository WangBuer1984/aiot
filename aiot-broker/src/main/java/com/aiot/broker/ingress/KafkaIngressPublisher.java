// aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.PartitionKeys;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DeliveryResult;
import com.aiot.contract.v1.SessionEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * 上行原帧与会话事件的 Kafka 首写。记录头 kind 区分两类记录：uplink 的值是终端原始字节，
 * session 的值是 SessionEvent 的 Protobuf 编码。
 */
public final class KafkaIngressPublisher implements IngressPublisher, SessionEventPublisher, DeliveryResultPublisher, AutoCloseable {

    public static final String KIND_UPLINK = "uplink";
    public static final String KIND_SESSION = "session";
    public static final String KIND_DELIVERY = "delivery";

    private final EnumMap<IngressPriority, Lane> lanes = new EnumMap<>(IngressPriority.class);
    private final Lane sessionLane;
    private final AtomicBoolean closed = new AtomicBoolean();

    public KafkaIngressPublisher(String bootstrapServers, int maxInFlight) {
        this(p -> new KafkaProducer<>(producerProperties(bootstrapServers, p)),
            new KafkaProducer<>(producerProperties(bootstrapServers, IngressPriority.CONTROL)),
            maxInFlight, 16L << 20);
    }

    KafkaIngressPublisher(Function<IngressPriority, Producer<String, byte[]>> factory,
                          int maxInFlight, long byteUnit) {
        this(factory, factory.apply(IngressPriority.CONTROL), maxInFlight, byteUnit);
    }

    KafkaIngressPublisher(Function<IngressPriority, Producer<String, byte[]>> factory,
                          Producer<String, byte[]> sessionProducer,
                          int maxInFlight, long byteUnit) {
        if (maxInFlight < 3 || byteUnit <= 0 || byteUnit > Long.MAX_VALUE / 2) {
            throw new IllegalArgumentException("need at least one slot and a byte budget per priority");
        }
        int quarter = Math.max(1, maxInFlight / 4);
        try {
            for (IngressPriority priority : IngressPriority.values()) {
                boolean realtime = priority == IngressPriority.TELEMETRY;
                int count = realtime ? maxInFlight - 2 * quarter : quarter;
                lanes.put(priority, new Lane(priority, count, realtime ? 2 * byteUnit : byteUnit, factory));
            }
            // 会话事件与投递结果走独立通道（同一个 control Topic），不与设备回执争抢队列和生产者。
            sessionLane = new Lane(IngressPriority.CONTROL, quarter, byteUnit, sessionProducer);
        } catch (RuntimeException failure) {
            try {
                close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static Properties producerProperties(String bootstrapServers, IngressPriority priority) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, priority == IngressPriority.TELEMETRY ? 64L << 20 : 32L << 20);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // Kafka 要求 delivery.timeout.ms >= linger.ms + request.timeout.ms，否则构造生产者时抛 ConfigException
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3_000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        return props;
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            event.priority().topicName(),
            null,
            event.receivedAtUtc().toEpochMilli(),
            event.partitionKey(),
            event.payload(),
            List.of(
                header("kind", KIND_UPLINK),
                new RecordHeader("eventId", IdGenerator.toBytes(event.eventId())),
                new RecordHeader("connectionId", IdGenerator.toBytes(event.connectionId())),
                header("productId", event.productId()),
                header("productRevision", event.productRevision()),
                header("mqttTopic", event.mqttTopic()),
                header("epoch", Long.toString(event.epoch())),
                header("rxSeq", Long.toString(event.rxSeq())),
                header("qos", Integer.toString(event.qos()))
            )
        );
        return lanes.get(event.priority()).submit(record, event.deadlineNanos());
    }

    /** 会话事件与回执共用 P0 额度；写入失败只回报错误，由调用方记录，不在 Broker 内重试。 */
    @Override
    public CompletableFuture<Void> publish(SessionEvent event) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            IngressPriority.CONTROL.topicName(),
            null,
            event.getOccurredAtMs(),
            PartitionKeys.of(event.getScope(), event.getEndpointId()),
            event.toByteArray(),
            List.of(
                header("kind", KIND_SESSION),
                new RecordHeader("eventId", event.getEventId().toByteArray())
            )
        );
        return sessionLane.submit(record, deadline).thenApply(receipt -> null);
    }

    /** 投递结果与会话事件共用独立通道，不占用设备回执的 CONTROL 额度。 */
    @Override
    public CompletableFuture<Void> publish(DeliveryResult event) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            IngressPriority.CONTROL.topicName(),
            null,
            event.getOccurredAtMs(),
            PartitionKeys.of(event.getScope(), event.getEndpointId()),
            event.toByteArray(),
            List.of(
                header("kind", KIND_DELIVERY),
                header("deliveryId", event.getDeliveryId())
            )
        );
        return sessionLane.submit(record, deadline).thenApply(receipt -> null);
    }

    /** 各级排队、提交和等待回调的总条数（含会话事件与投递结果）。 */
    public int inFlight() {
        return lanes.values().stream().mapToInt(Lane::size).sum() + sessionLane.size();
    }

    /** 停机前等待在途记录写完；超时后由 close() 统一失败，避免无限阻塞。 */
    public void drain(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (inFlight() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        lanes.values().forEach(Lane::stop);
        sessionLane.stop();
        RuntimeException failure = null;
        for (Lane lane : lanes.values()) {
            try {
                lane.producer.close(Duration.ofSeconds(3));
            } catch (RuntimeException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }
        boolean sharedSessionProducer = lanes.values().stream()
            .anyMatch(lane -> lane.producer == sessionLane.producer);
        if (!sharedSessionProducer) {
            try {
                sessionLane.producer.close(Duration.ofSeconds(3));
            } catch (RuntimeException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
    }

    /** 只在本级锁内做记账；send、完成 Future 和关闭 Producer 均不持锁。 */
    private final class Lane {
        final Producer<String, byte[]> producer;
        final ThreadPoolExecutor submitter;
        final ScheduledThreadPoolExecutor timer;
        final int maxCount;
        final long maxBytes;
        final Set<Pending> active = new HashSet<>();
        long usedBytes;

        Lane(IngressPriority priority, int count, long bytes,
             Function<IngressPriority, Producer<String, byte[]>> factory) {
            this(priority, count, bytes, factory.apply(priority));
        }

        Lane(IngressPriority priority, int count, long bytes, Producer<String, byte[]> producer) {
            this.maxCount = count;
            this.maxBytes = bytes;
            String prefix = "kafka-ingress-" + priority.name();
            submitter = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(count),
                Thread.ofPlatform().daemon(true).name(prefix + "-submit").factory());
            timer = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon(true).name(prefix + "-timer").factory());
            timer.setRemoveOnCancelPolicy(true);
            this.producer = producer;
        }

        synchronized int size() {
            return active.size();
        }

        CompletableFuture<PublishReceipt> submit(ProducerRecord<String, byte[]> record, long deadline) {
            // 计算实际键、值和头的字节数，不代表 JVM 对象开销或 Producer 自身缓冲。
            long bytes = (long) record.value().length + record.key().getBytes(StandardCharsets.UTF_8).length;
            for (Header h : record.headers()) {
                bytes += (long) h.key().getBytes(StandardCharsets.UTF_8).length + h.value().length;
            }
            Pending job = new Pending(record, deadline, bytes);
            synchronized (this) {
                if (closed.get()) return CompletableFuture.failedFuture(new IllegalStateException("publisher closed"));
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return CompletableFuture.failedFuture(new TimeoutException("ingress expired"));
                if (active.size() >= maxCount || bytes > maxBytes - usedBytes) {
                    return CompletableFuture.failedFuture(new IllegalStateException("budget exhausted: " + record.topic()));
                }
                active.add(job);
                usedBytes += bytes;
                try {
                    job.timeout = timer.schedule(() -> job.finish(null, null), remaining, TimeUnit.NANOSECONDS);
                    submitter.execute(job);
                } catch (RuntimeException rejected) {
                    // 尚未返回 Future，无外部完成回调。
                    job.finish(null, rejected);
                }
            }
            return job.promise;
        }

        void stop() {
            List<Pending> pending;
            synchronized (this) {
                submitter.getQueue().clear();
                pending = List.copyOf(active);
            }
            // 先完成阻塞中的 send 对应的 Future，再中断提交线程。
            pending.forEach(job -> job.finish(null, null));
            submitter.shutdownNow();
            timer.shutdownNow();
        }

        final class Pending implements Runnable {
            final CompletableFuture<PublishReceipt> promise = new CompletableFuture<>();
            final long deadline;
            final long bytes;
            ProducerRecord<String, byte[]> record;
            ScheduledFuture<?> timeout;

            Pending(ProducerRecord<String, byte[]> record, long deadline, long bytes) {
                this.record = record;
                this.deadline = deadline;
                this.bytes = bytes;
            }

            @Override
            public void run() {
                ProducerRecord<String, byte[]> sending;
                synchronized (Lane.this) {
                    sending = record;
                    record = null; // 回调不再持有原帧
                }
                if (sending == null) return;
                if (closed.get() || deadline - System.nanoTime() <= 0) {
                    finish(null, null);
                    return;
                }
                try {
                    producer.send(sending, this::finish);
                } catch (RuntimeException error) {
                    finish(null, error);
                }
            }

            void finish(RecordMetadata metadata, Exception error) {
                synchronized (Lane.this) {
                    // 只有一个路径有权释放额度；迟到回调不再操作 Future。
                    if (!active.remove(this)) return;
                    if (record != null) {
                        submitter.remove(this);
                        record = null;
                    }
                    if (timeout != null) timeout.cancel(false);
                    usedBytes -= bytes;
                }
                if (closed.get()) error = new IllegalStateException("publisher closed");
                else if (deadline - System.nanoTime() <= 0) error = new TimeoutException("ingress expired");
                else if (error == null && metadata == null) error = new IllegalStateException("missing Kafka metadata");
                if (error != null) promise.completeExceptionally(error);
                else promise.complete(new PublishReceipt(metadata.topic(), metadata.partition(), metadata.offset()));
            }
        }
    }
}
