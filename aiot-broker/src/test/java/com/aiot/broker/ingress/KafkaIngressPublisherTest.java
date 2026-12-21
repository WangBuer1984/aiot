// aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DeliveryOutcome;
import com.aiot.contract.v1.DeliveryResult;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.LongStream;

import static com.aiot.common.model.IngressPriority.*;
import static org.junit.jupiter.api.Assertions.*;

class KafkaIngressPublisherTest {

    @Test
    void buildsRealProducerFromItsOwnConfig() {
        // 构造阶段只校验配置，不需要可达的 Kafka
        assertDoesNotThrow(() -> new KafkaIngressPublisher("127.0.0.1:9092", 16).close());
    }

    @Test
    void sendsEventsOfOneSessionInSubmissionOrder() throws Exception {
        MockProducer<String, byte[]> producer = autoCompletingProducer();
        int total = 2_000;
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, total * 2)) {
            List<CompletableFuture<IngressPublisher.PublishReceipt>> receipts = new ArrayList<>();
            for (long rxSeq = 1; rxSeq <= total; rxSeq++) {
                receipts.add(publisher.publish(uplink(rxSeq)));
            }
            CompletableFuture.allOf(receipts.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }

        List<Long> sentRxSeqs = producer.history().stream()
            .map(record -> Long.valueOf(headerText(record, "rxSeq")))
            .toList();
        assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), sentRxSeqs);
    }

    @Test
    void writesUplinkAsRawBytesKeyedByEndpointWithKindHeader() throws Exception {
        MockProducer<String, byte[]> producer = autoCompletingProducer();
        RawIngressEvent event = uplink(1L);
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, 4)) {
            publisher.publish(event).get(5, TimeUnit.SECONDS);
        }

        ProducerRecord<String, byte[]> record = producer.history().getFirst();
        assertEquals("aiot.ingress.telemetry.v1", record.topic());
        assertEquals("prod:tbox-01", record.key());
        assertArrayEquals(event.payload(), record.value());
        assertEquals("uplink", headerText(record, "kind"));
        assertEquals(event.eventId(), IdGenerator.fromBytes(record.headers().lastHeader("eventId").value()));
        assertEquals("aiot/v1/prod/tbox-01/up/telemetry", headerText(record, "mqttTopic"));
        assertEquals("17", headerText(record, "epoch"));
        assertEquals("1", headerText(record, "rxSeq"));
        assertEquals("1", headerText(record, "qos"));
        assertEquals(event.receivedAtUtc().toEpochMilli(), record.timestamp());
        assertEquals(event.productId(), headerText(record, "productId"));
        assertEquals(event.productRevision(), headerText(record, "productRevision"));
        assertEquals(event.connectionId(), IdGenerator.fromBytes(record.headers().lastHeader("connectionId").value()));
    }

    @Test
    void rejectsExpiredEventsBeforeSubmission() {
        var producer = autoCompletingProducer();
        try (var publisher = publisher(TELEMETRY, producer, 4)) {
            var expired = publisher.publish(uplink(1, TELEMETRY, System.nanoTime(), 3));
            assertFailure(TimeoutException.class, expired);
            assertEquals(0, publisher.inFlight());
            assertTrue(producer.history().isEmpty());
        }
    }

    @Test
    void failsFastWithoutSendingWhenInFlightBudgetIsExhausted() {
        var producer = manualProducer();
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, 3)) {
            var first = publisher.publish(uplink(1L));
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2L)));
            assertFalse(first.isDone());
            assertEquals(1, publisher.inFlight());
        }
    }

    @Test
    void writesSessionEventsToControlTopicOnTheSamePartitionKeyAsUplink() throws Exception {
        var producer = manualProducer();
        var offline = offline();
        try (var publisher = publisher(CONTROL, producer, 4)) {
            CompletableFuture<Void> written = publisher.publish(offline);
            awaitHistorySize(producer, 1);
            assertEquals(1, publisher.inFlight());
            assertFalse(written.isDone());
            assertFailure(IllegalStateException.class, publisher.publish(offline));
            producer.completeNext();
            written.get(5, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }

        ProducerRecord<String, byte[]> record = producer.history().getLast();
        assertEquals("aiot.ingress.control.v1", record.topic());
        assertEquals("prod:tbox-01", record.key());
        assertEquals("session", headerText(record, "kind"));
        assertArrayEquals(offline.getEventId().toByteArray(), record.headers().lastHeader("eventId").value());
        assertEquals(offline.getOccurredAtMs(), record.timestamp());
        assertEquals(offline, SessionEvent.parseFrom(record.value()));
    }

    @Test
    void blockedHistoryCannotStarveControlOrTelemetry() throws Exception {
        var history = new BlockingProducer();
        try (var publisher = publisher(HISTORY, history, 4)) {
            var first = publisher.publish(uplink(1, HISTORY));
            assertTrue(history.entered.await(2, TimeUnit.SECONDS));
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2, HISTORY)));
            assertEquals(CONTROL.topicName(), publisher.publish(uplink(3, CONTROL)).get(2, TimeUnit.SECONDS).topic());
            assertEquals(TELEMETRY.topicName(), publisher.publish(uplink(4)).get(2, TimeUnit.SECONDS).topic());
            assertFalse(first.isDone());
            history.resume.countDown();
            assertEquals(HISTORY.topicName(), first.get(2, TimeUnit.SECONDS).topic());
        }
    }

    @Test
    void blockedControlLaneDoesNotBlockSessionEventsOrDeliveryResults() throws Exception {
        var control = new BlockingProducer();
        var publisher = new KafkaIngressPublisher(
            p -> p == CONTROL ? control : autoCompletingProducer(),
            autoCompletingProducer(), 4, 16L << 20);
        try {
            var reply = publisher.publish(uplink(1, CONTROL));
            assertTrue(control.entered.await(2, TimeUnit.SECONDS));

            CompletableFuture<Void> session = publisher.publish(offline());
            CompletableFuture<Void> result = publisher.publish(deliveryResult("d-1"));
            assertDoesNotThrow(() -> CompletableFuture.allOf(session, result).get(2, TimeUnit.SECONDS));
            assertFalse(reply.isDone());
            control.resume.countDown();
            assertEquals(CONTROL.topicName(), reply.get(2, TimeUnit.SECONDS).topic());
        } finally {
            publisher.close();
        }
    }

    @Test
    void bytesAreIsolatedEvenWhenCountStillHasRoom() throws Exception {
        var control = manualProducer();
        try (var publisher = new KafkaIngressPublisher(
            p -> p == CONTROL ? control : autoCompletingProducer(), 16, 1024)) {
            var first = publisher.publish(uplink(1, CONTROL, deadline(), 500));
            awaitHistorySize(control, 1);
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2, CONTROL, deadline(), 500)));
            publisher.publish(uplink(3, HISTORY, deadline(), 500)).get(2, TimeUnit.SECONDS);
            control.completeNext();
            first.get(2, TimeUnit.SECONDS);
            var next = publisher.publish(uplink(4, CONTROL, deadline(), 500));
            awaitHistorySize(control, 2);
            control.completeNext();
            next.get(2, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void removesExpiredQueuedWorkWhileSendIsBlocked() throws Exception {
        var history = new BlockingProducer();
        try (var publisher = publisher(HISTORY, history, 8)) {
            var first = publisher.publish(uplink(1, HISTORY));
            assertTrue(history.entered.await(2, TimeUnit.SECONDS));
            for (int i = 2; i <= 4; i++) {
                assertFailure(TimeoutException.class, publisher.publish(
                    uplink(i, HISTORY, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(60), 3)));
                assertEquals(1, publisher.inFlight());
            }
            var last = publisher.publish(uplink(5, HISTORY));
            history.resume.countDown();
            CompletableFuture.allOf(first, last).get(2, TimeUnit.SECONDS);
            assertEquals(List.of("1", "5"), history.history().stream().map(r -> headerText(r, "rxSeq")).toList());
        }
    }

    @Test
    void lateSuccessCannotConfirmOrReleaseAnotherRecord() throws Exception {
        var control = manualProducer();
        try (var publisher = publisher(CONTROL, control, 4)) {
            var expired = publisher.publish(uplink(1, CONTROL, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300), 3));
            awaitHistorySize(control, 1);
            assertFailure(TimeoutException.class, expired);
            assertEquals(0, publisher.inFlight());
            var second = publisher.publish(offline());
            awaitHistorySize(control, 2);
            control.completeNext();
            assertFailure(TimeoutException.class, expired);
            assertFalse(second.isDone());
            assertEquals(1, publisher.inFlight());
            control.completeNext();
            second.get(2, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void callbackChecksDeadlineEvenIfTimerThreadIsBusy() throws Exception {
        var control = manualProducer();
        var busy = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var publisher = publisher(CONTROL, control, 4)) {
            var first = publisher.publish(uplink(1, CONTROL, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300), 3));
            first.whenComplete((ignored, error) -> {
                busy.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            awaitHistorySize(control, 1);
            assertTrue(busy.await(2, TimeUnit.SECONDS));
            control.completeNext();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
            var late = publisher.publish(uplink(2, CONTROL, deadline, 3));
            awaitHistorySize(control, 2);
            TimeUnit.NANOSECONDS.sleep(deadline - System.nanoTime());
            assertFalse(late.isDone());
            control.completeNext();
            assertFailure(TimeoutException.class, late);
            assertEquals(0, publisher.inFlight());
        } finally {
            release.countDown();
        }
    }

    @Test
    void syncAndAsyncErrorsReturnCapacity() throws Exception {
        var control = manualProducer();
        try (var publisher = publisher(CONTROL, control, 4)) {
            control.sendException = new IllegalArgumentException("send");
            assertFailure(IllegalArgumentException.class, publisher.publish(offline()));
            control.sendException = null;
            var pending = publisher.publish(uplink(1, CONTROL));
            awaitHistorySize(control, 1);
            control.errorNext(new IllegalArgumentException("callback"));
            assertFailure(IllegalArgumentException.class, pending);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void closeFailsQueuedAndOutstandingRecordsAndClosesAllProducers() throws Exception {
        var control = manualProducer();
        var history = new BlockingProducer();
        var telemetry = autoCompletingProducer();
        var publisher = new KafkaIngressPublisher(p -> switch (p) {
            case CONTROL -> control;
            case TELEMETRY -> telemetry;
            case HISTORY -> history;
        }, 8, 1024);
        var session = publisher.publish(offline());
        awaitHistorySize(control, 1);
        var blocked = publisher.publish(uplink(1, HISTORY));
        assertTrue(history.entered.await(2, TimeUnit.SECONDS));
        var queued = publisher.publish(uplink(2, HISTORY));
        publisher.close();
        publisher.close();
        assertFailure(IllegalStateException.class, session);
        assertTrue(blocked.isCompletedExceptionally());
        assertFailure(IllegalStateException.class, queued);
        assertFailure(IllegalStateException.class, publisher.publish(offline()));
        assertFailure(IllegalStateException.class, publisher.publish(uplink(3)));
        assertEquals(0, publisher.inFlight());
        assertTrue(control.closed() && history.closed() && telemetry.closed());
    }

    @Test
    void producerCloseFailureDoesNotSkipOtherLanes() {
        var control = manualProducer();
        var telemetry = manualProducer();
        control.closeException = new IllegalStateException("close");
        var publisher = new KafkaIngressPublisher(
            p -> p == CONTROL ? control : p == TELEMETRY ? telemetry : autoCompletingProducer(), 4, 1024);
        var pending = publisher.publish(uplink(1));
        assertThrows(IllegalStateException.class, publisher::close);
        assertTrue(telemetry.closed());
        assertTrue(pending.isCompletedExceptionally());
        assertEquals(0, publisher.inFlight());
    }

    private static KafkaIngressPublisher publisher(IngressPriority lane, MockProducer<String, byte[]> producer, int count) {
        return new KafkaIngressPublisher(p -> p == lane ? producer : autoCompletingProducer(), count, 16L << 20);
    }

    private static void assertFailure(Class<? extends Throwable> type, CompletableFuture<?> future) {
        var error = assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
        assertInstanceOf(type, error.getCause());
    }

    private static SessionEvent offline() {
        return SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(SessionEventType.OFFLINE)
            .setScope("prod")
            .setEndpointId("tbox-01")
            .setEpoch(17L)
            .setOccurredAtMs(1_797_000_000_000L)
            .setReason(DisconnectReason.KEEPALIVE_TIMEOUT)
            .build();
    }

    private static class BlockingProducer extends MockProducer<String, byte[]> {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        BlockingProducer() {
            super(true, null, new StringSerializer(), new ByteArraySerializer());
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record, Callback callback) {
            entered.countDown();
            try {
                if (!resume.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("blocked");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return super.send(record, callback);
        }
    }

    private static MockProducer<String, byte[]> manualProducer() {
        return new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static MockProducer<String, byte[]> autoCompletingProducer() {
        return new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static void awaitHistorySize(MockProducer<String, byte[]> producer, int size) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (producer.history().size() < size && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(size, producer.history().size());
    }

    private static String headerText(ProducerRecord<String, byte[]> record, String key) {
        assertNotNull(record.headers().lastHeader(key), key);
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private static RawIngressEvent uplink(long rxSeq) {
        return uplink(rxSeq, TELEMETRY);
    }

    private static RawIngressEvent uplink(long rxSeq, IngressPriority priority) {
        return uplink(rxSeq, priority, deadline(), 3);
    }

    private static long deadline() {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    }

    private static RawIngressEvent uplink(long rxSeq, IngressPriority priority, long deadline, int size) {
        return new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            "prod",
            "tbox-01",
            17L,
            rxSeq,
            priority,
            "aiot/v1/prod/tbox-01/up/" + switch (priority) {
                case CONTROL -> "reply";
                case TELEMETRY -> "telemetry";
                case HISTORY -> "history";
            },
            1,
            false,
            (int) rxSeq,
            Instant.ofEpochMilli(1_797_000_000_000L),
            new byte[size],
            "合成型号", "r17", IdGenerator.nextUuidV7(), deadline
        );
    }

    private static DeliveryResult deliveryResult(String id) {
        return DeliveryResult.newBuilder()
            .setDeliveryId(id).setMessageId("m-" + id).setScope("prod").setEndpointId("tbox-01")
            .setOutcome(DeliveryOutcome.PUBACKED).setQos(1)
            .setOccurredAtMs(1_797_000_000_000L).build();
    }
}
