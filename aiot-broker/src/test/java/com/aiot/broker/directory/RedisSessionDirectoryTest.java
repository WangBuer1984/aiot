// aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.SessionKey;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisSessionDirectoryTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    private static final NodeIdentity NODE_A = new NodeIdentity("broker-a", "boot-a1");
    private static final NodeIdentity NODE_B = new NodeIdentity("broker-b", "boot-b1");
    private static final SessionKey KEY = new SessionKey("prod", "tbox-017");
    private static final String HASH = RedisKeys.session(KEY);
    private static final String NODE_SET = RedisKeys.nodeSessions(NODE_A);

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    private SessionDirectory nodeA;
    private SessionDirectory nodeB;
    private final UUID connectionId = IdGenerator.nextUuidV7();
    private final UUID successorId = IdGenerator.nextUuidV7();

    @BeforeAll
    static void connect() {
        client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        connection = client.connect();
        redis = connection.sync();
    }

    @AfterAll
    static void disconnect() {
        connection.close();
        client.shutdown();
    }

    @BeforeEach
    void setUp() {
        redis.flushall();
        nodeA = new RedisSessionDirectory(connection.async(), NODE_A);
        nodeB = new RedisSessionDirectory(connection.async(), NODE_B);
    }

    @Test
    void firstRegistrationPointsDirectoryToThisNodeWithoutPreviousOwner() throws Exception {
        Registration registration = await(nodeA.register(KEY, connectionId));

        assertFalse(registration.hadPreviousOwner());
        assertEquals("", registration.previousConnectionId());
        assertTrue(registration.epoch() > 0);
        assertEquals(
            Map.of("epoch", Long.toString(registration.epoch()), "node", "broker-a", "boot", "boot-a1",
                "connectionId", connectionId.toString()),
            redis.hgetall("aiot:session:prod:tbox-017")
        );
        assertTrue(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
    }

    @Test
    void takeoverFromAnotherNodeIncreasesEpochAndReturnsPreviousOwner() throws Exception {
        Registration first = await(nodeA.register(KEY, connectionId));
        Registration second = await(nodeB.register(KEY, successorId));

        assertTrue(second.epoch() > first.epoch());
        assertEquals("broker-a", second.previousNodeId());
        assertEquals("boot-a1", second.previousBootId());
        assertEquals(connectionId.toString(), second.previousConnectionId());
        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void epochsIncreaseWhileDirectoryHistoryIsContinuous() throws Exception {
        long previous = 0;
        for (int i = 0; i < 200; i++) {
            long epoch = await(nodeA.register(KEY, IdGenerator.nextUuidV7())).epoch();
            assertTrue(epoch > previous, "epoch must strictly increase");
            previous = epoch;
        }
    }

    @Test
    void staleUnregisterFromOldConnectionKeepsNewerRegistration() throws Exception {
        Registration old = await(nodeA.register(KEY, connectionId));
        Registration current = await(nodeB.register(KEY, successorId));

        assertFalse(await(nodeA.unregister(KEY, old.epoch(), connectionId)));

        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertEquals(Long.toString(current.epoch()), redis.hget("aiot:session:prod:tbox-017", "epoch"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void unregisterRejectsAnySingleMismatchedOwnerField() throws Exception {
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var otherBoot = new RedisSessionDirectory(connection.async(), new NodeIdentity("broker-a", "boot-a2"));
        var otherNode = new RedisSessionDirectory(connection.async(), new NodeIdentity("broker-b", "boot-a1"));

        assertFalse(await(otherNode.unregister(KEY, epoch, connectionId)));
        assertFalse(await(otherBoot.unregister(KEY, epoch, connectionId)));
        assertFalse(await(nodeA.unregister(KEY, epoch - 1, connectionId)));
        assertFalse(await(nodeA.unregister(KEY, epoch, successorId)));
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void matchingUnregisterClearsOwnerButKeepsEpochForTheNextConnection() throws Exception {
        Registration first = await(nodeA.register(KEY, connectionId));

        assertTrue(await(nodeA.unregister(KEY, first.epoch(), connectionId)));
        assertFalse(await(nodeA.unregister(KEY, first.epoch(), connectionId)));

        assertEquals(Map.of("epoch", Long.toString(first.epoch())), redis.hgetall("aiot:session:prod:tbox-017"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        Registration next = await(nodeA.register(KEY, successorId));
        assertFalse(next.hadPreviousOwner());
        assertTrue(next.epoch() > first.epoch());
    }

    @Test
    void lateUnregisterCannotRemoveSuccessorWithTheSameEpochOnTheSameBoot() throws Exception {
        // 回滚到相同的历史快照，确保两次注册分配的 epoch 相等，不依赖机器时钟。
        String snapshot = "4000000000000";
        redis.hset(HASH, "epoch", snapshot);
        Registration old = await(nodeA.register(KEY, connectionId));
        redis.del(HASH);
        redis.hset(HASH, "epoch", snapshot);
        Registration current = await(nodeA.register(KEY, successorId));

        assertEquals(old.epoch(), current.epoch());
        assertFalse(await(nodeA.unregister(KEY, old.epoch(), connectionId)));
        assertEquals(successorId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void lostRegistrationReplyFailsAndAutomaticallyCleansTheWrittenOwner() {
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger()), NODE_A);
        assertLostReply(directory);

        assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void failedCompensationIsRetriedOncePerReconciliationUntilItSucceeds() {
        var blocked = new AtomicInteger(2);
        var directory = new RedisSessionDirectory(lostReply(blocked), NODE_A);
        assertLostReply(directory);
        assertEquals(1, blocked.get());
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));

        directory.reconcile();
        assertEquals(0, blocked.get());
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        directory.reconcile();
        assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void retryAfterLostReplyCannotDeleteTheNextConnectionOnTheSameBoot() throws Exception {
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(1)), NODE_A);
        assertLostReply(directory);
        Registration current = await(nodeA.register(KEY, successorId));
        assertEquals(connectionId.toString(), current.previousConnectionId());

        directory.reconcile();
        assertEquals(successorId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void reconcileProcessesAtMostTheRequestedBatch() {
        var blocked = new AtomicInteger(2);
        var directory = new RedisSessionDirectory(lostReply(blocked), NODE_A);
        assertLostReply(directory);
        directory.reconcile(1);
        assertEquals(0, blocked.get());
        assertNotNull(redis.hget(HASH, "connectionId"));
        directory.reconcile(64);
        assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
    }

    @Test
    void failedUnregisterIsRetriedWhileTheNodeIsStillOnline() throws Exception {
        redis.set(RedisKeys.nodeHeartbeat(NODE_A.nodeId()), NODE_A.bootId());
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(2)), NODE_A);
        assertThrows(ExecutionException.class, () -> await(directory.unregister(KEY, epoch, connectionId)));
        directory.reconcile(); // 仍断网
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
        directory.reconcile();

        assertEquals(Map.of("epoch", Long.toString(epoch)), redis.hgetall(HASH));
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
        assertEquals(NODE_A.bootId(), redis.get(RedisKeys.nodeHeartbeat(NODE_A.nodeId())));
    }

    @Test
    void retriedUnregisterStillRequiresTheOriginalEpoch() throws Exception {
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(1)), NODE_A);
        assertThrows(ExecutionException.class, () -> await(directory.unregister(KEY, epoch, connectionId)));
        redis.hincrby(HASH, "epoch", 1);
        directory.reconcile();

        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    private void assertLostReply(SessionDirectory directory) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> await(directory.register(KEY, connectionId)));
        assertInstanceOf(RedisCommandTimeoutException.class, failure.getCause());
    }

    /** 在真实 EVAL 成功后丢掉注册回包；可再阻断清理请求，模拟随后的短暂断网。 */
    @SuppressWarnings("unchecked")
    private static RedisAsyncCommands<String, String> lostReply(AtomicInteger blockedCleanups) {
        return (RedisAsyncCommands<String, String>) Proxy.newProxyInstance(
            RedisAsyncCommands.class.getClassLoader(), new Class<?>[]{RedisAsyncCommands.class},
            (proxy, method, args) -> {
                if (method.getName().equals("eval") && args[1] == ScriptOutputType.MULTI) {
                    var result = new AsyncCommand<>(new Command<>(CommandType.EVAL, null));
                    var real = (CompletionStage<?>) method.invoke(connection.async(), args);
                    real.whenComplete((reply, error) -> result.completeExceptionally(
                        error != null ? error : new RedisCommandTimeoutException("registration reply lost")));
                    return result;
                }
                if (blockedCleanups.get() > 0) {
                    // 覆盖提交时直接抛错和命令异步失败两种断网路径。
                    if (blockedCleanups.decrementAndGet() > 0) {
                        throw new IllegalStateException("cleanup unavailable");
                    }
                    var failed = new AsyncCommand<>(new Command<>(CommandType.EVAL, null));
                    failed.completeExceptionally(new RedisCommandTimeoutException("cleanup timeout"));
                    return failed;
                }
                return method.invoke(connection.async(), args);
            }
        );
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
