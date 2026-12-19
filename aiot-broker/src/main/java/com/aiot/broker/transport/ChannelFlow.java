// aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java
package com.aiot.broker.transport;

import com.aiot.broker.session.SessionActor.Delivery;
import com.aiot.common.model.IngressPriority;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** 仅 EventLoop 调用。额度从复制前一直持有到 QoS 0 首写完成或 QoS 1 ACK 写完。 */
final class ChannelFlow {
    private record Pending(IngressBudget.Window.Permit permit, ScheduledFuture<?> timer) {
        void release() {
            if (timer != null) timer.cancel(false);
            permit.close();
        }
    }

    private final ChannelHandlerContext ctx;
    private final IngressBudget budget;
    private final IngressBudget.Window window;
    private final Runnable fail;
    private final Map<Delivery, Pending> pending = new HashMap<>();
    private final EnumSet<IngressPriority> paused = EnumSet.noneOf(IngressPriority.class);
    // 节点级额度到高水位时只暂停读取，不计时断开；nodePause 记录触发级，回落后清除。
    private IngressPriority nodePause;
    private long nextTicket;
    private ScheduledFuture<?> resumeCheck;
    private ScheduledFuture<?> pauseTimeout;

    ChannelFlow(ChannelHandlerContext ctx, IngressBudget budget, Runnable fail) {
        this.ctx = ctx;
        this.budget = budget;
        window = budget.window();
        this.fail = fail;
    }

    Delivery admit(IngressPriority priority, int bytes, Integer packetId, long receivedNanos) {
        long deadline = receivedNanos + budget.timeoutNanos();
        if (packetId == null && !window.tryAcquireQoS0()) {
            budget.dropQos0();
            return null;
        }
        long remaining = deadline - System.nanoTime();
        var permit = remaining > 0 ? window.tryAcquire(priority, bytes) : null;
        if (permit == null) {
            if (packetId != null) {
                fail.run();
                return null;
            }
            budget.dropQos0();
        }
        if (window.localAtLeast(priority, 80)) {
            paused.add(priority);
            refreshReads();
        } else if (nodePause == null && window.nodeAtLeast(priority, 80)) {
            nodePause = priority;
            refreshReads();
        }
        if (permit == null) return null;
        Delivery delivery = new Delivery(++nextTicket, packetId, deadline);
        try {
            // QoS 0 不承诺送达：超时只丢弃并归还额度，不安排断连计时器，避免 Kafka 变慢时集体断开
            ScheduledFuture<?> timer = packetId == null
                ? ctx.executor().schedule(() -> complete(delivery, false), remaining, TimeUnit.NANOSECONDS)
                : ctx.executor().schedule(fail, remaining, TimeUnit.NANOSECONDS);
            pending.put(delivery, new Pending(permit, timer));
            return delivery;
        } catch (RuntimeException rejected) {
            permit.close();
            throw rejected;
        }
    }

    void complete(Delivery delivery, boolean success) {
        if (!pending.containsKey(delivery)) return;
        if (delivery.packetId() == null) {
            if (!success) budget.dropQos0();
            release(delivery);
            return;
        }
        if (!success || delivery.expired() || !ctx.channel().isWritable()) {
            fail.run();
            return;
        }
        ctx.writeAndFlush(new MqttPubAckMessage(
            new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
            MqttMessageIdVariableHeader.from(delivery.packetId())
        )).addListener(result -> {
            if (result.isSuccess()) release(delivery);
            else fail.run();
        });
    }

    private void release(Delivery delivery) {
        Pending entry = pending.remove(delivery);
        if (entry != null) {
            entry.release();
            refreshReads();
        }
    }

    /** 校时等本地直回的 QoS 0 流量与业务 QoS 0 共用同一个单连接令牌桶。 */
    boolean tryAcquireQos0() {
        if (window.tryAcquireQoS0()) return true;
        budget.dropQos0();
        return false;
    }

    void refreshReads() {
        if (!ctx.channel().isActive()) return;
        paused.removeIf(priority -> !window.localAtLeast(priority, 60));
        if (nodePause != null && !window.nodeAtLeast(nodePause, 60)) nodePause = null;
        boolean ready = paused.isEmpty() && nodePause == null && ctx.channel().isWritable();
        ctx.channel().config().setAutoRead(ready);
        if (ready) {
            cancelChecks();
            return;
        }
        // 节点水位可能由其他连接归还，不能只靠本连接的 Kafka 回调来唤醒；1 秒轮询兼顾恢复延迟与饱和期开销。
        if (resumeCheck == null) {
            resumeCheck = ctx.executor().scheduleWithFixedDelay(this::refreshReads, 1000, 1000, TimeUnit.MILLISECONDS);
        }
        // 只有连接自身窗口被 QoS 1 占满才计时断开；节点级饱和或仅 QoS 0 积压时断开连接没有意义，
        // QoS 0 会由自己的超时计时器丢弃并归还额度。
        boolean qos1Backlogged = pending.keySet().stream().anyMatch(delivery -> delivery.packetId() != null);
        if (!paused.isEmpty() && qos1Backlogged) {
            if (pauseTimeout == null) {
                pauseTimeout = ctx.executor().schedule(fail, budget.timeoutNanos(), TimeUnit.NANOSECONDS);
            }
        } else if (pauseTimeout != null) {
            pauseTimeout.cancel(false);
            pauseTimeout = null;
        }
    }

    void close() {
        cancelChecks();
        pending.values().forEach(Pending::release);
        pending.clear();
    }

    private void cancelChecks() {
        if (resumeCheck != null) {
            resumeCheck.cancel(false);
            resumeCheck = null;
        }
        if (pauseTimeout != null) {
            pauseTimeout.cancel(false);
            pauseTimeout = null;
        }
    }
}
