// aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java
package com.aiot.broker.directory;

import com.aiot.common.model.SessionKey;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

/** 会话目录只在建连和断连时写，不逐连接续期。所有方法不得阻塞调用线程。 */
public interface SessionDirectory {

    /** 调用前为本次建连生成唯一 UUIDv7。注册失败由目录按本次令牌补偿，不重放注册。 */
    CompletionStage<Registration> register(SessionKey key, UUID connectionId);

    /** 仅 nodeId、bootId、epoch、connectionId 全部匹配才清除归属。 */
    CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId);

    /** previousNodeId 为空串表示建连前目录中没有归属。 */
    record Registration(
        long epoch,
        String previousNodeId,
        String previousBootId,
        String previousConnectionId,
        long previousEpoch
    ) {
        public Registration(long epoch, String previousNodeId, String previousBootId, String previousConnectionId) {
            this(epoch, previousNodeId, previousBootId, previousConnectionId, 0L);
        }

        public Registration(long epoch, String previousNodeId, String previousBootId) {
            this(epoch, previousNodeId, previousBootId, "", 0L);
        }

        public boolean hadPreviousOwner() {
            return !previousNodeId.isEmpty();
        }
    }
}
