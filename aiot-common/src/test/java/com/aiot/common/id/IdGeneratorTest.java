// aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java
package com.aiot.common.id;

import org.junit.jupiter.api.Test;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class IdGeneratorTest {

    @Test
    void generatesMonotonicUuidV7AndRoundTrips16Bytes() {
        UUID first = IdGenerator.nextUuidV7();
        UUID second = IdGenerator.nextUuidV7();

        assertEquals(7, first.version());
        assertEquals(7, second.version());
        assertTrue(first.compareTo(second) < 0);

        byte[] raw = IdGenerator.toBytes(first);
        assertEquals(16, raw.length);
        assertEquals(first, IdGenerator.fromBytes(raw));
    }
}
