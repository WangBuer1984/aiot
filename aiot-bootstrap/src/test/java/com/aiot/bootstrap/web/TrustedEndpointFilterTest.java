// aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/TrustedEndpointFilterTest.java
package com.aiot.bootstrap.web;

import org.junit.jupiter.api.Test;
import java.util.Optional;
import static org.junit.jupiter.api.Assertions.*;

class TrustedEndpointFilterTest {

    private final TrustedEndpointFilter filter = new TrustedEndpointFilter();

    @Test
    void acceptsWellFormedIdentityAndRejectsEverythingElse() {
        assertEquals(Optional.of(new EndpointIdentity("tbox-017", "AA")),
            filter.identityFrom("tbox-017", "AA"));
        assertTrue(filter.identityFrom("", "AA").isEmpty());
        assertTrue(filter.identityFrom("tbox/017", "AA").isEmpty());
        assertTrue(filter.identityFrom("tbox 017", "AA").isEmpty());
        assertTrue(filter.identityFrom(null, "AA").isEmpty());
        assertTrue(filter.identityFrom("a".repeat(65), "AA").isEmpty());
    }
}