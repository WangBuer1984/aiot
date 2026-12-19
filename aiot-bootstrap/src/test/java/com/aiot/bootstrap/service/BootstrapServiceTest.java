// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapServiceTest.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.config.BootstrapProperties;
import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.bootstrap.repository.DeviceRepository;
import com.aiot.bootstrap.web.EndpointIdentity;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class BootstrapServiceTest {

    private final BootstrapProperties properties = new BootstrapProperties(
        List.of("lb.example.com:8883"), Duration.ofHours(24), Duration.ofHours(2),
        "k1", "", "", "redis://127.0.0.1:6379", 60, 1000, 500, Duration.ofSeconds(30));

    @Test
    void disabledDeviceIsRejectedBeforeTokenIssuance() {
        DeviceRepository devices = mock(DeviceRepository.class);
        when(devices.find("tbox-017")).thenReturn(Optional.of(
            new DeviceRecord("tbox-017", "p1", "r1", "prod", false)));
        BootstrapTokenService tokens = mock(BootstrapTokenService.class);
        when(tokens.issue(any(), any())).thenReturn(new BootstrapTokenService.IssuedToken(
            "jwt", Instant.parse("2026-12-19T01:00:00Z")));
        BootstrapService service = new BootstrapService(devices, tokens, properties);

        BootstrapException error = assertThrows(BootstrapException.class,
            () -> service.issue(new EndpointIdentity("tbox-017", "AA"), Instant.parse("2026-12-19T00:00:00Z")));
        assertEquals(BootstrapException.Reason.DEVICE_DISABLED, error.reason());
    }

    @Test
    void databaseFailureFallsBackToUnexpiredCache() {
        DeviceRepository devices = mock(DeviceRepository.class);
        when(devices.find("tbox-017"))
            .thenReturn(Optional.of(new DeviceRecord("tbox-017", "p1", "r1", "prod", true)))
            .thenThrow(new RuntimeException("db down"));
        BootstrapTokenService tokens = mock(BootstrapTokenService.class);
        when(tokens.issue(any(), any())).thenReturn(new BootstrapTokenService.IssuedToken(
            "jwt", Instant.parse("2026-12-19T01:00:00Z")));
        BootstrapService service = new BootstrapService(devices, tokens, properties);
        EndpointIdentity identity = new EndpointIdentity("tbox-017", "AA");
        Instant now = Instant.parse("2026-12-19T00:00:00Z");

        service.issue(identity, now);
        assertDoesNotThrow(() -> service.issue(identity, now.plusSeconds(1)));
    }

    @Test
    void missingDeviceIsRejected() {
        DeviceRepository devices = mock(DeviceRepository.class);
        when(devices.find("missing")).thenReturn(Optional.empty());
        BootstrapService service = new BootstrapService(devices, mock(BootstrapTokenService.class), properties);

        BootstrapException error = assertThrows(BootstrapException.class,
            () -> service.issue(new EndpointIdentity("missing", "AA"), Instant.parse("2026-12-19T00:00:00Z")));
        assertEquals(BootstrapException.Reason.DEVICE_NOT_FOUND, error.reason());
    }
}