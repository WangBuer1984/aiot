// aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/BootstrapControllerTest.java
package com.aiot.bootstrap.web;

import com.aiot.bootstrap.service.BootstrapService;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class BootstrapControllerTest {

    private final BootstrapService service = mock(BootstrapService.class);
    private final MockMvc mvc = MockMvcBuilders
        .standaloneSetup(new BootstrapController(service))
        .addFilters(new TrustedEndpointFilter())
        .build();

    @Test
    void returnsBootstrapPayloadForTrustedIdentity() throws Exception {
        when(service.issue(any(), any())).thenReturn(
            new BootstrapResponse(java.util.List.of("lb.example.com:8883"), "jwt", 86400, 60, 1000, 500));

        mvc.perform(post("/v1/bootstrap/endpoint")
                .header("X-Endpoint-Id", "tbox-017")
                .header("X-Client-Cert-Serial", "AA"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.lbHosts[0]").value("lb.example.com:8883"))
            .andExpect(jsonPath("$.jwt").value("jwt"));
    }

    @Test
    void mapsDisabledDeviceToForbiddenAndDatabaseFailureToUnavailable() throws Exception {
        org.mockito.Mockito.doThrow(new com.aiot.bootstrap.service.BootstrapException(
                com.aiot.bootstrap.service.BootstrapException.Reason.DEVICE_DISABLED))
            .when(service).issue(any(), any());
        mvc.perform(post("/v1/bootstrap/endpoint").header("X-Endpoint-Id", "tbox-017"))
            .andExpect(status().isForbidden())
            .andExpect(jsonPath("$.reason").value("DEVICE_DISABLED"));

        org.mockito.Mockito.doThrow(new com.aiot.bootstrap.service.BootstrapException(
                com.aiot.bootstrap.service.BootstrapException.Reason.DATABASE_UNAVAILABLE))
            .when(service).issue(any(), any());
        mvc.perform(post("/v1/bootstrap/endpoint").header("X-Endpoint-Id", "tbox-017"))
            .andExpect(status().isServiceUnavailable())
            .andExpect(jsonPath("$.reason").value("DATABASE_UNAVAILABLE"));
    }

    @Test
    void rejectsDuplicateIdentityHeaders() throws Exception {
        mvc.perform(post("/v1/bootstrap/endpoint")
                .header("X-Endpoint-Id", "tbox-017")
                .header("X-Endpoint-Id", "tbox-018"))
            .andExpect(status().isForbidden());
    }

    @Test
    void rejectsMissingIdentityHeader() throws Exception {
        mvc.perform(post("/v1/bootstrap/endpoint"))
            .andExpect(status().isForbidden())
            .andExpect(jsonPath("$.reason").value("INVALID_ENDPOINT_IDENTITY"));
    }
}