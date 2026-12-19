// aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapController.java
package com.aiot.bootstrap.web;

import com.aiot.bootstrap.service.BootstrapException;
import com.aiot.bootstrap.service.BootstrapService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;

@RestController
public class BootstrapController {

    private final BootstrapService service;

    public BootstrapController(BootstrapService service) {
        this.service = service;
    }

    @PostMapping("/v1/bootstrap/endpoint")
    public BootstrapResponse endpoint(HttpServletRequest request) {
        EndpointIdentity identity = (EndpointIdentity) request.getAttribute(TrustedEndpointFilter.ATTRIBUTE);
        if (identity == null) {
            throw new BootstrapException(BootstrapException.Reason.INVALID_ENDPOINT_IDENTITY);
        }
        return service.issue(identity, Instant.now());
    }

    @ExceptionHandler(BootstrapException.class)
    public ResponseEntity<Map<String, String>> handle(BootstrapException error) {
        HttpStatus status = switch (error.reason()) {
            case DATABASE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.FORBIDDEN;
        };
        return ResponseEntity.status(status).body(Map.of("reason", error.reason().name()));
    }
}