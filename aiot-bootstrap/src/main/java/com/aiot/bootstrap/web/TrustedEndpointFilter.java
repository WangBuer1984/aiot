// aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/TrustedEndpointFilter.java
package com.aiot.bootstrap.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * 只信任入口 LB 注入的身份头。LB 必须剥离终端自带的同名头，Bootstrap 只部署在 LB 之后；
 * 缺失或非法时拒绝请求，不回退到证书序列号或其他猜测。
 */
@Component
public class TrustedEndpointFilter extends OncePerRequestFilter {

    public static final String ENDPOINT_HEADER = "X-Endpoint-Id";
    public static final String SERIAL_HEADER = "X-Client-Cert-Serial";
    public static final String ATTRIBUTE = "aiot.endpoint.identity";

    private static final Pattern ENDPOINT_ID = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    public Optional<EndpointIdentity> identityFrom(String endpointId, String serial) {
        if (endpointId == null || !ENDPOINT_ID.matcher(endpointId).matches()) {
            return Optional.empty();
        }
        return Optional.of(new EndpointIdentity(endpointId, serial == null ? "" : serial));
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith("/v1/bootstrap/");
    }

    @Override
    protected void doFilterInternal(
        HttpServletRequest request, HttpServletResponse response, FilterChain chain
    ) throws ServletException, IOException {
        if (request.getHeaders(ENDPOINT_HEADER).hasMoreElements()
            && java.util.Collections.list(request.getHeaders(ENDPOINT_HEADER)).size() != 1) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            response.setContentType("application/json");
            response.getWriter().write("{\"reason\":\"INVALID_ENDPOINT_IDENTITY\"}");
            return;
        }
        Optional<EndpointIdentity> identity = identityFrom(
            request.getHeader(ENDPOINT_HEADER), request.getHeader(SERIAL_HEADER));
        if (identity.isEmpty()) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            response.setContentType("application/json");
            response.getWriter().write("{\"reason\":\"INVALID_ENDPOINT_IDENTITY\"}");
            return;
        }
        request.setAttribute(ATTRIBUTE, identity.get());
        chain.doFilter(request, response);
    }
}