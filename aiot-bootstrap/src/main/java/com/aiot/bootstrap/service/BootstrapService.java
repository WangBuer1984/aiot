// aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.config.BootstrapProperties;
import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.bootstrap.repository.DeviceRepository;
import com.aiot.bootstrap.web.BootstrapResponse;
import com.aiot.bootstrap.web.EndpointIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** 换票主流程：查设备档案、核对启用状态、签发 JWT。数据库短暂不可用时用未过期缓存兜底。 */
public final class BootstrapService {

    private static final Logger log = LoggerFactory.getLogger(BootstrapService.class);

    private record CachedDevice(DeviceRecord device, Instant expiresAt) {}

    private final DeviceRepository devices;
    private final BootstrapProperties properties;
    private final Supplier<BootstrapTokenService> tokens;
    private final ConcurrentHashMap<String, CachedDevice> cache = new ConcurrentHashMap<>();

    public BootstrapService(
        DeviceRepository devices, BootstrapTokenService tokens, BootstrapProperties properties
    ) {
        this(devices, properties, () -> tokens);
    }

    public BootstrapService(
        DeviceRepository devices, BootstrapProperties properties, Supplier<BootstrapTokenService> tokens
    ) {
        this.devices = devices;
        this.properties = properties;
        this.tokens = tokens;
    }

    public BootstrapResponse issue(EndpointIdentity identity, Instant now) {
        DeviceRecord device = findDevice(identity.endpointId(), now);
        if (!device.enabled()) {
            throw new BootstrapException(BootstrapException.Reason.DEVICE_DISABLED);
        }
        BootstrapTokenService.IssuedToken issued = tokens.get().issue(device, now);
        long ttlSeconds = Math.max(0L, java.time.Duration.between(now, issued.expiresAt()).toSeconds());
        return new BootstrapResponse(
            properties.entryHosts(), issued.jwt(), ttlSeconds,
            properties.keepAliveSeconds(), properties.retryAfterMs(), properties.jitterMs());
    }

    private DeviceRecord findDevice(String endpointId, Instant now) {
        CachedDevice cached = cache.get(endpointId);
        if (cached != null && cached.expiresAt().isAfter(now)) {
            return cached.device();
        }
        try {
            DeviceRecord device = devices.find(endpointId)
                .orElseThrow(() -> new BootstrapException(BootstrapException.Reason.DEVICE_NOT_FOUND));
            cache.put(endpointId, new CachedDevice(device, now.plus(properties.cacheTtl())));
            return device;
        } catch (BootstrapException e) {
            throw e;
        } catch (org.springframework.dao.DataAccessException databaseError) {
            CachedDevice stale = cache.get(endpointId);
            if (stale != null && stale.expiresAt().isAfter(now)) {
                log.warn("Device lookup failed, using cached record for {}: {}", endpointId, databaseError.toString());
                return stale.device();
            }
            throw new BootstrapException(BootstrapException.Reason.DATABASE_UNAVAILABLE);
        }
    }
}