// aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java
package com.aiot.common.auth;

import com.aiot.common.auth.InvalidTokenException.Reason;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSVerifier;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import java.security.interfaces.ECPublicKey;
import java.text.ParseException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Broker 建连时的本地验签：只接受 ES256，按 Header 的 kid 选公钥，不访问任何存储。
 * 线程安全；{@link #replaceKeys} 整体替换公钥表，用于轮换。
 */
public final class DeviceJwtVerifier {

    private volatile Map<String, JWSVerifier> verifiersByKid = Map.of();

    public void replaceKeys(Map<String, ECPublicKey> publicKeysByKid) {
        Map<String, JWSVerifier> next = new HashMap<>();
        publicKeysByKid.forEach((kid, key) -> {
            try {
                next.put(kid, new ECDSAVerifier(key));
            } catch (JOSEException e) {
                throw new IllegalArgumentException("Public key " + kid + " is not usable for ES256", e);
            }
        });
        this.verifiersByKid = Map.copyOf(next);
    }

    public int keyCount() {
        return verifiersByKid.size();
    }

    public DeviceClaims verify(String token, Instant now) throws InvalidTokenException {
        SignedJWT jwt;
        JWTClaimsSet body;
        try {
            jwt = SignedJWT.parse(token);
            body = jwt.getJWTClaimsSet();
        } catch (ParseException | RuntimeException e) {
            throw new InvalidTokenException(Reason.MALFORMED);
        }
        // 先固定算法再选密钥，杜绝 alg=none 与 HS256 以公钥作共享密钥的混淆攻击
        if (!JWSAlgorithm.ES256.equals(jwt.getHeader().getAlgorithm())) {
            throw new InvalidTokenException(Reason.UNSUPPORTED_ALGORITHM);
        }
        String kid = jwt.getHeader().getKeyID();
        JWSVerifier verifier = kid == null ? null : verifiersByKid.get(kid);
        if (verifier == null) {
            throw new InvalidTokenException(Reason.UNKNOWN_KEY);
        }
        try {
            if (!jwt.verify(verifier)) {
                throw new InvalidTokenException(Reason.BAD_SIGNATURE);
            }
        } catch (JOSEException e) {
            throw new InvalidTokenException(Reason.BAD_SIGNATURE);
        }
        if (body.getExpirationTime() == null || !now.isBefore(body.getExpirationTime().toInstant())) {
            throw new InvalidTokenException(Reason.EXPIRED);
        }
        try {
            String endpointId = body.getSubject();
            String scope = body.getStringClaim("scope");
            String productId = body.getStringClaim("productId");
            String productRevision = body.getStringClaim("productRevision");
            Long aclVersion = body.getLongClaim("aclVersion");
            String jti = body.getJWTID();
            if (isBlank(endpointId) || isBlank(scope)
                || isBlank(productId) || isBlank(productRevision) || aclVersion == null || isBlank(jti)) {
                throw new InvalidTokenException(Reason.MISSING_CLAIM);
            }
            return new DeviceClaims(
                endpointId, scope, productId, productRevision, aclVersion, jti, body.getExpirationTime().toInstant()
            );
        } catch (ParseException e) {
            throw new InvalidTokenException(Reason.MISSING_CLAIM);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
