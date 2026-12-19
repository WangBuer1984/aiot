// aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java
package com.aiot.common.auth;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import java.security.interfaces.ECPrivateKey;
import java.util.Date;

/** 只有 aiot-bootstrap 持有私钥并使用本类。 */
public final class DeviceJwtIssuer {

    private final String kid;
    private final JWSSigner signer;

    public DeviceJwtIssuer(String kid, ECPrivateKey privateKey) {
        this.kid = kid;
        try {
            this.signer = new ECDSASigner(privateKey);
        } catch (JOSEException e) {
            throw new IllegalArgumentException("Private key is not usable for ES256", e);
        }
    }

    public String issue(DeviceClaims claims) {
        JWSHeader header = new JWSHeader.Builder(JWSAlgorithm.ES256).keyID(kid).type(JOSEObjectType.JWT).build();
        JWTClaimsSet body = new JWTClaimsSet.Builder()
            .subject(claims.endpointId())
            .claim("scope", claims.scope())
            .claim("productId", claims.productId())
            .claim("productRevision", claims.productRevision())
            .claim("aclVersion", claims.aclVersion())
            .jwtID(claims.jti())
            .expirationTime(Date.from(claims.expiresAt()))
            .build();
        SignedJWT jwt = new SignedJWT(header, body);
        try {
            jwt.sign(signer);
        } catch (JOSEException e) {
            throw new IllegalStateException("ES256 signing failed", e);
        }
        return jwt.serialize();
    }
}
