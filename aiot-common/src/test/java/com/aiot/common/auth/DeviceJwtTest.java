// aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java
package com.aiot.common.auth;

import com.aiot.common.auth.InvalidTokenException.Reason;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DeviceJwtTest {

    private static final Instant NOW = Instant.parse("2026-12-17T00:00:00Z");

    private KeyPair current;
    private DeviceJwtVerifier verifier;

    @BeforeEach
    void setUp() throws Exception {
        current = newKeyPair();
        verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("k1", (ECPublicKey) current.getPublic()));
    }

    @Test
    void verifiesTokenIssuedWithMatchingKidAndReturnsAllClaims() throws Exception {
        DeviceClaims claims = claims(NOW.plusSeconds(3600));
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims);

        assertEquals("tbox-m1", SignedJWT.parse(token).getJWTClaimsSet().getStringClaim("productId"));
        assertFalse(SignedJWT.parse(token).getJWTClaimsSet().getClaims().containsKey("tenantId"));
        assertEquals(claims, verifier.verify(token, NOW));
    }

    @Test
    void keepsOldKeyUsableDuringRotation() throws Exception {
        KeyPair next = newKeyPair();
        verifier.replaceKeys(Map.of(
            "k1", (ECPublicKey) current.getPublic(),
            "k2", (ECPublicKey) next.getPublic()
        ));
        DeviceClaims claims = claims(NOW.plusSeconds(60));

        assertEquals(claims, verifier.verify(new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims), NOW));
        assertEquals(claims, verifier.verify(new DeviceJwtIssuer("k2", (ECPrivateKey) next.getPrivate()).issue(claims), NOW));
    }

    @Test
    void rejectsExpiredToken() {
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims(NOW));

        assertEquals(Reason.EXPIRED, reasonOf(token));
    }

    @Test
    void rejectsUnknownKidAndForeignSignature() throws Exception {
        KeyPair foreign = newKeyPair();
        DeviceClaims claims = claims(NOW.plusSeconds(60));

        assertEquals(Reason.UNKNOWN_KEY, reasonOf(new DeviceJwtIssuer("k9", (ECPrivateKey) foreign.getPrivate()).issue(claims)));
        assertEquals(Reason.BAD_SIGNATURE, reasonOf(new DeviceJwtIssuer("k1", (ECPrivateKey) foreign.getPrivate()).issue(claims)));
    }

    @Test
    void rejectsTamperedPayload() {
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims(NOW.plusSeconds(60)));
        String[] parts = token.split("\\.");
        String forgedBody = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
            new String(java.util.Base64.getUrlDecoder().decode(parts[1])).replace("tbox-017", "tbox-018").getBytes()
        );

        assertEquals(Reason.BAD_SIGNATURE, reasonOf(parts[0] + "." + forgedBody + "." + parts[2]));
    }

    @Test
    void rejectsHs256TokenSignedWithThePublicKeyBytes() throws Exception {
        SignedJWT forged = new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.HS256).keyID("k1").build(),
            new JWTClaimsSet.Builder().subject("tbox-017").expirationTime(Date.from(NOW.plusSeconds(60))).build()
        );
        forged.sign(new MACSigner(current.getPublic().getEncoded()));

        assertEquals(Reason.UNSUPPORTED_ALGORITHM, reasonOf(forged.serialize()));
    }

    @Test
    void rejectsGarbageAndUnsignedTokens() {
        assertEquals(Reason.MALFORMED, reasonOf("not-a-jwt"));
        assertEquals(Reason.MALFORMED, reasonOf("eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0Ym94LTAxNyJ9."));
    }

    @Test
    void roundTripsKeysThroughBase64Der() {
        ECPublicKey restored = EcKeys.publicKeyFromBase64(EcKeys.toBase64(current.getPublic()));
        ECPrivateKey restoredPrivate = EcKeys.privateKeyFromBase64(EcKeys.toBase64(current.getPrivate()));

        assertEquals(current.getPublic(), restored);
        assertEquals(current.getPrivate(), restoredPrivate);
        assertThrows(IllegalArgumentException.class, () -> EcKeys.publicKeyFromBase64("AAAA"));
    }

    private Reason reasonOf(String token) {
        return assertThrows(InvalidTokenException.class, () -> verifier.verify(token, NOW)).reason();
    }

    private static DeviceClaims claims(Instant expiresAt) {
        return new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 5L, "jti-0001", expiresAt);
    }

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }
}
