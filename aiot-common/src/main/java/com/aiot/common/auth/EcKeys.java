// aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java
package com.aiot.common.auth;

import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyFactory;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/** P-256 密钥与 Base64(DER) 文本互转：公钥为 X.509 SubjectPublicKeyInfo，私钥为 PKCS#8。 */
public final class EcKeys {

    private EcKeys() {}

    public static ECPublicKey publicKeyFromBase64(String base64Der) {
        try {
            byte[] der = Base64.getDecoder().decode(base64Der.trim());
            return (ECPublicKey) KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(der));
        } catch (GeneralSecurityException | IllegalArgumentException | ClassCastException e) {
            throw new IllegalArgumentException("Not a Base64 X.509 EC public key", e);
        }
    }

    public static ECPrivateKey privateKeyFromBase64(String base64Der) {
        try {
            byte[] der = Base64.getDecoder().decode(base64Der.trim());
            return (ECPrivateKey) KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(der));
        } catch (GeneralSecurityException | IllegalArgumentException | ClassCastException e) {
            throw new IllegalArgumentException("Not a Base64 PKCS#8 EC private key", e);
        }
    }

    public static String toBase64(Key key) {
        return Base64.getEncoder().encodeToString(key.getEncoded());
    }
}
