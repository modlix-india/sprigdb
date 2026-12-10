package io.sprigdb.jdbc;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

/** SCRAM-SHA-256's client side (RFC 5802, RFC 7677), without channel binding. */
final class Scram {
    private final String user;
    private final String password;
    private final String cnonce;
    private String firstBare;
    private byte[] serverSignature;

    Scram(String user, String password) {
        this.user = user;
        this.password = password;
        byte[] b = new byte[18];
        new SecureRandom().nextBytes(b);
        cnonce = Base64.getEncoder().encodeToString(b);
    }

    byte[] first() {
        firstBare = "n=" + user.replace("=", "=3D").replace(",", "=2C") + ",r=" + cnonce;
        return ("n,," + firstBare).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hmac(byte[] key, String msg) throws GeneralSecurityException {
        Mac m = Mac.getInstance("HmacSHA256");
        m.init(new SecretKeySpec(key, "HmacSHA256"));
        return m.doFinal(msg.getBytes(StandardCharsets.UTF_8));
    }

    byte[] fin(byte[] serverFirstBytes) throws GeneralSecurityException {
        String serverFirst = new String(serverFirstBytes, StandardCharsets.UTF_8);
        String nonce = null, salt = null;
        int iters = 0;
        for (String part : serverFirst.split(",")) {
            if (part.startsWith("r=")) {
                nonce = part.substring(2);
            } else if (part.startsWith("s=")) {
                salt = part.substring(2);
            } else if (part.startsWith("i=")) {
                iters = Integer.parseInt(part.substring(2));
            }
        }
        if (nonce == null || !nonce.startsWith(cnonce) || salt == null || iters <= 0) {
            throw new GeneralSecurityException("a bad SCRAM challenge");
        }
        PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), Base64.getDecoder().decode(salt), iters, 256);
        byte[] salted = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded();
        byte[] clientKey = hmac(salted, "Client Key");
        byte[] stored = MessageDigest.getInstance("SHA-256").digest(clientKey);
        String withoutProof = "c=biws,r=" + nonce;
        String auth = firstBare + "," + serverFirst + "," + withoutProof;
        byte[] sig = hmac(stored, auth);
        byte[] proof = new byte[clientKey.length];
        for (int i = 0; i < proof.length; i++) {
            proof[i] = (byte) (clientKey[i] ^ sig[i]);
        }
        serverSignature = hmac(hmac(salted, "Server Key"), auth);
        return (withoutProof + ",p=" + Base64.getEncoder().encodeToString(proof)).getBytes(StandardCharsets.UTF_8);
    }

    boolean verify(byte[] serverFinal) {
        String s = new String(serverFinal, StandardCharsets.UTF_8);
        return s.startsWith("v=") && MessageDigest.isEqual(Base64.getDecoder().decode(s.substring(2)), serverSignature);
    }
}
