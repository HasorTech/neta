/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class SslPemReaderTest {
    @Test
    public void privateKeyDecodingPreservesAllPaddingLengths() throws Exception {
        for (int length = 1; length <= 32; length++) {
            byte[] expected = bytes(length);
            ByteBuf decoded = SslPemReader.readPrivateKey(pem("PRIVATE KEY", expected));

            try {
                assertArrayEquals(expected, decoded.asByteArray(), "DER length " + length);
            } finally {
                decoded.free();
            }
        }
    }

    @Test
    public void certificateDecodingPreservesAllPaddingLengths() throws Exception {
        for (int length = 1; length <= 32; length++) {
            byte[] expected = bytes(length);
            ByteBuf[] decoded = SslPemReader.readCertificates(pem("CERTIFICATE", expected));

            try {
                assertEquals(1, decoded.length);
                assertArrayEquals(expected, decoded[0].asByteArray(), "DER length " + length);
            } finally {
                for (ByteBuf certificate : decoded) {
                    certificate.free();
                }
            }
        }
    }

    @Test
    public void fallbackPrivateKeyCanSignAnIndependentlyVerifiedMessage() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair pair = generator.generateKeyPair();

        ByteBuf decoded = SslPemReader.readPrivateKey(pem("PRIVATE KEY", pair.getPrivate().getEncoded()));

        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(decoded.asByteArray())));
            byte[] message = "TLS certificate signing".getBytes(StandardCharsets.US_ASCII);
            signature.update(message);
            byte[] signed = signature.sign();

            signature.initVerify(pair.getPublic());
            signature.update(message);
            assertTrue(signature.verify(signed));
        } finally {
            decoded.free();
        }
    }

    private static ByteArrayInputStream pem(String type, byte[] der) {
        String encoded = Base64.getMimeEncoder(64, new byte[] { '\r', '\n' }).encodeToString(der);
        return new ByteArrayInputStream(("-----BEGIN " + type + "-----\r\n" + encoded + "\r\n-----END " + type + "-----\r\n").getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] bytes(int length) {
        byte[] result = new byte[length];
        for (int i = 0; i < length; i++) {
            result[i] = (byte) (i * 67 + 1);
        }

        return result;
    }
}
