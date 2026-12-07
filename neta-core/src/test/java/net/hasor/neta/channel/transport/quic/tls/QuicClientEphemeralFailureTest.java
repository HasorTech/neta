/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.security.GeneralSecurityException;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicClientEphemeralFailureTest {
    @Test
    void clientHelloEncodingFailureErasesGeneratedPrivateScalar() throws Exception {
        var config = new SslCertConfig();
        config.setAppProtocol(new String[] { "x".repeat(256) });
        var client = new CapturingClient(config);
        assertThrows(IllegalArgumentException.class, client::generateClientHello);
        assertNotNull(client.scalar, "the failure must occur after scalar generation");
        assertArrayEquals(new byte[32], client.scalar);
        assertFalse(client.hasX25519Scalar());
    }

    @Test
    void invalidServerHelloErasesPreviouslyGeneratedPrivateScalar() throws Exception {
        var client = new CapturingClient(new SslCertConfig());
        client.generateClientHello();
        byte[] scalar = client.scalar;
        assertNotNull(scalar);
        assertFalse(java.util.Arrays.equals(new byte[32], scalar));

        QuicTlsAlertException error = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(new byte[] { 2, 0, 0, 1, 0 }));
        assertEquals(50, QuicTlsAlertException.forHandshakeFailure(error));
        assertArrayEquals(new byte[32], scalar);
        assertFalse(client.hasX25519Scalar());
    }

    private static final class CapturingClient extends QuicTlsEngine {
        private byte[] scalar;

        CapturingClient(SslCertConfig config) throws GeneralSecurityException {
            super(config, QuicTlsTestSupport.localParameters(new QuicSoConfig()), null, true, "localhost", QuicVersion.V1, 0, null);
        }

        @Override
        byte[] generateX25519Scalar() {
            scalar = super.generateX25519Scalar();
            return scalar;
        }
    }
}
