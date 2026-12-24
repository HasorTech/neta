/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpenSslEngineProviderTest {
    @ParameterizedTest
    @ValueSource(strings = { "TLSv1.2", "TLSv1.3", "DTLSv1.2" })
    void standaloneEngineWritesClientHello(String protocol) throws Exception {
        var provider = new OpenSslEngineProvider();
        provider.requireAvailable();
        assertTrue(provider.versionString().startsWith("OpenSSL 3."));
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init((KeyStore) null);
        var parameters = new SSLParameters();
        parameters.setProtocols(new String[] { protocol });
        var settings = new OpenSslSettings(true, "localhost", 443, parameters, new String[0], null, (X509TrustManager) trust.getTrustManagers()[0]);
        try (var engine = (OpenSslEngine) provider.createEngine(settings, null, () -> "HTTPS", () -> null)) {
            var packet = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            var result = engine.wrap(ByteBuffer.allocate(0), packet);
            assertEquals(SSLEngineResult.Status.OK, result.getStatus());
            assertEquals(SSLEngineResult.HandshakeStatus.NEED_UNWRAP, result.getHandshakeStatus());
            assertEquals(22, packet.get(0)); // Handshake record
            assertEquals(1, packet.get(protocol.startsWith("DTLS") ? 13 : 5)); // ClientHello
        }
    }
}
