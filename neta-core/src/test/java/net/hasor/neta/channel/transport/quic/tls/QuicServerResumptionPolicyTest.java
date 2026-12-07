/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.net.Socket;
import java.security.*;
import java.security.cert.X509Certificate;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicServerResumptionPolicyTest {
    @Test
    void invalidBinderDoesNotInvokeCredentialPolicyOrConsumeTicket() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHello();
            byte[] invalid = hello.clone();
            invalid[invalid.length - 1] ^= 1;
            QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> fixture.server().processClientHello(invalid));
            assertEquals(51, QuicTlsAlertException.forHandshakeFailure(alert));
            assertEquals(0, fixture.manager.choices.get());
            try (QuicResumptionCache.Session remaining = fixture.cache.find(QuicVersion.VERSION_1, fixture.ticket)) {
                assertNotNull(remaining);
            }
            QuicTlsEngine server = fixture.server();
            assertTrue(server.processClientHello(hello));
            assertTrue(server.isSessionResumed());
            assertTrue(fixture.manager.choices.get() > 0);
        }
    }

    @Test
    void changedKeyManagerSelectionCannotBeBypassedByEnumeratingOldAlias() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHello();
            fixture.manager.allowed = false;
            QuicTlsEngine server = fixture.server();
            QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello));
            assertEquals(40, QuicTlsAlertException.forHandshakeFailure(failure));
            assertFalse(server.isSessionResumed());
            try (QuicResumptionCache.Session remaining = fixture.cache.find(QuicVersion.VERSION_1, fixture.ticket)) {
                assertNotNull(remaining);
            }
        }
    }

    @Test
    void selectingNewPreferredKeyTypeFallsBackToFullHandshake() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHello();
            fixture.manager.preferEc = true;
            QuicTlsEngine server = fixture.server();
            assertTrue(server.processClientHello(hello));
            assertFalse(server.isSessionResumed());
            assertEquals("EC", server.getLocalCertChain()[0].getPublicKey().getAlgorithm());
        }
    }

    @Test
    void pskDheDoesNotRequireSignatureAlgorithms() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHelloWithoutSignatures();
            QuicTlsEngine server = fixture.server();
            assertTrue(server.processClientHello(hello));
            assertTrue(server.isSessionResumed());
        }
    }

    @Test
    void missingSignatureAlgorithmsStillFailsWhenTicketIsUnknown() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHelloWithoutSignatures();
            try (QuicResumptionCache.Session ignored = fixture.cache.take(QuicVersion.VERSION_1, fixture.ticket)) {
                QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> fixture.server().processClientHello(hello));
                assertEquals(109, QuicTlsAlertException.forHandshakeFailure(failure));
            }
        }
    }

    @Test
    void pskWithoutSignaturesStillHonorsKeyManagerChoice() throws Exception {
        try (Fixture fixture = new Fixture()) {
            byte[] hello = fixture.clientHelloWithoutSignatures();
            fixture.manager.allowed = false;
            QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> fixture.server().processClientHello(hello));
            assertEquals(109, QuicTlsAlertException.forHandshakeFailure(failure));
        }
    }

    private static final class Fixture implements AutoCloseable {
        final byte[]              ticket = new byte[32];
        final byte[]              psk    = new byte[32];
        final QuicResumptionCache cache  = new QuicResumptionCache(4);
        final SslCertConfig       clientConfig;
        final SslCertConfig       serverConfig;
        final PolicyManager       manager;
        final QuicTlsCredentials  credentials;

        Fixture() throws Exception {
            new SecureRandom().nextBytes(this.ticket);
            new SecureRandom().nextBytes(this.psk);
            this.clientConfig = QuicTlsTestSupport.clientConfig();
            SslCertConfig direct = QuicTlsTestSupport.serverConfig();
            this.manager = new PolicyManager(direct.getCertChainDirect(), direct.getPrivateKeyDirect());
            KeyManagerFactory factory = new KeyManagerFactory(new KeyManagerFactorySpi() {
                @Override
                protected void engineInit(KeyStore store, char[] password) {
                }

                @Override
                protected void engineInit(ManagerFactoryParameters parameters) {
                }

                @Override
                protected KeyManager[] engineGetKeyManagers() {
                    return new KeyManager[] { manager };
                }
            }, new Provider("test-provider", "1", "test") {
            }, "test") {
            };
            factory.init((KeyStore) null, null);
            this.serverConfig = new SslCertConfig();
            this.serverConfig.setAppProtocol(new String[] { "neta-quic-test" });
            this.serverConfig.setKeyManagerFactory(factory);
            this.credentials = QuicTlsCredentials.load(this.serverConfig);
            QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, this.ticket, this.psk, 60, 1, this.clientConfig, "localhost", 443, "neta-quic-test", this.manager.chain, null);
            this.cache.put(QuicVersion.VERSION_1, this.ticket, this.psk, 60, 1, this.serverConfig, "localhost", 443, "neta-quic-test", null, this.manager.chain);
        }

        byte[] clientHello() throws Exception {
            QuicTlsEngine client = QuicTlsTestSupport.engine(this.clientConfig, new QuicSoConfig(), null, true, "localhost");
            client.setResumptionPeerPort(443);
            return client.generateClientHello();
        }

        byte[] clientHelloWithoutSignatures() throws Exception {
            QuicTlsEngine client = QuicTlsTestSupport.engine(this.clientConfig, new QuicSoConfig(), null, true, "localhost");
            client.setResumptionPeerPort(443);
            byte[] hello = client.generateClientHello();
            int extensions = 4 + 2 + 32 + 1;
            extensions += 2 + ((hello[extensions] & 255) << 8 | hello[extensions + 1] & 255);
            extensions += 1 + (hello[extensions] & 255);
            int first = extensions + 2;
            int start = first;
            while (((hello[start] & 255) << 8 | hello[start + 1] & 255) != 13) {
                start += 4 + ((hello[start + 2] & 255) << 8 | hello[start + 3] & 255);
            }
            int length = 4 + ((hello[start + 2] & 255) << 8 | hello[start + 3] & 255);
            byte[] modified = new byte[hello.length - length];
            System.arraycopy(hello, 0, modified, 0, start);
            System.arraycopy(hello, start + length, modified, start, hello.length - start - length);
            int bodyLength = modified.length - 4;
            modified[1] = (byte) (bodyLength >>> 16);
            modified[2] = (byte) (bodyLength >>> 8);
            modified[3] = (byte) bodyLength;
            int extensionLength = modified.length - first;
            modified[extensions] = (byte) (extensionLength >>> 8);
            modified[extensions + 1] = (byte) extensionLength;
            // The fixture owns the PSK and can re-sign the changed ClientHello.
            MessageDigest transcript = MessageDigest.getInstance("SHA-256");
            transcript.update(modified, 0, modified.length - 35);
            byte[] binder = QuicResumptionSecrets.binder(this.psk, transcript.digest());
            System.arraycopy(binder, 0, modified, modified.length - binder.length, binder.length);
            java.util.Arrays.fill(binder, (byte) 0);
            return modified;
        }

        QuicTlsEngine server() throws Exception {
            QuicTlsEngine server = QuicTlsTestSupport.engine(this.serverConfig, new QuicSoConfig(), null, false, null, QuicVersion.V1, 0, this.credentials);
            server.setServerResumptionCache(this.cache);
            server.setResumptionLocalPort(443);
            return server;
        }

        @Override
        public void close() {
            this.cache.close();
        }
    }

    private static final class PolicyManager implements X509KeyManager {
        final    X509Certificate[] chain;
        final    PrivateKey        key;
        final    X509Certificate[] ecChain;
        final    PrivateKey        ecKey;
        final    AtomicInteger     choices = new AtomicInteger();
        volatile boolean           allowed = true;
        volatile boolean           preferEc;

        PolicyManager(X509Certificate[] chain, PrivateKey key) throws Exception {
            this.chain = chain;
            this.key = key;
            var generator = java.security.KeyPairGenerator.getInstance("EC");
            generator.initialize(new java.security.spec.ECGenParameterSpec("secp256r1"));
            var pair = generator.generateKeyPair();
            var subject = new javax.security.auth.x500.X500Principal("CN=localhost");
            var builder = new org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder(subject, java.math.BigInteger.ONE, new java.util.Date(0), new java.util.Date(2208988800000L), subject, pair.getPublic());
            var signer = new org.bouncycastle.operator.jcajce.JcaContentSignerBuilder("SHA256withECDSA").build(pair.getPrivate());
            this.ecChain = new X509Certificate[] { new org.bouncycastle.cert.jcajce.JcaX509CertificateConverter().getCertificate(builder.build(signer)) };
            this.ecKey = pair.getPrivate();
        }

        @Override
        public String[] getClientAliases(String type, Principal[] issuers) {
            return null;
        }

        @Override
        public String chooseClientAlias(String[] types, Principal[] issuers, Socket socket) {
            return null;
        }

        @Override
        public String[] getServerAliases(String type, Principal[] issuers) {
            return "RSA".equals(type) ? new String[] { "identity" } : "EC".equals(type) ? new String[] { "ec" } : null;
        }

        @Override
        public String chooseServerAlias(String type, Principal[] issuers, Socket socket) {
            this.choices.incrementAndGet();
            if (!this.allowed) {
                return null;
            }
            if (this.preferEc && "EC".equals(type)) {
                return "ec";
            }
            return "RSA".equals(type) ? "identity" : null;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return "identity".equals(alias) ? this.chain.clone() : "ec".equals(alias) ? this.ecChain.clone() : null;
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return "identity".equals(alias) ? this.key : "ec".equals(alias) ? this.ecKey : null;
        }
    }
}
