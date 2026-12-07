/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicClientAuthenticationFlightTest {
    @ParameterizedTest
    @CsvSource({ "valid,0", "signature,51", "missing-verify,10", "wrong-order,10", "bad-finished,51" })
    void validatesClientAuthenticationBeforeInstallingApplicationKeys(String change, int expectedAlert) throws Exception {
        SslCertConfig clientConfig = QuicTlsTestSupport.clientConfig();
        KeyStore clientKeys = KeyStore.getInstance("JKS");
        char[] password = "123456".toCharArray();
        try (InputStream input = getClass().getResourceAsStream("/ssl/jks/keystore.jks")) {
            clientKeys.load(input, password);
        }
        clientConfig.setKeyStore(clientKeys);
        clientConfig.setKeyPassword(String.valueOf(password));
        X509Certificate clientCert = (X509Certificate) clientKeys.getCertificate("certificatekey");
        SslCertConfig serverIdentity = QuicTlsTestSupport.serverConfig();
        SslConfig serverConfig = new SslConfig();
        serverConfig.setAppProtocol(serverIdentity.getAppProtocol());
        serverConfig.setCertChainDirect(serverIdentity.getCertChainDirect());
        serverConfig.setPrivateKeyDirect(serverIdentity.getPrivateKeyDirect());
        serverConfig.setClientAuth(SslClientAuth.REQUIRE);
        serverConfig.setTrustManagers(new TrustManager[] { new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
                if (chain.length != 1 || !chain[0].equals(clientCert)) {
                    throw new CertificateException("Client identity is not trusted");
                }
            }

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) {
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
        } });
        try (DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig options = new QuicSoConfig();
            options.setSslConfig(serverConfig);
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(false, options, local, peer.getLocalAddress(), false);
            handshake.deriveInitialKeys(new byte[8]);
            handshake.initTlsEngine();
            QuicTlsEngine client = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig(), null, true, "localhost");
            assertTrue(handshake.processServerInitial(packet(client.generateClientHello()), peer.getLocalAddress()));
            QuicTlsEngine server = handshake.getTlsEngine();
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            byte[] flight = client.clientHandshakeFlight();
            int certificateEnd = messageEnd(flight, 0);
            int verifyEnd = messageEnd(flight, certificateEnd);
            assertEquals(11, flight[0]);
            assertEquals(15, flight[certificateEnd]);
            assertEquals(20, flight[verifyEnd]);
            if (change.equals("signature")) {
                flight[verifyEnd - 1] ^= 1;
            } else if (change.equals("missing-verify")) {
                byte[] missing = new byte[certificateEnd + flight.length - verifyEnd];
                System.arraycopy(flight, 0, missing, 0, certificateEnd);
                System.arraycopy(flight, verifyEnd, missing, certificateEnd, flight.length - verifyEnd);
                flight = missing;
            } else if (change.equals("wrong-order")) {
                flight[0] = 20;
            } else if (change.equals("bad-finished")) {
                flight[flight.length - 1] ^= 1;
            }
            final byte[] candidate = flight;
            if (expectedAlert == 0) {
                assertTrue(handshake.processServerHandshake(packet(candidate), peer.getLocalAddress()));
                assertTrue(handshake.isEstablished());
            } else {
                QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> handshake.processServerHandshake(packet(candidate), peer.getLocalAddress()));
                assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(failure));
                assertFalse(handshake.isEstablished());
                assertFalse(handshake.canUseApplicationData());
            }
        }
    }

    private static QuicPacket.ParsedPacket packet(byte[] crypto) {
        QuicPacket.ParsedPacket packet = new QuicPacket.ParsedPacket();
        packet.scid = new byte[8];
        packet.payload = QuicControlFrames.buildCryptoFrame(0, crypto);
        return packet;
    }

    private static int messageEnd(byte[] flight, int offset) {
        int length = (flight[offset + 1] & 255) << 16 | (flight[offset + 2] & 255) << 8 | (flight[offset + 3] & 255);
        return offset + 4 + length;
    }
}
