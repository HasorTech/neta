/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.codec.string.StringDuplex;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIf("nativeAvailableOrRequired")
class OpenSslPipelineTest {
    static boolean nativeAvailableOrRequired() {
        return Boolean.getBoolean("neta.test.openssl.native") || NativeLibraryResources.openSsl().versionString() != null;
    }

    @Test
    void reportsRuntimeVersionAndRejectsAnIncompatibleJniAbi() {
        assertTrue(NativeLibraryResources.openSsl().versionString().startsWith("OpenSSL 3."));
        assertNull(OpenSslNative.runtimeVersion(-1));
    }

    @ParameterizedTest
    @CsvSource({ "AUTO,false,TLSv1.3", "JSSE,false,TLSv1.3", "AUTO,true,TLSv1.3", "AUTO,false,DTLSv1.2" })
    void selectsOpenSslByDefaultAndHonorsJsseConfiguration(SslProvider provider, boolean customContext, String protocol) throws Exception {
        var client = clientConfig(protocol);
        assertEquals(SslProvider.AUTO, new SslConfig().getProvider());
        client.setProvider(provider);
        if (customContext) {
            var sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, SslCertHelper.createTrustManagerFactory(client, client.getKeyStore()).getTrustManagers(), null);
            client.setSslContext(sslContext);
        }
        Class<?> expected = provider == SslProvider.JSSE || customContext ? JdkSslContext.class : OpenSslContext.class;
        assertClientContext(client, expected);
    }

    @Test
    void preservesJsseTrustDerivedFromTheLocalPemIdentity() throws Exception {
        var client = serverConfig(SslProtocol.TLS_v1_3);
        client.setProvider(SslProvider.AUTO);
        assertClientContext(client, JdkSslContext.class);
    }

    private static void assertClientContext(SslConfig client, Class<?> expected) throws Exception {
        String protocol = client.getProtocols()[0];
        var server = serverConfig(protocol);
        server.setProvider(SslProvider.AUTO);

        var clientEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getData() instanceof SslHandshakeEvent, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            boolean datagram = StringUtils.equals(SslProtocol.DTLS_v1_2, protocol);
            var transport = datagram ? UdpProvider.newConfig() : TcpProvider.newConfig();
            if (transport instanceof UdpSoConfig udp) {
                udp.setRcvPacketSize(2048);
            }
            var listener = neta.bind(listenAddress(datagram), initializer(server), transport);
            var channel = neta.connectSync(listener.getLocalAddr(), initializer(client), transport);
            assertInstanceOf(OpenSslContext.class, expectHandshake(serverEvents, true));
            assertInstanceOf(expected, expectHandshake(clientEvents, true));
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @CsvSource({ "TLSv1.2,true", "TLSv1.2,false", "TLSv1.3,true", "TLSv1.3,false", "DTLSv1.2,true", "DTLSv1.2,false" })
    void negotiatesTransfersDataAndRenegotiatesWhenSupported(String protocol, boolean clientInitiates) throws Exception {
        var clientEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var closeNotifications = new LinkedBlockingQueue<SslContext>();
        var messages = new LinkedBlockingQueue<String>();
        var transport = SslProtocol.DTLS_v1_2.equals(protocol) ? UdpProvider.newConfig() : TcpProvider.newConfig();

        if (transport instanceof UdpSoConfig udp) {
            udp.setRcvPacketSize(2048);
        }

        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            neta.subscribeEvent(payload -> payload.getEvent().getData() instanceof SslCloseNotifyEvent, payload -> {
                closeNotifications.add(((SslCloseNotifyEvent) payload.getEvent().getData()).context());
            });
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text) {
                    messages.add(text);
                }
            });

            var listener = neta.bind(listenAddress(transport instanceof UdpSoConfig), initializer(serverConfig(protocol)), transport);
            NetChannel client = neta.connectSync(listener.getLocalAddr(), initializer(clientConfig(protocol)), transport);
            SslContext serverContext = expectHandshake(serverEvents, true);
            SslContext clientContext = expectHandshake(clientEvents, true);
            assertEquals(protocol, clientContext.getProtocol());
            assertEquals(protocol, serverContext.getProtocol());
            assertEquals("neta-openssl", clientContext.getApplicationProtocol());
            assertEquals("neta-openssl", serverContext.getApplicationProtocol());
            assertEquals("localhost", serverContext.getSniHostName());
            assertEquals(serverContext.getCipherSuite(), clientContext.getCipherSuite());
            assertTrue(clientContext.getPeerCertificates().length > 0);
            client.sendData("before\n").get(5, TimeUnit.SECONDS);
            assertEquals("before", messages.poll(5, TimeUnit.SECONDS));

            SslContext initiator = clientInitiates ? clientContext : serverContext;
            if (SslProtocol.TLS_v1_3.equals(protocol)) {
                assertThrows(UnsupportedOperationException.class, initiator::renegotiate);
                initiator.updateKeys();
                ((NetChannel) initiator.getChannel()).sendData("new keys\n").get(5, TimeUnit.SECONDS);
                assertEquals("new keys", messages.poll(5, TimeUnit.SECONDS));
                assertTrue(clientEvents.isEmpty());
                assertTrue(serverEvents.isEmpty());
            } else {
                assertThrows(UnsupportedOperationException.class, initiator::updateKeys);
                initiator.renegotiate();
                assertSame(clientContext, expectHandshake(clientEvents, false));
                assertSame(serverContext, expectHandshake(serverEvents, false));
                assertEquals("neta-openssl", clientContext.getApplicationProtocol());
                assertEquals("neta-openssl", serverContext.getApplicationProtocol());
                assertEquals("localhost", serverContext.getSniHostName());
            }

            ((NetChannel) serverContext.getChannel()).sendData("after\n").get(5, TimeUnit.SECONDS);
            assertEquals("after", messages.poll(5, TimeUnit.SECONDS));

            client.close().get(5, TimeUnit.SECONDS);
            assertSame(serverContext, closeNotifications.poll(5, TimeUnit.SECONDS));
            assertFalse(serverContext.isReady());
            assertFalse(clientContext.isReady());
            assertEquals(protocol, clientContext.getProtocol());
            assertEquals("neta-openssl", clientContext.getApplicationProtocol());
            assertEquals("localhost", clientContext.getSniHostName());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TLSv1.2", "DTLSv1.2" })
    void verifiesClientCertificates(String protocol) throws Exception {
        boolean datagram = SslProtocol.DTLS_v1_2.equals(protocol);
        var transport = datagram ? UdpProvider.newConfig() : TcpProvider.newConfig();
        if (transport instanceof UdpSoConfig udp) {
            udp.setRcvPacketSize(2048);
        }
        var serverConfig = serverConfig(protocol);
        serverConfig.setClientAuth(SslClientAuth.REQUIRE);
        serverConfig.setKeyStore(trustStore("/ssl/ca/ca.crt"));
        var clientConfig = clientConfig(protocol);
        clientConfig.setAuthType(SslAuthKeyType.PEM);
        clientConfig.setPemCertChain("ssl/client.crt");
        clientConfig.setPemPrivate("ssl/ca/client.pem");

        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var clientEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            var listener = neta.bind(listenAddress(datagram), initializer(serverConfig), transport);
            var channel = neta.connectSync(listener.getLocalAddr(), initializer(clientConfig), transport);
            expectHandshake(clientEvents, true);
            SslContext server = expectHandshake(serverEvents, true);
            var leaf = (X509Certificate) server.getPeerCertificates()[0];
            assertEquals("CN=demo-client.hasor.net", leaf.getSubjectX500Principal().getName());
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @EnumSource(value = SslProvider.class, names = { "JSSE", "OPEN_SSL" })
    void matchesUnicodeServerNameAgainstTheSameAsciiSni(SslProvider provider) throws Exception {
        var server = serverConfig(SslProtocol.TLS_v1_3);
        server.setProvider(provider);
        server.setSniHostName("faß.example.");
        var client = clientConfig(SslProtocol.TLS_v1_3);
        client.setSniHostName("xn--fa-hia.example");
        var events = new LinkedBlockingQueue<SslHandshakeEvent>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getData() instanceof SslHandshakeEvent, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                if (!event.context().isClient()) {
                    events.add(event);
                }
            });
            var listener = neta.bind(listenAddress(false), initializer(server), TcpProvider.newConfig());
            var channel = neta.connectSync(listener.getLocalAddr(), initializer(client), TcpProvider.newConfig());
            assertEquals("xn--fa-hia.example", expectHandshake(events, true).getSniHostName());
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void selectsDifferentCertificatesForTheNamesOnTheSameListener() throws Exception {
        String protocol = SslProtocol.TLS_v1_3;
        var serverConfig = sslConfig(protocol);
        serverConfig.setAuthType(SslAuthKeyType.JKS);
        serverConfig.setJksResource("ssl/san/server.p12");
        serverConfig.setKeyPassword("changeit");

        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var clientEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            var listener = neta.bind(listenAddress(false), initializer(serverConfig), TcpProvider.newConfig());
            for (String host : new String[] { "api.example.test", "www.example.test" }) {
                var clientConfig = sslConfig(protocol);
                clientConfig.setKeyStore(trustStore("/ssl/san/ca.crt"));
                clientConfig.setPeerHost(host);
                clientConfig.setEndpointAlgorithm("HTTPS");
                var channel = neta.connectSync(listener.getLocalAddr(), initializer(clientConfig), TcpProvider.newConfig());
                SslContext client = expectHandshake(clientEvents, true);
                SslContext server = expectHandshake(serverEvents, true);
                assertEquals(host, server.getSniHostName());
                var leaf = (X509Certificate) client.getPeerCertificates()[0];
                assertEquals("CN=" + host, leaf.getSubjectX500Principal().getName());
                assertEquals(leaf, server.getLocalCertificates()[0]);
                channel.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "wrong-san", "wrong-sni", "untrusted-ca", "empty-trust-store", "missing-client-certificate", "alpn-selector-failure" })
    void rejectsUnauthenticatedConnections(String scenario) throws Exception {
        String protocol = SslProtocol.TLS_v1_2;
        var server = serverConfig(protocol);
        var client = clientConfig(protocol);
        switch (scenario) {
            case "wrong-san":
                client.setPeerHost("different.example");
                client.setSniHostName("localhost");
                break;
            case "wrong-sni":
                server.setSniHostName("localhost");
                client.setSniHostName("different.example");
                break;
            case "untrusted-ca":
                client.setKeyStore(trustStore("/ssl/san/ca.crt"));
                break;
            case "empty-trust-store":
                var empty = KeyStore.getInstance(KeyStore.getDefaultType());
                empty.load(null, null);
                client.setKeyStore(empty);
                break;
            case "alpn-selector-failure":
                server.setAppProtocolSelector((channel, offered) -> {
                    throw new IllegalStateException("Rejected by the application selector");
                });
                break;
            case "missing-client-certificate":
                server.setClientAuth(SslClientAuth.REQUIRE);
                break;
            default:
                throw new IllegalArgumentException(scenario);
        }

        var completions = new LinkedBlockingQueue<SslHandshakeEvent>();
        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                if (event.isComplete()) {
                    completions.add(event);
                }
            });
            var listener = neta.bind(listenAddress(false), initializer(server), TcpProvider.newConfig());
            NetChannel channel = neta.connectSync(listener.getLocalAddr(), initializer(client), TcpProvider.newConfig());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!channel.isClose() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(channel.isClose(), scenario);
            assertTrue(completions.isEmpty(), scenario);
        }
    }

    @Test
    void keepsWholeDtlsClientHelloUntilTheOutputBufferFits() throws Exception {
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trustStore("/ssl/ca/ca.crt"));
        var parameters = new SSLParameters();
        parameters.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
        var settings = new OpenSslSettings(true, "localhost", 443, parameters, new String[0], null, (X509TrustManager) trust.getTrustManagers()[0]);
        var provider = NativeLibraryResources.openSsl();
        try (var engine = (OpenSslEngine) provider.createEngine(settings, null, () -> null, () -> null)) {
            var empty = ByteBuffer.allocate(0);
            var small = ByteBuffer.allocate(12);
            var overflow = engine.wrap(empty, small);
            assertEquals(SSLEngineResult.Status.BUFFER_OVERFLOW, overflow.getStatus());
            assertEquals(0, small.position());

            // A complete ClientHello has a 13-byte DTLS record header and handshake type 1.
            var packet = ByteBuffer.allocate(1200);
            var result = engine.wrap(empty, packet);
            assertEquals(SSLEngineResult.Status.OK, result.getStatus());
            assertEquals(SSLEngineResult.HandshakeStatus.NEED_UNWRAP, result.getHandshakeStatus());
            packet.flip();
            assertEquals(22, packet.get(0));
            assertEquals(packet.remaining() - 13, Short.toUnsignedInt(packet.getShort(11)));
            assertEquals(1, packet.get(13));
        }
    }

    @Test
    void retransmitsDtlsClientHelloAndReadsTwoRecordsFromOneDatagram() throws Exception {
        String protocol = SslProtocol.DTLS_v1_2;
        var transport = UdpProvider.newConfig();
        transport.setRcvPacketSize(2048);
        var address = listenAddress(true);
        var clientEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var messages = new LinkedBlockingQueue<String>();
        var clientDatagrams = new AtomicInteger();
        var applicationDatagrams = new AtomicInteger();
        var firstRecord = new CountDownLatch(1);
        var relayFailure = new AtomicReference<Throwable>();
        var receiving = new AtomicBoolean(true);

        try (var neta = new NetManager(); var relay = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            relay.setSoTimeout(200);
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                var event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text) {
                    messages.add(text);
                }
            });
            neta.bind(address, initializer(serverConfig(protocol)), transport);

            var forward = new Thread(() -> {
                InetSocketAddress client = null;
                byte[] bytes = new byte[2048];
                byte[] firstApplicationRecord = null;
                try {
                    var packet = new DatagramPacket(bytes, bytes.length);
                    while (receiving.get()) {
                        packet.setLength(bytes.length);
                        try {
                            relay.receive(packet);
                        } catch (SocketTimeoutException idle) {
                            continue;
                        }
                        if (address.equals(packet.getSocketAddress())) {
                            packet.setSocketAddress(client);
                        } else {
                            client = (InetSocketAddress) packet.getSocketAddress();
                            if (clientDatagrams.incrementAndGet() == 1) {
                                continue;
                            }
                            if (packet.getLength() > 0 && bytes[0] == 23) {
                                applicationDatagrams.incrementAndGet();
                                if (firstApplicationRecord == null) {
                                    firstApplicationRecord = Arrays.copyOf(bytes, packet.getLength());
                                    firstRecord.countDown();
                                    continue;
                                }
                                byte[] combined = Arrays.copyOf(firstApplicationRecord, firstApplicationRecord.length + packet.getLength());
                                System.arraycopy(bytes, 0, combined, firstApplicationRecord.length, packet.getLength());
                                firstApplicationRecord = null;
                                relay.send(new DatagramPacket(combined, combined.length, address));
                                continue;
                            }
                            packet.setSocketAddress(address);
                        }
                        relay.send(packet);
                    }
                } catch (Exception failure) {
                    relayFailure.set(failure);
                }
            }, "dtls-datagram-relay");
            forward.setDaemon(true);
            forward.start();

            try {
                NetChannel client = neta.connectSync(relay.getLocalSocketAddress(), initializer(clientConfig(protocol)), transport);
                assertEquals(protocol, expectHandshake(clientEvents, true, 15).getProtocol());
                assertEquals(protocol, expectHandshake(serverEvents, true, 15).getProtocol());
                assertTrue(clientDatagrams.get() > 1);

                client.sendData("first\n").get(5, TimeUnit.SECONDS);
                assertTrue(firstRecord.await(5, TimeUnit.SECONDS), "The relay did not receive the first application record");
                client.sendData("second\n").get(5, TimeUnit.SECONDS);
                assertEquals("first", messages.poll(5, TimeUnit.SECONDS), () -> "DTLS application datagrams relayed: " + applicationDatagrams + ", relay error: " + relayFailure.get());
                assertEquals("second", messages.poll(5, TimeUnit.SECONDS));
                assertEquals(2, applicationDatagrams.get());
                client.close().get(5, TimeUnit.SECONDS);
            } finally {
                receiving.set(false);
                forward.join(5000);
                assertFalse(forward.isAlive(), "The UDP relay did not stop");
            }
            assertNull(relayFailure.get());
        }
    }

    @ParameterizedTest
    @CsvSource({ "TLSv1.2,-tls1_2", "TLSv1.3,-tls1_3", "DTLSv1.2,-dtls1_2" })
    @EnabledIfSystemProperty(named = "neta.test.openssl.peer", matches = ".+")
    void exchangesDataWithAnIndependentOpenSslClient(String protocol, String switchName) throws Exception {
        boolean datagram = SslProtocol.DTLS_v1_2.equals(protocol);
        var transport = datagram ? UdpProvider.newConfig() : TcpProvider.newConfig();
        if (transport instanceof UdpSoConfig udp) {
            udp.setRcvPacketSize(2048);
        }
        var messages = new LinkedBlockingQueue<String>();
        var serverEvents = new LinkedBlockingQueue<SslHandshakeEvent>();
        var peerOutput = new LinkedBlockingQueue<String>();

        try (var neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                serverEvents.add((SslHandshakeEvent) payload.getEvent().getData());
            });
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text) {
                    messages.add(text);
                }
            });
            var listener = neta.bind(listenAddress(datagram), initializer(serverConfig(protocol)), transport);
            String peer = System.getProperty("neta.test.openssl.peer");
            String ca = Path.of(OpenSslPipelineTest.class.getResource("/ssl/ca/ca.crt").toURI()).toString();
            var process = new ProcessBuilder(peer, "s_client", switchName, "-connect", "127.0.0.1:" + listener.getListenPort(), "-servername", "localhost", "-verify_hostname", "localhost", "-verify_return_error", "-CAfile", ca, "-alpn", "neta-openssl", "-quiet").redirectError(ProcessBuilder.Redirect.INHERIT).start();
            var reader = new Thread(() -> {
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    lines.lines().forEach(peerOutput::add);
                } catch (java.io.IOException closed) {
                    // The test closes the subprocess after the exchange.
                }
            }, "openssl-peer-output");
            reader.setDaemon(true);
            reader.start();
            try {
                var context = expectHandshake(serverEvents, true);
                assertEquals(protocol, context.getProtocol());
                if (!SslProtocol.TLS_v1_3.equals(protocol)) {
                    context.renegotiate();
                    assertSame(context, expectHandshake(serverEvents, false));
                }
                process.getOutputStream().write("independent peer\n".getBytes(StandardCharsets.UTF_8));
                process.getOutputStream().flush();
                assertEquals("independent peer", messages.poll(5, TimeUnit.SECONDS));
                ((NetChannel) context.getChannel()).sendData("neta\n").get(5, TimeUnit.SECONDS);
                assertEquals("neta", peerOutput.poll(5, TimeUnit.SECONDS));
                context.getChannel().close().get(5, TimeUnit.SECONDS);
                assertTrue(process.waitFor(5, TimeUnit.SECONDS), "s_client did not receive close_notify");
                assertEquals(0, process.exitValue());
            } finally {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "TLSv1.2,-tls1_2", "TLSv1.3,-tls1_3", "DTLSv1.2,-dtls1_2" })
    @EnabledIfSystemProperty(named = "neta.test.openssl.peer", matches = ".+")
    void exchangesDataWithAnIndependentOpenSslServer(String protocol, String switchName) throws Exception {
        boolean datagram = SslProtocol.DTLS_v1_2.equals(protocol);
        var transport = datagram ? UdpProvider.newConfig() : TcpProvider.newConfig();
        if (transport instanceof UdpSoConfig udp) {
            udp.setRcvPacketSize(2048);
        }
        InetSocketAddress address = listenAddress(datagram);
        if (!datagram) {
            try (var reservation = new java.net.ServerSocket(0, 1, address.getAddress())) {
                address = new InetSocketAddress(address.getAddress(), reservation.getLocalPort());
            }
        }
        String peer = System.getProperty("neta.test.openssl.peer");
        String cert = Path.of(OpenSslPipelineTest.class.getResource("/ssl/ca/server.crt").toURI()).toString();
        String key = Path.of(OpenSslPipelineTest.class.getResource("/ssl/ca/server.pem").toURI()).toString();
        var process = new ProcessBuilder(peer, "s_server", switchName, "-naccept", "1", "-accept", "127.0.0.1:" + address.getPort(), "-cert", cert, "-key", key, "-alpn", "neta-openssl", "-client_renegotiation").redirectError(ProcessBuilder.Redirect.INHERIT).start();
        var output = new LinkedBlockingQueue<String>();
        var reader = new Thread(() -> {
            try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                lines.lines().forEach(output::add);
            } catch (java.io.IOException closed) {
                // The test closes the subprocess after the exchange.
            }
        }, "openssl-peer-server-output");
        reader.setDaemon(true);
        reader.start();

        try (var neta = new NetManager()) {
            assertTrue(awaitLine(output, "ACCEPT"), "OpenSSL server did not start");
            var events = new LinkedBlockingQueue<SslHandshakeEvent>();
            var messages = new LinkedBlockingQueue<String>();
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                events.add((SslHandshakeEvent) payload.getEvent().getData());
            });
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text) {
                    messages.add(text);
                }
            });

            NetChannel client = neta.connectSync(address, initializer(clientConfig(protocol)), transport);
            var context = expectHandshake(events, true);
            assertEquals(protocol, context.getProtocol());
            if (!SslProtocol.TLS_v1_3.equals(protocol)) {
                context.renegotiate();
                assertSame(context, expectHandshake(events, false));
            }
            client.sendData("neta-client\n").get(5, TimeUnit.SECONDS);
            assertTrue(awaitLine(output, "neta-client"), "OpenSSL server did not receive application data");

            process.getOutputStream().write("independent-server\n".getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
            assertEquals("independent-server", messages.poll(5, TimeUnit.SECONDS));
            client.close().get(5, TimeUnit.SECONDS);
            assertTrue(process.waitFor(5, TimeUnit.SECONDS), "s_server did not finish the connection");
            assertEquals(0, process.exitValue());
        } finally {
            process.destroyForcibly();
            process.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static boolean awaitLine(LinkedBlockingQueue<String> lines, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (long remaining = deadline - System.nanoTime(); remaining > 0; remaining = deadline - System.nanoTime()) {
            String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
            if (expected.equals(line)) {
                return true;
            }
        }
        return false;
    }

    static InetSocketAddress listenAddress(boolean datagram) throws SocketException {
        var address = new InetSocketAddress("127.0.0.1", 0);
        if (datagram) {
            // UDP listen handles currently expose the configured port.
            try (var reservation = new DatagramSocket(address)) {
                return (InetSocketAddress) reservation.getLocalSocketAddress();
            }
        }
        return address;
    }

    private static SslContext expectHandshake(LinkedBlockingQueue<SslHandshakeEvent> events, boolean initial) throws InterruptedException {
        return expectHandshake(events, initial, 5);
    }

    private static SslContext expectHandshake(LinkedBlockingQueue<SslHandshakeEvent> events, boolean initial, int seconds) throws InterruptedException {
        var start = events.poll(seconds, TimeUnit.SECONDS);
        assertNotNull(start, "Missing handshake START, initial=" + initial);
        assertTrue(start.isStart());
        assertEquals(initial, start.isInitial());
        var complete = events.poll(seconds, TimeUnit.SECONDS);
        assertNotNull(complete, "Missing handshake COMPLETE, initial=" + initial);
        assertTrue(complete.isComplete());
        assertEquals(initial, complete.isInitial());
        assertSame(start.context(), complete.context());
        return complete.context();
    }

    private static ProtoInitializer initializer(SslConfig config) {
        return context -> {
            context.addLast("ssl", new SslDuplex(config));
            context.addLastDecoder("line", new LineBasedFrameHandler(256));
            context.addLast("string", new StringDuplex());
        };
    }

    private static SslConfig serverConfig(String protocol) {
        var config = sslConfig(protocol);
        config.setAuthType(SslAuthKeyType.PEM);
        config.setPemCertChain("ssl/ca/server.crt");
        config.setPemPrivate("ssl/ca/server.pem");
        return config;
    }

    private static SslConfig clientConfig(String protocol) throws Exception {
        var config = sslConfig(protocol);
        config.setKeyStore(trustStore("/ssl/ca/ca.crt"));
        config.setEndpointAlgorithm("HTTPS");
        config.setPeerHost("localhost");
        return config;
    }

    private static KeyStore trustStore(String resource) throws Exception {
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream certificate = OpenSslPipelineTest.class.getResourceAsStream(resource)) {
            trust.setCertificateEntry("ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        return trust;
    }

    private static SslConfig sslConfig(String protocol) {
        var config = new SslConfig();
        config.setProvider(SslProvider.OPEN_SSL);
        config.setProtocols(new String[] { protocol });
        config.setAppProtocol(new String[] { "neta-openssl" });
        return config;
    }
}
