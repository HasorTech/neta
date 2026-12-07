/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl.tcp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static net.hasor.neta.codec.AbstractSoTest.*;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Verifies that a Neta TLS channel emits a proper TLS {@code close_notify} alert
 * before the TCP connection is torn down when {@link NetChannel#close()} is called.
 * <h3>Detection strategy</h3>
 * Both sides use Neta TLS. The server records the actual {@link SslCloseNotifyEvent}
 * before its terminal close callback. Readiness after terminal cleanup does not
 * distinguish a received TLS alert from an abrupt transport close.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-05
 */
public class TcpSslCloseNotifyTest extends AbstractSslTest {
    private NetManager neta;

    @BeforeEach
    public void createManager() {
        this.neta = new NetManager(globalConf());
    }

    @AfterEach
    public void closeManager() throws IOException {
        if (this.neta != null) {
            this.neta.shutdown();
        }
    }

    private static void awaitHandshake(SslContext client, SslContext server) throws InterruptedException {
        long started = System.nanoTime();
        while (!client.isReady() || !server.isReady()) {
            if (System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(5)) {
                fail("TLS handshake did not complete within 5 seconds: client=" + client.isReady() + ", server=" + server.isReady());
            }
            Thread.sleep(10);
        }
    }

    /**
     * Records the peer's TLS closure alert independently of terminal cleanup.
     */
    private static ProtoInitializer buildServerProto(SslConfig sslConf, AtomicBoolean closeNotifyReceived, CountDownLatch closeLatch) {
        ProtoHandler<String, String> serverHandler = new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SslCloseNotifyEvent) {
                    closeNotifyReceived.set(true);
                }
                return true;
            }

            @Override
            public void onClose(ProtoContext context) {
                closeLatch.countDown();
            }
        };
        return SoSslUtils.tcpSslSocketProtoStack(sslConf, serverHandler);
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localTls13InputShutdownKeepsOutputUsable() throws Throwable {
        this.verifyLocalInputShutdown(SslProtocol.TLS_v1_3);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localTls12InputShutdownKeepsOutputUsable() throws Throwable {
        this.verifyLocalInputShutdown(SslProtocol.TLS_v1_2);
    }

    private void verifyLocalInputShutdown(String protocol) throws Throwable {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort());
        SslConfig ssl = SoSslUtils.sslConfig(protocol);
        TcpSoConfig tcp = tcpConfig(128, 4096);
        java.util.concurrent.BlockingQueue<String> received = new java.util.concurrent.LinkedBlockingQueue<>();
        CountDownLatch inputEnded = new CountDownLatch(1);

        NetListen listen = this.neta.bind(address, SoSslUtils.tcpSslSocketProtoStack(ssl, (context, src, dst) -> {
            while (src.hasMore())
                received.add(src.takeMessage());
            return ProtoStatus.Next;
        }), tcp);

        NetChannel client = this.neta.connectAsync(address, SoSslUtils.tcpSslSocketProtoStack(ssl, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                src.skipMessage(src.queueSize());
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    org.junit.jupiter.api.Assertions.assertTrue(((SoInputCloseEvent) event.getData()).isLocal());
                    inputEnded.countDown();
                }
                return true;
            }
        }), tcp).get();

        listen.waitAnyAccept();
        NetChannel server = (NetChannel) this.neta.getContext().findChannel(3);
        awaitHandshake(SslUtils.getSslContextFromRoot(client), SslUtils.getSslContextFromRoot(server));
        client.shutdownInput().get(5, TimeUnit.SECONDS);

        org.junit.jupiter.api.Assertions.assertTrue(inputEnded.await(5, TimeUnit.SECONDS));
        org.junit.jupiter.api.Assertions.assertTrue(client.isHalfClosed());
        client.sendData("after-input\n").get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertEquals("after-input", received.poll(5, TimeUnit.SECONDS));
        client.shutdownOutput().get(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls13OutputShutdownPreservesPeerResponseAndClosesAfterBothDirectionsEnd() throws Throwable {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort());
        SslConfig ssl = SoSslUtils.sslConfig(SslProtocol.TLS_v1_3);
        TcpSoConfig tcp = tcpConfig(128, 4096);
        CountDownLatch serverInputEnd = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(2);
        java.util.concurrent.BlockingQueue<String> replies = new java.util.concurrent.LinkedBlockingQueue<>();

        NetListen listen = this.neta.bind(address, SoSslUtils.tcpSslSocketProtoStack(ssl, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                src.skipMessage(src.queueSize());
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    serverInputEnd.countDown();
                }
                return true;
            }
        }), tcp);

        NetChannel client = this.neta.connectAsync(address, SoSslUtils.tcpSslSocketProtoStack(ssl, (context, src, dst) -> {
            while (src.hasMore())
                replies.add(src.takeMessage());
            return ProtoStatus.Next;
        }), tcp).get();

        listen.waitAnyAccept();
        NetChannel server = (NetChannel) this.neta.getContext().findChannel(3);
        client.onClose(ignored -> closed.countDown());
        server.onClose(ignored -> closed.countDown());
        awaitHandshake(SslUtils.getSslContextFromRoot(client), SslUtils.getSslContextFromRoot(server));
        client.shutdownOutput().get(5, TimeUnit.SECONDS);

        org.junit.jupiter.api.Assertions.assertTrue(serverInputEnd.await(5, TimeUnit.SECONDS));
        org.junit.jupiter.api.Assertions.assertTrue(client.isHalfClosed());
        org.junit.jupiter.api.Assertions.assertTrue(server.isHalfClosed());
        server.sendData("after-close\n").get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertEquals("after-close", replies.poll(5, TimeUnit.SECONDS));
        server.shutdownOutput().get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertTrue(closed.await(5, TimeUnit.SECONDS));
    }

    /**
     * Safe-close ({@code channel.close()}) on the Neta TLS client MUST send a
     * TLS {@code close_notify} alert to the server before the TCP connection closes.
     */
    @Test
    public void neta_client_safeClose_sends_closeNotify_tls12() throws Throwable {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        AtomicBoolean closeNotifyReceived = new AtomicBoolean();
        CountDownLatch serverCloseLatch = new CountDownLatch(1);

        NetListen listen = neta.bind(address, buildServerProto(sslConf, closeNotifyReceived, serverCloseLatch), tcpConf);

        // Client: Neta TLS
        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                return ProtoStatus.Next;
            }
        });
        NetChannel client = neta.connectAsync(address, clientProto, tcpConf).get();
        listen.waitAnyAccept();

        // Wait for TLS handshake on both sides
        SslContext clientSsl = SslUtils.getSslContextFromRoot(client);
        NetChannel serverSide = (NetChannel) neta.getContext().findChannel(3);
        SslContext serverSsl = SslUtils.getSslContextFromRoot(serverSide);

        awaitHandshake(clientSsl, serverSsl);

        // Safe-close: fires SoCloseEvent → SslDuplex → close_notify → then TCP FIN
        client.close();

        // Wait for server onClose
        boolean closed = serverCloseLatch.await(5, TimeUnit.SECONDS);
        assert closed : "server onClose never fired";

        assert closeNotifyReceived.get() : "TLS close_notify must arrive at server before TCP close (safe-close)";
    }

    /**
     * Force-close ({@code channel.closeNow()}) on the Neta TLS client MUST NOT
     * send a TLS {@code close_notify} — the TCP connection is torn down immediately.
     */
    @Test
    public void neta_client_forceClose_does_not_send_closeNotify_tls12() throws Throwable {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        AtomicBoolean closeNotifyReceived = new AtomicBoolean();
        CountDownLatch serverCloseLatch = new CountDownLatch(1);

        NetListen listen = neta.bind(address, buildServerProto(sslConf, closeNotifyReceived, serverCloseLatch), tcpConf);

        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                return ProtoStatus.Next;
            }
        });
        NetChannel client = neta.connectAsync(address, clientProto, tcpConf).get();
        listen.waitAnyAccept();

        SslContext clientSsl = SslUtils.getSslContextFromRoot(client);
        NetChannel serverSide = (NetChannel) neta.getContext().findChannel(3);
        SslContext serverSsl = SslUtils.getSslContextFromRoot(serverSide);

        awaitHandshake(clientSsl, serverSsl);

        // Force-close: skips SoCloseEvent, no close_notify, immediate TCP FIN
        client.closeNow();

        boolean closed = serverCloseLatch.await(5, TimeUnit.SECONDS);
        assert closed : "server onClose never fired";

        assert !closeNotifyReceived.get() : "force-close must NOT send TLS close_notify";
    }

    /**
     * A local plaintext request does not opt the remote endpoint into plaintext.
     * The default peer publishes close_notify and then closes its transport.
     */
    @Test
    public void neta_ssl_closeNotify_withoutPlaintextAgreement_closes_transport_tls12() throws Throwable {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        AtomicReference<SslCloseNotifyEvent> capturedEvent = new AtomicReference<>();
        CountDownLatch closeNotifyLatch = new CountDownLatch(1);

        // Server: captures SslCloseNotifyEvent when it arrives on the RCV pipeline
        ProtoInitializer serverProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == SslCloseNotifyEvent.class) {
                    capturedEvent.set((SslCloseNotifyEvent) event.getData());
                    closeNotifyLatch.countDown();
                }
                return true;
            }
        });
        NetListen listen = neta.bind(address, serverProto, tcpConf);

        // Client: standard TLS, no special close handling
        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                return ProtoStatus.Next;
            }
        });
        NetChannel client = neta.connectAsync(address, clientProto, tcpConf).get();
        listen.waitAnyAccept();

        // Wait for TLS handshake to complete on both sides
        SslContext clientSsl = SslUtils.getSslContextFromRoot(client);
        NetChannel serverSide = (NetChannel) neta.getContext().findChannel(3);
        SslContext serverSsl = SslUtils.getSslContextFromRoot(serverSide);

        awaitHandshake(clientSsl, serverSsl);

        CountDownLatch serverClosed = new CountDownLatch(1);
        serverSide.onClose(ignored -> serverClosed.countDown());
        // Only the client requested plaintext; the server retains its TLS-only policy.
        clientSsl.closeSSL();

        // Wait for server to receive SslCloseNotifyEvent
        boolean eventReceived = closeNotifyLatch.await(5, TimeUnit.SECONDS);
        assert eventReceived : "server did not receive SslCloseNotifyEvent within timeout";

        // KEY assertions:
        // 1. The event payload carries the server-side SslContext
        assert capturedEvent.get() != null : "SslCloseNotifyEvent must be captured";
        assert capturedEvent.get().context() == serverSsl : "event context must be the server SslContext";

        // 2. SSL layer is now closed on the server side
        assert !serverSsl.isReady() : "server isReady() must be false after receiving close_notify";

        // Wait past notification delivery rather than inspecting state during its callback.
        assert serverClosed.await(5, TimeUnit.SECONDS) : "TLS-only peer must finish transport closure";
    }

    /**
     * {@link SslContextBasic#closeSSL()} MUST transmit a TLS {@code close_notify}
     * alert to the peer. Both endpoints explicitly opt into plaintext so the
     * existing TCP connection remains usable after exchanging closure alerts.
     * <p>
     * After {@code closeSSL()} the client SSL layer is disabled
     * ({@code isReady()==false}) and the server must receive a
     * {@link SslCloseNotifyEvent} proving the close_notify bytes reached the wire.
     */
    @Test
    public void neta_closeSSL_sends_closeNotify_tls12() throws Throwable {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.TLS_v1_2);
        TcpSoConfig tcpConf = tcpConfig(128, 4096);

        AtomicReference<SslCloseNotifyEvent> capturedEvent = new AtomicReference<>();
        CountDownLatch closeNotifyLatch = new CountDownLatch(1);
        java.util.concurrent.BlockingQueue<String> serverReceived = new java.util.concurrent.LinkedBlockingQueue<>();
        java.util.concurrent.BlockingQueue<String> clientReceived = new java.util.concurrent.LinkedBlockingQueue<>();

        // Server: captures SslCloseNotifyEvent when it arrives on the RCV pipeline
        ProtoInitializer serverProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                while (rcvUp.hasMore())
                    serverReceived.offer(rcvUp.takeMessage());
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == SslCloseNotifyEvent.class) {
                    capturedEvent.set((SslCloseNotifyEvent) event.getData());
                    capturedEvent.get().context().closeSSL();
                    closeNotifyLatch.countDown();
                }
                return true;
            }
        });
        NetListen listen = neta.bind(address, serverProto, tcpConf);

        // Client: standard TLS
        ProtoInitializer clientProto = SoSslUtils.tcpSslSocketProtoStack(sslConf, new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown) {
                while (rcvUp.hasMore())
                    clientReceived.offer(rcvUp.takeMessage());
                return ProtoStatus.Next;
            }
        });
        NetChannel client = neta.connectAsync(address, clientProto, tcpConf).get();
        listen.waitAnyAccept();

        // Wait for TLS handshake to complete on both sides
        SslContext clientSsl = SslUtils.getSslContextFromRoot(client);
        NetChannel serverSide = (NetChannel) neta.getContext().findChannel(3);
        SslContext serverSsl = SslUtils.getSslContextFromRoot(serverSide);

        awaitHandshake(clientSsl, serverSsl);

        // closeSSL(): sends close_notify then disables SSL (no TCP close)
        clientSsl.closeSSL();

        // Wait for server to receive SslCloseNotifyEvent
        boolean eventReceived = closeNotifyLatch.await(5, TimeUnit.SECONDS);
        assert eventReceived : "server did not receive SslCloseNotifyEvent — closeSSL() did not send close_notify";

        // KEY assertions:
        // 1. Server received the event with the correct SslContext
        assert capturedEvent.get() != null : "SslCloseNotifyEvent must be captured";
        assert capturedEvent.get().context() == serverSsl : "event context must be the server SslContext";

        // 2. Client SSL is now disabled
        assert !clientSsl.isReady() : "client isReady() must be false after closeSSL()";

        // 3. Server SSL layer is closed (received close_notify)
        assert !serverSsl.isReady() : "server isReady() must be false after receiving close_notify";

        client.sendData("plain-request\n").get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertEquals("plain-request", serverReceived.poll(5, TimeUnit.SECONDS));
        serverSide.sendData("plain-response\n").get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertEquals("plain-response", clientReceived.poll(5, TimeUnit.SECONDS));

        // 4. Both peers opted in; assert openness after a real plaintext round trip.
        assert !serverSide.isClose() : "TCP channel must remain open after closeSSL()";
        assert !client.isClose() : "client TCP channel must remain open after closeSSL()";
    }
}
