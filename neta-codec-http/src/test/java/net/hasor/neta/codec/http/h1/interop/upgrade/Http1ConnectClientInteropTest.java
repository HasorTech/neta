/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslHandshakePhaseEnum;
import org.eclipse.jetty.io.AbstractConnection;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectClientInteropTest extends AbstractHttpTest {
    private static final byte[] GREETING  = "HTTP/1.1 599 tunnel bytes\r\n\u0000\u00ff".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] REJECTION = "HTTP/1.1 200 still an error body\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    private final InteropTls tls;
    private final boolean    oneSlot;

    public Http1ConnectClientInteropTest(boolean secure, boolean oneSlot) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.oneSlot = oneSlot;
    }

    @Test
    public void anySuccessfulConnectSwitchesToBidirectionalJettyTunnel() throws Exception {
        byte[] payload = new byte[65537];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31);
        }
        try (JettyPeer peer = new JettyPeer()) {
            for (HttpVersion version : versions()) {
                for (int status : new int[] { 200, 201, 204, 299 }) {
                    EchoTunnel tunnel;
                    try (NetaClient client = new NetaClient(peer.port())) {
                        client.connect(version, status);
                        FullHttpResponse response = client.response();
                        try {
                            assertEquals(status, response.status().code());
                            assertEquals(0, response.content().readableBytes());
                            assertEquals(version.text(), response.getString("X-Request-Version"));
                        } finally {
                            response.release();
                        }
                        tunnel = peer.tunnel();
                        client.expectRaw(GREETING);
                        client.sendRaw(payload);
                        client.expectRaw(payload);

                        assertEquals(payload.length, tunnel.received.get());
                        assertTrue(client.failures.isEmpty(), client.failures.toString());
                    }
                    tunnel.eof.get(5, TimeUnit.SECONDS);
                }
            }
            assertEquals(8, peer.requests.get());
            assertTrue(peer.failures.isEmpty(), peer.failures.toString());
        }
    }

    @Test
    public void peerCloseDeliversAllTunnelBytesBeforeInputClosed() throws Exception {
        byte[] tail = "GET /not-an-http-request HTTP/1.1\r\n\r\n\u0000\u0080\u00ff".getBytes(StandardCharsets.ISO_8859_1);
        try (JettyPeer peer = new JettyPeer()) {
            for (HttpVersion version : versions()) {
                try (NetaClient client = new NetaClient(peer.port())) {
                    client.connect(version, 200);
                    FullHttpResponse response = client.response();
                    try {
                        assertEquals(200, response.status().code());
                        assertEquals(0, response.content().readableBytes());
                    } finally {
                        response.release();
                    }
                    EchoTunnel tunnel = peer.tunnel();
                    client.expectRaw(GREETING);
                    tunnel.writeAndClose(tail).get(5, TimeUnit.SECONDS);
                    client.inputClosed.get(5, TimeUnit.SECONDS);
                    client.expectRaw(tail);

                    assertTrue(client.received.isEmpty(), "spurious HTTP objects after tunnel EOF");
                    assertTrue(client.failures.isEmpty(), client.failures.toString());
                }
            }
            assertEquals(2, peer.requests.get());
            assertTrue(peer.failures.isEmpty(), peer.failures.toString());
        }
    }

    @Test
    public void rejectedConnectKeepsResponseBodyFramingUntilPeerClose() throws Exception {
        try (JettyPeer peer = new JettyPeer()) {
            for (HttpVersion version : versions()) {
                for (int status : new int[] { 403, 407, 503 }) {
                    try (NetaClient client = new NetaClient(peer.port())) {
                        client.connect(version, status);
                        FullHttpResponse response = client.response();
                        try {
                            assertEquals(status, response.status().code());
                            byte[] content = new byte[response.content().readableBytes()];
                            response.content().getBytes(0, content);
                            assertArrayEquals(REJECTION, content);
                        } finally {
                            response.release();
                        }
                        client.closed.get(5, TimeUnit.SECONDS);

                        assertTrue(peer.tunnels.isEmpty(), "rejection switched into a tunnel");
                        assertTrue(client.received.isEmpty(), "response body escaped its HTTP message");
                        assertTrue(client.failures.isEmpty(), client.failures.toString());
                    }
                }
            }
            assertEquals(6, peer.requests.get());
            assertTrue(peer.failures.isEmpty(), peer.failures.toString());
        }
    }

    private static HttpVersion[] versions() {
        return new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 };
    }

    private final class JettyPeer implements AutoCloseable {
        private final Server                    server   = new Server();
        private final ServerConnector           connector;
        private final Queue<Throwable>          failures = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<EchoTunnel> tunnels  = new LinkedBlockingQueue<>();
        private final AtomicInteger             requests = new AtomicInteger();

        private JettyPeer() throws Exception {
            if (tls == null) {
                this.connector = new ServerConnector(this.server);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    base.setHandled(true);
                    try {
                        assertEquals("CONNECT", request.getMethod());
                        assertEquals("target.example:443", base.getHttpURI().getAuthority());
                        assertEquals("target.example:443", request.getHeader("Host"));
                        assertEquals(-1, request.getInputStream().read());
                        requests.incrementAndGet();
                        int status = Integer.parseInt(request.getHeader("X-Status"));
                        response.setStatus(status);
                        response.setHeader("X-Request-Version", request.getProtocol());
                        if (status >= 300) {
                            response.setHeader("Connection", "close");
                            response.setContentLength(REJECTION.length);
                            response.getOutputStream().write(REJECTION);
                            return;
                        }

                        HttpConnection connection = (HttpConnection) base.getHttpChannel().getHttpTransport();
                        EchoTunnel tunnel = new EchoTunnel(connection.getEndPoint(), JettyPeer.this);
                        response.setContentLength(0);
                        response.getOutputStream().close();
                        // Jetty's CONNECT transition commits 2xx, then uses internal 101 state for endpoint replacement.
                        base.setAttribute(HttpConnection.UPGRADE_CONNECTION_ATTRIBUTE, tunnel);
                        response.setStatus(101);
                    } catch (Throwable failure) {
                        failures.add(failure);
                        throw new IOException(failure);
                    }
                }
            });

            try {
                this.server.start();
            } catch (Exception | Error failure) {
                this.server.stop();
                throw failure;
            }
        }

        private int port() {
            return this.connector.getLocalPort();
        }

        private EchoTunnel tunnel() throws InterruptedException {
            EchoTunnel tunnel = this.tunnels.poll(5, TimeUnit.SECONDS);
            assertNotNull(tunnel, "Jetty transition failed: " + this.failures);
            return tunnel;
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            this.server.join();
            assertTrue(this.failures.isEmpty(), this.failures.toString());
        }
    }

    private static final class EchoTunnel extends AbstractConnection implements org.eclipse.jetty.io.Connection.UpgradeTo {
        private final JettyPeer               peer;
        private final AtomicInteger           received = new AtomicInteger();
        private final CompletableFuture<Void> eof      = new CompletableFuture<>();

        private EchoTunnel(EndPoint endpoint, JettyPeer peer) {
            super(endpoint, peer.server.getThreadPool());
            this.peer = peer;
        }

        @Override
        public void onUpgradeTo(ByteBuffer bytes) {
            if (bytes.hasRemaining()) {
                this.peer.failures.add(new AssertionError("client sent tunnel data before confirmation"));
            }
        }

        @Override
        public void onOpen() {
            super.onOpen();
            this.getEndPoint().write(new Callback() {
                @Override
                public void succeeded() {
                    peer.tunnels.add(EchoTunnel.this);
                    fillInterested();
                }

                @Override
                public void failed(Throwable failure) {
                    fail(failure);
                }
            }, ByteBuffer.wrap(GREETING));
        }

        @Override
        public void onFillable() {
            try {
                ByteBuffer bytes = BufferUtil.allocate(8192);
                int length = this.getEndPoint().fill(bytes);
                if (length < 0) {
                    this.eof.complete(null);
                    this.getEndPoint().shutdownOutput();
                } else if (length == 0) {
                    this.fillInterested();
                } else {
                    this.received.addAndGet(length);
                    this.getEndPoint().write(new Callback() {
                        @Override
                        public void succeeded() {
                            fillInterested();
                        }

                        @Override
                        public void failed(Throwable failure) {
                            fail(failure);
                        }
                    }, bytes);
                }
            } catch (Throwable failure) {
                this.fail(failure);
            }
        }

        private CompletableFuture<Void> writeAndClose(byte[] tail) {
            CompletableFuture<Void> written = new CompletableFuture<>();
            this.getEndPoint().write(new Callback() {
                @Override
                public void succeeded() {
                    getEndPoint().shutdownOutput();
                    written.complete(null);
                }

                @Override
                public void failed(Throwable failure) {
                    fail(failure);
                    written.completeExceptionally(failure);
                }
            }, ByteBuffer.wrap(tail));
            return written;
        }

        private void fail(Throwable failure) {
            this.peer.failures.add(failure);
            this.eof.completeExceptionally(failure);
            this.getEndPoint().close();
        }
    }

    private final class NetaClient implements AutoCloseable {
        private final NetManager                manager     = new NetManager();
        private final Queue<Throwable>          failures    = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<HttpObject> received    = new LinkedBlockingQueue<>();
        private final CompletableFuture<Void>   ready       = new CompletableFuture<>();
        private final CompletableFuture<Void>   inputClosed = new CompletableFuture<>();
        private final CompletableFuture<Void>   closed      = new CompletableFuture<>();
        private final NetChannel                channel;

        private NetaClient(int port) throws Exception {
            try {
                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", port), ctx -> {
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(false, "http/1.1");
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                        ctx.addLast("tls", new SslDuplex(ssl));
                    }
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    ctx.addLast("http", limits, new HttpClientDuplex());
                    ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", new ProtoHandler<HttpObject, Object>() {
                        private boolean inputClosing;

                        @Override
                        public void onActive(ProtoContext context) {
                            if (tls == null) {
                                ready.complete(null);
                            }
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof SoInputCloseEvent) {
                                ((SoInputCloseEvent) event.getData()).defer();
                                this.inputClosing = true;
                                return false;
                            }

                            if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                                ready.complete(null);
                            }
                            return true;
                        }

                        private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                received.add(src.takeMessage());
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
                            if (!this.inputClosing) {
                                return this.processMessage(context, src, dst);
                            }

                            this.processMessage(context, src, dst);
                            inputClosed.complete(null);
                            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP());
                this.channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> this.failures.add(payload.getError()));
                this.channel.onClose(ignored -> this.closed.complete(null));
                this.ready.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                this.close();
                throw failure;
            }
        }

        private void connect(HttpVersion version, int status) throws Exception {
            FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.CONNECT, "target.example:443", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "target.example:443");
            request.addHeader("X-Status", Integer.toString(status));
            this.channel.sendData(request).get(5, TimeUnit.SECONDS);
        }

        private FullHttpResponse response() throws InterruptedException {
            HttpObject object = this.received.poll(5, TimeUnit.SECONDS);
            assertNotNull(object, "missing response: " + this.failures);
            if (!(object instanceof FullHttpResponse)) {
                object.release();
                fail("expected CONNECT response, got " + object.getClass());
            }
            return (FullHttpResponse) object;
        }

        private void sendRaw(byte[] bytes) throws Exception {
            this.channel.sendData(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(bytes), 0)).get(5, TimeUnit.SECONDS);
        }

        private void expectRaw(byte[] expected) throws InterruptedException {
            byte[] actual = new byte[expected.length];
            int offset = 0;

            while (offset < actual.length) {
                HttpObject object = this.received.poll(5, TimeUnit.SECONDS);
                assertNotNull(object, "tunnel stalled after " + offset + " bytes: " + this.failures);
                try {
                    assertInstanceOf(HttpByteBuf.class, object, "HTTP object in tunnel: " + object.getClass());
                    assertEquals(0, object.streamId());
                    ByteBuf bytes = ((HttpByteBuf) object).content();
                    int size = bytes.readableBytes();
                    assertTrue(size > 0);
                    assertTrue(offset + size <= actual.length, "unexpected extra tunnel bytes");
                    assertEquals(size, bytes.getBytes(0, actual, offset, size));
                    offset += size;
                } finally {
                    object.release();
                }
            }
            assertArrayEquals(expected, actual);
        }

        @Override
        public void close() throws IOException {
            try {
                this.manager.shutdown();
            } finally {
                HttpObject object;
                while ((object = this.received.poll()) != null) {
                    object.release();
                }
            }
            assertTrue(this.failures.isEmpty(), this.failures.toString());
        }
    }
}
