/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.*;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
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
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.Response;
import org.eclipse.jetty.client.http.HttpConnectionOverHTTP;
import org.eclipse.jetty.client.http.HttpConnectionUpgrader;
import org.eclipse.jetty.io.AbstractConnection;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.io.EofException;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1UpgradeInteropTest extends AbstractHttpTest {
    private static final String     PROTOCOL = "neta-test/1";
    private static final byte[]     GREETING = "HTTP/1.1 599 opaque\r\n\r\n\u0000\u0080\u00ff".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[]     TAIL     = "GET /still-opaque HTTP/1.1\r\n\u0000\u00ff".getBytes(StandardCharsets.ISO_8859_1);
    private final        InteropTls tls;
    private final        boolean    oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    public Http1UpgradeInteropTest(boolean secure, boolean oneSlot) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.oneSlot = oneSlot;
    }

    @Test
    public void netaClientSwitchesWithJettyAndDeliversTailBeforeEof() throws Exception {
        try (JettyServer peer = new JettyServer(PROTOCOL); NetaEndpoint neta = new NetaEndpoint(false, peer.port())) {
            neta.send(offer("/switch"));
            assertSwitch(neta.response());
            OpaqueConnection opaque = peer.upgraded.get(5, TimeUnit.SECONDS);
            opaque.write(GREETING);
            neta.expectRaw(GREETING);
            byte[] payload = payload();
            neta.sendRaw(payload);
            opaque.expect(payload);
            opaque.write(payload);
            neta.expectRaw(payload);
            opaque.write(TAIL);
            opaque.getEndPoint().shutdownOutput();
            neta.inputClosed.get(5, TimeUnit.SECONDS);
            neta.expectRaw(TAIL);

            assertTrue(neta.received.isEmpty());
            assertTrue(neta.failures.isEmpty(), neta.failures.toString());
        }
    }

    @Test
    public void netaServerSwitchesWithJettyAndPreservesBothDirections() throws Exception {
        try (NetaEndpoint neta = new NetaEndpoint(true, 0); JettyClient peer = new JettyClient(neta.port)) {
            CompletableFuture<Response> upgraded = peer.sendUpgrade();
            HttpObject request = neta.next();

            try {
                assertInstanceOf(FullHttpRequest.class, request);
                assertEquals(PROTOCOL, ((FullHttpRequest) request).getString(HttpHeaderNames.UPGRADE));
            } finally {
                request.release();
            }
            FullHttpResponse response = switching(ByteBuf.wrap(GREETING));
            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "999");
            response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
            neta.send(response, DefaultHttpByteBuf.newInstance(ByteBuf.wrap(TAIL), 0));
            Response head = upgraded.get(5, TimeUnit.SECONDS);
            assertEquals(101, head.getStatus());
            assertNull(head.getHeaders().get("Content-Length"));
            assertNull(head.getHeaders().get("Transfer-Encoding"));
            peer.opaque.expect(concat(GREETING, TAIL));
            byte[] payload = payload();
            peer.opaque.write(payload);
            neta.expectRaw(payload);
            neta.sendRaw(payload);
            peer.opaque.expect(payload);
            neta.channel.close();
            peer.opaque.eof.get(5, TimeUnit.SECONDS);
            assertTrue(neta.failures.isEmpty(), neta.failures.toString());
        }
    }

    @Test
    public void netaClientRejectsJettysUnofferedSelectionWithoutPublishingOpaqueBytes() throws Exception {
        try (JettyServer peer = new JettyServer("unoffered/2"); NetaEndpoint neta = new NetaEndpoint(false, peer.port())) {
            neta.expectedFailure = true;
            neta.send(offer("/switch"));
            neta.closed.get(5, TimeUnit.SECONDS);
            assertFalse(neta.failures.isEmpty(), "unsolicited protocol accepted");
            HttpObject object;
            while ((object = neta.received.poll()) != null) {
                try {
                    assertFalse(object instanceof HttpByteBuf);
                    assertTrue(object.isBad(), "published a successful handshake");
                } finally {
                    object.release();
                }
            }
            peer.upgraded.get(5, TimeUnit.SECONDS).eof.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void jettyDeclineKeepsFramingAndAllowsALaterUpgradeOnTheSameConnection() throws Exception {
        try (JettyServer peer = new JettyServer(PROTOCOL); NetaEndpoint neta = new NetaEndpoint(false, peer.port())) {
            neta.send(offer("/decline"));
            FullHttpResponse declined = neta.response();
            try {
                assertEquals(200, declined.status().code());
                assertEquals("no", declined.content().getString(0, 2, StandardCharsets.US_ASCII));
            } finally {
                declined.release();
            }

            assertFalse(peer.upgraded.isDone());
            assertFalse(neta.channel.isClose());
            neta.send(offer("/switch"));
            assertSwitch(neta.response());
            OpaqueConnection opaque = peer.upgraded.get(5, TimeUnit.SECONDS);
            opaque.write(GREETING);
            neta.expectRaw(GREETING);
            neta.sendRaw(TAIL);
            opaque.expect(TAIL);
        }
    }

    @Test
    public void netaServerCannotSendAnUnofferedSelectionToJetty() throws Exception {
        try (NetaEndpoint neta = new NetaEndpoint(true, 0); JettyClient peer = new JettyClient(neta.port)) {
            neta.expectedFailure = true;
            CompletableFuture<Response> response = peer.sendUpgrade();
            neta.next().release();
            FullHttpResponse invalid = switching(ByteBuf.EMPTY);
            invalid.setHeader(HttpHeaderNames.UPGRADE, "unoffered/2");
            try {
                neta.send(invalid);
            } catch (java.util.concurrent.ExecutionException expected) {
                // The transport error is checked below, independently of send-future timing.
            }
            try {
                response.get(5, TimeUnit.SECONDS);
                fail("Jetty accepted a forbidden upgrade");
            } catch (java.util.concurrent.ExecutionException expected) {
                assertNotNull(expected.getCause());
            }
            neta.closed.get(5, TimeUnit.SECONDS);

            assertFalse(neta.failures.isEmpty());
            assertFalse(peer.upgraded);
        }
    }

    private static FullHttpRequest offer(String path) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, path);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive, Upgrade");
        request.addHeader(HttpHeaderNames.UPGRADE, "unused/2, " + PROTOCOL);
        return request;
    }

    private static FullHttpResponse switching(ByteBuf body) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS, body);
        response.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        response.addHeader(HttpHeaderNames.UPGRADE, PROTOCOL);
        return response;
    }

    private static void assertSwitch(FullHttpResponse response) {
        try {
            assertEquals(101, response.status().code());
            assertEquals(PROTOCOL, response.getString(HttpHeaderNames.UPGRADE));
            assertEquals(0, response.content().readableBytes());
        } finally {
            response.release();
        }
    }

    private static byte[] payload() {
        byte[] bytes = new byte[65537];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31);
        }

        return bytes;
    }

    private final class JettyServer implements AutoCloseable {
        private final Server                              server   = new Server();
        private final ServerConnector                     connector;
        private final Queue<Throwable>                    failures = new ConcurrentLinkedQueue<>();
        private final CompletableFuture<OpaqueConnection> upgraded = new CompletableFuture<>();

        private JettyServer(String selected) throws Exception {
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
                        assertEquals("GET", request.getMethod());
                        assertEquals("HTTP/1.1", request.getProtocol());
                        assertEquals("unused/2, " + PROTOCOL, request.getHeader("Upgrade"));
                        assertEquals(-1, request.getInputStream().read());
                        if (StringUtils.equals("/decline", target)) {
                            response.setStatus(200);
                            response.setContentLength(2);
                            response.getOutputStream().write("no".getBytes(StandardCharsets.US_ASCII));
                            return;
                        }

                        HttpConnection original = (HttpConnection) base.getHttpChannel().getHttpTransport();
                        OpaqueConnection opaque = new OpaqueConnection(original.getEndPoint(), server.getThreadPool(), failures);
                        response.setStatus(101);
                        response.setHeader("Connection", "Upgrade");
                        response.setHeader("Upgrade", selected);
                        base.setAttribute(HttpConnection.UPGRADE_CONNECTION_ATTRIBUTE, opaque);
                        opaque.opened.thenRun(() -> upgraded.complete(opaque));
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

        @Override
        public void close() throws Exception {
            OpaqueConnection opaque = this.upgraded.getNow(null);
            if (opaque != null) {
                opaque.closeLocally();
            }
            this.server.stop();
            this.server.join();
            assertTrue(this.failures.isEmpty(), this.failures.toString());
        }
    }

    private final class JettyClient implements AutoCloseable {
        private final    HttpClient             client;
        private final    HttpConnectionOverHTTP connection;
        private final    OpaqueConnection       opaque;
        private final    String                 uri;
        private final    Queue<Throwable>       failures = new ConcurrentLinkedQueue<>();
        private volatile boolean                upgraded;

        private JettyClient(int port) throws Exception {
            SslContextFactory.Client ssl = new SslContextFactory.Client();
            if (tls != null) {
                ssl.setSslContext(tls.clientContext);
            }
            this.client = new HttpClient(ssl);
            this.client.setConnectTimeout(5000);
            String scheme = tls == null ? "http" : "https";
            this.uri = scheme + "://localhost:" + port + "/switch";
            try {
                this.client.start();
                Promise.Completable<Connection> connected = new Promise.Completable<>();
                this.client.getDestination(scheme, "localhost", port).newConnection(connected);
                this.connection = (HttpConnectionOverHTTP) connected.get(5, TimeUnit.SECONDS);
                this.opaque = new OpaqueConnection(this.connection.getEndPoint(), this.client.getExecutor(), this.failures);
            } catch (Exception | Error failure) {
                this.client.stop();
                throw failure;
            }
        }

        private CompletableFuture<Response> sendUpgrade() {
            org.eclipse.jetty.client.HttpRequest request = (org.eclipse.jetty.client.HttpRequest) this.client.newRequest(this.uri).header("Connection", "Upgrade").header("Upgrade", PROTOCOL).timeout(5, TimeUnit.SECONDS);
            request.getConversation().setAttribute(HttpConnectionUpgrader.class.getName(), (HttpConnectionUpgrader) (response, current) -> {
                assertEquals(PROTOCOL, response.getHeaders().get("Upgrade"));
                current.getEndPoint().upgrade(this.opaque);
                this.upgraded = true;
            });
            request.onResponseContent((response, content) -> this.failures.add(new AssertionError("opaque bytes exposed as HTTP response content")));
            CompletableFuture<Response> response = new CompletableFuture<>();
            this.connection.send(request, result -> {
                if (result.isFailed()) {
                    response.completeExceptionally(result.getFailure());
                } else {
                    response.complete(result.getResponse());
                }
            });
            return response;
        }

        @Override
        public void close() throws Exception {
            this.opaque.closeLocally();
            this.client.stop();
            assertTrue(this.failures.isEmpty(), this.failures.toString());
        }
    }

    private static final class OpaqueConnection extends AbstractConnection implements org.eclipse.jetty.io.Connection.UpgradeTo {
        private final    BlockingQueue<byte[]>   received = new LinkedBlockingQueue<>();
        private final    Queue<Throwable>        failures;
        private final    CompletableFuture<Void> opened   = new CompletableFuture<>();
        private final    CompletableFuture<Void> eof      = new CompletableFuture<>();
        private volatile boolean                 closing;

        private OpaqueConnection(EndPoint endpoint, Executor executor, Queue<Throwable> failures) {
            super(endpoint, executor);
            this.failures = failures;
        }

        @Override
        public void onUpgradeTo(ByteBuffer buffer) {
            this.accept(buffer);
        }

        @Override
        public void onOpen() {
            super.onOpen();
            this.opened.complete(null);
            this.fillInterested();
        }

        @Override
        public void onFillable() {
            try {
                ByteBuffer buffer = BufferUtil.allocate(8192);
                int length;
                while ((length = this.getEndPoint().fill(buffer)) > 0) {
                    this.accept(buffer);
                }
                if (length < 0) {
                    this.eof.complete(null);
                    this.getEndPoint().shutdownOutput();
                } else {
                    this.fillInterested();
                }
            } catch (Throwable failure) {
                if (!this.closing || !(failure instanceof EofException || failure instanceof ClosedChannelException)) {
                    this.failures.add(failure);
                    this.eof.completeExceptionally(failure);
                }
                this.getEndPoint().close();
            }
        }

        private void accept(ByteBuffer buffer) {
            if (buffer.hasRemaining()) {
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                this.received.add(bytes);
            }
        }

        private void write(byte[] bytes) throws Exception {
            CompletableFuture<Void> written = new CompletableFuture<>();
            this.getEndPoint().write(Callback.from(() -> written.complete(null), written::completeExceptionally), ByteBuffer.wrap(bytes));
            written.get(5, TimeUnit.SECONDS);
        }

        private void expect(byte[] expected) throws Exception {
            byte[] actual = new byte[expected.length];
            int offset = 0;

            while (offset < actual.length) {
                byte[] part = this.received.poll(5, TimeUnit.SECONDS);
                assertNotNull(part, "Jetty opaque stream stalled: " + this.failures);
                assertTrue(offset + part.length <= actual.length);
                System.arraycopy(part, 0, actual, offset, part.length);
                offset += part.length;
            }
            assertArrayEquals(expected, actual);
        }

        private void closeLocally() {
            this.closing = true;
            this.getEndPoint().close();
        }
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final    NetManager                manager     = new NetManager();
        private final    BlockingQueue<HttpObject> received    = new LinkedBlockingQueue<>();
        private final    Queue<Throwable>          failures    = new ConcurrentLinkedQueue<>();
        private final    CompletableFuture<Void>   ready       = new CompletableFuture<>();
        private final    CompletableFuture<Void>   inputClosed = new CompletableFuture<>();
        private final    CompletableFuture<Void>   closed      = new CompletableFuture<>();
        private final    int                       port;
        private volatile NetChannel                channel;
        private          boolean                   expectedFailure;

        private NetaEndpoint(boolean server, int port) throws Exception {
            ProtoInitializer initialize = ctx -> {
                if (tls != null) {
                    SslConfig ssl = tls.netaConfig(server, "http/1.1");
                    if (!server) {
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                    }
                    ctx.addLast("tls", new SslDuplex(ssl));
                }
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (server) {
                    ctx.addLast("http", limits, new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                } else {
                    ctx.addLast("http", limits, new HttpClientDuplex());
                    ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                }
                ctx.addLastDecoder("capture", new ProtoHandler<HttpObject, Object>() {
                    private boolean inputClosing;

                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        channel = (NetChannel) context.getChannel();
                        channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> failures.add(payload.getError()));
                        channel.onClose(ignored -> closed.complete(null));
                    }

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
            };
            try {
                if (server) {
                    this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), initialize, SoConfig.TCP()).getListenPort();
                } else {
                    this.port = port;
                    this.channel = this.manager.connectSync(new InetSocketAddress("localhost", port), initialize, SoConfig.TCP());
                    this.ready.get(5, TimeUnit.SECONDS);
                }
            } catch (Exception | Error failure) {
                this.close();
                throw failure;
            }
        }

        private void send(HttpObject... objects) throws Exception {
            this.ready.get(5, TimeUnit.SECONDS);
            this.channel.sendData(objects).get(5, TimeUnit.SECONDS);
        }

        private void sendRaw(byte[] bytes) throws Exception {
            this.send(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(bytes), 0));
        }

        private HttpObject next() throws Exception {
            HttpObject object = this.received.poll(5, TimeUnit.SECONDS);
            assertNotNull(object, "Neta receive stalled: " + this.failures);
            return object;
        }

        private FullHttpResponse response() throws Exception {
            HttpObject object = this.next();
            if (!(object instanceof FullHttpResponse)) {
                object.release();
                fail("expected HTTP response, got " + object.getClass());
            }
            return (FullHttpResponse) object;
        }

        private void expectRaw(byte[] expected) throws Exception {
            byte[] actual = new byte[expected.length];
            int offset = 0;

            while (offset < actual.length) {
                HttpObject object = this.next();
                try {
                    assertInstanceOf(HttpByteBuf.class, object, "HTTP object in upgraded stream: " + object.getClass());
                    assertEquals(0, object.streamId());
                    ByteBuf bytes = ((HttpByteBuf) object).content();
                    int length = bytes.readableBytes();
                    assertTrue(length > 0 && offset + length <= actual.length);
                    assertEquals(length, bytes.getBytes(0, actual, offset, length));
                    offset += length;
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
            if (!this.expectedFailure) {
                assertTrue(this.failures.isEmpty(), this.failures.toString());
            }
        }
    }
}
