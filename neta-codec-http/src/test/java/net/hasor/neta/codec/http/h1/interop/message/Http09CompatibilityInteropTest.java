/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.message;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.routing.HttpAggregatorOverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HttpCompliance;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "transport={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http09CompatibilityInteropTest extends AbstractHttpTest {
    private static final HttpVersion HTTP_0_9 = HttpVersion.HTTP_0_9;
    private static final String      BODY     = "<html>old\r\n\0\u00ffbody</html>";

    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true })
                values.add(new Object[] { transport, oneSlot });
        }

        return values;
    }

    private final String     transport;
    private final boolean    oneSlot;
    private final InteropTls tls;

    public Http09CompatibilityInteropTest(String transport, boolean oneSlot) throws Exception {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.tls = StringUtils.equals("TCP", transport) ? null : new InteropTls();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaAndHistoricalJettySendOnlyTheBodyAndClose() throws Exception {
        for (boolean staged : new boolean[] { false, true }) {
            try (NetaServer neta = new NetaServer(staged); JettyServer jetty = new JettyServer()) {
                for (int port : new int[] { neta.port, jetty.port() }) {
                    assertEquals(BODY, rawRequest(port, "GET /old\r\n", true));
                }
                assertEquals(1, neta.requests.get());
                assertEquals(1, jetty.requests.get());
                assertTrue(neta.errors.isEmpty(), neta.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void trailingHttpLookingBytesAreNeverADifferentRequest() throws Exception {
        try (NetaServer neta = new NetaServer(false); JettyServer jetty = new JettyServer()) {
            for (int port : new int[] { neta.port, jetty.port() }) {
                assertEquals(BODY, rawRequest(port, "GET /old\r\nHost: ignored\r\n\r\nGET /second HTTP/1.1\r\nHost: localhost\r\n\r\n", false));
            }
            assertEquals(1, neta.requests.get());
            assertEquals(1, jetty.requests.get());
            assertTrue(neta.errors.isEmpty(), neta.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaSimpleClientReadsTheHistoricalJettyResponse() throws Exception {
        try (JettyServer server = new JettyServer()) {
            receive(server, HTTP_0_9, "/old");
            assertEquals(1, server.requests.get());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaHttp10ClientRecognizesJettysBodyOnlyResponse() throws Exception {
        try (JettyServer server = new JettyServer()) {
            receive(server, HttpVersion.HTTP_1_0, "/fallback");
            assertEquals(1, server.requests.get());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultRoutingAcceptsSimpleRequestWithoutHeaderTerminator() throws Exception {
        for (boolean staged : new boolean[] { false, true }) {
            try (NetaServer neta = new NetaServer(staged, true); JettyServer jetty = new JettyServer()) {
                for (String wire : new String[] { "GET /old\r\n", "GET /old\r\nUpgrade: h2c\r\nConnection: Upgrade, HTTP2-Settings\r\nHTTP2-Settings: \r\n\r\n" }) {
                    assertEquals(BODY, rawRequest(neta.port, wire, false));
                    assertEquals(BODY, rawRequest(jetty.port(), wire, false));
                }
                assertEquals(2, neta.requests.get());
                assertEquals(2, jetty.requests.get());
                assertTrue(neta.errors.isEmpty(), neta.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultRoutingAcceptsSeparatelyObservedSocketReads() throws Exception {
        try (NetaServer neta = new NetaServer(false, true, true); JettyServer jetty = new JettyServer()) {
            assertEquals(BODY, rawRequest(jetty.port(), "GET /old\r\n", true));
            assertEquals(BODY, rawRequest(neta.port, "GET /old\r\n", false, neta.firstRead));
            assertEquals(1, neta.requests.get());
            assertTrue(neta.errors.isEmpty(), neta.errors.toString());
        }
    }

    private void receive(JettyServer server, HttpVersion version, String path) throws Exception {
        NetManager manager = new NetManager();
        CompletableFuture<FullHttpResponse> received = new CompletableFuture<>();
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        FullHttpResponse response = null;

        try {
            NetChannel channel = manager.connectSync(new InetSocketAddress("localhost", server.port()), stack -> {
                if (tls != null) {
                    stack.addLast("ssl", limits(), new SslDuplex(ssl(false)));
                }
                stack.addLast("http", limits(), new HttpClientDuplex());
                stack.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
                stack.addLastDecoder("capture", limits(), new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpResponse value = src.takeMessage();
                            if (!received.complete(value)) {
                                value.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            channel.subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> errors.add(event.getError()));
            channel.onClose(ignored -> closed.complete(null));
            if (tls != null) {
                assertTrue(waitUntil(() -> channel.findProtoContext(SslContext.class).isReady(), 5000));
                assertEquals(transport, channel.findProtoContext(SslContext.class).getProtocol());
            }
            channel.sendData(new DefaultFullHttpRequest(version, HttpMethod.GET, path)).get(5, TimeUnit.SECONDS);
            response = received.get(5, TimeUnit.SECONDS);
            closed.get(5, TimeUnit.SECONDS);

            assertEquals(HTTP_0_9, response.protocolVersion());
            assertEquals(HttpStatus.OK, response.status());
            assertEquals(0, response.headerSize());
            assertEquals(BODY, response.content().getString(0, response.content().readableBytes(), StandardCharsets.ISO_8859_1));
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            manager.shutdown();
            FullHttpResponse owned = response != null ? response : received.getNow(null);
            if (owned != null) {
                owned.release();
            }
        }
    }

    private String rawRequest(int port, String request, boolean byteWrites) throws Exception {
        return rawRequest(port, request, byteWrites, null);
    }

    private String rawRequest(int port, String request, boolean byteWrites, CountDownLatch firstRead) throws Exception {
        Socket socket = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket();
        try (Socket peer = socket) {
            InetSocketAddress endpoint = new InetSocketAddress("localhost", port);
            long wallStarted = System.currentTimeMillis();
            long started = System.nanoTime();

            try {
                peer.connect(endpoint, 5000);
            } catch (Exception failure) {
                failure.addSuppressed(new AssertionError("socket connect: timeoutMs=5000, monotonicMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + ", wallMs=" + (System.currentTimeMillis() - wallStarted) + ", endpoint=" + endpoint + ", transport=" + transport + ", oneSlot=" + oneSlot + ", connected=" + peer.isConnected() + ", closed=" + peer.isClosed() + ", local=" + peer.getLocalSocketAddress() + ", remote=" + peer.getRemoteSocketAddress()));
                throw failure;
            }
            peer.setSoTimeout(5000);
            if (peer instanceof SSLSocket secure) {
                SSLParameters parameters = secure.getSSLParameters();
                parameters.setProtocols(new String[] { transport });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                secure.setSSLParameters(parameters);
                secure.startHandshake();
                assertEquals(transport, secure.getSession().getProtocol());
            }
            byte[] bytes = request.getBytes(StandardCharsets.US_ASCII);
            if (firstRead != null) {
                peer.getOutputStream().write(bytes, 0, 1);
                peer.getOutputStream().flush();
                assertTrue(firstRead.await(5, TimeUnit.SECONDS), "server did not observe the isolated first byte");
                peer.getOutputStream().write(bytes, 1, bytes.length - 1);
                peer.getOutputStream().flush();
            } else if (byteWrites) {
                for (byte value : bytes) {
                    peer.getOutputStream().write(value);
                    peer.getOutputStream().flush();
                }
            } else {
                peer.getOutputStream().write(bytes);
                peer.getOutputStream().flush();
            }
            ByteArrayOutputStream response = new ByteArrayOutputStream();
            byte[] buffer = new byte[256];

            for (int read; (read = peer.getInputStream().read(buffer)) >= 0; ) {
                response.write(buffer, 0, read);
                assertTrue(response.size() < 65536);
            }

            return response.toString(StandardCharsets.ISO_8859_1);
        }
    }

    private ProtoConfig limits() {
        ProtoConfig limits = new ProtoConfig();
        if (oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }
        return limits;
    }

    private SslConfig ssl(boolean server) {
        SslConfig ssl = tls.netaConfig(server, "http/1.1");
        ssl.setProtocols(new String[] { transport });
        if (!server) {
            ssl.setPeerHost("localhost");
            ssl.setEndpointAlgorithm("HTTPS");
        }
        return ssl;
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       manager   = new NetManager();
        private final AtomicInteger    requests  = new AtomicInteger();
        private final Queue<Throwable> errors    = new ConcurrentLinkedQueue<>();
        private final CountDownLatch   firstRead = new CountDownLatch(1);
        private final int              port;

        private NetaServer(boolean staged) throws IOException {
            this(staged, false);
        }

        private NetaServer(boolean staged, boolean routed) throws IOException {
            this(staged, routed, false);
        }

        private NetaServer(boolean staged, boolean routed, boolean observeReads) throws IOException {
            port = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                stack.getChannel().subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> errors.add(event.getError()));
                if (tls != null) {
                    stack.addLast("ssl", limits(), new SslDuplex(ssl(true)));
                }
                if (observeReads) {
                    stack.addLastDecoder("read-observer", limits(), new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
                            while (src.hasMore() && dst.hasSlot()) {
                                ByteBuf input = src.takeMessage();
                                int readable = input.readableBytes();
                                if (!dst.offerMessage(input)) {
                                    input.release();
                                    throw ProtoFullException.INSTANCE;
                                }

                                if (readable > 0) {
                                    firstRead.countDown();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }
                if (routed) {
                    if (tls == null) {
                        stack.addLastDecoder("http-probe", limits(), new HttpRouteDecoder());
                    }
                    ProtoHelper.standard(limits()).nextRouteAsStatic("route", tls == null ? new HttpAggregatorRoute() : new HttpAggregatorOverTlsRoute(), routing -> {
                        routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> installHttp(branch, staged));
                    }).config(stack);
                } else {
                    installHttp(stack, staged);
                }
            }, TcpProvider.newConfig()).getListenPort();
        }

        private void installHttp(ProtoBuildContext stack, boolean staged) {
            stack.addLast("http", limits(), new HttpServerDuplex());
            stack.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
            stack.addLastDecoder("application", limits(), new ProtoHandler<FullHttpRequest, Object>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        FullHttpRequest request = src.takeMessage();
                        try {
                            assertEquals(HTTP_0_9, request.protocolVersion());
                            assertEquals("/old", request.uri());
                            assertEquals(0, request.headerSize());
                            requests.incrementAndGet();
                            if (staged) {
                                context.sendData(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK));
                                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                                headers.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                context.sendData(headers);
                                context.sendData(new DefaultHttpContent(ByteBuf.wrap(BODY.substring(0, 5).getBytes(StandardCharsets.ISO_8859_1))));
                                context.sendData(new DefaultLastHttpContent(ByteBuf.wrap(BODY.substring(5).getBytes(StandardCharsets.ISO_8859_1))));
                            } else {
                                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.wrap(BODY.getBytes(StandardCharsets.ISO_8859_1)));
                                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(response.content().readableBytes()));
                                context.sendData(response);
                            }
                        } finally {
                            request.release();
                        }
                    }
                    return ProtoStatus.Next;
                }
            });
        }

        @Override
        public void close() throws IOException {
            manager.shutdown();
        }
    }

    private final class JettyServer implements AutoCloseable {
        private final Server          server   = new Server();
        private final ServerConnector connector;
        private final AtomicInteger   requests = new AtomicInteger();

        private JettyServer() throws Exception {
            HttpConnectionFactory http = new HttpConnectionFactory();
            http.setHttpCompliance(HttpCompliance.RFC2616);
            if (tls == null) {
                connector = new ServerConnector(server, http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                ssl.setIncludeProtocols(transport);
                connector = new ServerConnector(server, new SslConnectionFactory(ssl, "http/1.1"), http);
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    requests.incrementAndGet();
                    byte[] body = BODY.getBytes(StandardCharsets.ISO_8859_1);
                    base.setHandled(true);
                    if (StringUtils.equals(target, "/fallback")) {
                        assertEquals("HTTP/1.0", request.getProtocol());
                        base.getHttpChannel().sendResponse(new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_0_9, 200, new HttpFields(), body.length), ByteBuffer.wrap(body), true);
                    } else {
                        assertEquals("HTTP/0.9", request.getProtocol());
                        response.setStatus(200);
                        response.setHeader("X-Unsent", "metadata");
                        response.getOutputStream().write(body);
                    }
                }
            });

            server.start();
        }

        private int port() {
            return connector.getLocalPort();
        }

        @Override
        public void close() throws Exception {
            server.stop();
        }
    }
}
