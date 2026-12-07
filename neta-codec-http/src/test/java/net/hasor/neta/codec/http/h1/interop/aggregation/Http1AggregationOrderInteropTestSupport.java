/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.aggregation;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpParser;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1AggregationOrderInteropTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> modes = new ArrayList<>(parameters("HTTP/1.0"));
        modes.addAll(parameters("HTTP/1.1"));
        return modes;
    }

    private static Collection<Object[]> parameters(String firstVersion) {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "tcp", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                cases.add(new Object[] { transport, oneSlot, firstVersion });
            }
        }

        return cases;
    }

    private final String transport;

    private final boolean oneSlot;

    final String firstVersion;

    private final InteropTls tls;

    Http1AggregationOrderInteropTestSupport(String transport, boolean oneSlot, String firstVersion) throws Exception {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.firstVersion = firstVersion;
        this.tls = StringUtils.equals(transport, "tcp") ? null : new InteropTls();
    }

    void verify(int status, boolean optimistic) throws Exception {
        verify(status, optimistic, false);
    }

    void verify(int status, boolean optimistic, boolean modeReset) throws Exception {
        this.verify(status, optimistic, modeReset, false);
    }

    void verify(int status, boolean optimistic, boolean modeReset, boolean publicReset) throws Exception {
        this.verify(status, optimistic, modeReset, publicReset, 0);
    }

    void verify(int status, boolean optimistic, boolean modeReset, boolean publicReset, int routeDepth) throws Exception {
        try (Server server = new Server(routeDepth); Peer peer = new Peer(server.port)) {
            String body = status == 413 ? "0123456789abcdefg" : "abc";
            peer.send("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nExpect: " + (status == 417 ? "unsupported" : "100-continue") + "\r\nContent-Length: " + body.length() + "\r\n\r\n" + (optimistic ? body : ""));

            assertTrue(server.secondHead.await(5, TimeUnit.SECONDS), "second head never reached aggregation");
            peer.assertQuiet();
            if (publicReset) {
                server.assertPublicModesRefused();
            } else if (modeReset) {
                for (boolean enabled : new boolean[] { false, true }) {
                    SoEvent event = SoEventObject.of(server.channel, HttpThroughEvent.class, new HttpThroughEvent(enabled, 7));
                    assertThrows(HttpProtocolStateException.class, () -> server.codec.onEvent(server.codecContext, event, true));
                }
            }
            server.respond("/first", "");
            peer.readMessages(2);

            assertEquals(List.of(200, status), peer.messages.statuses);
            assertEquals(List.of("first", ""), peer.messages.bodies);
            if (status == 100) {
                assertNull(peer.messages.headers.get(1).get("Content-Length"));
                assertNull(peer.messages.headers.get(1).get("Transfer-Encoding"));
            }
            if (!optimistic) {
                peer.send(body);
            }
            if (status == 100) {
                server.respond("/second", body);
                peer.readMessages(3);

                assertEquals(200, (int) peer.messages.statuses.get(2));
                assertEquals("second", peer.messages.bodies.get(2));
            }
            peer.send("GET /third HTTP/1.1\r\nHost: localhost\r\n\r\n");
            server.respond("/third", "");
            peer.readMessages(status == 100 ? 4 : 3);

            assertEquals("third", peer.messages.bodies.get(peer.messages.bodies.size() - 1));
            assertFalse(server.channel.isClose(), "automatic rejection prevented persistent reuse");
            assertTrue(server.requests.isEmpty());
        }
    }

    private ProtoConfig limits() {
        ProtoConfig config = new ProtoConfig();
        if (this.oneSlot) {
            config.setRcvSlotSize(1);
            config.setSndSlotSize(1);
        }
        return config;
    }

    final class Server implements AutoCloseable {
        private final    NetManager                           manager    = new NetManager();
        final            LinkedBlockingQueue<FullHttpRequest> requests   = new LinkedBlockingQueue<>();
        private final    Queue<Throwable>                     errors     = new ConcurrentLinkedQueue<>();
        final            CountDownLatch                       secondHead = new CountDownLatch(1);
        final            CountDownLatch                       firstFull  = new CountDownLatch(1);
        final            int                                  port;
        private volatile NetChannel                           channel;
        private          ProtoContext                         codecContext;
        private volatile ProtoContext                         applicationContext;
        private final    HttpServerDuplex                     codec      = new HttpServerDuplex() {
            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                super.onInit(name, rcvSize, sndSize, context);
                codecContext = context;
            }
        };

        Server() throws Exception {
            this(0);
        }

        Server(int routeDepth) throws Exception {
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(true, "http/1.1");
                        ssl.setProtocols(new String[] { transport });
                        ctx.addLast("tls", limits(), new SslDuplex(ssl));
                    }
                    ProtoInitializer http = branch -> {
                        branch.addLast("http", limits(), this.codec);
                        branch.addLastDecoder("aggregate", limits(), new HttpRequestAggregator(16) {
                            @Override
                            protected void onHeadersClosed(ProtoContext context, HttpRequest request, HttpHeaders headers, long length) {
                                boolean second = StringUtils.equals(request.uri(), "/second");
                                super.onHeadersClosed(context, request, headers, length);
                                if (second) {
                                    secondHead.countDown();
                                }
                            }
                        });
                        branch.addLastDecoder("application", new ProtoHandler<FullHttpRequest, Object>() {
                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                                channel = (NetChannel) context.getChannel();
                                applicationContext = context;
                                while (src.hasMore()) {
                                    requests.add(src.takeMessage());
                                    firstFull.countDown();
                                }

                                return ProtoStatus.Next;
                            }

                            @Override
                            public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
                                if (event.getEventType() == OutboundModeSwitch.class) {
                                    context.fireEventSnd(HttpThroughEvent.class, ((OutboundModeSwitch) event.getData()).event);
                                    return false;
                                }
                                return true;
                            }
                        });
                    };
                    if (routeDepth == 2) {
                        ctx.addLast("outer", limits(), ProtoHelper.<ByteBuf, ByteBuf>typedRoutingAsDefault("http", outer -> outer.addLast("inner", limits(), ProtoHelper.<ByteBuf, ByteBuf>typedRoutingAsDefault("http", http).build())).build());
                    } else if (routeDepth == 1) {
                        ctx.addLast("route", limits(), ProtoHelper.<ByteBuf, ByteBuf>typedRoutingAsDefault("http", http).build());
                    } else {
                        http.config(ctx);
                    }

                    ctx.getChannel().subscribe(p -> {
                        return !p.isSuccess();
                    }, SubscribeMode.SYNC, p -> {
                        this.errors.add(p.getError());
                    });
                }, SoConfig.TCP()).getListenPort();
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        private void assertPublicModesRefused() throws Exception {
            for (boolean outbound : new boolean[] { true, false }) {
                for (boolean enabled : new boolean[] { false, true }) {
                    synchronized (this.channel) {
                        HttpThroughEvent event = new HttpThroughEvent(enabled, 7);
                        if (outbound) {
                            this.channel.fireEvent(OutboundModeSwitch.class, new OutboundModeSwitch(event));
                        } else {
                            this.channel.fireEvent(HttpThroughEvent.class, event);
                        }
                        Throwable reason = this.errors.poll();
                        assertNotNull(reason, "public reset was not refused: outbound=" + outbound + ", enabled=" + enabled);
                        while (reason.getCause() != null)
                            reason = reason.getCause();

                        assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
                        assertTrue(this.errors.isEmpty(), this.errors.toString());
                        assertFalse(this.channel.isClose());
                    }
                }
            }
        }

        void respond(String target, String content) throws Exception {
            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, "application did not receive " + target);
            try {
                assertEquals(target, request.uri());
                assertEquals(content, utf8(request.content()));
                String body = target.substring(1);
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii(body));
                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length()));
                this.applicationContext.sendData(response).get(5, TimeUnit.SECONDS);
            } finally {
                request.release();
            }
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            FullHttpRequest request;
            while ((request = this.requests.poll()) != null) {
                request.release();
            }
            if (!this.errors.isEmpty()) {
                throw new AssertionError("Unexpected peer failure during connection cleanup", this.errors.peek());
            }
        }
    }

    private static final class OutboundModeSwitch {
        private final HttpThroughEvent event;

        private OutboundModeSwitch(HttpThroughEvent event) {
            this.event = event;
        }

        public HttpThroughEvent getEvent() {
            return this.event;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof OutboundModeSwitch other
                && java.util.Objects.equals(this.event, other.event);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.event);
        }

        @Override
        public String toString() {
            return "OutboundModeSwitch[event=" + this.event + "]";
        }
    }

    final class Peer implements AutoCloseable {
        private final Socket     socket;
        final         Messages   messages = new Messages();
        private final HttpParser parser   = new HttpParser(this.messages);
        private       ByteBuffer pending  = ByteBuffer.allocate(0);

        Peer(int port) throws IOException {
            this.socket = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket();
            try {
                this.socket.connect(new InetSocketAddress("localhost", port), 5000);
                this.socket.setSoTimeout(5000);
                if (this.socket instanceof SSLSocket ssl) {
                    ssl.setEnabledProtocols(new String[] { transport });
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals(transport, ssl.getSession().getProtocol());
                }
            } catch (IOException | RuntimeException | Error failure) {
                this.socket.close();
                throw failure;
            }
        }

        void send(String value) throws IOException {
            this.socket.getOutputStream().write(value.getBytes(StandardCharsets.US_ASCII));
            this.socket.getOutputStream().flush();
        }

        void assertQuiet() throws IOException {
            this.socket.setSoTimeout(100);
            try {
                int first = this.socket.getInputStream().read();
                fail("automatic response preceded the first final, or closed the connection: " + first);
            } catch (SocketTimeoutException expected) {
                // The application deliberately has not answered the first request yet.
            } finally {
                this.socket.setSoTimeout(5000);
            }
        }

        void readMessages(int count) throws IOException {
            byte[] bytes = new byte[4096];
            while (this.messages.bodies.size() < count) {
                if (this.parser.isComplete()) {
                    this.parser.reset();
                }
                if (!this.pending.hasRemaining()) {
                    int length;
                    try {
                        length = this.socket.getInputStream().read(bytes);
                    } catch (SocketTimeoutException failure) {
                        throw new AssertionError("waiting for " + count + " responses; received statuses=" + this.messages.statuses + ", bodies=" + this.messages.bodies, failure);
                    }
                    assertTrue(length > 0, "response ended early");
                    this.pending = ByteBuffer.wrap(bytes, 0, length);
                }
                this.parser.parseNext(this.pending);
            }
        }

        void assertClosed() throws IOException {
            assertFalse(this.pending.hasRemaining(), "unexpected response bytes after the last final");
            assertEquals(-1, this.socket.getInputStream().read(), "unexpected final response after rejection");
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    static final class Messages implements HttpParser.ResponseHandler {
        final         List<Integer>         statuses = new ArrayList<>();
        final         List<String>          bodies   = new ArrayList<>();
        private final List<HttpFields>      headers  = new ArrayList<>();
        private final ByteArrayOutputStream body     = new ByteArrayOutputStream();
        private       HttpFields            current;

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            this.statuses.add(status);
            this.current = new HttpFields();
            this.body.reset();
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            this.current.add(field);
        }

        @Override
        public boolean content(ByteBuffer content) {
            byte[] bytes = new byte[content.remaining()];
            content.get(bytes);
            this.body.writeBytes(bytes);
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.bodies.add(this.body.toString(StandardCharsets.US_ASCII));
            this.headers.add(this.current);
            return true;
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported early EOF");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
