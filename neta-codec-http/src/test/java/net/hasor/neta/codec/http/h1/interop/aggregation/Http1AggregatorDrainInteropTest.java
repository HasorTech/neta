/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.aggregation;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.util.BufferUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, routed={1}, framing={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1AggregatorDrainInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean secure : new boolean[] { false, true }) {
            for (boolean routed : new boolean[] { false, true }) {
                for (String framing : new String[] { "http10", "fixed", "chunked" }) {
                    cases.add(new Object[] { secure, routed, framing });
                }
            }
        }

        return cases;
    }

    private final InteropTls                         tls;
    private final boolean                            routed;
    private final boolean                            chunked;
    private final HttpVersion                        version;
    private final org.eclipse.jetty.http.HttpVersion jettyVersion;

    public Http1AggregatorDrainInteropTest(boolean secure, boolean routed, String framing) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.routed = routed;
        this.chunked = StringUtils.equals(framing, "chunked");
        this.version = StringUtils.equals(framing, "http10") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
        this.jettyVersion = StringUtils.equals(framing, "http10") ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyGeneratedRequestsResumeAndReceiveOrderedResponses() throws Throwable {
        byte[] wire = generateMessages(false);
        try (Endpoint server = new Endpoint(false, 0, wire.length); Socket peer = connect(server.port)) {
            peer.getOutputStream().write(wire);
            peer.getOutputStream().flush();
            server.resumeAndCheck();
            readMessages(peer.getInputStream(), true);
            server.channel.close().get(5, TimeUnit.SECONDS);
            assertEquals(-1, peer.getInputStream().read());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyGeneratedResponsesResumeWithoutAnotherPeerWrite() throws Throwable {
        this.checkResponses(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerHalfCloseDoesNotDiscardBlockedResponses() throws Throwable {
        this.checkResponses(true);
    }

    private void checkResponses(boolean halfClose) throws Throwable {
        byte[] wire = generateMessages(true);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            Future<?> peerResult = executor.submit(() -> {
                try (Socket raw = listener.accept()) {
                    raw.setSoTimeout(5000);
                    Socket peer = raw;
                    if (this.tls != null) {
                        SSLSocket ssl = (SSLSocket) this.tls.serverContext.getSocketFactory().createSocket(raw, "localhost", raw.getPort(), false);
                        ssl.setUseClientMode(false);
                        ssl.startHandshake();
                        peer = ssl;
                    }
                    try (Socket connection = peer) {
                        readMessages(connection.getInputStream(), false);
                        connection.getOutputStream().write(wire);
                        connection.getOutputStream().flush();
                        if (halfClose) {
                            connection.shutdownOutput();
                            if (this.tls != null) {
                                assertFalse(raw.isOutputShutdown(), "TLS fixture unexpectedly shut down TCP output");
                            }
                        }
                        assertEquals(-1, connection.getInputStream().read());
                    }
                }
                return null;
            });
            try (Endpoint client = new Endpoint(true, listener.getLocalPort(), wire.length)) {
                for (int i = 0; i < 3; i++) {
                    FullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/" + i, ByteBuf.EMPTY);
                    request.addHeader(HttpHeaderNames.HOST, "localhost");
                    request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                    client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                }
                if (halfClose) {
                    assertTrue(client.sourceEnded.await(5, TimeUnit.SECONDS), "peer input end was not received: " + client.errors);
                }
                client.resumeAndCheck();
                client.channel.close().get(5, TimeUnit.SECONDS);
                peerResult.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "peer executor did not stop");
        }
    }

    private Socket connect(int port) throws IOException {
        Socket peer = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
        try {
            peer.connect(new InetSocketAddress("localhost", port), 5000);
            peer.setSoTimeout(5000);
            if (peer instanceof SSLSocket ssl) {
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
            }
            return peer;
        } catch (IOException | RuntimeException | Error failure) {
            peer.close();
            throw failure;
        }
    }

    private byte[] generateMessages(boolean response) throws IOException {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        for (int i = 0; i < 3; i++) {
            HttpFields fields = new HttpFields();
            fields.put("Host", "localhost");
            fields.put("Connection", "keep-alive");
            byte[] bytes = body(i);
            fields.put(this.chunked ? "Transfer-Encoding" : "Content-Length", this.chunked ? "chunked" : Integer.toString(bytes.length));
            MetaData info = response ? new MetaData.Response(this.jettyVersion, 200, fields, this.chunked ? -1 : bytes.length) : new MetaData.Request("POST", new HttpURI("/" + i), this.jettyVersion, fields, this.chunked ? -1 : bytes.length);
            HttpGenerator generator = new HttpGenerator();
            ByteBuffer header = BufferUtil.allocate(4096);
            ByteBuffer chunk = BufferUtil.allocate(HttpGenerator.CHUNK_SIZE);
            ByteBuffer content = ByteBuffer.wrap(bytes);
            int rounds = 0;

            while (!generator.isEnd()) {
                assertTrue(++rounds < 10, "Jetty generator did not finish");
                HttpGenerator.Result result = response ? generator.generateResponse((MetaData.Response) info, false, header, chunk, content, true) : generator.generateRequest((MetaData.Request) info, header, chunk, content, true);
                if (result == HttpGenerator.Result.FLUSH) {
                    drain(header, wire);
                    drain(chunk, wire);
                    drain(content, wire);
                } else {
                    assertTrue(result == HttpGenerator.Result.CONTINUE || result == HttpGenerator.Result.DONE, result.toString());
                }
            }
        }

        return wire.toByteArray();
    }

    private static void drain(ByteBuffer source, ByteArrayOutputStream target) {
        byte[] bytes = new byte[source.remaining()];
        source.get(bytes);
        target.writeBytes(bytes);
    }

    private static byte[] body(int index) {
        byte[] body = new byte[8192 + index];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 31 + index);
        }

        return body;
    }

    private void readMessages(InputStream input, boolean response) throws IOException {
        PeerMessages messages = new PeerMessages(response);
        HttpParser parser = response ? new HttpParser((HttpParser.ResponseHandler) messages) : new HttpParser((HttpParser.RequestHandler) messages);
        byte[] bytes = new byte[4096];
        ByteBuffer pending = ByteBuffer.allocate(0);

        while (messages.count < 3) {
            if (parser.isComplete()) {
                parser.reset();
            }
            if (!pending.hasRemaining()) {
                int read = input.read(bytes);
                assertTrue(read > 0, "EOF before all messages");
                pending = ByteBuffer.wrap(bytes, 0, read);
            }
            parser.parseNext(pending);
        }
        assertFalse(pending.hasRemaining(), "unexpected bytes after the third message");
    }

    private final class PeerMessages implements HttpParser.RequestHandler, HttpParser.ResponseHandler {
        private final boolean               response;
        private final ByteArrayOutputStream content = new ByteArrayOutputStream();
        private       int                   count;

        private PeerMessages(boolean response) {
            this.response = response;
        }

        @Override
        public boolean startRequest(String method, String uri, org.eclipse.jetty.http.HttpVersion version) {
            assertEquals("GET", method);
            assertEquals("/" + this.count, uri);
            assertEquals(jettyVersion, version);
            return false;
        }

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            assertEquals(jettyVersion, version);
            assertEquals(200, status);
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            drain(content, this.content);
            return false;
        }

        @Override
        public boolean messageComplete() {
            assertArrayEquals(this.response ? body(this.count) : new byte[0], this.content.toByteArray());
            this.content.reset();
            this.count++;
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
        public void parsedHeader(HttpField field) {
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

    private final class Endpoint implements AutoCloseable {
        private final    NetManager       manager     = new NetManager();
        private final    Queue<Throwable> errors      = new ConcurrentLinkedQueue<>();
        private final    CountDownLatch   blocked     = new CountDownLatch(1);
        private final    CountDownLatch   delivered   = new CountDownLatch(3);
        private final    CountDownLatch   sourceEnded = new CountDownLatch(1);
        private final    int              port;
        private          NetChannel       channel;
        private volatile boolean          open;
        private          ByteBuf          joined;
        private          int              messages;

        private Endpoint(boolean response, int peerPort, int batchSize) throws Exception {
            ProtoConfig oneSlot = new ProtoConfig();
            oneSlot.setRcvSlotSize(1);
            ProtoInitializer http = ctx -> {
                // Coalesce only this bounded fixture batch, independent of TCP/TLS record splits.
                ctx.addLastDecoder("batch", new ProtoHandler<ByteBuf, ByteBuf>() {
                    private final ByteBuffer bytes = ByteBuffer.allocate(batchSize);
                    private       boolean    published;

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent) {
                            sourceEnded.countDown();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore()) {
                            ByteBuf data = src.takeMessage();
                            try {
                                assertTrue(data.readableBytes() <= this.bytes.remaining(), "unexpected extra peer data");
                                data.readBuffer(this.bytes);
                            } finally {
                                data.release();
                            }
                        }
                        if (!this.published && !this.bytes.hasRemaining() && dst.hasSlot()) {
                            joined = ByteBuf.wrap(this.bytes.array());
                            assertTrue(dst.offerMessage(joined));
                            this.published = true;
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("http", response ? new HttpClientDuplex() : new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", response ? new HttpResponseAggregator() : new HttpRequestAggregator());
                ctx.addLastDecoder("consumer", oneSlot, new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        channel = (NetChannel) context.getChannel();
                        channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        if (!open) {
                            if (src.hasMore()) {
                                blocked.countDown();
                            }
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore()) {
                            HttpObject message = src.takeMessage();
                            try {
                                assertFalse(message.isBad());
                                assertTrue(response ? message instanceof FullHttpResponse : message instanceof FullHttpRequest);
                                ByteBuf content = ((HttpContent) message).content();
                                int index = messages++;
                                byte[] expected = body(index);
                                assertEquals(expected.length, content.readableBytes());
                                byte[] actual = new byte[content.readableBytes()];
                                content.getBytes(content.readerIndex(), actual);

                                assertArrayEquals(expected, actual);
                                // Jetty generates HTTP/1.1 status lines, including replies to HTTP/1.0.
                                assertEquals(response ? HttpVersion.HTTP_1_1 : version, response ? ((HttpResponse) message).protocolVersion() : ((HttpRequest) message).protocolVersion());
                                if (response) {
                                    assertEquals(200, ((HttpResponse) message).status().code());
                                } else {
                                    assertEquals("/" + index, ((HttpRequest) message).uri());
                                    FullHttpResponse reply = new DefaultFullHttpResponse(version, HttpStatus.OK, ByteBuf.wrap(actual));
                                    reply.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                    reply.addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : Integer.toString(actual.length));
                                    context.sendData(reply).onFailed(f -> errors.add(f.getCause()));
                                }
                                delivered.countDown();
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
            };
            ProtoInitializer initialize = ctx -> {
                if (tls != null) {
                    ctx.addLast("tls", new SslDuplex(tls.netaConfig(!response, "http/1.1")));
                }
                if (routed) {
                    ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "http");
                    route.addBranch("http", http);
                    route.activateBranch("http");
                    ctx.addLast("route", route);
                } else {
                    http.config(ctx);
                }
            };

            try {
                if (response) {
                    this.port = peerPort;
                    this.channel = this.manager.connectSync(new InetSocketAddress("localhost", peerPort), initialize, TcpProvider.newConfig());
                } else {
                    this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), initialize, TcpProvider.newConfig()).getListenPort();
                }
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        private void resumeAndCheck() throws Throwable {
            assertTrue(this.blocked.await(5, TimeUnit.SECONDS), "consumer was not reached: " + this.errors);
            assertEquals(3, this.delivered.getCount());
            synchronized (this.channel) {
                assertFalse(this.channel.isClose(), "input end closed a blocked consumer");
                this.open = true;
            }
            ((SoContextService) this.channel.getContext()).notifyRcvChannelData(this.channel.getChannelId());

            assertTrue(this.delivered.await(5, TimeUnit.SECONDS), "pending messages did not drain: " + this.errors);
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(0, this.joined.refCnt());
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }
}
