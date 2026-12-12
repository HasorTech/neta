/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HostPortHttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.http2.parser.WindowRateControl;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},netaServer={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2ControlBacklogInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> modes() {
        List<Object[]> modes = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean server : new boolean[] { false, true })
                    modes.add(new Object[] { transport, oneSlot, server });
            }
        }

        return modes;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean netaServer;

    public Http2ControlBacklogInteropTest(String transport, boolean oneSlot, boolean netaServer) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.netaServer = netaServer;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyPingFloodClosesTheBlockedConnection() throws Exception {
        flood(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettySettingsFloodClosesTheBlockedConnection() throws Exception {
        flood(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseReleasesTransportResourcesAfterCompressedExchanges() throws Exception {
        checkCompressionClose(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulCloseReleasesTransportResourcesAfterCompressedExchanges() throws Exception {
        checkCompressionClose(true);
    }

    private void checkCompressionClose(boolean graceful) throws Exception {
        try (Peer peer = new Peer()) {
            peer.retainedHeader = "value-".repeat(500);
            for (int i = 0; i < 2; i++) {
                if (netaServer) {
                    HttpFields fields = new HttpFields();
                    fields.add("x-retained", peer.retainedHeader);
                    FuturePromise<Stream> opened = new FuturePromise<>();
                    peer.session.newStream(new HeadersFrame(peer.request(fields), null, true), opened, new Stream.Listener.Adapter() {
                        @Override
                        public void onHeaders(Stream stream, HeadersFrame frame) {
                            try {
                                assertEquals(peer.retainedHeader, frame.getMetaData().getFields().get("x-retained"));
                                assertTrue(frame.isEndStream());
                                peer.responses.add(((MetaData.Response) frame.getMetaData()).getStatus());
                            } catch (Throwable failure) {
                                peer.errors.add(failure);
                            }
                        }
                    });
                    opened.get(5, TimeUnit.SECONDS);
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/retained");
                    request.scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
                    request.addHeader("host", peer.originAuthority());
                    request.addHeader("x-retained", peer.retainedHeader);
                    peer.channel.sendData(request).get(5, TimeUnit.SECONDS);
                }
                assertEquals(Integer.valueOf(200), peer.responses.poll(5, TimeUnit.SECONDS), peer.errors.toString());
                peer.barrier(-100 - i);
            }
            assertRepeatedHeaderBlockShrank(peer.outboundHeaders, "Neta");
            assertRepeatedHeaderBlockShrank(peer.inboundHeaders, "Jetty");

            peer.expectClosure = true;
            if (graceful) {
                peer.channel.close().get(5, TimeUnit.SECONDS);
            } else {
                peer.channel.closeNow();
            }
            assertTrue(waitUntil(() -> peer.session.isClosed(), 5000), "native peer did not observe closure");
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    private static void assertRepeatedHeaderBlockShrank(Queue<Integer> lengths, String sender) {
        Integer first = lengths.poll();
        Integer second = lengths.poll();
        assertNotNull(first, sender);
        assertNotNull(second, sender);
        assertTrue(first > 1000, sender + " must send the original field value");
        assertTrue(second < first / 2, sender + " must reuse the compression dictionary for the repeated value");
    }

    private void flood(boolean settings) throws Exception {
        try (Peer peer = new Peer()) {
            peer.expectClosure = true;
            peer.paused.set(true);
            for (int i = 0; i < 2048 && !peer.channel.isClose(); i++) {
                try {
                    peer.send(settings, i);
                } catch (ExecutionException failure) {
                    assertTrue(waitUntil(() -> peer.channel.isClose(), 1000), "write failed before Neta rejected the flood: " + failure);
                    break;
                }
            }

            assertTrue(waitUntil(() -> peer.channel.isClose(), 1000), "blocked output accepted an unbounded control flood");
            assertEquals(Long.valueOf(Http2ErrorCode.ENHANCE_YOUR_CALM), peer.localErrors.poll(5, TimeUnit.SECONDS));
            peer.channel.close().get(5, TimeUnit.SECONDS);

            assertTrue(waitUntil(() -> peer.session.isClosed(), 5000), "native peer did not observe closure");
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyReceivesEveryResumedAckAndAFollowingResponse() throws Exception {
        try (Peer peer = new Peer()) {
            int before = peer.sentSettingsAcks.get();
            int receivedBefore = peer.receivedControls.get();
            peer.paused.set(true);
            for (int i = 0; i < 64; i++) {
                peer.send(false, i);
                peer.send(true, i);
            }

            assertTrue(waitUntil(() -> peer.receivedControls.get() >= receivedBefore + 128, 5000));
            assertFalse(peer.channel.isClose());
            peer.paused.set(false);
            peer.channel.flush().get(5, TimeUnit.SECONDS);
            for (long i = 0; i < 64; i++) {
                Long pong = peer.pongs.poll(5, TimeUnit.SECONDS);
                assertEquals(Long.valueOf(i), pong, "peer errors=" + peer.errors + ", local errors=" + peer.localErrors);
            }
            assertTrue(waitUntil(() -> peer.sentSettingsAcks.get() == before + 64, 5000));
            if (!netaServer) {
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/after-controls");
                request.scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
                request.addHeader("host", peer.originAuthority());
                peer.channel.sendData(request).get(5, TimeUnit.SECONDS);
                assertEquals(Integer.valueOf(200), peer.responses.poll(5, TimeUnit.SECONDS));
            } else {
                CompletableFuture<Integer> response = new CompletableFuture<>();
                MetaData.Request metadata = new MetaData.Request("GET", StringUtils.equals(transport, "TCP") ? "http" : "https", new HostPortHttpField(peer.originAuthority()), "/after-controls", org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields(), -1);
                FuturePromise<Stream> opened = new FuturePromise<>();
                peer.session.newStream(new HeadersFrame(metadata, null, true), opened, new Stream.Listener.Adapter() {
                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        if (frame.isEndStream()) {
                            response.complete(((MetaData.Response) frame.getMetaData()).getStatus());
                        } else {
                            response.completeExceptionally(new AssertionError("empty response did not complete"));
                        }
                    }
                });
                opened.get(5, TimeUnit.SECONDS);
                assertEquals(Integer.valueOf(200), response.get(5, TimeUnit.SECONDS));
            }

            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
            assertTrue(peer.localErrors.isEmpty());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 90000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedPushLimitKeepsExistingStreamsAndRecoversAfterPeerReset() throws Exception {
        try (Peer peer = new Peer(true)) {
            peer.openParent();
            for (int id = 2; id <= 2048; id += 2)
                peer.push(id, "initial");
            assertTrue(waitUntil(() -> peer.promises.size() == 1024, 10000), peer.errors.toString());
            peer.promises.clear();
            peer.push(2050, "new-dictionary-entry");

            assertTrue(waitUntil(() -> peer.localResets.containsKey(2050), 5000), peer.errors.toString());
            assertEquals(Long.valueOf(Http2ErrorCode.ENHANCE_YOUR_CALM), peer.localResets.get(2050));
            if (!netaServer) {
                assertTrue(waitUntil(() -> peer.peerResets.containsKey(2050), 5000), peer.errors.toString());
            }
            peer.barrier(-3);
            assertTrue(peer.promises.isEmpty());
            if (netaServer) {
                assertTrue(peer.peerResets.isEmpty());
            }
            org.eclipse.jetty.util.FutureCallback reset = new org.eclipse.jetty.util.FutureCallback();
            peer.session.getStream(2).reset(new ResetFrame(2, (int) Http2ErrorCode.CANCEL), reset);
            reset.get(5, TimeUnit.SECONDS);
            peer.barrier(-4);
            assertEquals(Long.valueOf(Http2ErrorCode.CANCEL), peer.localResets.get(2));
            peer.push(2052, "new-dictionary-entry");

            assertTrue(waitUntil(() -> peer.promises.containsKey(2052), 5000), peer.errors.toString());
            assertEquals("new-dictionary-entry", peer.promises.get(2052));
            peer.respond(4);
            peer.push(2054, "after-completion");
            assertTrue(waitUntil(() -> peer.promises.containsKey(2054), 5000), peer.errors.toString());
            peer.respond(2052);
            peer.respond(1);
            peer.barrier(-5);

            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
            assertTrue(peer.localErrors.isEmpty(), peer.localErrors.toString());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    private final class Peer implements AutoCloseable {
        private final    TrackingAllocator             allocator        = new TrackingAllocator();
        private final    NetManager                    manager          = new NetManager(allocator.config());
        private          HTTP2Client                   client;
        private          Server                        server;
        private final    InteropTls                    tls;
        private final    AtomicBoolean                 paused           = new AtomicBoolean();
        private final    AtomicInteger                 receivedControls = new AtomicInteger();
        private final    AtomicInteger                 sentSettingsAcks = new AtomicInteger();
        private final    LinkedBlockingQueue<Long>     pongs            = new LinkedBlockingQueue<>();
        private final    LinkedBlockingQueue<Long>     localErrors      = new LinkedBlockingQueue<>();
        private final    LinkedBlockingQueue<Integer>  responses        = new LinkedBlockingQueue<>();
        private final    Queue<Integer>                inboundHeaders   = new ConcurrentLinkedQueue<>();
        private final    Queue<Integer>                outboundHeaders  = new ConcurrentLinkedQueue<>();
        private final    Queue<Throwable>              errors           = new ConcurrentLinkedQueue<>();
        private final    CompletableFuture<NetChannel> accepted         = new CompletableFuture<>();
        private final    CompletableFuture<Session>    jettyAccepted    = new CompletableFuture<>();
        private final    CompletableFuture<Stream>     parent           = new CompletableFuture<>();
        private final    Map<Integer, String>          promises         = new ConcurrentHashMap<>();
        private final    Map<Integer, Long>            localResets      = new ConcurrentHashMap<>();
        private final    Map<Integer, Integer>         peerResets       = new ConcurrentHashMap<>();
        private final    boolean                       reservations;
        private volatile boolean                       expectClosure;
        private volatile boolean                       closing;
        private volatile String                        retainedHeader;
        private final    NetChannel                    channel;
        private final    Session                       session;

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean reservations) throws Exception {
            this.reservations = reservations;
            try {
                tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
                if (netaServer) {
                    NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initializeNeta, TcpProvider.newConfig());
                    client = new HTTP2Client();
                    if (reservations) {
                        client.setMaxConcurrentPushedStreams(2048);
                    }
                    client.setProtocols(List.of("h2"));
                    SslContextFactory.Client ssl = null;
                    if (tls != null) {
                        ssl = new SslContextFactory.Client();
                        ssl.setSslContext(tls.clientContext);
                        ssl.setIncludeProtocols(transport);
                        ssl.setEndpointIdentificationAlgorithm("HTTPS");
                        client.addBean(ssl);
                    }
                    client.start();
                    FuturePromise<Session> connected = new FuturePromise<>();
                    client.connect(ssl, new InetSocketAddress("localhost", listen.getListenPort()), sessionListener(), connected);
                    session = connected.get(5, TimeUnit.SECONDS);
                    channel = accepted.get(5, TimeUnit.SECONDS);
                } else {
                    server = new Server();
                    RawHTTP2ServerConnectionFactory http2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), sessionListener());
                    // This test measures Neta's backlog, not Jetty's default incoming ACK rate limit.
                    http2.setRateControlFactory(new WindowRateControl.Factory(16384));
                    if (reservations) {
                        http2.setMaxHeaderBlockFragment(8);
                    }
                    ServerConnector connector;
                    if (tls == null) {
                        connector = new ServerConnector(server, http2);
                    } else {
                        SslContextFactory.Server ssl = new SslContextFactory.Server();
                        ssl.setSslContext(tls.serverContext);
                        ssl.setIncludeProtocols(transport);
                        ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                        connector = new ServerConnector(server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http2);
                    }
                    connector.setHost("127.0.0.1");
                    connector.setPort(0);
                    server.addConnector(connector);
                    server.start();

                    channel = manager.connectSync(new InetSocketAddress("localhost", connector.getLocalPort()), this::initializeNeta, TcpProvider.newConfig());
                    channel.flush().get(5, TimeUnit.SECONDS);
                    session = jettyAccepted.get(5, TimeUnit.SECONDS);
                }
                assertTrue(waitUntil(() -> sentSettingsAcks.get() > 0, 5000), "initial SETTINGS was not processed: " + errors);
                send(false, -1);
                Long pong = pongs.poll(5, TimeUnit.SECONDS);
                assertEquals(Long.valueOf(-1), pong, "peer errors=" + errors + ", local errors=" + localErrors + ", received=" + receivedControls.get());
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initializeNeta(ProtoBuildContext ctx) {
            ProtoConfig limits = new ProtoConfig();
            limits.setSndSlotSize(oneSlot ? 1 : 16);
            limits.setRcvSlotSize(oneSlot ? 1 : 16);
            if (tls != null) {
                SslConfig ssl = tls.netaConfig(netaServer, "h2");
                ssl.setProtocols(new String[] { transport });
                if (!netaServer) {
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                }
                ctx.addLast("tls", limits, new SslDuplex(ssl));
            }

            ctx.addLast("frames", limits, new Http2FrameDuplex(netaServer));
            ctx.addLastDecoder("count", (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = (Http2Frame) src.takeMessage();
                    if ((frame.flags() & 1) == 0 && (frame.type() == FrameType.PING.getType() || frame.type() == FrameType.SETTINGS.getType())) {
                        receivedControls.incrementAndGet();
                    }
                    if (retainedHeader != null && frame.type() == FrameType.HEADERS.getType()) {
                        inboundHeaders.add(frame.payloadLength());
                    }
                    dst.offerMessage(frame);
                }
                return ProtoStatus.Next;
            });
            ctx.addLastEncoder("gate", limits, (context, src, dst) -> {
                while (!paused.get() && src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = (Http2Frame) src.takeMessage();
                    if (frame.type() == FrameType.SETTINGS.getType() && (frame.flags() & 1) != 0) {
                        sentSettingsAcks.incrementAndGet();
                    }
                    if (retainedHeader != null && frame.type() == FrameType.HEADERS.getType()) {
                        outboundHeaders.add(frame.payloadLength());
                    }
                    dst.offerMessage(frame);
                }
                return ProtoStatus.Next;
            });
            Http2Settings settings = Http2Settings.defaultLocalSettings(netaServer);
            if (reservations) {
                settings.enablePush(true).maxConcurrentStreams(2048);
            }
            ctx.addLast("messages", limits, new Http2ObjectDuplex(netaServer, settings));
            if (netaServer) {
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
            } else {
                ctx.addLastDecoder("aggregate", new HttpResponseAggregator());
            }
            ctx.addLastDecoder("application", new ProtoHandler<HttpObject, Object>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    accepted.complete((NetChannel) context.getChannel());
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        HttpObject request = src.takeMessage();
                        try {
                            if (!netaServer) {
                                assertInstanceOf(FullHttpResponse.class, request);
                                assertFalse(request.isBad());
                                if (retainedHeader != null) {
                                    assertEquals(retainedHeader, ((FullHttpResponse) request).getString("x-retained"));
                                }
                                responses.add(((FullHttpResponse) request).status().code());
                                continue;
                            }
                            if (reservations) {
                                continue;
                            }

                            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                            response.streamId(request.streamId());
                            if (retainedHeader != null) {
                                assertEquals(retainedHeader, ((FullHttpRequest) request).getString("x-retained"));
                                response.addHeader("x-retained", retainedHeader);
                            }
                            context.sendData(response).onFailed(done -> errors.add(done.getCause()));
                        } finally {
                            request.release();
                        }
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof Http2GoawayEvent) {
                        localErrors.add(((Http2GoawayEvent) event.getData()).errorCode());
                    }
                    if (event.getData() instanceof Http2PushPromiseEvent promise) {
                        assertNull(promises.put((int) promise.promisedStreamId(), promise.headers().getString("x-push")));
                    }
                    if (event.getData() instanceof Http2ResetEvent reset) {
                        long expected = reset.isRemote() ? Http2ErrorCode.CANCEL : Http2ErrorCode.ENHANCE_YOUR_CALM;
                        if (reset.errorCode() != expected || localResets.putIfAbsent((int) reset.streamId(), reset.errorCode()) != null) {
                            errors.add(new AssertionError("unexpected local reset " + reset));
                        }
                    }
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                    }
                    return false;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                    errors.add(failure);
                    return ProtoStatus.Next;
                }

                @Override
                public void onClose(ProtoContext context) {
                    allocator.closed = true;
                }
            });
        }

        private ServerSessionListener sessionListener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    jettyAccepted.complete(session);
                    return null;
                }

                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    if (reservations) {
                        parent.complete(stream);
                        return streamListener();
                    }

                    HttpFields fields = new HttpFields();
                    fields.add("content-length", "0");
                    if (retainedHeader != null) {
                        assertEquals(retainedHeader, frame.getMetaData().getFields().get("x-retained"));
                        fields.add("x-retained", retainedHeader);
                    }
                    stream.headers(new HeadersFrame(stream.getId(), new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), null, true), new Callback() {
                        @Override
                        public void succeeded() {
                        }

                        @Override
                        public void failed(Throwable failure) {
                            errors.add(failure);
                        }
                    });
                    return new Stream.Listener.Adapter();
                }

                @Override
                public void onPing(Session session, PingFrame frame) {
                    if (frame.isReply()) {
                        pongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                    }
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (!closing && !expectClosure) {
                        errors.add(failure);
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    if (!closing && !expectClosure) {
                        errors.add(new AssertionError("unexpected peer GOAWAY: " + frame));
                    }
                }
            };
        }

        private void send(boolean settings, long token) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            Callback callback = new Callback() {
                @Override
                public void succeeded() {
                    sent.complete(null);
                }

                @Override
                public void failed(Throwable failure) {
                    sent.completeExceptionally(failure);
                }
            };
            if (settings) {
                session.settings(new SettingsFrame(Map.of(), false), callback);
            } else {
                session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), callback);
            }
            sent.get(5, TimeUnit.SECONDS);
        }

        private Stream.Listener streamListener() {
            return new Stream.Listener.Adapter() {
                @Override
                public Stream.Listener onPush(Stream stream, PushPromiseFrame frame) {
                    assertNull(promises.put(frame.getPromisedStreamId(), frame.getMetaData().getFields().get("x-push")));
                    return streamListener();
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    if (frame.getError() != Http2ErrorCode.ENHANCE_YOUR_CALM || peerResets.putIfAbsent(frame.getStreamId(), frame.getError()) != null) {
                        errors.add(new AssertionError("unexpected peer reset " + frame));
                    }
                }

                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    if (frame.isEndStream()) {
                        responses.add(((MetaData.Response) frame.getMetaData()).getStatus());
                    }
                }
            };
        }

        private void openParent() throws Exception {
            if (netaServer) {
                FuturePromise<Stream> opened = new FuturePromise<>();
                session.newStream(new HeadersFrame(request(new HttpFields()), null, true), opened, streamListener());
                parent.complete(opened.get(5, TimeUnit.SECONDS));
            } else {
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/parent");
                request.scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
                request.addHeader("host", originAuthority());
                channel.sendData(request).get(5, TimeUnit.SECONDS);
                parent.get(5, TimeUnit.SECONDS);
            }
            barrier(-2);
        }

        private MetaData.Request request(HttpFields fields) {
            return new MetaData.Request("GET", StringUtils.equals(transport, "TCP") ? "http" : "https", new HostPortHttpField(originAuthority()), "/parent", org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
        }

        private String originAuthority() {
            InetSocketAddress endpoint = (InetSocketAddress) (netaServer ? channel.getLocalAddr() : channel.getRemoteAddr());
            String host = netaServer && this.tls == null ? "127.0.0.1" : "localhost";
            return host + ":" + endpoint.getPort();
        }

        private void push(int id, String value) throws Exception {
            if (netaServer) {
                HttpHeaders fields = new DefaultHttpHeaders();
                try {
                    fields.addHeader(":method", "GET");
                    fields.addHeader(":scheme", StringUtils.equals(transport, "TCP") ? "http" : "https");
                    fields.addHeader(":authority", originAuthority());
                    fields.addHeader(":path", "/parent");
                    fields.addHeader("x-push", value);
                    channel.fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
                    channel.flush().get(5, TimeUnit.SECONDS);
                    assertEquals(value, fields.getString("x-push"));
                } finally {
                    fields.release();
                }
            } else {
                HttpFields fields = new HttpFields();
                fields.add("x-push", value);
                FuturePromise<Stream> pushed = new FuturePromise<>();
                parent.get(5, TimeUnit.SECONDS).push(new PushPromiseFrame(1, request(fields)), pushed, streamListener());
                assertEquals(id, pushed.get(5, TimeUnit.SECONDS).getId());
            }
        }

        private void barrier(long token) throws Exception {
            send(false, token);
            assertEquals(Long.valueOf(token), pongs.poll(5, TimeUnit.SECONDS), errors.toString());
        }

        private void respond(int id) throws Exception {
            if (netaServer) {
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(id);
                channel.sendData(response).get(5, TimeUnit.SECONDS);
            } else {
                org.eclipse.jetty.util.FutureCallback sent = new org.eclipse.jetty.util.FutureCallback();
                session.getStream(id).headers(new HeadersFrame(id, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields()), null, true), sent);
                sent.get(5, TimeUnit.SECONDS);
            }
            assertEquals(Integer.valueOf(200), responses.poll(5, TimeUnit.SECONDS), errors.toString());
        }

        @Override
        public void close() throws Exception {
            closing = true;
            if (channel != null) {
                channel.closeNow();
            }
            try {
                if (client != null) {
                    client.stop();
                }
            } finally {
                try {
                    if (server != null) {
                        server.stop();
                    }
                } finally {
                    manager.shutdown();
                    allocator.assertReleased();
                }
            }
        }
    }

    private static final class TrackingAllocator extends BasicByteBufAllocator {
        private final    Queue<ByteBuf> observed            = new ConcurrentLinkedQueue<>();
        private final    AtomicInteger  allocatedAfterClose = new AtomicInteger();
        private volatile boolean        closed;

        private TrackingAllocator() {
            super(false, 8192, 8192);
        }

        private NetConfig config() {
            NetConfig config = new NetConfig();
            config.setBufAllocator(this);
            return config;
        }

        @Override
        public boolean isDirect() {
            return ByteBufAllocator.DEFAULT.isDirect();
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBufAllocator.DEFAULT.jvmBuffer(capacity);
        }

        @Override
        public ByteBuf buffer(int initial, int maximum) {
            ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(initial, maximum);
            if (closed) {
                allocatedAfterClose.incrementAndGet();
            }
            if (buffer != ByteBuf.EMPTY) {
                observed.add(buffer.retain());
            }
            return buffer;
        }

        private void assertReleased() {
            int retained = 0;
            int extraReferences = 0;

            try {
                for (ByteBuf buffer : observed) {
                    int count = buffer.refCnt();
                    if (count != 1) {
                        retained++;
                        extraReferences += count - 1;
                    }
                }
                assertEquals(0, retained, "buffers still owned after shutdown; extra references=" + extraReferences + ", allocated after close=" + allocatedAfterClose.get());
            } finally {
                // The isolated negative fixture retains every allocation until all transport workers stop.
                ByteBuf buffer;
                while ((buffer = observed.poll()) != null) {
                    while (buffer.refCnt() > 1)
                        buffer.release();
                    buffer.release();
                }
            }
        }
    }
}
