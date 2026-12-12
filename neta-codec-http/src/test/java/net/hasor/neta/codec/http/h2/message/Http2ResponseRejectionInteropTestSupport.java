/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.Flags;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http2ResponseRejectionInteropTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> modes = new ArrayList<>(parameters(false));
        modes.addAll(parameters(true));
        return modes;
    }

    private static Collection<Object[]> parameters(boolean nested) {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean one : new boolean[] { false, true }) {
                result.add(new Object[] { transport, one, nested });
            }
        }

        return result;
    }

    final String transport;

    private final boolean oneSlot;

    private final boolean nested;

    Http2ResponseRejectionInteropTestSupport(String transport, boolean oneSlot, boolean nested) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.nested = nested;
    }

    static ByteBuffer wireFrame(int type, int flags, int stream, byte[] payload) {
        ByteBuffer frame = ByteBuffer.allocate(9 + payload.length);
        frame.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
        frame.put((byte) type).put((byte) flags).putInt(stream).put(payload).flip();
        return frame;
    }

    static final class ResponseData {
        final String              body;
        final Map<String, String> headers  = new HashMap<>();
        final Map<String, String> trailers = new HashMap<>();

        private ResponseData(FullHttpResponse response) {
            this.body = new String(response.content().asByteArray(), StandardCharsets.US_ASCII);
            for (String name : response.headerNames()) {
                this.headers.put(name, response.getString(name));
            }
            for (String name : response.trailingHeaders().headerNames()) {
                this.trailers.put(name, response.trailingHeaders().getString(name));
            }
        }
    }

    final class Peer implements AutoCloseable {
        final NetManager                                    manager;
        final Server                                        server                 = new Server();
        final InteropTls                                    tls                    = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        final Queue<Throwable>                              errors                 = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<Stream>                   opened                 = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Long>                     pongs                  = new LinkedBlockingQueue<>();
        final CompletableFuture<Session>                    connected              = new CompletableFuture<>();
        final CountDownLatch                                peerClosed             = new CountDownLatch(1);
        final CountDownLatch                                abruptPeerClose        = new CountDownLatch(1);
        final CompletableFuture<HttpProtocolStateException> aggregationFailure     = new CompletableFuture<>();
        final Map<Integer, ResponseData>                    received               = new ConcurrentHashMap<>();
        final Map<Integer, Integer>                         expectedStatuses       = new ConcurrentHashMap<>();
        final Map<Integer, String>                          rejected               = new ConcurrentHashMap<>();
        final Map<Integer, AtomicInteger>                   created                = new ConcurrentHashMap<>();
        final Map<Integer, AtomicInteger>                   closed                 = new ConcurrentHashMap<>();
        final Map<Long, Long>                               netaResets             = new ConcurrentHashMap<>();
        final Map<Long, Long>                               peerResets             = new ConcurrentHashMap<>();
        final Map<Long, byte[]>                             wireHeaders            = new ConcurrentHashMap<>();
        final Set<Long>                                     sentHeaders            = ConcurrentHashMap.newKeySet();
        final Map<Long, AtomicInteger>                      headerFragments        = new ConcurrentHashMap<>();
        final Map<Long, Map<String, String>>                promises               = new ConcurrentHashMap<>();
        final LinkedBlockingQueue<Integer>                  goaways                = new LinkedBlockingQueue<>();
        final AtomicInteger                                 peerGoawayLastStream   = new AtomicInteger(-1);
        final AtomicInteger                                 localGoaway            = new AtomicInteger(-1);
        final Set<Long>                                     localResets            = ConcurrentHashMap.newKeySet();
        final Set<Long>                                     remoteResets           = ConcurrentHashMap.newKeySet();
        final Map<Long, Long>                               incompleteRemoteResets = new ConcurrentHashMap<>();
        final Map<Integer, Long>                            childResets            = new ConcurrentHashMap<>();
        final Map<Integer, Long>                            childGoaways           = new ConcurrentHashMap<>();
        final Map<Integer, Boolean>                         notifiedAtClose        = new ConcurrentHashMap<>();
        final Map<Integer, AbstractHttp2Event>              notifications          = new ConcurrentHashMap<>();
        final AtomicInteger                                 blockedPasses          = new AtomicInteger();
        ProtoPartitionControl partitions;
        ProtoContext          headerContext;
        ProtoContext          leafContext;
        NetChannel            channel;
        Session               session;
        int                   port;
        int                   nextStream = 1;
        long                  ping;
        volatile boolean       blocked;
        volatile boolean       leafBlocked;
        volatile boolean       closing;
        volatile boolean       keepNotifications;
        volatile boolean       expectAggregationFailure;
        volatile boolean       expectAbruptPeerClose;
        volatile int           expectedGoaway    = -1;
        volatile long          expectedResetCode = Http2ErrorCode.PROTOCOL_ERROR;
        final    Http2Settings settings;
        final    boolean       aggregateBeforePartition;
        final    boolean       streamLocalManager;
        final    boolean       gatedChildInput;

        Peer() throws Exception {
            this(0);
        }

        Peer(int headerFragment) throws Exception {
            this(headerFragment, Http2Settings.defaultLocalSettings(false).maxHeaderListSize());
        }

        Peer(int headerFragment, long headerListSize) throws Exception {
            this(headerFragment, headerListSize, false, false, false);
        }

        Peer(boolean aggregateBeforePartition, boolean streamLocalManager) throws Exception {
            this(aggregateBeforePartition, streamLocalManager, false);
        }

        Peer(boolean aggregateBeforePartition, boolean streamLocalManager, boolean gatedChildInput) throws Exception {
            this(0, Http2Settings.defaultLocalSettings(false).maxHeaderListSize(), aggregateBeforePartition, streamLocalManager, gatedChildInput);
        }

        Peer(int headerFragment, long headerListSize, boolean aggregateBeforePartition, boolean streamLocalManager, boolean gatedChildInput) throws Exception {
            // Each fixture uses one connection, but retains independent I/O and task workers.
            NetConfig config = new NetConfig();
            config.setIoThreads(2);
            config.setTaskThreads(2);
            this.manager = new NetManager(config);
            this.settings = Http2Settings.defaultLocalSettings(false).maxHeaderListSize(headerListSize);
            this.aggregateBeforePartition = aggregateBeforePartition;
            this.streamLocalManager = streamLocalManager;
            this.gatedChildInput = gatedChildInput;

            try {
                RawHTTP2ServerConnectionFactory http2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), this.listener());
                http2.setMaxHeaderBlockFragment(headerFragment);
                ServerConnector connector;
                if (this.tls == null) {
                    connector = new ServerConnector(this.server, 1, 1, http2);
                } else {
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(this.tls.serverContext);
                    ssl.setIncludeProtocols(transport);
                    ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                    connector = new ServerConnector(this.server, 1, 1, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http2);
                }
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                this.server.addConnector(connector);
                this.server.start();
                this.port = connector.getLocalPort();

                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", this.port), this::initialize, TcpProvider.newConfig());
                this.channel.flush().get(5, TimeUnit.SECONDS);
                this.session = this.connected.get(5, TimeUnit.SECONDS);
                this.barrier();
            } catch (Exception | Error failure) {
                try {
                    this.close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initialize(ProtoBuildContext context) {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            if (this.tls != null) {
                SslConfig ssl = this.tls.netaConfig(false, "h2");
                ssl.setProtocols(new String[] { transport });
                ssl.setPeerHost("localhost");
                ssl.setEndpointAlgorithm("HTTPS");
                context.addLast("tls", config, new SslDuplex(ssl));
            }

            context.addLast("frames", config, new Http2FrameDuplex(false, this.settings));
            context.addLastDecoder("wire", config, (ProtoHandler<Http2Frame, Http2Frame>) (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = src.takeMessage();
                    if (frame.type() == FrameType.HEADERS.getType() || frame.type() == FrameType.CONTINUATION.getType()) {
                        headerFragments.computeIfAbsent(frame.streamId(), key -> new AtomicInteger()).incrementAndGet();
                    }
                    if (frame.type() == FrameType.HEADERS.getType() && (frame.flags() & Flags.END_HEADERS) != 0) {
                        wireHeaders.put(frame.streamId(), java.util.Arrays.copyOfRange(frame.payload(), frame.payloadOffset(), frame.payloadOffset() + frame.payloadLength()));
                    }
                    assertTrue(dst.offerMessage(frame));
                }
                return ProtoStatus.Next;
            });
            context.addLastEncoder("sent-headers", config, (ProtoHandler<Http2Frame, Http2Frame>) (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = src.takeMessage();
                    if (frame.type() == FrameType.HEADERS.getType()) {
                        sentHeaders.add(frame.streamId());
                    }
                    assertTrue(dst.offerMessage(frame));
                }
                return ProtoStatus.Next;
            });
            context.addLast("http", config, new Http2ObjectDuplex(false, this.settings));
            if (this.aggregateBeforePartition) {
                context.addLastDecoder("early-aggregate", config, new HttpResponseAggregator(1024));
            }
            context.addLastDecoder("admission", config, new ProtoHandler<HttpObject, HttpObject>() {
                @Override
                public void onInit(String name, int size, ProtoContext ctx) {
                    headerContext = ctx;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                    if (blocked && src.hasMore()) {
                        blockedPasses.incrementAndGet();
                        return ProtoStatus.Next;
                    }

                    while (src.hasMore() && dst.hasSlot()) {
                        assertTrue(dst.offerMessage(src.takeMessage()));
                    }

                    return ProtoStatus.Next;
                }
            });
            ProtoInitializer leaf = ctx -> {
                if (this.streamLocalManager) {
                    ctx.addLast("lifecycle", config, new Http2ObjectStreamManager(this.partitions, new Http2ObjectPartitionPolicy()));
                }
                if (this.gatedChildInput) {
                    ctx.addLastDecoder("input-gate", config, new ProtoHandler<HttpObject, HttpObject>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            leafContext = context;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                            while (!leafBlocked && src.hasMore() && dst.hasSlot()) {
                                assertTrue(dst.offerMessage(src.takeMessage()));
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }
                ctx.addLastDecoder("aggregate", config, new HttpResponseAggregator(1024));
                ctx.addLastDecoder("lifetime", config, new ProtoHandler<HttpObject, HttpObject>() {
                    int stream;

                    @Override
                    public void onInit(String name, int size, ProtoContext ctx) {
                        this.stream = Integer.parseInt(PartitionKey.findKey(ctx).getKey());
                        created.computeIfAbsent(this.stream, ignored -> new AtomicInteger()).incrementAndGet();
                        closed.computeIfAbsent(this.stream, ignored -> new AtomicInteger());
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            assertTrue(dst.offerMessage(src.takeMessage()));
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext ctx, SoEvent event) {
                        if (event.getData() instanceof Http2ResetEvent reset) {
                            assertEquals(this.stream, reset.streamId());
                            assertNull(childResets.put(this.stream, reset.errorCode()));
                            retainOrRelease(this.stream, reset);
                            return false;
                        }
                        if (event.getData() instanceof Http2GoawayEvent goaway) {
                            assertNull(childGoaways.put(this.stream, goaway.lastAcceptedId()));
                            retainOrRelease(this.stream, goaway);
                            return false;
                        }

                        return true;
                    }

                    @Override
                    public void onClose(ProtoContext ctx) {
                        notifiedAtClose.put(this.stream, childResets.containsKey(this.stream) || childGoaways.containsKey(this.stream));
                        closed.get(this.stream).incrementAndGet();
                    }
                });
            };
            ProtoHelper.typed(HttpObject.class, HttpObject.class).nextPartition("streams", config, new Http2ObjectPartitionSelector(), parts -> {
                partitions = parts.control();
                Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                parts.policy(policy).byDefault(ctx -> {
                    if (!this.streamLocalManager) {
                        ctx.addLast("lifecycle", new Http2ObjectStreamManager(partitions, policy));
                    }
                }).byInitializer(ctx -> {
                    if (nested) {
                        ctx.addLast("nested", config, ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("leaf", leaf).build());
                    } else {
                        leaf.config(ctx);
                    }
                });
            }).build().config(context);
            context.addLastDecoder("capture", config, new ProtoHandler<HttpObject, Object>() {
                @Override
                public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        HttpObject object = src.takeMessage();
                        try {
                            assertInstanceOf(FullHttpResponse.class, object);
                            if (object.isBad()) {
                                assertTrue(localResets.contains(object.streamId()), object.badReason());
                                assertEquals("HTTP/2 stream reset: " + Http2ErrorCode.name(expectedResetCode), object.badReason());
                                assertNull(rejected.put((int) object.streamId(), object.badReason()));
                                continue;
                            }

                            FullHttpResponse response = (FullHttpResponse) object;
                            assertEquals(expectedStatuses.getOrDefault((int) object.streamId(), 200).intValue(), response.status().code());
                            if (tls != null) {
                                assertEquals("h2", ctx.context(SslContext.class).getApplicationProtocol());
                            }
                            assertNull(received.put((int) object.streamId(), new ResponseData(response)));
                        } finally {
                            object.release();
                        }
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext ctx, SoEvent event) {
                    if (event.getData() instanceof Http2PushPromiseEvent promise) {
                        Map<String, String> fields = new HashMap<>();
                        for (String name : promise.headers().headerNames()) {
                            fields.put(name, promise.headers().getString(name));
                        }
                        assertNull(promises.put(promise.promisedStreamId(), fields));
                    } else if (event.getData() instanceof Http2ResetEvent reset) {
                        boolean expected = reset.isRemote() ? remoteResets.contains(reset.streamId()) && reset.errorCode() == 0 : localResets.contains(reset.streamId()) && reset.errorCode() == expectedResetCode;
                        expected &= reset.isResponseComplete() == reset.isRemote();
                        if (reset.isRemote() && incompleteRemoteResets.containsKey(reset.streamId())) {
                            expected = !reset.isResponseComplete() && incompleteRemoteResets.get(reset.streamId()).longValue() == reset.errorCode();
                        }
                        if (!expected || netaResets.putIfAbsent(reset.streamId(), reset.errorCode()) != null) {
                            errors.add(new AssertionError("Unexpected Neta reset " + reset));
                        }
                    } else if (event.getData() instanceof Http2GoawayEvent goaway) {
                        if (goaway.errorCode() == expectedGoaway && !goaway.isRemote()) {
                            localGoaway.set((int) goaway.errorCode());
                        } else if (!closing || goaway.errorCode() != 0) {
                            errors.add(new AssertionError("Unexpected Neta GOAWAY " + goaway));
                        }
                    }
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                        return false;
                    }

                    return true;
                }

                @Override
                public ProtoStatus onError(ProtoContext ctx, Throwable failure, ProtoExceptionHolder holder) {
                    if (expectAggregationFailure && failure instanceof HttpProtocolStateException) {
                        holder.clear();
                        if (!aggregationFailure.complete((HttpProtocolStateException) failure)) {
                            errors.add(new AssertionError("aggregation failure delivered more than once", failure));
                        }
                        return ProtoStatus.Next;
                    }

                    errors.add(failure);
                    return ProtoStatus.Next;
                }
            });
        }

        private ServerSessionListener listener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    return null;
                }

                @Override
                public void onSettings(Session session, SettingsFrame frame) {
                    if (!frame.isReply()) {
                        connected.complete(session);
                    }
                }

                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    try {
                        assertInstanceOf(MetaData.Request.class, frame.getMetaData());
                        assertEquals("/audit", ((MetaData.Request) frame.getMetaData()).getURI().getPath());
                        opened.add(stream);
                    } catch (Throwable failure) {
                        errors.add(failure);
                    }
                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onReset(Stream stream, ResetFrame frame) {
                            observeReset(frame);
                        }
                    };
                }

                @Override
                public void onReset(Session session, ResetFrame frame) {
                    observeReset(frame);
                }

                @Override
                public void onPing(Session session, PingFrame frame) {
                    if (frame.isReply()) {
                        pongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    goaways.add(frame.getError());
                    peerGoawayLastStream.set(frame.getLastStreamId());
                    if ((!closing || frame.getError() != 0) && frame.getError() != expectedGoaway) {
                        errors.add(new AssertionError("Unexpected Jetty GOAWAY " + frame));
                    }
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (expectAbruptPeerClose && failure instanceof java.nio.channels.ClosedChannelException) {
                        abruptPeerClose.countDown();
                        return;
                    }
                    errors.add(failure);
                }

                @Override
                public void onClose(Session session, GoAwayFrame frame) {
                    if (frame.getError() != 0 && frame.getError() != expectedGoaway) {
                        errors.add(new AssertionError("Jetty closed with " + frame));
                    }
                    peerClosed.countDown();
                }
            };
        }

        void observeReset(ResetFrame frame) {
            long stream = frame.getStreamId();
            if (!this.localResets.contains(stream) || frame.getError() != this.expectedResetCode || this.peerResets.putIfAbsent(stream, (long) frame.getError()) != null) {
                this.errors.add(new AssertionError("Unexpected Jetty reset " + frame));
            }
        }

        int open(boolean implicit, boolean end) throws Exception {
            return this.open(implicit, end, end ? HttpMethod.GET : HttpMethod.POST);
        }

        int open(boolean implicit, boolean end, HttpMethod method) throws Exception {
            int stream = this.nextStream;
            this.nextStream += 2;
            long messageId = implicit ? 0 : stream;
            if (end) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, method, "/audit", ByteBuf.EMPTY);
                request.scheme("https");
                request.setHeader("host", "localhost:" + this.port);
                this.channel.sendData(request.streamId(messageId)).get(5, TimeUnit.SECONDS);
            } else {
                this.channel.sendData(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/audit").scheme("https").streamId(messageId)).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.setHeader("host", "localhost:" + this.port);
                fields.setHeader("content-length", "4");
                this.channel.sendData(fields.streamId(messageId)).get(5, TimeUnit.SECONDS);
            }
            Stream opened = this.opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(opened, this.errors.toString());
            assertEquals(stream, opened.getId());
            return stream;
        }

        int push(int parent, HttpField marker) throws Exception {
            HttpFields fields = new HttpFields();
            fields.add(marker);
            MetaData.Request request = new MetaData.Request("GET", new HttpURI((this.tls == null ? "http" : "https") + "://localhost:" + this.port + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            FuturePromise<Stream> promised = new FuturePromise<>();
            this.session.getStream(parent).push(new PushPromiseFrame(parent, request), promised, new Stream.Listener.Adapter() {
                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    observeReset(frame);
                }
            });
            int id = promised.get(5, TimeUnit.SECONDS).getId();
            assertTrue(waitUntil(() -> this.promises.containsKey((long) id), 5000), this.errors.toString());
            assertEquals(marker.getValue(), this.promises.get((long) id).get(marker.getName()));
            return id;
        }

        void headers(int stream, MetaData metadata, boolean end) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.session.getStream(stream).headers(new HeadersFrame(stream, metadata, null, end), this.callback(sent));
            sent.get(5, TimeUnit.SECONDS);
        }

        void writeFrames(ByteBuffer... frames) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            ((HTTP2Session) this.session).getEndPoint().write(this.callback(sent), frames);
            sent.get(5, TimeUnit.SECONDS);
        }

        void assertPromiseConnectionError(int code) throws Exception {
            this.assertConnectionError(code);
            assertTrue(this.promises.isEmpty());
            assertTrue(this.received.isEmpty());
        }

        void assertConnectionError(int code) throws Exception {
            assertEquals(Integer.valueOf(code), this.goaways.poll(5, TimeUnit.SECONDS), this.errors.toString());
            HTTP2Session nativeSession = (HTTP2Session) this.session;
            assertTrue(waitUntil(() -> nativeSession.getEndPoint().isInputShutdown() || !nativeSession.getEndPoint().isOpen(), 5000), this.errors.toString());
            assertTrue(this.channel.isClose());
            // The peer has observed GOAWAY and EOF. Return its FIN to complete the close.
            nativeSession.getEndPoint().shutdownOutput();
            this.channel.close().get(5, TimeUnit.SECONDS);

            assertEquals(code, this.localGoaway.get());
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }

        void response(int stream, int length, boolean end) throws Exception {
            HttpFields fields = new HttpFields();
            fields.put("content-length", Integer.toString(length));
            this.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), end);
        }

        void data(int stream, String body, boolean end) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.session.getStream(stream).data(new DataFrame(stream, ByteBuffer.wrap(body.getBytes(StandardCharsets.US_ASCII)), end), this.callback(sent));
            sent.get(5, TimeUnit.SECONDS);
        }

        Callback callback(CompletableFuture<Void> sent) {
            return Callback.from(() -> sent.complete(null), failure -> {
                this.errors.add(failure);
                sent.completeExceptionally(failure);
            });
        }

        void awaitLocalReset(int stream) throws Exception {
            assertTrue(waitUntil(() -> this.netaResets.containsKey((long) stream) && this.peerResets.containsKey((long) stream), 5000), this.errors.toString());
            assertEquals(Long.valueOf(this.expectedResetCode), this.netaResets.get((long) stream));
            assertEquals(Long.valueOf(this.expectedResetCode), this.peerResets.get((long) stream));
            this.barrier();
        }

        ResponseData awaitResponse(int stream, String body) throws Exception {
            assertTrue(waitUntil(() -> this.received.containsKey(stream), 5000), this.errors.toString());
            ResponseData response = this.received.get(stream);
            assertEquals(body, response.body);
            return response;
        }

        void assertPartitionClosed(int stream) throws Exception {
            assertTrue(waitUntil(() -> this.closed.containsKey(stream) && this.closed.get(stream).get() == 1, 5000), this.errors.toString());
            assertEquals(1, this.created.get(stream).get());
            assertFalse(this.partitions.contains(PartitionKey.newKey(stream)));
        }

        void control(HttpField marker) throws Exception {
            int stream = this.open(false, true);
            HttpFields fields = new HttpFields();
            fields.add(marker);
            this.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);

            assertEquals(marker.getValue(), this.awaitResponse(stream, "").headers.get(marker.getName()));
            this.assertPartitionClosed(stream);
            byte[] block = this.wireHeaders.get((long) stream);
            assertEquals(2, block.length, "indexed status and dynamic field expected");
            assertEquals(0x88, block[0] & 0xff);
            assertTrue((block[1] & 0x80) != 0);
        }

        void barrier() throws Exception {
            long value = ++this.ping;
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(value).array(), false), this.callback(sent));
            sent.get(5, TimeUnit.SECONDS);
            assertEquals(Long.valueOf(value), this.pongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
        }

        private void retainOrRelease(int stream, AbstractHttp2Event event) {
            if (this.keepNotifications) {
                assertNull(this.notifications.put(stream, event));
            } else {
                event.release();
            }
        }

        void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(this.localResets.size(), this.peerResets.size());
            assertEquals(this.localResets.size() + this.remoteResets.size() + this.incompleteRemoteResets.size(), this.netaResets.size());
            assertFalse(this.channel.isClose());
            assertFalse(this.session.isClosed());
            if (this.tls != null) {
                SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) this.session).getEndPoint();
                assertEquals(transport, endpoint.getSslConnection().getSSLEngine().getSession().getProtocol());
                assertEquals("h2", endpoint.getSslConnection().getSSLEngine().getApplicationProtocol());
            }
        }

        @Override
        public void close() throws Exception {
            this.closing = true;
            this.blocked = false;

            try {
                boolean channelOpen = this.channel != null && !this.channel.isClose();
                if (channelOpen && this.session != null && !this.session.isClosed()) {
                    long last = this.promises.keySet().stream().mapToLong(Long::longValue).max().orElse(0);
                    this.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, last, 0, null));

                    assertTrue(this.peerClosed.await(5, TimeUnit.SECONDS), this.errors.toString());
                    assertTrue(this.goaways.contains(0), "peer did not receive the cleanup GOAWAY: " + this.goaways);
                    assertEquals(last, this.peerGoawayLastStream.get(), "cleanup GOAWAY must include accepted pushes");
                    ((HTTP2Session) this.session).getEndPoint().shutdownOutput();
                    this.channel.close().get(5, TimeUnit.SECONDS);
                }
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    this.notifications.values().forEach(AbstractHttp2Event::release);
                    this.server.stop();
                    this.server.join();
                }
            }
            if (!this.errors.isEmpty()) {
                AssertionError failure = new AssertionError("Cleanup errors: " + this.errors);
                this.errors.forEach(failure::addSuppressed);
                throw failure;
            }
        }
    }
}
