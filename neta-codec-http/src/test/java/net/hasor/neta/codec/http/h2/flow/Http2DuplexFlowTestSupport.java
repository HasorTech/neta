/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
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
import net.hasor.neta.codec.ssl.*;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.client.HTTP2Client;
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

abstract class Http2DuplexFlowTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> modes = new ArrayList<>(parameters(false));
        modes.addAll(parameters(true));
        return modes;
    }

    private static Collection<Object[]> parameters(boolean server) {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                result.add(new Object[] { server, transport, oneSlot });
            }
        }

        return result;
    }

    final boolean netaServer;

    final String transport;

    private final boolean oneSlot;

    Http2DuplexFlowTestSupport(boolean netaServer, String transport, boolean oneSlot) {
        this.netaServer = netaServer;
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    void verifyTruncatedTlsOutputClose(int topologyIndex) throws Exception {
        Topology topology = topologyIndex == 0 ? Topology.CONNECTION : topologyIndex == 2 ? Topology.NESTED : Topology.PARTITIONED;
        List<ByteBuf> observed = new ArrayList<>();

        try {
            try (Exchange exchange = new Exchange(0, 8, topology)) {
                assertNotNull(exchange.tls, "this diagnostic requires a real TLS peer");
                int[] streams = queueObservedBodies(exchange, observed);
                exchange.closing = true;
                exchange.abortingPeer = true;
                exchange.expectTlsTruncation = true;
                for (int stream : streams) {
                    exchange.expectedResets.put((long) stream, Http2ErrorCode.CANCEL);
                    exchange.expectedLocalResets.add((long) stream);
                }
                SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) exchange.session).getEndPoint();
                endpoint.getSslConnection().getEndPoint().close();

                assertTrue(waitUntil(() -> !exchange.tlsTruncations.isEmpty(), 5000), "missing TLS truncation failure");
                assertTrue(waitUntil(exchange.channel::isClose, 5000), "truncated peer left the channel open");
                assertTrue(waitUntil(() -> observed.stream().allMatch(body -> body.refCnt() == 1), 5000), "TLS EOF retained zero-window output: " + exchange.tlsTruncations);
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
            for (ByteBuf body : observed)
                assertEquals(1, body.refCnt());
        } finally {
            observed.forEach(ByteBuf::release);
        }
    }

    int[] queueObservedBodies(Exchange exchange, List<ByteBuf> observed) throws Exception {
        int[] streams = new int[8];
        for (int i = 0; i < streams.length; i++) {
            streams[i] = exchange.begin(32785, 0);
            exchange.finishOpen(streams[i], 0);
            exchange.neta(streams[i]).resume();
            exchange.jettyData(streams[i], new byte[0], true).get(5, TimeUnit.SECONDS);
            exchange.awaitComplete(exchange.neta(streams[i]), new byte[0]);
        }
        for (int stream : streams) {
            ByteBuf body = ByteBuf.wrap(payload(32785, stream));
            // Keep an observer reference so pool reuse cannot invalidate the ownership assertion.
            observed.add(body.retain());
            exchange.send(new DefaultLastHttpContent(body).streamId(stream));
        }
        exchange.barriers();
        for (int i = 0; i < streams.length; i++) {
            exchange.assertBytes(streams[i], 0, 0);
            assertEquals(2, observed.get(i).refCnt());
        }

        return streams;
    }

    static byte[] payload(int length, int seed) {
        byte[] data = new byte[length];
        new Random(seed).nextBytes(data);
        return data;
    }

    static final class Received {
        private final ByteArrayOutputStream bytes   = new ByteArrayOutputStream();
        private final List<Runnable>        held    = new ArrayList<>();
        private final CountDownLatch        headers = new CountDownLatch(1);
        private final CountDownLatch        end     = new CountDownLatch(1);
        final         AtomicInteger         ends    = new AtomicInteger();
        private       boolean               consuming;

        private void content(byte[] data, boolean last, Runnable release) {
            boolean consume;
            synchronized (this) {
                this.bytes.writeBytes(data);
                consume = this.consuming || data.length == 0;
                if (!consume) {
                    this.held.add(release);
                }
                if (last) {
                    this.ends.incrementAndGet();
                    this.end.countDown();
                }
            }
            if (consume) {
                release.run();
            }
        }

        void resume() {
            List<Runnable> releases;
            synchronized (this) {
                this.consuming = true;
                releases = new ArrayList<>(this.held);
                this.held.clear();
            }
            releases.forEach(Runnable::run);
        }

        synchronized int size() {
            return this.bytes.size();
        }

        private synchronized byte[] bytes() {
            return this.bytes.toByteArray();
        }
    }

    static final class WireFrame {
        final int    type;
        final int    flags;
        final long   stream;
        final int    length;
        final byte[] prefix;

        private WireFrame(Http2Frame frame) {
            this.type = frame.type();
            this.flags = frame.flags();
            this.stream = frame.streamId();
            this.length = frame.payloadLength();
            this.prefix = Arrays.copyOfRange(frame.payload(), frame.payloadOffset(), frame.payloadOffset() + Math.min(8, this.length));
        }
    }

    enum Topology {
        CONNECTION,
        PARTITIONED,
        NESTED
    }

    enum Probe {
        NONE,
        DIRECT_SEND,
        TLS_LIFECYCLE
    }

    final class Exchange implements AutoCloseable {
        private final    NetManager                    manager                 = new NetManager();
        final            Queue<Throwable>              errors                  = new ConcurrentLinkedQueue<>();
        private final    Queue<SSLException>           tlsTruncations          = new ConcurrentLinkedQueue<>();
        final            Map<Integer, Received>        netaReceived            = new ConcurrentHashMap<>();
        private final    Map<Integer, Received>        jettyReceived           = new ConcurrentHashMap<>();
        private final    Map<Integer, AtomicInteger>   netaWireBytes           = new ConcurrentHashMap<>();
        final            Map<Integer, ProtoContext>    partitionContexts       = new ConcurrentHashMap<>();
        final            Map<Integer, AtomicInteger>   createdPartitions       = new ConcurrentHashMap<>();
        final            Map<Integer, AtomicInteger>   closedPartitions        = new ConcurrentHashMap<>();
        final            Map<Integer, String>          trailers                = new ConcurrentHashMap<>();
        final            Map<Long, Long>               expectedResets          = new ConcurrentHashMap<>();
        final            Map<Integer, Long>            expectedPeerCloseResets = new ConcurrentHashMap<>();
        final            java.util.Set<Long>           expectedLocalResets     = ConcurrentHashMap.newKeySet();
        final            Map<Long, Long>               receivedResets          = new ConcurrentHashMap<>();
        final            Map<Long, Boolean>            completedOnReset        = new ConcurrentHashMap<>();
        final            Queue<WireFrame>              sentFrames              = new ConcurrentLinkedQueue<>();
        final            Map<Integer, String>          jettyFields             = new ConcurrentHashMap<>();
        final            AtomicInteger                 receivedSettings        = new AtomicInteger();
        final            AtomicInteger                 blockedContinuations    = new AtomicInteger();
        private final    LinkedBlockingQueue<Long>     netaPongs               = new LinkedBlockingQueue<>();
        private final    LinkedBlockingQueue<Long>     jettyPongs              = new LinkedBlockingQueue<>();
        private final    CompletableFuture<NetChannel> netaConnected           = new CompletableFuture<>();
        private final    CompletableFuture<Session>    jettyConnected          = new CompletableFuture<>();
        final            CountDownLatch                jettyClosed             = new CountDownLatch(1);
        final            AtomicInteger                 blockedPasses           = new AtomicInteger();
        final            AtomicInteger                 directSendCallbacks     = new AtomicInteger();
        final            Queue<ByteBuf>                observedBodies          = new ConcurrentLinkedQueue<>();
        final            CompletableFuture<Long>       tlsRejection            = new CompletableFuture<>();
        final            CountDownLatch                peerTransportClosed     = new CountDownLatch(1);
        final            AtomicInteger                 tlsRestarts             = new AtomicInteger();
        final            AtomicInteger                 tlsCloseNotifies        = new AtomicInteger();
        final            InteropTls                    tls;
        private final    int                           window;
        private final    int                           streams;
        private final    int                           localTableSize;
        private final    Topology                      topology;
        private final    Probe                         probe;
        private volatile boolean                       expectTlsRejection;
        volatile         boolean                       abortingPeer;
        private volatile boolean                       expectTlsTruncation;
        ProtoPartitionControl partitions;
        private Server      server;
        private HTTP2Client client;
        final   NetChannel  channel;
        final   Session     session;
        final   int         port;
        int nextStream = 1;
        private  long          ping;
        volatile boolean       closing;
        volatile boolean       expectClientGoaway;
        final    AtomicInteger clientGoaways   = new AtomicInteger();
        final    AtomicInteger serverGoaways   = new AtomicInteger();
        final    AtomicInteger indexedTrailers = new AtomicInteger();
        final    AtomicInteger peerGoaways     = new AtomicInteger();
        final    AtomicInteger peerGoawayLast  = new AtomicInteger(-1);
        volatile boolean       auditSettings;
        volatile boolean       blockContinuations;
        String outboundField;
        volatile         boolean blockReads;
        private volatile boolean emptyMessages;
        volatile         boolean blockBeforePartition;
        volatile         int     directSendStream;
        ProtoContext applicationContext;
        ProtoContext headerContext;

        Exchange(int window, int streams) throws Exception {
            this(window, streams, Topology.CONNECTION);
        }

        Exchange(int window, int streams, int localTableSize) throws Exception {
            this(window, streams, Topology.CONNECTION, Probe.NONE, localTableSize);
        }

        Exchange(int window, int streams, Topology topology) throws Exception {
            this(window, streams, topology, Probe.NONE, 4096);
        }

        Exchange(int window, int streams, Topology topology, Probe probe, int localTableSize) throws Exception {
            this.window = window;
            this.streams = streams;
            this.localTableSize = localTableSize;
            this.topology = topology;
            this.probe = probe;
            this.tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();

            try {
                if (netaServer) {
                    NetListen listen = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initializeNeta, TcpProvider.newConfig());
                    this.port = ((InetSocketAddress) listen.getLocalAddr()).getPort();
                    this.client = new HTTP2Client();
                    this.client.setInitialSessionRecvWindow(65535);
                    this.client.setInitialStreamRecvWindow(window);
                    this.client.setMaxResponseHeadersSize(65536);
                    this.client.setMaxEncoderTableCapacity(16384);
                    this.client.setProtocols(List.of("h2"));
                    SslContextFactory.Client ssl = null;
                    if (this.tls != null) {
                        ssl = new SslContextFactory.Client();
                        ssl.setSslContext(this.tls.clientContext);
                        ssl.setIncludeProtocols(transport);
                        ssl.setRenegotiationAllowed(this.probe == Probe.TLS_LIFECYCLE);
                        ssl.setEndpointIdentificationAlgorithm("HTTPS");
                        this.client.addBean(ssl);
                    }
                    this.client.start();
                    FuturePromise<Session> connected = new FuturePromise<>();
                    this.client.connect(ssl, new InetSocketAddress("localhost", this.port), this.sessionListener(), connected);
                    this.session = connected.get(5, TimeUnit.SECONDS);
                    this.channel = this.netaConnected.get(5, TimeUnit.SECONDS);
                } else {
                    this.server = new Server();
                    HttpConfiguration configuration = new HttpConfiguration();
                    configuration.setRequestHeaderSize(65536);
                    RawHTTP2ServerConnectionFactory http2 = new RawHTTP2ServerConnectionFactory(configuration, this.sessionListener());
                    http2.setInitialSessionRecvWindow(65535);
                    http2.setInitialStreamRecvWindow(window);
                    http2.setMaxEncoderTableCapacity(16384);
                    ServerConnector connector;
                    if (this.tls == null) {
                        connector = new ServerConnector(this.server, http2);
                    } else {
                        SslContextFactory.Server ssl = new SslContextFactory.Server();
                        ssl.setSslContext(this.tls.serverContext);
                        ssl.setIncludeProtocols(transport);
                        ssl.setRenegotiationAllowed(this.probe == Probe.TLS_LIFECYCLE);
                        ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                        connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http2);
                    }
                    connector.setHost("127.0.0.1");
                    connector.setPort(0);
                    this.server.addConnector(connector);
                    this.server.start();
                    this.port = connector.getLocalPort();

                    this.channel = this.manager.connectSync(new InetSocketAddress("localhost", this.port), this::initializeNeta, TcpProvider.newConfig());
                    this.channel.flush().get(5, TimeUnit.SECONDS);
                    this.session = this.jettyConnected.get(5, TimeUnit.SECONDS);
                }
                this.barriers();
                if (this.tls != null && this.probe == Probe.TLS_LIFECYCLE) {
                    SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) this.session).getEndPoint();
                    endpoint.getSslConnection().addListener(new org.eclipse.jetty.io.Connection.Listener() {
                        @Override
                        public void onOpened(org.eclipse.jetty.io.Connection connection) {
                        }

                        @Override
                        public void onClosed(org.eclipse.jetty.io.Connection connection) {
                            peerTransportClosed.countDown();
                        }
                    });
                }
            } catch (Exception | Error failure) {
                try {
                    this.close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initializeNeta(ProtoBuildContext context) {
            context.getChannel().subscribe(payload -> this.expectTlsTruncation && payload.getError() != null, SubscribeMode.SYNC, payload -> {
                if (!this.recordTlsTruncation(payload.getError())) {
                    this.errors.add(payload.getError());
                }
            });
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (this.tls != null) {
                SslConfig ssl = this.tls.netaConfig(netaServer, "h2");
                ssl.setProtocols(new String[] { transport });
                if (!netaServer) {
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                }
                context.addLast("tls", limits, new SslDuplex(ssl) {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                        if (isRcv && event.getData() instanceof SslCloseNotifyEvent) {
                            tlsCloseNotifies.incrementAndGet();
                        }
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isStart() && !((SslHandshakeEvent) event.getData()).isInitial()) {
                            tlsRestarts.incrementAndGet();
                        }
                        return super.onEvent(context, event, isRcv);
                    }
                });
            }
            Http2Settings settings = Http2Settings.defaultLocalSettings(netaServer).initialWindowSize(this.window).headerTableSize(this.localTableSize);
            context.addLast("frames", limits, new Http2FrameDuplex(netaServer, settings));
            context.addLast("wire", limits, (ProtoHandler<Http2Frame, Http2Frame>) (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = src.takeMessage();
                    if (frame.type() == FrameType.DATA.getType()) {
                        this.netaWireBytes.computeIfAbsent((int) frame.streamId(), ignored -> new AtomicInteger()).addAndGet(frame.payloadLength());
                    }
                    // Match an END_STREAM and END_HEADERS frame.
                    if (frame.type() == FrameType.HEADERS.getType() && (frame.flags() & 5) == 5 &&
                            // Inspect the indexed HPACK representation.
                            frame.payloadLength() == 1 && (frame.payload()[frame.payloadOffset()] & 0x80) != 0) {
                        this.indexedTrailers.incrementAndGet();
                    }
                    if (frame.type() == FrameType.SETTINGS.getType() && (frame.flags() & 1) == 0) {
                        this.receivedSettings.incrementAndGet();
                    }
                    assertTrue(dst.offerMessage(frame));
                }
                return ProtoStatus.Next;
            }, (ProtoHandler<Http2Frame, Http2Frame>) (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    if (this.blockContinuations && src.peekMessage().type() == FrameType.CONTINUATION.getType()) {
                        this.blockedContinuations.incrementAndGet();
                        return ProtoStatus.Next;
                    }

                    Http2Frame frame = src.takeMessage();
                    if (this.auditSettings) {
                        this.sentFrames.add(new WireFrame(frame));
                    }
                    assertTrue(dst.offerMessage(frame));
                }
                return ProtoStatus.Next;
            });
            ProtoConfig objects = new ProtoConfig();
            if (oneSlot) {
                objects.setRcvSlotSize(1);
                // Flow-blocked stream views retain one source slot per body.
                objects.setSndSlotSize(this.streams);
            }
            context.addLast("http", objects, new Http2ObjectDuplex(netaServer, settings));
            ProtoConfig application = new ProtoConfig();
            if (oneSlot) {
                application.setRcvSlotSize(1);
                application.setSndSlotSize(this.streams);
            }
            if (this.topology != Topology.CONNECTION) {
                this.initializePartitions(context, application);
            }
            context.addLastDecoder("application", application, new ProtoHandler<HttpObject, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    applicationContext = context;
                    netaConnected.complete((NetChannel) context.getChannel());
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        if (blockReads && src.peekMessage() instanceof HttpContent) {
                            if (blockedPasses.incrementAndGet() <= 100) {
                                return ProtoStatus.Stop;
                            }

                            errors.add(new AssertionError("Blocked application receive recovery spun"));
                            blockReads = false;
                        }
                        HttpObject object = src.takeMessage();
                        try {
                            if (tls != null) {
                                assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                            }
                            assertFalse(object.isBad(), object.toString());
                            Received received = neta((int) object.streamId());
                            if (object instanceof LastHttpHeaders) {
                                received.headers.countDown();
                            }
                            if (object instanceof HttpResponse) {
                                assertEquals(200, ((HttpResponse) object).status().code());
                            }
                            if (object instanceof HttpRequest) {
                                assertEquals(HttpMethod.POST, ((HttpRequest) object).method());
                            }
                            if (object instanceof HttpContent) {
                                if (probe == Probe.TLS_LIFECYCLE && topology == Topology.CONNECTION) {
                                    observedBodies.add(((HttpContent) object).content());
                                }
                                received.content(((HttpContent) object).content().asByteArray(), object instanceof LastHttpContent, object::release);
                            } else {
                                object.release();
                            }
                        } catch (Throwable failure) {
                            object.release();
                            errors.add(failure);
                        }
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof Http2PongEvent pong) {
                        netaPongs.add(ByteBuffer.wrap(pong.getData().asByteArray()).getLong());
                    } else if (event.getData() instanceof Http2ResetEvent reset) {
                        completedOnReset.put(reset.streamId(), reset.isResponseComplete());
                        Long expected = expectedResets.remove(reset.streamId());
                        boolean local = expectedLocalResets.remove(reset.streamId());
                        boolean unexpectedReset = reset.isRemote() == local || expected == null || expected != reset.errorCode();
                        if (unexpectedReset || receivedResets.putIfAbsent(reset.streamId(), reset.errorCode()) != null) {
                            errors.add(new AssertionError("Unexpected HTTP/2 reset: stream=" + reset.streamId() + ", code=" + reset.errorCode() + ", remote=" + reset.isRemote()));
                        }
                    } else if (event.getData() instanceof Http2GoawayEvent goaway) {
                        if (expectTlsRejection && !goaway.isRemote() && goaway.errorCode() == 1) {
                            if (!tlsRejection.complete(goaway.errorCode())) {
                                errors.add(new AssertionError("Repeated TLS rejection"));
                            }
                        } else if (!closing && expectClientGoaway && goaway.errorCode() == 0 && goaway.lastAcceptedId() == 0 && goaway.isRemote() == netaServer) {
                            clientGoaways.incrementAndGet();
                        } else if (!closing && expectClientGoaway && goaway.errorCode() == 0 && goaway.lastAcceptedId() == 1 && goaway.isRemote() != netaServer) {
                            serverGoaways.incrementAndGet();
                        } else if (!closing || goaway.errorCode() != 0) {
                            errors.add(new AssertionError("Unexpected GOAWAY: last=" + goaway.lastAcceptedId() + ", error=" + goaway.errorCode() + ", remote=" + goaway.isRemote()));
                        }
                    } else if (event.getData() instanceof Http2PushPromiseEvent) {
                        errors.add(new AssertionError("Unexpected push publication"));
                    }
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                        return false;
                    }

                    return true;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                    if (recordTlsTruncation(failure)) {
                        return ProtoStatus.Next;
                    }

                    errors.add(new AssertionError("Neta pipeline", failure));
                    return ProtoStatus.Next;
                }
            });
        }

        private boolean recordTlsTruncation(Throwable failure) {
            if (!this.expectTlsTruncation) {
                return false;
            }

            for (Throwable current = failure; current != null; current = current.getCause()) {
                if (current instanceof SSLException && current.getMessage() != null && current.getMessage().contains("close_notify")) {
                    this.tlsTruncations.add((SSLException) current);
                    return true;
                }
            }

            return false;
        }

        private void initializePartitions(ProtoBuildContext context, ProtoConfig config) {
            context.addLastDecoder("stream-headers", config, new ProtoHandler<HttpObject, HttpObject>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    headerContext = context;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                    if (blockBeforePartition && src.hasMore()) {
                        blockedPasses.incrementAndGet();
                        return ProtoStatus.Next;
                    }

                    while (src.hasMore() && dst.hasSlot()) {
                        HttpObject object = src.takeMessage();
                        if (probe == Probe.TLS_LIFECYCLE && object instanceof HttpContent) {
                            observedBodies.add(((HttpContent) object).content());
                        }
                        if (object instanceof LastHttpHeaders) {
                            neta((int) object.streamId()).headers.countDown();
                        }
                        assertTrue(dst.offerMessage(object));
                    }

                    return ProtoStatus.Next;
                }
            });
            ProtoInitializer leaf = ctx -> {
                ctx.addLastDecoder("aggregate", config, netaServer ? new HttpRequestAggregator(262144) : new HttpResponseAggregator(262144));
                ctx.addLastDecoder("consumer", config, new ProtoHandler<HttpObject, HttpObject>() {
                    private int stream;

                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        this.stream = Integer.parseInt(PartitionKey.findKey(context).getKey());
                        partitionContexts.put(this.stream, context);
                        createdPartitions.computeIfAbsent(this.stream, ignored -> new AtomicInteger()).incrementAndGet();
                        closedPartitions.computeIfAbsent(this.stream, ignored -> new AtomicInteger());
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        if (blockReads && src.hasMore()) {
                            blockedPasses.incrementAndGet();
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore() && dst.hasSlot()) {
                            HttpObject object = src.takeMessage();
                            boolean transferred = false;

                            try {
                                assertTrue(object instanceof FullHttpRequest || object instanceof FullHttpResponse);
                                TrailerHttpHeaders fields = object instanceof FullHttpRequest ? ((FullHttpRequest) object).trailingHeaders() : ((FullHttpResponse) object).trailingHeaders();
                                String trailer = fields.getString("x-end");
                                if (trailer != null) {
                                    trailers.put(this.stream, trailer);
                                }
                                assertTrue(dst.offerMessage(object));
                                transferred = true;
                            } finally {
                                if (!transferred) {
                                    object.release();
                                }
                            }
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closedPartitions.get(this.stream).incrementAndGet();
                    }
                });
                if (this.probe == Probe.DIRECT_SEND) {
                    ctx.addLastEncoder("send-scope", config, (ProtoHandler<HttpObject, HttpObject>) (branchContext, src, dst) -> {
                        while (src.hasMore() && dst.hasSlot()) {
                            HttpObject object = src.takeMessage();
                            long stream = object.streamId();
                            if (object instanceof LastHttpContent && stream == directSendStream) {
                                branchContext.sendEncoded(object).onFailed(done -> errors.add(done.getCause()));
                                assertTrue(partitions.contains(PartitionKey.newKey(stream)), "partition closed while its send callback is active");
                                assertEquals(0, closedPartitions.get((int) stream).get());
                                directSendCallbacks.incrementAndGet();
                            } else {
                                assertTrue(dst.offerMessage(object));
                            }
                        }
                        return ProtoStatus.Next;
                    });
                }
            };
            ProtoHelper.typed(HttpObject.class, HttpObject.class).nextPartition("streams", config, new Http2ObjectPartitionSelector(), parts -> {
                this.partitions = parts.control();
                Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                parts.policy(policy).byDefault(ctx -> ctx.addLast("lifecycle", new Http2ObjectStreamManager(this.partitions, policy))).byInitializer(ctx -> {
                    if (this.topology == Topology.NESTED) {
                        ctx.addLast("nested", config, ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("leaf", leaf).build());
                    } else {
                        leaf.config(ctx);
                    }
                });
            }).build().config(context);
        }

        private ServerSessionListener sessionListener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    jettyConnected.complete(session);
                    return null;
                }

                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    jettyHeaders(stream, frame);
                    return streamListener();
                }

                @Override
                public void onPing(Session session, PingFrame frame) {
                    if (frame.isReply()) {
                        jettyPongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                    }
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (!(failure instanceof ClosedChannelException) || (!expectTlsRejection && !abortingPeer)) {
                        errors.add(new AssertionError("Jetty session", failure));
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    peerGoaways.incrementAndGet();
                    peerGoawayLast.set(frame.getLastStreamId());
                    if (expectTlsRejection && frame.getError() == 1) {
                        return;
                    }

                    if ((!closing && !(expectClientGoaway && frame.getLastStreamId() == (netaServer ? 1 : 0))) || frame.getError() != 0) {
                        errors.add(new AssertionError("Unexpected Jetty GOAWAY " + frame));
                    }
                }

                @Override
                public void onClose(Session session, GoAwayFrame frame) {
                    if (frame.getError() != 0 && !(expectTlsRejection && frame.getError() == 1)) {
                        errors.add(new AssertionError("Jetty closed with " + frame));
                    }
                    jettyClosed.countDown();
                }
            };
        }

        private Stream.Listener streamListener() {
            return new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    jettyHeaders(stream, frame);
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    byte[] data = new byte[frame.getData().remaining()];
                    frame.getData().get(data);
                    jetty(stream.getId()).content(data, frame.isEndStream(), callback::succeeded);
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    if (abortingPeer && expectedPeerCloseResets.remove(stream.getId(), (long) frame.getError())) {
                        return;
                    }
                    errors.add(new AssertionError("Unexpected Jetty reset " + frame));
                }
            };
        }

        private void jettyHeaders(Stream stream, HeadersFrame frame) {
            try {
                if (netaServer) {
                    assertEquals(200, ((MetaData.Response) frame.getMetaData()).getStatus());
                } else {
                    assertEquals("POST", ((MetaData.Request) frame.getMetaData()).getMethod());
                }
                assertEquals(this.emptyMessages, frame.isEndStream());
                String field = frame.getMetaData().getFields().get("x-settings");
                if (field != null) {
                    this.jettyFields.put(stream.getId(), field);
                }
                this.jetty(stream.getId()).headers.countDown();
                if (frame.isEndStream()) {
                    this.jetty(stream.getId()).content(new byte[0], true, () -> {
                    });
                }
            } catch (Throwable failure) {
                this.errors.add(failure);
            }
        }

        int open(int length) throws Exception {
            int stream = this.begin(length);
            this.finishOpen(stream, length);
            return stream;
        }

        int begin(int length) throws Exception {
            return this.begin(length, length);
        }

        int begin(int outboundLength, int inboundLength) throws Exception {
            int stream;
            if (netaServer) {
                HttpFields fields = new HttpFields();
                fields.put("content-length", Integer.toString(inboundLength));
                MetaData.Request request = new MetaData.Request("POST", new HttpURI((this.tls == null ? "http" : "https") + "://localhost:" + this.port + "/duplex"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                FuturePromise<Stream> promise = new FuturePromise<>();
                this.session.newStream(new HeadersFrame(request, null, false), promise, this.streamListener());
                stream = promise.get(5, TimeUnit.SECONDS).getId();
                this.nextStream = stream + 2;
                assertTrue(this.neta(stream).headers.await(5, TimeUnit.SECONDS), this.errors.toString());
                this.send(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(stream));
                this.send(this.headers(outboundLength, stream));
            } else {
                stream = this.nextStream;
                this.nextStream += 2;
                this.send(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/duplex").scheme("https").streamId(stream));
                this.send(this.headers(outboundLength, stream));
            }
            return stream;
        }

        void finishOpen(int stream, int length) throws Exception {
            if (!netaServer) {
                assertTrue(this.jetty(stream).headers.await(5, TimeUnit.SECONDS), this.errors.toString());
                HttpFields fields = new HttpFields();
                fields.put("content-length", Integer.toString(length));
                MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                this.session.getStream(stream).headers(new HeadersFrame(stream, response, null, false), this.callback());
            }
            assertTrue(this.neta(stream).headers.await(5, TimeUnit.SECONDS), this.errors.toString());
            assertTrue(this.jetty(stream).headers.await(5, TimeUnit.SECONDS), this.errors.toString());
        }

        private HttpObject headers(int length, int stream) {
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.setHeader("content-length", Integer.toString(length));
            if (this.outboundField != null) {
                headers.setHeader("x-settings", this.outboundField);
            }
            if (!netaServer) {
                headers.setHeader("host", "localhost:" + this.port);
            }
            return headers.streamId(stream);
        }

        void emptyExchange() throws Exception {
            this.emptyMessages = true;
            if (netaServer) {
                MetaData.Request request = new MetaData.Request("POST", new HttpURI((this.tls == null ? "http" : "https") + "://localhost:" + this.port + "/empty"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
                FuturePromise<Stream> opened = new FuturePromise<>();
                this.session.newStream(new HeadersFrame(request, null, true), opened, this.streamListener());
                assertEquals(1, opened.get(5, TimeUnit.SECONDS).getId());
                this.awaitComplete(this.neta(1), new byte[0]);
                this.send(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(1));
            } else {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/empty", ByteBuf.EMPTY);
                request.scheme("https");
                request.setHeader("host", "localhost:" + this.port);
                this.send(request);
                this.awaitComplete(this.jetty(1), new byte[0]);
                MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields());
                this.session.getStream(1).headers(new HeadersFrame(1, response, null, true), this.callback());
                this.nextStream = 3;
            }
            this.awaitComplete(this.neta(1), new byte[0]);
            this.awaitComplete(this.jetty(1), new byte[0]);
            this.neta(1).resume();
            this.jetty(1).resume();
            this.barriers();
            this.emptyMessages = false;
        }

        void reset(int stream, int code) throws Exception {
            assertNull(this.expectedResets.put((long) stream, (long) code));
            this.session.getStream(stream).reset(new ResetFrame(stream, code), this.callback());

            assertTrue(waitUntil(() -> this.receivedResets.containsKey((long) stream), 5000), this.errors.toString());
            assertEquals(Long.valueOf(code), this.receivedResets.get((long) stream));
            this.barriers();
        }

        ByteBuf netaData(int stream, byte[] bytes, boolean last) throws Exception {
            ByteBuf data = ByteBuf.wrap(bytes);
            HttpContent content = last ? new DefaultLastHttpContent(data) : new DefaultHttpContent(data);
            this.send(content.streamId(stream));
            return data;
        }

        CompletableFuture<Void> jettyData(int stream, byte[] bytes, boolean last) {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.session.getStream(stream).data(new DataFrame(stream, ByteBuffer.wrap(bytes), last), Callback.from(() -> sent.complete(null), failure -> {
                this.errors.add(failure);
                sent.completeExceptionally(failure);
            }));
            return sent;
        }

        Callback callback() {
            return Callback.from(() -> {
            }, this.errors::add);
        }

        void send(HttpObject object) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (true) {
                try {
                    this.channel.sendData(object).get(5, TimeUnit.SECONDS);
                    return;
                } catch (ExecutionException failure) {
                    if (!(failure.getCause() instanceof ProtoFullException) || System.nanoTime() >= deadline) {
                        throw failure;
                    }

                    this.channel.flush().get(5, TimeUnit.SECONDS);
                    Thread.sleep(1);
                }
            }
        }

        void barriers() throws Exception {
            long token = ++this.ping;
            this.channel.fireEvent(Http2PingEvent.class, new Http2PingEvent(0, ByteBuf.wrap(ByteBuffer.allocate(8).putLong(token).array())));
            assertEquals(Long.valueOf(token), this.netaPongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
            this.session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), this.callback());
            assertEquals(Long.valueOf(token), this.jettyPongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
        }

        Received neta(int stream) {
            return this.netaReceived.computeIfAbsent(stream, ignored -> new Received());
        }

        Received jetty(int stream) {
            return this.jettyReceived.computeIfAbsent(stream, ignored -> new Received());
        }

        int wireBytes(int stream) {
            AtomicInteger count = this.netaWireBytes.get(stream);
            return count == null ? 0 : count.get();
        }

        void awaitBytes(int stream, int neta, int jetty) throws Exception {
            assertTrue(waitUntil(() -> this.neta(stream).size() >= neta, 5000), "Neta bytes=" + this.neta(stream).size() + ", errors=" + this.errors);
            assertTrue(waitUntil(() -> this.jetty(stream).size() >= jetty, 5000), "Jetty bytes=" + this.jetty(stream).size() + ", errors=" + this.errors);
            this.assertBytes(stream, neta, jetty);
        }

        void assertBytes(int stream, int neta, int jetty) {
            assertEquals(neta, this.neta(stream).size(), this.errors.toString());
            assertEquals(jetty, this.jetty(stream).size(), this.errors.toString());
        }

        void awaitComplete(Received received, byte[] expected) throws Exception {
            assertTrue(received.end.await(5, TimeUnit.SECONDS), "received=" + received.size() + ", errors=" + this.errors);
            assertArrayEquals(expected, received.bytes());
            assertEquals(1, received.ends.get());
        }

        void smallExchange() throws Exception {
            int stream = this.open(17);
            this.finishBody(stream, payload(17, stream));
        }

        void finishBody(int stream, byte[] data) throws Exception {
            this.neta(stream).resume();
            this.jetty(stream).resume();
            this.jettyData(stream, data, true).get(5, TimeUnit.SECONDS);
            this.netaData(stream, data, true);
            this.awaitComplete(this.neta(stream), data);
            this.awaitComplete(this.jetty(stream), data);
        }

        void settings(List<Map<Integer, Integer>> values) throws Exception {
            List<SettingsFrame> frames = new ArrayList<>();
            values.forEach(value -> frames.add(new SettingsFrame(value, false)));
            CompletableFuture<Void> sent = new CompletableFuture<>();
            ((HTTP2Session) this.session).frames(null, frames, Callback.from(() -> sent.complete(null), sent::completeExceptionally));
            sent.get(5, TimeUnit.SECONDS);
        }

        void writeFrames(ByteBuffer... frames) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            ((HTTP2Session) this.session).getEndPoint().write(Callback.from(() -> sent.complete(null), sent::completeExceptionally), frames);
            sent.get(5, TimeUnit.SECONDS);
        }

        void peerHandshakeAction() throws Exception {
            this.expectTlsRejection = StringUtils.equals(transport, "TLSv1.2");
            SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) this.session).getEndPoint();
            SSLEngine engine = endpoint.getSslConnection().getSSLEngine();
            assertEquals(transport, engine.getSession().getProtocol());
            assertEquals("h2", engine.getApplicationProtocol());
            synchronized (endpoint) {
                assertEquals(SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, engine.getHandshakeStatus());
                engine.beginHandshake();
                assertEquals(SSLEngineResult.HandshakeStatus.NEED_WRAP, engine.getHandshakeStatus());
            }
            try {
                this.writeFrames(ByteBuffer.allocate(0));
            } catch (ExecutionException failure) {
                if (!this.expectTlsRejection || !(failure.getCause() instanceof IOException) || failure.getCause() instanceof InterruptedIOException) {
                    throw failure;
                }

                // The rejection can fail Jetty's pending write at either the TLS or socket layer.
                try {
                    assertEquals(1L, this.tlsRejection.get(5, TimeUnit.SECONDS).longValue());
                    assertTrue(this.peerTransportClosed.await(5, TimeUnit.SECONDS));
                    assertEquals(1, this.tlsRestarts.get());
                    assertTrue(this.channel.isClose());
                } catch (Exception | AssertionError missingRejection) {
                    missingRejection.addSuppressed(failure);
                    throw missingRejection;
                }
                return;
            }
            assertNotEquals(SSLEngineResult.HandshakeStatus.NEED_WRAP, engine.getHandshakeStatus(), "peer did not emit handshake data");
            if (StringUtils.equals(transport, "TLSv1.3")) {
                assertEquals(SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, engine.getHandshakeStatus());
            }
        }

        int settingsAcks() {
            return (int) this.sentFrames.stream().filter(frame -> frame.type == FrameType.SETTINGS.getType() && (frame.flags & 1) != 0).count();
        }

        WireFrame firstHeader(int stream) {
            return this.sentFrames.stream().filter(frame -> frame.type == FrameType.HEADERS.getType() && frame.stream == stream).findFirst().orElseThrow(() -> new AssertionError("Missing HEADERS for stream " + stream + ": " + this.errors));
        }

        void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.expectedResets.isEmpty(), this.expectedResets.toString());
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
            this.blockReads = false;
            this.blockBeforePartition = false;
            this.blockContinuations = false;

            try {
                this.netaReceived.values().forEach(Received::resume);
                this.jettyReceived.values().forEach(Received::resume);
                boolean shutdownGracefully = !this.abortingPeer;
                if (shutdownGracefully && this.session != null && !this.session.isClosed() && this.channel != null && !this.channel.isClose()) {
                    int last = netaServer ? this.netaReceived.keySet().stream().mapToInt(Integer::intValue).max().orElse(0) : 0;
                    this.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, last, 0, null));
                    this.channel.flush().get(5, TimeUnit.SECONDS);
                    assertTrue(this.jettyClosed.await(5, TimeUnit.SECONDS), "Jetty did not complete GOAWAY: " + this.errors);
                }
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    if (this.client != null) {
                        this.client.stop();
                    }
                    if (this.server != null) {
                        this.server.stop();
                        this.server.join();
                    }
                    this.netaReceived.values().forEach(Received::resume);
                    this.jettyReceived.values().forEach(Received::resume);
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
