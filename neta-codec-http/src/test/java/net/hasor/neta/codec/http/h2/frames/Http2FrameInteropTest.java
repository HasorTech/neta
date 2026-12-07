/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.frames;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "jetty={0},tls={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2FrameInteropTest {
    private static final byte[] MAGIC = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean jetty;
    private final boolean secure;

    public Http2FrameInteropTest(boolean jetty, boolean secure) {
        this.jetty = jetty;
        this.secure = secure;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bothServersRejectNonSettingsAndAckAsTheFirstFrame() throws Exception {
        for (byte[] bytes : new byte[][] { wire(6, 0, 0, new byte[8]), wire(4, 1, 0, new byte[0]), wire(240, 0, 0, new byte[0]) }) {
            try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
                peer.send(MAGIC);
                peer.send(bytes);
                peer.connectionError(1, true);
                assertEquals(0, endpoint.requests.get());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void duplicateMagicAndOversizedHeaderAreConnectionFrameSizeErrors() throws Exception {
        byte[] oversized = Arrays.copyOf(wire(240, 0, 0, new byte[16385]), 9);
        for (byte[] bytes : new byte[][] { MAGIC, oversized }) {
            try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
                peer.start();
                peer.barrier();
                peer.send(bytes);
                peer.connectionError(6, false);
                assertEquals(0, endpoint.requests.get());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionControlsCannotUseANonzeroStream() throws Exception {
        for (int type : new int[] { 6, 7 }) {
            try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
                peer.start();
                peer.barrier();
                peer.send(wire(type, 0, 1, new byte[8]));
                // Jetty 9.4's GOAWAY parser does not validate its header stream identifier.
                peer.connectionError(this.jetty && type == 7 ? 0 : 1, false);
                assertEquals(0, endpoint.requests.get());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortMandatoryFrameFieldsUseFrameSizeError() throws Exception {
        for (byte[] bytes : new byte[][] { wire(6, 0, 0, new byte[7]), wire(4, 1, 0, new byte[6]), wire(4, 0, 0, new byte[1]), wire(7, 0, 0, new byte[7]), wire(8, 0, 0, new byte[3]), wire(1, 0x24, 1, new byte[4]), wire(1, 0x0c, 1, new byte[0]) }) {
            try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
                peer.start();
                peer.barrier();
                peer.send(bytes);
                try {
                    // Jetty 9.4 parses an empty PADDED HEADERS as an empty field block.
                    peer.connectionError(this.jetty && bytes[3] == 1 && bytes.length == 9 ? 1 : 6, false);
                } catch (AssertionError e) {
                    throw new AssertionError("type=" + (bytes[3] & 255) + " flags=" + (bytes[4] & 255) + " length=" + (bytes.length - 9), e);
                }
                assertEquals(0, endpoint.requests.get());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidIdlePriorityClosesWithoutSendingAnIdleReset() throws Exception {
        for (int stream : new int[] { 1, 2 }) {
            for (int size : new int[] { 1, 4, 5, 6 }) {
                try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
                    peer.start();
                    peer.barrier();
                    byte[] payload = new byte[size];
                    if (size == 5) {
                        ByteBuffer.wrap(payload).putInt(stream);
                    }
                    peer.send(wire(2, 0xff, stream, payload));
                    peer.connectionError(size == 5 ? 1 : 6, false);

                    assertEquals(-1, peer.socket.getInputStream().read(), "connection error must close transport");
                    assertEquals(0, endpoint.requests.get());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedPrefaceAndUnknownExtensionsKeepJettyRequestResponseInteroperable() throws Exception {
        try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
            for (byte value : MAGIC) {
                peer.send(new byte[] { value });
            }
            peer.send(wire(4, 0x80, 0x80000000, new byte[0]));
            peer.started = true;
            peer.send(wire(240, 0xff, 0x80000001, new byte[] { 1, 2, 3 }));
            MetaData.Request request = new MetaData.Request("GET", new HttpURI((this.secure ? "https" : "http") + "://localhost/frame"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
            ByteBuffer block = ByteBuffer.allocate(4096);
            new HpackEncoder().encode(block, request);
            byte[] bytes = wire(1, 0x85, 0x80000001, Arrays.copyOf(block.array(), block.position()));
            for (byte value : bytes) {
                peer.send(new byte[] { value });
            }
            Frame headers = peer.await(1);
            assertEquals(1, headers.stream);
            assertEquals(4, headers.flags & 4);
            MetaData.Response response = (MetaData.Response) new HpackDecoder(4096, 8192).decode(ByteBuffer.wrap(headers.payload));
            assertEquals(200, response.getStatus());
            if ((headers.flags & 1) == 0) {
                Frame end = peer.await(0);
                assertEquals(1, end.stream);
                assertEquals(1, end.flags & 1);
                assertEquals(0, end.payload.length);
            }
            peer.barrier();
            assertEquals(1, endpoint.requests.get());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeFragmentedHeadersPreserveFieldsAndFollowingCompressionState() throws Exception {
        try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect()) {
            peer.start();
            peer.barrier();
            HpackEncoder encoder = new HpackEncoder();
            HpackDecoder decoder = new HpackDecoder(4096, 8192);
            String value = "abcdefghijklmnopqrstuvwxyz".repeat(64);
            int firstLength = 0;

            for (int stream : new int[] { 1, 3 }) {
                HttpFields fields = new HttpFields();
                fields.add("x-probe", value);
                fields.add("x-tail", "retained-tail");
                MetaData.Request request = new MetaData.Request("GET", new HttpURI((this.secure ? "https" : "http") + "://localhost/frame"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                ByteBuffer block = ByteBuffer.allocate(8192);
                encoder.encode(block, request);
                byte[] bytes = Arrays.copyOf(block.array(), block.position());
                if (stream == 1) {
                    firstLength = bytes.length;
                    assertTrue(firstLength > 512, "large independent HPACK block");
                } else {
                    assertTrue(bytes.length < firstLength, "following block uses shared compression state");
                }
                peer.send(wire(1, 1, stream, Arrays.copyOf(bytes, 1)));
                peer.send(wire(9, 4, stream, Arrays.copyOfRange(bytes, 1, bytes.length)));
                Frame headers = peer.await(1);
                assertEquals(stream, headers.stream);
                MetaData.Response response = (MetaData.Response) decoder.decode(ByteBuffer.wrap(headers.payload));
                assertEquals(200, response.getStatus());
                if ((headers.flags & 1) == 0) {
                    Frame end = peer.await(0);
                    assertEquals(stream, end.stream);
                    assertEquals(1, end.flags & 1);
                    assertEquals(0, end.payload.length);
                }
                peer.barrier();

                assertEquals(value, endpoint.probe.get());
                assertEquals("retained-tail", endpoint.tail.get());
            }
            assertEquals(2, endpoint.requests.get());
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedOpenPriorityRecordsErrorScopeAndFollowingPing() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint()) {
                for (int size : new int[] { 0, 1, 2, 3, 4, 6, 8 }) {
                    int before = endpoint.requests.get();
                    int aborted = endpoint.abortedRequests.get();

                    try (Peer peer = endpoint.connect(protocol)) {
                        peer.start();
                        peer.barrier();
                        HpackEncoder encoder = new HpackEncoder();
                        HpackDecoder decoder = new HpackDecoder(4096, 8192);
                        HttpFields fields = new HttpFields();
                        fields.add("x-probe", "priority-control");
                        MetaData.Request request = new MetaData.Request("GET", new HttpURI((this.secure ? "https" : "http") + "://localhost/frame"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                        ByteBuffer block = ByteBuffer.allocate(4096);
                        encoder.encode(block, request);
                        peer.send(wire(1, 4, 1, Arrays.copyOf(block.array(), block.position())));
                        if (this.jetty) {
                            peer.response(1, decoder);
                        }
                        peer.barrier();
                        byte[] token = ByteBuffer.allocate(8).putLong(0xff00000000000000L | size).array();
                        byte[] invalid = wire(2, 0, 1, new byte[size]);
                        byte[] ping = wire(6, 0, 0, token);
                        peer.send(ByteBuffer.allocate(invalid.length + ping.length).put(invalid).put(ping).array());
                        if (this.jetty) {
                            // Jetty's empty-body parser uses the permitted generic PROTOCOL_ERROR.
                            peer.priorityConnectionError(1, size == 0 ? 1 : 6);
                            assertEquals(before + 1, endpoint.requests.get());
                            continue;
                        }

                        peer.resetAndPong(1, token);
                        block.clear();
                        encoder.encode(block, request);
                        peer.send(wire(1, 5, 3, Arrays.copyOf(block.array(), block.position())));
                        peer.response(3, decoder);
                        peer.barrier();

                        assertEquals(before + 1, endpoint.requests.get());
                        assertEquals(aborted + 1, endpoint.abortedRequests.get());
                        assertTrue(endpoint.abortReason.get().contains("FRAME_SIZE_ERROR"), endpoint.abortReason.get());
                        assertEquals("priority-control", endpoint.probe.get());
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void paddedPriorityHeadersPreserveFieldsAndFollowingCompressionState() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint(); Peer peer = endpoint.connect(protocol)) {
                peer.start();
                peer.barrier();
                HpackEncoder encoder = new HpackEncoder();
                HpackDecoder decoder = new HpackDecoder(4096, 8192);
                HttpFields fields = new HttpFields();
                fields.add("x-probe", "shared-dictionary-value");
                fields.add("x-tail", "retained-tail");
                MetaData.Request request = new MetaData.Request("GET", new HttpURI((this.secure ? "https" : "http") + "://localhost/frame"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                int stream = 1;
                int firstLength = 0;

                for (int flags : new int[] { 0, 8, 32, 40 }) {
                    boolean padded = (flags & 8) != 0;
                    boolean priority = (flags & 32) != 0;

                    for (int padding : padded ? new int[] { 0, 1, 255 } : new int[] { 0 }) {
                        for (int fragment : new int[] { 0, 1, -1 }) {
                            ByteBuffer block = ByteBuffer.allocate(4096);
                            encoder.encode(block, request);
                            if (firstLength == 0) {
                                firstLength = block.position();
                            } else {
                                assertTrue(block.position() < firstLength, "following block must use independent HPACK state");
                            }
                            int first = fragment < 0 ? block.position() : fragment;
                            ByteBuffer payload = ByteBuffer.allocate((padded ? 1 : 0) + (priority ? 5 : 0) + first + padding);
                            if (padded) {
                                payload.put((byte) padding);
                            }
                            if (priority) {
                                payload.putInt(fragment == 0 ? 0 : 0x80000000).put((byte) (fragment == 0 ? 0 : 255));
                            }
                            payload.put(block.array(), 0, first);
                            peer.send(wire(1, flags | 0x81 | (fragment < 0 ? 4 : 0), stream | 0x80000000, payload.array()));
                            if (fragment >= 0) {
                                peer.send(wire(9, 0xff, stream, Arrays.copyOfRange(block.array(), first, block.position())));
                            }
                            peer.response(stream, decoder);
                            peer.barrier();

                            assertEquals("shared-dictionary-value", endpoint.probe.get());
                            assertEquals("retained-tail", endpoint.tail.get());
                            assertEquals((stream + 1) / 2, endpoint.requests.get());
                            assertEquals(0, endpoint.abortedRequests.get());
                            stream += 2;
                        }
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headersMandatoryPrefixesRejectBeforeRequestPublication() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint()) {
                for (int flags : new int[] { 8, 32, 40 }) {
                    int prefix = flags == 8 ? 1 : flags == 32 ? 5 : 6;
                    for (int length = 0; length < prefix; length++) {
                        try (Peer peer = endpoint.connect(protocol)) {
                            peer.start();
                            peer.barrier();
                            peer.send(wire(1, flags | 5, 1, new byte[length]));
                            // Jetty's empty-body and missing-priority-byte paths use generic PROTOCOL_ERROR.
                            int error = this.jetty && (length == 0 || flags == 40 && length == 1) ? 1 : 6;
                            try {
                                peer.connectionError(error, false);
                                assertEquals(-1, peer.socket.getInputStream().read(), "connection error must close transport");
                            } catch (AssertionError e) {
                                throw new AssertionError("flags=" + flags + " length=" + length, e);
                            }

                            assertEquals(0, endpoint.requests.get());
                            assertEquals(0, endpoint.abortedRequests.get());
                        }
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headersPaddingRejectsBeforeRequestPublication() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint()) {
                for (int flags : new int[] { 8, 40 }) {
                    for (int padding : new int[] { 1, 5, 255 }) {
                        try (Peer peer = endpoint.connect(protocol)) {
                            peer.start();
                            peer.barrier();
                            byte[] payload = new byte[flags == 8 ? 1 : 6];
                            payload[0] = (byte) padding;
                            peer.send(wire(1, flags | 5, 1, payload));
                            // Neta uses RFC 9113's padding PROTOCOL_ERROR; Jetty 9.4 uses FRAME_SIZE_ERROR.
                            peer.connectionError(this.jetty ? 6 : 1, false);

                            assertEquals(-1, peer.socket.getInputStream().read(), "connection error must close transport");
                            assertEquals(0, endpoint.requests.get());
                            assertEquals(0, endpoint.abortedRequests.get());
                        }
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interruptedHeaderBlocksRejectControlsAndUnknownExtensions() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint()) {
                for (int type : new int[] { 0, 1, 3, 4, 6, 8, 9, 240 }) {
                    try (Peer peer = endpoint.connect(protocol)) {
                        peer.start();
                        peer.barrier();
                        peer.send(wire(1, 1, 1, new byte[0]));
                        int stream = type == 4 || type == 6 ? 0 : type == 1 || type == 9 ? 3 : 1;
                        byte[] payload = new byte[type == 3 || type == 8 ? 4 : type == 6 ? 8 : 0];
                        if (type == 8) {
                            payload[3] = 1;
                        }
                        peer.send(wire(type, type == 1 ? 5 : type == 9 ? 4 : 0, stream, payload));
                        peer.connectionError(1, false);

                        assertEquals(-1, peer.socket.getInputStream().read());
                        assertEquals(0, endpoint.requests.get());
                        assertEquals(0, endpoint.abortedRequests.get());
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamFramesRejectConnectionIdentifierBeforeRequestPublication() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint()) {
                for (byte[] frame : new byte[][] { wire(0, 0, 0, new byte[] { 1 }), wire(1, 4, 0, new byte[0]), wire(2, 0, 0, new byte[5]), wire(3, 0, 0, new byte[4]), wire(5, 4, 0, new byte[] { 0, 0, 0, 2 }), wire(9, 4, 0, new byte[0]) }) {
                    try (Peer peer = endpoint.connect(protocol)) {
                        peer.start();
                        peer.barrier();
                        peer.send(frame);
                        try {
                            peer.connectionError(1, false);
                            assertEquals(-1, peer.socket.getInputStream().read());
                        } catch (AssertionError e) {
                            throw new AssertionError("stream-zero frame type=" + (frame[3] & 255), e);
                        }

                        assertEquals(0, endpoint.requests.get());
                        assertEquals(0, endpoint.abortedRequests.get());
                    }
                }
            }
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final AtomicInteger           requests        = new AtomicInteger();
        private final AtomicInteger           abortedRequests = new AtomicInteger();
        private final AtomicReference<String> abortReason     = new AtomicReference<>();
        private final AtomicReference<String> probe           = new AtomicReference<>();
        private final AtomicReference<String> tail            = new AtomicReference<>();
        private final InteropTls              tls             = secure ? new InteropTls() : null;
        private       NetManager              neta;
        private       Server                  server;
        private final int                     port;

        private Endpoint() throws Exception {
            try {
                if (jetty) {
                    this.server = new Server();
                    ServerSessionListener listener = new ServerSessionListener.Adapter() {
                        @Override
                        public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                            probe.set(frame.getMetaData().getFields().get("x-probe"));
                            tail.set(frame.getMetaData().getFields().get("x-tail"));
                            requests.incrementAndGet();
                            MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields());
                            stream.headers(new HeadersFrame(stream.getId(), response, null, true), Callback.NOOP);
                            return new Stream.Listener.Adapter();
                        }
                    };
                    RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener);
                    ServerConnector connector;
                    if (secure) {
                        SslContextFactory.Server ssl = new SslContextFactory.Server();
                        ssl.setSslContext(this.tls.serverContext);
                        ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                        connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2);
                    } else {
                        connector = new ServerConnector(this.server, h2);
                    }
                    connector.setHost("127.0.0.1");
                    connector.setPort(0);
                    this.server.addConnector(connector);
                    this.server.start();
                    this.port = connector.getLocalPort();
                } else {
                    this.neta = new NetManager();
                    NetListen listen = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                        if (secure) {
                            ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                        }
                        ProtoConfig bounded = new ProtoConfig();
                        bounded.setRcvSlotSize(1);
                        ctx.addLast("frame", bounded, new Http2FrameDuplex(true));
                        ctx.addLast("message", bounded, new Http2ObjectDuplex(true));
                        ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                        ctx.addLastDecoder("application", (context, src, dst) -> {
                            while (src.hasMore()) {
                                FullHttpRequest request = (FullHttpRequest) src.takeMessage();
                                try {
                                    if (request.isBad()) {
                                        this.abortReason.set(request.badReason());
                                        this.abortedRequests.incrementAndGet();
                                        continue;
                                    }

                                    this.probe.set(request.getString("x-probe"));
                                    this.tail.set(request.getString("x-tail"));
                                    this.requests.incrementAndGet();
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                                    response.streamId(request.streamId());
                                    context.sendData(response);
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }, SoConfig.TCP());
                    this.port = listen.getListenPort();
                }
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private Peer connect() throws Exception {
            return connect(null);
        }

        private Peer connect(String protocol) throws Exception {
            Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", this.port), 5000);
                socket.setSoTimeout(3000);
                if (socket instanceof SSLSocket ssl) {
                    if (protocol != null) {
                        ssl.setEnabledProtocols(new String[] { protocol });
                    }
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals("h2", ssl.getApplicationProtocol());
                    if (protocol != null) {
                        assertEquals(protocol, ssl.getSession().getProtocol());
                    }
                }
                return new Peer(socket);
            } catch (Throwable e) {
                socket.close();
                throw e;
            }
        }

        @Override
        public void close() throws Exception {
            if (this.neta != null) {
                this.neta.shutdown();
            }
            if (this.server != null) {
                this.server.stop();
                this.server.join();
            }
        }
    }

    private static final class Peer implements AutoCloseable {
        private final Socket  socket;
        private       boolean started;
        private       int     ping;

        private Peer(Socket socket) {
            this.socket = socket;
        }

        private void start() throws IOException {
            send(MAGIC);
            send(wire(4, 0, 0, new byte[0]));
            this.started = true;
        }

        private void send(byte[] bytes) throws IOException {
            this.socket.getOutputStream().write(bytes);
            this.socket.getOutputStream().flush();
        }

        private void barrier() throws IOException {
            byte[] token = ByteBuffer.allocate(8).putLong(++this.ping).array();
            send(wire(6, 0, 0, token));
            Frame ack = await(6);
            assertEquals(1, ack.flags & 1);
            assertArrayEquals(token, ack.payload);
        }

        private void connectionError(int code, boolean mayOmit) throws IOException {
            try {
                Frame frame = await(7);
                assertEquals(0, frame.stream);
                assertEquals(code, ByteBuffer.wrap(frame.payload).getInt(4));
            } catch (EOFException e) {
                if (!mayOmit) {
                    throw e;
                }
            }
        }

        private Frame await(int type) throws IOException {
            for (int i = 0; i < 32; i++) {
                Frame frame = readFrame();
                if (frame.type == type) {
                    return frame;
                }

                assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
            }
            throw new AssertionError("missing frame " + type);
        }

        private Frame readFrame() throws IOException {
            byte[] header = this.socket.getInputStream().readNBytes(9);
            if (header.length == 0) {
                throw new EOFException("peer closed before next frame");
            }

            assertEquals(9, header.length);
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= 16384);

            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (this.started && frame.type == 4 && (frame.flags & 1) == 0) {
                send(wire(4, 1, 0, new byte[0]));
            }
            return frame;
        }

        private void resetAndPong(int stream, byte[] token) throws IOException {
            boolean reset = false;
            boolean pong = false;

            for (int i = 0; i < 32; i++) {
                Frame frame = readFrame();
                if (frame.type == 3) {
                    assertFalse(reset, "duplicate reset");
                    assertEquals(stream, frame.stream);
                    assertEquals(4, frame.payload.length);
                    assertEquals(6, ByteBuffer.wrap(frame.payload).getInt());
                    reset = true;
                } else if (frame.type == 6) {
                    assertFalse(pong, "duplicate PING ACK");
                    assertEquals(0, frame.stream);
                    assertEquals(1, frame.flags & 1);
                    assertArrayEquals(token, frame.payload);
                    pong = true;
                } else {
                    assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
                }
                if (reset && pong) {
                    return;
                }
            }
            throw new AssertionError("missing reset/PING ACK");
        }

        private void response(int stream, HpackDecoder decoder) throws Exception {
            Frame headers = await(1);
            assertEquals(stream, headers.stream);
            assertEquals(4, headers.flags & 4);
            assertEquals(200, ((MetaData.Response) decoder.decode(ByteBuffer.wrap(headers.payload))).getStatus());
            if ((headers.flags & 1) == 0) {
                Frame end = await(0);
                assertEquals(stream, end.stream);
                assertEquals(1, end.flags & 1);
                assertEquals(0, end.payload.length);
            }
        }

        private void priorityConnectionError(int stream, int error) throws IOException {
            for (int i = 0; i < 32; i++) {
                Frame frame = readFrame();
                if (frame.type == 7) {
                    assertEquals(0, frame.stream);
                    assertEquals(error, ByteBuffer.wrap(frame.payload).getInt(4));
                    assertEquals(-1, this.socket.getInputStream().read());
                    return;
                }

                if (frame.type == 3) {
                    assertEquals(stream, frame.stream);
                    assertEquals(4, frame.payload.length);
                    assertEquals(8, ByteBuffer.wrap(frame.payload).getInt());
                } else {
                    assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
                }
            }
            throw new AssertionError("missing Jetty priority connection error");
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    private static byte[] wire(int type, int flags, int stream, byte[] payload) {
        ByteBuffer bytes = ByteBuffer.allocate(9 + payload.length);
        bytes.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
        bytes.put((byte) type).put((byte) flags).putInt(stream).put(payload);
        return bytes.array();
    }

    private static final class Frame {
        private final int type;
        private final int flags;
        private final int stream;
        private final byte[] payload;

        private Frame(int type, int flags, int stream, byte[] payload) {
            this.type = type;
            this.flags = flags;
            this.stream = stream;
            this.payload = payload;
        }

        public int getType() {
            return this.type;
        }

        public int getFlags() {
            return this.flags;
        }

        public int getStream() {
            return this.stream;
        }

        public byte[] getPayload() {
            return this.payload;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Frame other
                && this.type == other.type
                && this.flags == other.flags
                && this.stream == other.stream
                && java.util.Objects.equals(this.payload, other.payload);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.type);
            hash = 31 * hash + Integer.hashCode(this.flags);
            hash = 31 * hash + Integer.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.payload);
            return hash;
        }

        @Override
        public String toString() {
            return "Frame[type=" + this.type + ", flags=" + this.flags + ", stream=" + this.stream + ", payload=" + this.payload + "]";
        }
    }
}
