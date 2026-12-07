/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.stream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.LastHttpHeaders;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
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
public class Http2InboundStreamInteropTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean jetty;
    private final boolean secure;

    public Http2InboundStreamInteropTest(boolean jetty, boolean secure) {
        this.jetty = jetty;
        this.secure = secure;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void halfClosedStreamConsumesQuotaAndRefusedBlockUpdatesDictionary() throws Exception {
        try (Endpoint endpoint = new Endpoint(1); Peer peer = endpoint.connect()) {
            peer.barrier();
            assertEquals(1, peer.maxStreams);

            peer.headers(1, true, peer.block(null));
            endpoint.assertRequest(1, null);
            peer.headers(3, true, peer.block("refused-dictionary-entry"));
            peer.assertReset(3, 7);
            peer.write(3, 0, 1, ByteBuffer.allocate(4).putInt(8).array());
            peer.barrier();
            peer.headers(5, true, peer.block("refused-dictionary-entry"));
            endpoint.assertRequest(5, "refused-dictionary-entry");
            peer.barrier();
            assertTrue(endpoint.requests.isEmpty());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localResetDictionaryRecoveryAndJettyClosedStreamPolicy() throws Exception {
        for (boolean resetMidBlock : new boolean[] { false, true }) {
            try (Endpoint endpoint = new Endpoint(10); Peer peer = endpoint.connect()) {
                peer.barrier();
                peer.headers(1, false, peer.block(null));
                endpoint.assertRequest(1, null);
                peer.barrier();
                String marker = "canceled-dictionary-entry".repeat(64);
                byte[] late = peer.block(marker);
                assertTrue(late.length > 512);
                int split = 1;
                if (resetMidBlock) {
                    peer.write(1, 1, 1, Arrays.copyOf(late, split));
                }
                endpoint.reset(1);
                peer.assertReset(1, 8);
                if (resetMidBlock) {
                    peer.write(9, 4, 1, Arrays.copyOfRange(late, split, late.length));
                } else {
                    peer.headers(1, true, late);
                }
                if (this.jetty) {
                    // Jetty 9.4 closes here; this observation is not Neta's RFC 9113 acceptance criterion.
                    Frame goaway = peer.await(7);
                    assertEquals(5, ByteBuffer.wrap(goaway.payload).getInt(4));
                    assertTrue(endpoint.requests.isEmpty());
                    continue;
                }

                peer.headers(3, true, peer.block(marker));
                peer.barrier();
                endpoint.assertRequest(3, marker);
                peer.barrier();
                assertTrue(endpoint.requests.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void illegalParityAndIdleControlFramesAreConnectionErrors() throws Exception {
        for (int type : new int[] { 1, 3, 8 }) {
            try (Endpoint endpoint = new Endpoint(10); Peer peer = endpoint.connect()) {
                peer.barrier();
                if (type == 1) {
                    peer.headers(2, true, peer.block(null));
                } else {
                    peer.write(type, 0, 1, new byte[] { 0, 0, 0, 1 });
                }
                Frame goaway = peer.await(7);
                assertEquals(1, ByteBuffer.wrap(goaway.payload).getInt(4));
                assertEquals(0, ByteBuffer.wrap(goaway.payload).getInt());
                assertTrue(endpoint.requests.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayKeepsHighestProcessedStreamWhenOlderStreamFinishesLast() throws Exception {
        try (Endpoint endpoint = new Endpoint(10); Peer peer = endpoint.connect()) {
            peer.barrier();
            peer.headers(1, false, peer.block(null));
            peer.headers(3, false, peer.block(null));

            endpoint.assertRequest(1, null);
            endpoint.assertRequest(3, null);
            peer.write(0, 1, 1, new byte[0]);
            peer.barrier();
            peer.headers(4, true, peer.block(null));
            Frame goaway = peer.await(7);
            assertEquals(3, ByteBuffer.wrap(goaway.payload).getInt());
            assertEquals(1, ByteBuffer.wrap(goaway.payload).getInt(4));
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final    BlockingQueue<Request> requests = new LinkedBlockingQueue<>();
        private final    Map<Integer, Stream>   streams  = new ConcurrentHashMap<>();
        private final    InteropTls             tls;
        private          NetManager             neta;
        private          Server                 server;
        private volatile NetChannel             channel;
        private final    int                    port;

        private Endpoint(int limit) throws Exception {
            this.tls = secure ? new InteropTls() : null;
            try {
                if (jetty) {
                    this.server = new Server();
                    ServerSessionListener listener = new ServerSessionListener.Adapter() {
                        @Override
                        public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                            streams.put(stream.getId(), stream);
                            requests.add(new Request(stream.getId(), frame.getMetaData().getFields().get("x-state")));
                            return new Stream.Listener.Adapter();
                        }
                    };
                    RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener);
                    h2.setMaxConcurrentStreams(limit);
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
                    Http2Settings settings = new Http2Settings().maxConcurrentStreams(limit);
                    NetListen listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                        if (secure) {
                            ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                        }
                        ctx.addLast("frame", new Http2FrameDuplex(true, settings));
                        ctx.addLast("message", new Http2ObjectDuplex(true, settings));
                        ctx.addLastDecoder("consumer", (context, src, dst) -> {
                            while (src.hasMore()) {
                                HttpObject object = (HttpObject) src.takeMessage();
                                try {
                                    this.channel = (NetChannel) context.getChannel();
                                    if (object instanceof LastHttpHeaders) {
                                        this.requests.add(new Request((int) object.streamId(), ((HttpHeaders) object).getString("x-state")));
                                    }
                                } finally {
                                    object.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }, SoConfig.TCP());
                    this.port = listener.getListenPort();
                }
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private void assertRequest(int id, String value) throws InterruptedException {
            Request request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, "missing request " + id);
            assertEquals(id, request.id);
            assertEquals(value, request.value);
        }

        private void reset(int id) {
            if (jetty) {
                this.streams.get(id).reset(new ResetFrame(id, 8), Callback.NOOP);
            } else {
                this.channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(id, Http2ErrorCode.CANCEL));
            }
        }

        private Peer connect() throws Exception {
            Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", this.port), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket ssl) {
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals("h2", ssl.getApplicationProtocol());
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

    /** Independent wire framing and a connection-scoped Jetty HPACK encoder. */
    private static final class Peer implements AutoCloseable {
        private final Socket       socket;
        private final HpackEncoder encoder    = new HpackEncoder();
        private       long         ping;
        private       long         maxStreams = Long.MAX_VALUE;

        private Peer(Socket socket) throws IOException {
            this.socket = socket;
            socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            write(4, 0, 0, new byte[0]);
        }

        private byte[] block(String value) throws Exception {
            HttpFields fields = new HttpFields();
            if (value != null) {
                fields.add("x-state", value);
            }
            MetaData.Request request = new MetaData.Request("POST", new HttpURI((this.socket instanceof SSLSocket ? "https" : "http") + "://localhost/state"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            ByteBuffer encoded = ByteBuffer.allocate(4096);
            this.encoder.encode(encoded, request);
            return Arrays.copyOf(encoded.array(), encoded.position());
        }

        private void headers(int stream, boolean end, byte[] block) throws IOException {
            int split = block.length / 2;
            write(1, end ? 1 : 0, stream, Arrays.copyOf(block, split));
            write(9, 4, stream, Arrays.copyOfRange(block, split, block.length));
        }

        private List<Frame> barrier() throws Exception {
            byte[] token = ByteBuffer.allocate(8).putLong(++this.ping).array();
            write(6, 0, 0, token);
            List<Frame> frames = new ArrayList<>();
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == 6 && frame.flags == 1) {
                    assertArrayEquals(token, frame.payload);
                    return frames;
                }

                assertTrue(frame.type == 4 || frame.type == 8 || frame.type == 3, "unexpected frame " + frame.type);
                frames.add(frame);
            }
            throw new AssertionError("PING ACK did not arrive");
        }

        private void assertReset(int stream, int code) throws Exception {
            Frame frame = await(3);
            assertEquals(stream, frame.stream);
            assertEquals(code, ByteBuffer.wrap(frame.payload).getInt());
        }

        private Frame await(int type) throws Exception {
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == type) {
                    return frame;
                }

                assertTrue(frame.type == 4 || frame.type == 8 || (type == 7 && frame.type == 3), "unexpected frame " + frame.type);
            }
            throw new AssertionError("frame " + type + " did not arrive");
        }

        private void write(int type, int flags, int stream, byte[] payload) throws IOException {
            ByteBuffer frame = ByteBuffer.allocate(9 + payload.length);
            frame.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
            frame.put((byte) type).put((byte) flags).putInt(stream).put(payload);
            this.socket.getOutputStream().write(frame.array());
            this.socket.getOutputStream().flush();
        }

        private Frame read() throws IOException {
            byte[] header = this.socket.getInputStream().readNBytes(9);
            assertEquals(9, header.length, "incomplete frame header");
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= 16384);
            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (frame.type == 4 && frame.flags == 0) {
                ByteBuffer settings = ByteBuffer.wrap(payload);
                while (settings.hasRemaining()) {
                    int id = settings.getShort() & 0xffff;
                    long value = settings.getInt() & 0xffffffffL;
                    if (id == 1) {
                        this.encoder.setRemoteMaxDynamicTableSize((int) Math.min(4096, value));
                    } else if (id == 3) {
                        this.maxStreams = value;
                    }
                }
                write(4, 1, 0, new byte[0]);
            }
            return frame;
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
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

    private static final class Request {
        private final int id;
        private final String value;

        private Request(int id, String value) {
            this.id = id;
            this.value = value;
        }

        public int getId() {
            return this.id;
        }

        public String getValue() {
            return this.value;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Request other
                && this.id == other.id
                && java.util.Objects.equals(this.value, other.value);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.id);
            hash = 31 * hash + java.util.Objects.hashCode(this.value);
            return hash;
        }

        @Override
        public String toString() {
            return "Request[id=" + this.id + ", value=" + this.value + "]";
        }
    }
}
