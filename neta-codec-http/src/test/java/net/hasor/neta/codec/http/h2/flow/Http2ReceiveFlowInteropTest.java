/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.flow;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.codec.http.AbstractHttpTest;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.LastHttpContent;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2Settings;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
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
@MethodSource("peers")
public class Http2ReceiveFlowInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> peers() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean jetty;
    private final boolean secure;

    public Http2ReceiveFlowInteropTest(boolean jetty, boolean secure) {
        this.jetty = jetty;
        this.secure = secure;
    }

    @Test
    public void withheldApplicationConsumptionWithholdsStreamCredit() throws Exception {
        try (Endpoint endpoint = new Endpoint(4); Peer peer = endpoint.connect()) {
            peer.barrier();
            assertEquals(4, peer.initialWindow);

            peer.request(1);
            peer.write(0, 0, 1, new byte[] { 'a', 'b', 'c', 'd' });
            List<Frame> pending = peer.barrier();
            assertTrue(waitUntil(() -> endpoint.received.get() == 4, 2000));
            assertEquals(0, credit(pending, 1));
            endpoint.consume();
            assertEquals(4, peer.awaitCredit(1));
            peer.write(0, 0, 1, new byte[] { 'e', 'f', 'g', 'h' });
            peer.barrier();
            assertTrue(waitUntil(() -> endpoint.received.get() == 8, 2000));
        }
    }

    @Test
    public void paddingOnlyFrameReturnsCreditWithoutApplicationData() throws Exception {
        try (Endpoint endpoint = new Endpoint(4); Peer peer = endpoint.connect()) {
            peer.barrier();
            peer.request(1);
            peer.write(0, 8, 1, new byte[] { 3, 0, 0, 0 });

            assertEquals(4, peer.awaitCredit(1));
            assertEquals(0, endpoint.received.get());
            peer.write(0, 0, 1, new byte[] { 'a', 'b', 'c', 'd' });
            peer.barrier();
            assertTrue(waitUntil(() -> endpoint.received.get() == 4, 2000));
        }
    }

    @Test
    public void paddingCannotExceedTheAdvertisedStreamWindow() throws Exception {
        try (Endpoint endpoint = new Endpoint(4); Peer peer = endpoint.connect()) {
            peer.barrier();
            peer.request(1);
            peer.write(0, 8, 1, new byte[] { 1, 'a', 'b', 'c', 0 });
            // Jetty escalates stream flow errors to connection errors (RFC 9113, Section 5.4.1).
            Frame error = peer.awaitError(this.jetty ? 7 : 3);
            assertEquals(this.jetty ? 0 : 1, error.stream);
            assertEquals(3, ByteBuffer.wrap(error.payload).getInt(this.jetty ? 4 : 0));
            assertEquals(0, endpoint.received.get());
            if (!this.jetty) {
                peer.request(3);
                peer.write(0, 0, 3, new byte[4]);
                peer.barrier();
                assertTrue(waitUntil(() -> endpoint.received.get() == 4, 2000));
            }
        }
    }

    @Test
    public void connectionWindowLimitsTheSumOfUnconsumedStreams() throws Exception {
        try (Endpoint endpoint = new Endpoint(65535); Peer peer = endpoint.connect()) {
            peer.barrier();
            peer.request(1);
            peer.request(3);
            peer.write(0, 0, 1, new byte[16384]);
            peer.write(0, 0, 1, new byte[16384]);
            peer.write(0, 0, 3, new byte[16384]);
            peer.barrier();
            assertTrue(waitUntil(() -> endpoint.received.get() == 49152, 2000));
            peer.write(0, 0, 3, new byte[16384]);
            Frame error = peer.awaitError(7);
            assertEquals(3, ByteBuffer.wrap(error.payload).getInt(4));
            if (this.jetty) {
                // Jetty can deliver DATA fragments before the complete wire frame is available.
                assertTrue(endpoint.received.get() >= 49152 && endpoint.received.get() <= 65535);
            } else {
                assertEquals(49152, endpoint.received.get());
            }
        }
    }

    private static int credit(List<Frame> frames, int stream) {
        return frames.stream().filter(frame -> frame.type == 8 && frame.stream == stream).mapToInt(frame -> ByteBuffer.wrap(frame.payload).getInt() & 0x7fffffff).sum();
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedPaddingHasConnectionScopeEvenAtZeroWindow() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            for (int length : new int[] { 0, 1, 2, 255 }) {
                try (Endpoint endpoint = new Endpoint(0); Peer peer = endpoint.connect(protocol)) {
                    peer.barrier();
                    assertEquals(0, peer.initialWindow);

                    peer.request(1);
                    peer.barrier();
                    byte[] payload = new byte[length];
                    if (length > 0) {
                        payload[0] = (byte) length;
                    }
                    peer.write(0, 0xff, 1, payload);
                    Frame error = peer.awaitError(7);
                    // Jetty 9.4 uses generic PROTOCOL_ERROR for an absent length byte, FRAME_SIZE_ERROR for overflow.
                    int expected = this.jetty ? (length == 0 ? 1 : 6) : (length == 0 ? 6 : 1);
                    assertEquals(expected, ByteBuffer.wrap(error.payload).getInt(4));
                    assertEquals(-1, peer.socket.getInputStream().read());
                    assertEquals(0, endpoint.received.get());
                    assertEquals(0, endpoint.ends.get());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyEndWorksAtZeroWindowButPadLengthNeedsCredit() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            try (Endpoint endpoint = new Endpoint(0); Peer peer = endpoint.connect(protocol)) {
                peer.barrier();
                assertEquals(0, peer.initialWindow);

                peer.request(1);
                peer.write(0, 0xf7, 1, new byte[0]);
                peer.barrier();

                assertTrue(waitUntil(() -> endpoint.ends.get() == 1, 2000));
                assertEquals(0, endpoint.received.get());

                peer.request(3);
                peer.write(0, 0xff, 3, new byte[] { 0 });
                Frame error = peer.awaitError(this.jetty ? 7 : 3);
                assertEquals(this.jetty ? 0 : 3, error.stream);
                assertEquals(3, ByteBuffer.wrap(error.payload).getInt(this.jetty ? 4 : 0));
                if (this.jetty) {
                    assertEquals(-1, peer.socket.getInputStream().read());
                } else {
                    peer.request(5);
                    peer.write(0, 1, 5, new byte[0]);
                    peer.barrier();
                    assertTrue(waitUntil(() -> endpoint.ends.get() == 2, 2000));
                }
                assertEquals(0, endpoint.received.get());
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void validPaddingDoesNotReachTheApplicationOrSpendSiblingCredit() throws Exception {
        for (String protocol : this.secure ? new String[] { "TLSv1.2", "TLSv1.3" } : new String[] { null }) {
            for (int padding : new int[] { 0, 1, 255 }) {
                try (Endpoint endpoint = new Endpoint(padding + 2); Peer peer = endpoint.connect(protocol)) {
                    peer.barrier();
                    peer.request(1);
                    byte[] payload = new byte[padding + 2];
                    payload[0] = (byte) padding;
                    payload[1] = 'x';
                    peer.write(0, 0xfe, 1, payload);
                    List<Frame> before = peer.barrier();
                    assertTrue(waitUntil(() -> endpoint.received.get() == 1, 2000));
                    assertEquals(0, endpoint.ends.get());
                    assertTrue(credit(before, 1) <= padding + 1, "application byte cannot be credited before consumption");
                    assertEquals(0, credit(before, 3));
                    endpoint.consume();
                    peer.write(0, 0xf7, 1, new byte[0]);
                    peer.barrier();
                    assertTrue(waitUntil(() -> endpoint.ends.get() == 1, 2000));

                    peer.request(3);
                    peer.write(0, 0xff, 3, payload);
                    peer.barrier();
                    assertTrue(waitUntil(() -> endpoint.received.get() == 2 && endpoint.ends.get() == 2, 2000));
                    endpoint.consume();
                    peer.barrier();
                }
            }
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final Queue<Runnable> consumption = new ConcurrentLinkedQueue<>();
        private final AtomicInteger   received    = new AtomicInteger();
        private final AtomicInteger   ends        = new AtomicInteger();
        private final InteropTls      tls;
        private       NetManager      neta;
        private       Server          server;
        private final int             port;

        private Endpoint(int window) throws Exception {
            this.tls = secure ? new InteropTls() : null;
            try {
                if (jetty) {
                    this.server = new Server();
                    ServerSessionListener listener = new ServerSessionListener.Adapter() {
                        @Override
                        public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                            return new Stream.Listener.Adapter() {
                                @Override
                                public void onData(Stream stream, DataFrame frame, Callback callback) {
                                    int length = frame.getData().remaining();
                                    if (frame.isEndStream()) {
                                        ends.incrementAndGet();
                                    }
                                    if (length == 0) {
                                        callback.succeeded();
                                    } else {
                                        consumption.add(callback::succeeded);
                                        received.addAndGet(length);
                                    }
                                }
                            };
                        }
                    };
                    RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener);
                    h2.setInitialStreamRecvWindow(window);
                    h2.setInitialSessionRecvWindow(65535);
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
                    Http2Settings settings = new Http2Settings().initialWindowSize(window);
                    this.port = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                        if (secure) {
                            ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                        }

                        ctx.addLast("frame", new Http2FrameDuplex(true, settings));
                        ctx.addLast("message", new Http2ObjectDuplex(true, settings));
                        ctx.addLastDecoder("consumer", (context, src, dst) -> {
                            while (src.hasMore()) {
                                HttpObject object = (HttpObject) src.takeMessage();
                                if (object instanceof LastHttpContent && !object.isBad()) {
                                    this.ends.incrementAndGet();
                                }
                                if (object instanceof HttpContent && ((HttpContent) object).content().readableBytes() > 0) {
                                    int length = ((HttpContent) object).content().readableBytes();
                                    this.consumption.add(object::release);
                                    this.received.addAndGet(length);
                                } else {
                                    object.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }, SoConfig.TCP()).getListenPort();
                }
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private void consume() {
            Runnable action;
            while ((action = this.consumption.poll()) != null) {
                action.run();
            }
        }

        private Peer connect() throws Exception {
            return connect(null);
        }

        private Peer connect(String protocol) throws Exception {
            Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", this.port), 5000);
                socket.setSoTimeout(5000);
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
            consume();
            if (this.neta != null) {
                this.neta.shutdown();
            }
            if (this.server != null) {
                this.server.stop();
                this.server.join();
            }
        }
    }

    /** Independent wire framing and Jetty HPACK; never round-trip through Neta's frame codec. */
    private static final class Peer implements AutoCloseable {
        private final Socket       socket;
        private final HpackEncoder encoder       = new HpackEncoder();
        private       long         ping;
        private       int          initialWindow = 65535;

        private Peer(Socket socket) throws IOException {
            this.socket = socket;
            socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            write(4, 0, 0, new byte[0]);
        }

        private void request(int stream) throws Exception {
            String scheme = this.socket instanceof SSLSocket ? "https" : "http";
            MetaData.Request request = new MetaData.Request("POST", new HttpURI(scheme + "://localhost/hold"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
            ByteBuffer headers = ByteBuffer.allocate(4096);
            this.encoder.encode(headers, request);
            write(1, 4, stream, Arrays.copyOf(headers.array(), headers.position()));
        }

        private List<Frame> barrier() throws Exception {
            byte[] payload = ByteBuffer.allocate(8).putLong(++this.ping).array();
            write(6, 0, 0, payload);
            List<Frame> result = new ArrayList<>();
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == 6 && frame.flags == 1) {
                    assertArrayEquals(payload, frame.payload);
                    return result;
                }

                assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
                result.add(frame);
            }
            throw new AssertionError("PING ACK did not arrive");
        }

        private int awaitCredit(int stream) throws Exception {
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == 8 && frame.stream == stream) {
                    return ByteBuffer.wrap(frame.payload).getInt() & 0x7fffffff;
                }

                assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type);
            }
            throw new AssertionError("receive credit did not arrive");
        }

        private Frame awaitError(int type) throws Exception {
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == type) {
                    return frame;
                }

                assertTrue(frame.type == 4 || frame.type == 8 || (type == 7 && frame.type == 3), "unexpected frame " + frame.type);
            }
            throw new AssertionError("protocol error did not arrive");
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
                    } else if (id == 4) {
                        this.initialWindow = Math.toIntExact(value);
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
}
