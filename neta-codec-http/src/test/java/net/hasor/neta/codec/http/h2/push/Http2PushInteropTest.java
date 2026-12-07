/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.push;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2PushPromiseEvent;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.PushPromiseFrame;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.FutureCallback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2PushInteropTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean secure;

    public Http2PushInteropTest(boolean secure) {
        this.secure = secure;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaAndJettyFinishPushesAfterTheParentResponse() throws Exception {
        for (boolean jetty : new boolean[] { false, true }) {
            try (Endpoint endpoint = new Endpoint(jetty); Peer peer = endpoint.connect(10)) {
                endpoint.assertRequest();
                peer.barrier();
                endpoint.push(2, "GET", false);
                peer.assertPromise(2, "GET", false);
                endpoint.push(4, "HEAD", false);
                peer.assertPromise(4, "HEAD", false);
                endpoint.respond(1, false);
                peer.assertResponse(1, false);
                endpoint.respond(4, true);
                peer.assertResponse(4, true);
                endpoint.respond(2, false);
                peer.assertResponse(2, false);
                peer.barrier();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaAndJettyKeepSiblingPushAfterPeerReset() throws Exception {
        for (boolean jetty : new boolean[] { false, true }) {
            try (Endpoint endpoint = new Endpoint(jetty); Peer peer = endpoint.connect(10)) {
                endpoint.assertRequest();
                peer.barrier();
                endpoint.push(2, "GET", false);
                peer.assertPromise(2, "GET", false);
                endpoint.push(4, "GET", false);
                peer.assertPromise(4, "GET", false);
                peer.write(3, 0, 2, ByteBuffer.allocate(4).putInt(8).array());
                peer.barrier();
                endpoint.respond(4, false);
                peer.assertResponse(4, false);
                endpoint.respond(1, false);
                peer.assertResponse(1, false);
                peer.barrier();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void independentPeerReleasesNetaQueuedPushResponsesWithSettings() throws Exception {
        try (Endpoint endpoint = new Endpoint(false); Peer peer = endpoint.connect(0)) {
            endpoint.assertRequest();
            peer.barrier();
            endpoint.push(2, "GET", false);
            peer.assertPromise(2, "GET", false);
            endpoint.push(4, "GET", false);
            peer.assertPromise(4, "GET", false);
            endpoint.respond(2, false);
            endpoint.respond(4, false);
            peer.barrier();
            peer.write(4, 0, 0, ByteBuffer.allocate(6).putShort((short) 3).putInt(1).array());

            peer.assertResponse(2, false);
            peer.assertResponse(4, false);
            peer.barrier();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyDecompressesNetaFragmentedPromiseAndFollowingResponse() throws Exception {
        try (Endpoint endpoint = new Endpoint(false); Peer peer = endpoint.connect(10)) {
            endpoint.assertRequest();
            endpoint.push(2, "GET", true);
            peer.assertPromise(2, "GET", true);
            endpoint.respond(2, false);
            peer.assertResponse(2, false);
            endpoint.respond(1, false);
            peer.assertResponse(1, false);
            peer.barrier();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerGoawayKeepsAcceptedPushAndParentButRefusesLaterPushes() throws Exception {
        try (Endpoint endpoint = new Endpoint(false); Peer peer = endpoint.connect(10)) {
            endpoint.assertRequest();
            endpoint.push(2, "GET", false);
            peer.assertPromise(2, "GET", false);
            endpoint.push(4, "GET", false);
            peer.assertPromise(4, "GET", false);
            peer.write(7, 0, 0, ByteBuffer.allocate(8).putInt(2).putInt(0).array());
            peer.barrier();
            endpoint.respond(4, false);
            endpoint.push(6, "GET", false);
            peer.barrier();
            endpoint.respond(2, false);
            peer.assertResponse(2, false);
            endpoint.respond(1, false);
            peer.assertResponse(1, false);
            peer.barrier();
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final    boolean                jetty;
        private final    InteropTls             tls;
        private final    BlockingQueue<Integer> requests = new LinkedBlockingQueue<>();
        private final    Map<Integer, Stream>   streams  = new ConcurrentHashMap<>();
        private          NetManager             neta;
        private          Server                 server;
        private volatile NetChannel             channel;
        private final    int                    port;

        private Endpoint(boolean jetty) throws Exception {
            this.jetty = jetty;
            this.tls = secure ? new InteropTls() : null;

            try {
                if (jetty) {
                    this.server = new Server();
                    RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
                        @Override
                        public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                            streams.put(stream.getId(), stream);
                            requests.add(stream.getId());
                            return new Stream.Listener.Adapter();
                        }
                    });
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
                    NetListen listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                        if (secure) {
                            ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                        }
                        ctx.addLast("h2-route", ProtoHelper.typedRoutingAsDefault("h2", branch -> {
                            branch.addLast("frame", new Http2FrameDuplex(true));
                            branch.addLast("message", new Http2ObjectDuplex(true));
                        }).build());
                        ctx.addLastDecoder("consumer", (context, src, dst) -> {
                            while (src.hasMore()) {
                                HttpObject message = (HttpObject) src.takeMessage();
                                try {
                                    this.channel = (NetChannel) context.getChannel();
                                    if (message instanceof LastHttpContent) {
                                        this.requests.add((int) message.streamId());
                                    }
                                } finally {
                                    message.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }, SoConfig.TCP());
                    this.port = listener.getListenPort();
                }
            } catch (Exception | AssertionError e) {
                close();
                throw e;
            }
        }

        private void assertRequest() throws Exception {
            assertEquals(Integer.valueOf(1), this.requests.poll(5, TimeUnit.SECONDS));
        }

        private void push(int id, String method, boolean large) throws Exception {
            String authority = originAuthority(secure, this.port);
            if (this.jetty) {
                HttpFields fields = new HttpFields();
                fields.add("x-push", "dictionary-entry");
                if (large) {
                    fields.add("x-large", "v".repeat(40000));
                }
                MetaData.Request request = new MetaData.Request(method, new HttpURI((secure ? "https" : "http") + "://" + authority + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                FuturePromise<Stream> promise = new FuturePromise<>();
                this.streams.get(1).push(new PushPromiseFrame(1, request), promise, new Stream.Listener.Adapter());
                Stream pushed = promise.get(5, TimeUnit.SECONDS);
                assertEquals(id, pushed.getId());
                this.streams.put(id, pushed);
            } else {
                HttpHeaders fields = new DefaultHttpHeaders();
                try {
                    fields.addHeader(":method", method);
                    fields.addHeader(":scheme", secure ? "https" : "http");
                    fields.addHeader(":authority", authority);
                    fields.addHeader(":path", "/pushed");
                    fields.addHeader("x-push", "dictionary-entry");
                    if (large) {
                        fields.addHeader("x-large", "v".repeat(40000));
                    }
                    this.channel.fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
                } finally {
                    fields.release();
                }
            }
        }

        private void respond(int id, boolean head) throws Exception {
            if (this.jetty) {
                HttpFields fields = new HttpFields();
                fields.add("content-length", head ? "99" : "0");
                fields.add("x-push", "dictionary-entry");
                MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                FutureCallback callback = new FutureCallback();
                this.streams.get(id).headers(new HeadersFrame(id, response, null, true), callback);
                callback.get(5, TimeUnit.SECONDS);
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY);
                response.streamId(id);
                response.addHeader("content-length", head ? "99" : "0");
                response.addHeader("x-push", "dictionary-entry");
                this.channel.sendData(response);
            }
        }

        private Peer connect(int limit) throws Exception {
            Socket socket = secure ? this.tls.clientContext.getSocketFactory().createSocket() : new Socket();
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
                return new Peer(socket, limit);
            } catch (Throwable e) {
                socket.close();
                throw e;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                if (this.neta != null) {
                    this.neta.shutdown();
                }
            } finally {
                if (this.server != null) {
                    this.server.stop();
                    this.server.join();
                }
            }
        }
    }

    private static String originAuthority(boolean secure, int port) {
        return (secure ? "localhost:" : "127.0.0.1:") + port;
    }

    /** Wire framing is independent of Neta; all field blocks use Jetty's connection-scoped HPACK. */
    private static final class Peer implements AutoCloseable {
        private final Socket       socket;
        private final HpackDecoder decoder = new HpackDecoder(131072);
        private       long         ping;

        private Peer(Socket socket, int limit) throws Exception {
            this.socket = socket;
            socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            write(4, 0, 0, ByteBuffer.allocate(12).putShort((short) 3).putInt(limit).putShort((short) 6).putInt(131072).array());
            barrier();
            this.sendRequest(1, "/");
        }

        private void sendRequest(int streamId, String path) throws Exception {
            HpackEncoder encoder = new HpackEncoder();
            boolean secure = socket instanceof SSLSocket;
            String origin = (secure ? "https" : "http") + "://" + originAuthority(secure, socket.getPort());
            MetaData.Request request = new MetaData.Request("GET", new HttpURI(origin + path), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
            ByteBuffer bytes = ByteBuffer.allocate(1024);
            encoder.encode(bytes, request);
            write(1, 5, streamId, Arrays.copyOf(bytes.array(), bytes.position()));
        }

        private void assertPromise(int id, String method, boolean large) throws Exception {
            Frame frame = await(5);
            assertEquals(1, frame.stream);
            assertEquals(id, ByteBuffer.wrap(frame.payload).getInt() & 0x7fffffff);
            if (large) {
                assertEquals(0, frame.flags & 4);
            }
            MetaData.Request request = (MetaData.Request) block(frame, 4);
            assertEquals(method, request.getMethod());
            assertEquals(originAuthority(this.socket instanceof SSLSocket, this.socket.getPort()), request.getURI().getAuthority());
            assertEquals("/pushed", request.getURI().getPath());
            assertEquals("dictionary-entry", request.getFields().get("x-push"));
            assertEquals(large ? "v".repeat(40000) : null, request.getFields().get("x-large"));
        }

        private void assertResponse(int id, boolean head) throws Exception {
            Frame frame = await(1);
            assertEquals(id, frame.stream);
            assertEquals(1, frame.flags & 1);
            MetaData.Response response = (MetaData.Response) block(frame, 0);
            assertEquals(200, response.getStatus());
            assertEquals(head ? "99" : "0", response.getFields().get("content-length"));
            assertEquals("dictionary-entry", response.getFields().get("x-push"));
        }

        private MetaData block(Frame first, int prefix) throws Exception {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            bytes.write(first.payload, prefix, first.payload.length - prefix);
            Frame frame = first;
            while ((frame.flags & 4) == 0) {
                frame = read();
                assertEquals(9, frame.type);
                assertEquals(first.stream, frame.stream);
                bytes.write(frame.payload);
            }

            return this.decoder.decode(ByteBuffer.wrap(bytes.toByteArray()));
        }

        private void barrier() throws Exception {
            byte[] token = ByteBuffer.allocate(8).putLong(++this.ping).array();
            write(6, 0, 0, token);
            Frame pong = await(6);
            assertEquals(1, pong.flags);
            assertArrayEquals(token, pong.payload);
        }

        private Frame await(int type) throws Exception {
            for (int i = 0; i < 128; i++) {
                Frame frame = read();
                if (frame.type == type) {
                    return frame;
                }

                assertTrue(frame.type == 4 || frame.type == 8, "unexpected frame " + frame.type + " on stream " + frame.stream);
            }
            throw new AssertionError("missing frame " + type);
        }

        private void write(int type, int flags, int stream, byte[] payload) throws IOException {
            ByteBuffer bytes = ByteBuffer.allocate(9 + payload.length);
            bytes.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
            bytes.put((byte) type).put((byte) flags).putInt(stream).put(payload);
            this.socket.getOutputStream().write(bytes.array());
            this.socket.getOutputStream().flush();
        }

        private Frame read() throws Exception {
            byte[] header = this.socket.getInputStream().readNBytes(9);
            assertEquals(9, header.length);
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= 16384);
            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (frame.type == 4 && frame.flags == 0) {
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
