/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.message;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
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
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2Frame;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "TLS={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("transports")
public class Http2MessageSemanticsInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean secure;

    public Http2MessageSemanticsInteropTest(boolean secure) {
        this.secure = secure;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedMalformedFallbackHostDoesNotReachApplication() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (boolean authority : new boolean[] { false, true }) {
                for (String host : new String[] { "bad host", "[::1", "%GG", "example.test:abc", "user@host" }) {
                    peer.headers(stream, true, peer.targetRequest("/", host, authority));
                    peer.reset(stream);
                    peer.headers(stream + 2, true, peer.request(-1));
                    assertEquals("", peer.response(stream + 2));
                    stream += 4;
                }
            }

            assertEquals(10, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedMalformedPathsResetTheirStreamsAndPreserveDictionary() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            String[] paths = { "/%GG", "/%", "/a\\b", "/[x]", "/\u00e9", "/?x=[y]", "/a|b" };
            int stream = 1;

            for (String path : paths) {
                peer.headers(stream, true, peer.targetRequest(path, "localhost", true));
                peer.reset(stream);
                peer.headers(stream + 2, true, peer.request(-1));
                assertEquals("", peer.response(stream + 2));
                stream += 4;
            }

            assertEquals(paths.length, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedValidFallbackAndEncodedPathsRemainUsable() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            String[] paths = { "/a%2Fb?x=%20", "/?", "//ordinary/path", "/%5Bx%5D", "/%C3%A9" };
            int stream = 1;

            for (String path : paths) {
                peer.headers(stream, true, peer.targetRequest(path, "[v1.a:b]:", false));
                assertEquals("", peer.response(stream));
                stream += 2;
            }

            assertEquals(paths.length, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedNonHttpTargetWithoutAuthorityRemainsUsable() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            HttpFields fields = new HttpFields();
            fields.add(":method", "GET");
            fields.add(":scheme", "web+demo");
            fields.add(":path", "/opaque?query");
            fields.add("x-check-no-authority", "yes");
            fields.add("x-repeat", "jetty-dynamic-dictionary");

            peer.headers(1, true, peer.explicitFields(fields));
            assertEquals("", peer.response(1));
            peer.headers(3, true, peer.request(-1));
            assertEquals("", peer.response(3));
            assertEquals(2, servers.netaRequests.get());
            assertEquals(1, servers.netaConnections.size());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedInvalidAuthoritiesResetOnlyTheirStream() throws Exception {
        rejectedAuthorities("GET", new String[] { "bad host", "[::1", "example.test:abc", "example.test/path", "%GG", "[v.a]", "[::ffff:192.168.001.1]", "example?x", "user@host", "", ":80" });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedConnectRequiresAnExplicitValidPort() throws Exception {
        rejectedAuthorities("CONNECT", new String[] { "example.test", "example.test:", "[::1]", "example.test:0", "example.test:65536", "example.test:999999999999999999999", ":443", "user@host:443" });
    }

    private void rejectedAuthorities(String method, String[] authorities) throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (String authority : authorities) {
                peer.headers(stream, true, peer.authorityRequest(method, authority));
                peer.reset(stream);
                peer.headers(stream + 2, true, peer.request(-1));
                assertEquals("", peer.response(stream + 2));
                stream += 4;
            }

            assertEquals(authorities.length, servers.netaRequests.get());
            assertEquals(1, servers.netaConnections.size());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedUriAuthoritiesRemainDistinctFromConnectPorts() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            String[] authorities = { "example.test", "example.test:", "example.test:0", "example.test:65536", "%65xample.test", "[::1]", "[vF.a:b]", "_service.test" };
            int stream = 1;

            for (String authority : authorities) {
                peer.headers(stream, true, peer.authorityRequest("GET", authority));
                assertEquals("", peer.response(stream), authority);
                stream += 2;
            }

            assertEquals(authorities.length, servers.netaRequests.get());
            assertEquals(1, servers.netaConnections.size());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyEncodedClassicConnectPreservesValidAuthorityBeforeApplicationRejection() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (String authority : new String[] { "example.test:1", "example.test:65535", "[::1]:443", "[v1.a:b]:443" }) {
                peer.headers(stream, true, peer.authorityRequest("CONNECT", authority));
                assertEquals("", peer.readResponse(stream, 403), authority);
                assertEquals(authority, servers.connectTargets.poll(3, TimeUnit.SECONDS));

                peer.headers(stream + 2, true, peer.request(-1));
                assertEquals("", peer.response(stream + 2));
                stream += 4;
            }

            assertEquals(8, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void netaRejectsMalformedFieldsAndKeepsJettyCompressionContextUsable() throws Exception {
        String[][] invalid = { { "connection", "close" }, { "upgrade", "websocket" }, { "transfer-encoding", "chunked" }, { ":unknown", "value" }, { ":method", "GET" }, { "te", "gzip" }, { "content-length", "1" } };
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (String[] field : invalid) {
                byte[] block = peer.request(-1);
                peer.headers(stream, true, concat(block, literal(field[0], field[1])));
                peer.reset(stream);
                peer.headers(stream + 2, true, peer.request(-1));
                assertEquals("", peer.response(stream + 2));
                stream += 4;
            }
            assertEquals(invalid.length, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void invalidInitialFieldSyntaxReceives400BeforeResetOnTheSameConnection() throws Exception {
        String[][] invalid = { { "X-invalid", "value" }, { "", "value" }, { "x-invalid", "a\r\nb" } };
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (boolean requestEnded : new boolean[] { false, true }) {
                for (String[] field : invalid) {
                    byte[] badField = literal(field[0], field[1]);
                    byte[] request = peer.request(-1);
                    // Keep the first HPACK table update at the start of the field block.
                    peer.headers(stream, requestEnded, stream == 1 ? concat(request, badField) : concat(badField, request));
                    peer.badRequest(stream, requestEnded);
                    peer.reset(stream);

                    peer.headers(stream + 2, true, peer.request(-1));
                    assertEquals("", peer.response(stream + 2));
                    stream += 4;
                }
            }
            assertEquals(invalid.length * 2, servers.netaRequests.get());
            assertEquals(1, servers.netaConnections.size());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void bothServersRejectDuplicatePseudoHeaderAndNetaKeepsConnectionUsable() throws Exception {
        try (Servers servers = new Servers(this.secure)) {
            for (int port : new int[] { servers.netaPort, servers.jettyConnector.getLocalPort() }) {
                try (Peer peer = new Peer(port, servers.tls)) {
                    peer.headers(1, true, peer.request(-1));
                    assertEquals("", peer.response(1));

                    peer.headers(3, true, concat(literal(":method", "GET"), peer.request(-1)));
                    peer.reset(3);
                    if (port == servers.netaPort) {
                        peer.headers(5, true, peer.request(-1));
                        assertEquals("", peer.response(5));
                    }
                }
            }
            assertEquals(2, servers.netaRequests.get());
            assertEquals(1, servers.jettyRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void contentLengthMismatchResetsStreamAndNextJettyRequestSucceeds() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            int stream = 1;
            for (int length : new int[] { 2, 4 }) {
                peer.headers(stream, false, peer.request(3));
                peer.write(0, 1, stream, new byte[length]);
                peer.reset(stream);
                peer.headers(stream + 2, false, peer.request(3));
                // Padding is flow-controlled, but not counted in Content-Length.
                peer.write(0, 9, stream + 2, new byte[] { 2, 'a', 'b', 'c', 0, 0 });
                assertEquals("abc", peer.response(stream + 2));
                stream += 4;
            }

            assertEquals(2, servers.netaRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void netaClientReadsJettyInformationalAndFinalResponsesOnOneConnection() throws Exception {
        assertNetaClient(false, 200, 200, 200);
    }

    @Test
    public void netaClientCombinesStagedHeadersAfterLocallyRejectingAnInvalidRequest() throws Exception {
        assertNetaClient(true, 200, 200, 200);
    }

    @Test
    public void netaClientClassifiesExtensionStatusesAndPreservesTheirCodes() throws Exception {
        assertNetaClient(false, 299, 399, 499, 599, 699, 200);
    }

    private void assertNetaClient(boolean staged, int... finalCodes) throws Exception {
        BlockingQueue<FullHttpResponse> received = new LinkedBlockingQueue<>();
        BlockingQueue<Long> rejected = new LinkedBlockingQueue<>();
        Queue<String> trace = new ConcurrentLinkedQueue<>();

        try (Servers servers = new Servers(this.secure)) {
            NetChannel channel = servers.neta.connectSync(new InetSocketAddress("127.0.0.1", servers.jettyConnector.getLocalPort()), context -> {
                if (this.secure) {
                    context.addLast("ssl", new SslDuplex(servers.tls.netaConfig(false, "h2")));
                }
                context.addLast("frames", new Http2FrameDuplex(false));
                context.addLastDecoder("wire-observer", new ProtoHandler<Http2Frame, Http2Frame>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Http2Frame> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            Http2Frame frame = src.takeMessage();
                            trace.add(frame.toString());
                            dst.offerMessage(frame);
                        }
                        return ProtoStatus.Next;
                    }
                });
                context.addLast("messages", new Http2ObjectDuplex(false));
                context.addLast("aggregate", new HttpClientDuplexAggregator());
                context.addLastDecoder("capture", new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public boolean onEvent(ProtoContext ctx, SoEvent event) {
                        if (event.getData() instanceof Http2ResetEvent) {
                            rejected.add(((Http2ResetEvent) event.getData()).streamId());
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            received.add(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, SoConfig.TCP());
            if (staged) {
                DefaultFullHttpRequest bad = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/invalid", ByteBuf.wrap(new byte[] { 1 }));
                bad.scheme("https");
                bad.addHeader("content-length", "2");
                channel.sendData(bad).get(3, TimeUnit.SECONDS);
                assertEquals(Long.valueOf(1), rejected.poll(3, TimeUnit.SECONDS));
            }
            for (int i = 0; i < finalCodes.length; i++) {
                String body = "jetty-" + i;
                int finalCode = finalCodes[i];
                if (staged) {
                    channel.sendData(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/information").scheme("https")).get(3, TimeUnit.SECONDS);
                    DefaultHttpHeaders first = new DefaultHttpHeaders();
                    first.addHeader("host", "localhost");
                    first.addHeader("x-information", "yes");
                    channel.sendData(first).get(3, TimeUnit.SECONDS);
                    DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
                    last.addHeader("content-length", body.length() + ", " + body.length());
                    channel.sendData(last).get(3, TimeUnit.SECONDS);
                    channel.sendData(new DefaultHttpContent(ByteBuf.wrap(body.substring(0, 2).getBytes(StandardCharsets.UTF_8)))).get(3, TimeUnit.SECONDS);
                    channel.sendData(new DefaultLastHttpContent(ByteBuf.wrap(body.substring(2).getBytes(StandardCharsets.UTF_8)))).get(3, TimeUnit.SECONDS);
                } else {
                    DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/information", ByteBuf.wrap(body.getBytes(StandardCharsets.UTF_8)));
                    request.scheme("https");
                    request.addHeader("host", "localhost");
                    request.addHeader("content-length", Integer.toString(body.length()));
                    request.addHeader("x-information", "yes");
                    request.addHeader("x-final-status", Integer.toString(finalCode));
                    channel.sendData(request).get(3, TimeUnit.SECONDS);
                }
                for (int status : new int[] { 102, finalCode }) {
                    FullHttpResponse response = received.poll(3, TimeUnit.SECONDS);
                    assertNotNull(response, "missing Jetty response " + status + "; wire=" + trace);
                    try {
                        assertFalse(response.isBad(), response.badReason());
                        assertEquals(status, response.status().code());
                        assertEquals(status == 699 ? 5 : status / 100, response.status().codeClass());
                        assertEquals(status == 102 ? "" : body, utf8(response.content()));
                        assertEquals((staged ? 3 : 1) + i * 2L, response.streamId());
                    } finally {
                        response.release();
                    }
                }
            }

            assertEquals(finalCodes.length, servers.jettyRequests.get());
            assertEquals(1, servers.jettyRemotePorts.size());
            assertTrue(received.isEmpty());
            assertTrue(rejected.isEmpty());
            assertFalse(channel.isClose());
        } finally {
            free(received);
        }
    }

    @Test
    public void okHttpReadsNetaInformationalResponsesThenFullAndStagedBodies() throws Exception {
        okHttpReadsResponses(false);
    }

    @Test
    public void okHttpDoesNotReceiveReasonMetadataAsHttp2Fields() throws Exception {
        okHttpReadsResponses(true);
    }

    private void okHttpReadsResponses(boolean mutateReason) throws Exception {
        try (Servers servers = new Servers(this.secure)) {
            OkHttpClient.Builder builder = new OkHttpClient.Builder().connectTimeout(3, TimeUnit.SECONDS).readTimeout(3, TimeUnit.SECONDS);
            if (this.secure) {
                builder.sslSocketFactory(servers.tls.clientContext.getSocketFactory(), servers.tls.trustManager).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
            }
            OkHttpClient client = builder.build();
            try {
                for (String mode : new String[] { "full", "staged", "full" }) {
                    String body = "body-" + mode;
                    Request request = new Request.Builder().url((this.secure ? "https" : "http") + "://127.0.0.1:" + servers.netaPort + (mutateReason ? "/model-reason" : "/information")).header("x-repeat", "jetty-dynamic-dictionary").header("x-output", mode).post(RequestBody.create(body, MediaType.get("text/plain"))).build();

                    try (Response response = client.newCall(request).execute()) {
                        assertEquals(200, response.code(), servers.errors.toString());
                        assertEquals(this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                        assertEquals(this.secure, response.handshake() != null);
                        assertEquals("", response.message());
                        assertNull(response.header("X-Injected"));
                        assertEquals("initial", response.header("x-before"));
                        assertEquals(body, response.body().string());
                        assertEquals("complete", response.trailers().get("x-end"));
                    }
                }
                assertEquals(3, servers.netaRequests.get());
                assertEquals(1, servers.netaConnections.size());
                assertTrue(servers.errors.isEmpty(), servers.errors.toString());
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    @Test
    public void jettyCompressionPeerReadsMultipleNetaInformationalResponsesBeforeFinal() throws Exception {
        try (Servers servers = new Servers(this.secure); Peer peer = new Peer(servers.netaPort, servers.tls)) {
            for (int stream : new int[] { 1, 3, 5 }) {
                peer.headers(stream, true, peer.request(-1, "early"));
                assertEquals("", peer.response(stream, 100, 103));
            }
            assertEquals(3, servers.netaRequests.get());
            assertEquals(1, servers.netaConnections.size());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    private static byte[] literal(String name, String value) {
        byte[] n = name.getBytes(StandardCharsets.ISO_8859_1);
        byte[] v = value.getBytes(StandardCharsets.ISO_8859_1);
        assertTrue(n.length < 127 && v.length < 127);
        ByteBuffer output = ByteBuffer.allocate(3 + n.length + v.length);
        return output.put((byte) 0).put((byte) n.length).put(n).put((byte) v.length).put(v).array();
    }

    private static final class Peer implements AutoCloseable {
        private final Socket       socket;
        private final HpackEncoder encoder = new HpackEncoder();
        private final HpackDecoder decoder = new HpackDecoder(8192);
        private final boolean      secure;

        private Peer(int port, InteropTls tls) throws Exception {
            this.secure = tls != null;
            this.socket = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket();

            try {
                this.socket.connect(new InetSocketAddress("127.0.0.1", port), 3000);
                this.socket.setSoTimeout(3000);
                if (this.socket instanceof SSLSocket ssl) {
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals("h2", ssl.getApplicationProtocol());
                }
                this.socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                write(4, 0, 0, new byte[0]);
            } catch (Throwable e) {
                this.socket.close();
                throw e;
            }
        }

        private byte[] request(int length) throws Exception {
            return request(length, null);
        }

        private byte[] authorityRequest(String method, String authority) throws Exception {
            HttpFields fields = new HttpFields();
            fields.add(":method", method);
            fields.add(":authority", authority);
            if (!StringUtils.equals(method, "CONNECT")) {
                fields.add(":scheme", this.secure ? "https" : "http");
                fields.add(":path", "/echo");
            }
            fields.add("x-repeat", "jetty-dynamic-dictionary");
            return explicitFields(fields);
        }

        private byte[] targetRequest(String path, String host, boolean authority) throws Exception {
            HttpFields fields = new HttpFields();
            fields.add(":method", "GET");
            fields.add(":scheme", this.secure ? "https" : "http");
            fields.add(":path", path);
            if (authority) {
                fields.add(":authority", "localhost");
            }
            fields.add("host", host);
            fields.add("x-repeat", "jetty-dynamic-dictionary");
            return explicitFields(fields);
        }

        private byte[] explicitFields(HttpFields fields) throws Exception {
            ByteBuffer output = ByteBuffer.allocate(4096);
            // Explicit wire fields bypass Jetty's high-level request mapping, not HPACK encoding.
            this.encoder.setValidateEncoding(false);
            try {
                this.encoder.encode(output, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields));
            } finally {
                this.encoder.setValidateEncoding(true);
            }
            return Arrays.copyOf(output.array(), output.position());
        }

        private byte[] request(int length, String mode) throws Exception {
            HttpFields fields = new HttpFields();
            fields.add("x-repeat", "jetty-dynamic-dictionary");
            if (mode != null) {
                fields.add("x-output", mode);
            }
            if (length >= 0) {
                fields.add("content-length", Integer.toString(length));
            }
            MetaData.Request request = new MetaData.Request(length < 0 ? "GET" : "POST", new HttpURI((this.secure ? "https" : "http") + "://localhost/echo"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            ByteBuffer output = ByteBuffer.allocate(4096);
            this.encoder.encode(output, request);
            return Arrays.copyOf(output.array(), output.position());
        }

        private void headers(int stream, boolean end, byte[] payload) throws IOException {
            int split = Math.max(1, payload.length / 2);
            write(1, end ? 1 : 0, stream, Arrays.copyOfRange(payload, 0, split));
            write(9, 4, stream, Arrays.copyOfRange(payload, split, payload.length));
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
            assertEquals(9, header.length, "connection closed before response");
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= 16384);
            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (frame.type == 4 && (frame.flags & 1) == 0) {
                write(4, 1, 0, new byte[0]);
            }
            return frame;
        }

        private void badRequest(int stream, boolean requestEnded) throws Exception {
            Frame frame = readMessageFrame();
            assertEquals(1, frame.type, "400 headers must precede the reset");
            assertEquals(stream, frame.stream);
            assertEquals(4 | (requestEnded ? 0 : 1), frame.flags);
            MetaData decoded = this.decoder.decode(ByteBuffer.wrap(frame.payload));
            assertEquals(400, assertInstanceOf(MetaData.Response.class, decoded).getStatus());
        }

        private void reset(int stream) throws IOException {
            Frame frame = readMessageFrame();
            assertEquals(3, frame.type, "expected a stream reset");
            assertEquals(stream, frame.stream);
            assertEquals(4, frame.payload.length);
            assertEquals(1, ByteBuffer.wrap(frame.payload).getInt());
        }

        private Frame readMessageFrame() throws IOException {
            for (int i = 0; i < 32; i++) {
                Frame frame = read();
                if (frame.type != 4 && frame.type != 8) {
                    return frame;
                }
            }
            throw new AssertionError("expected a message frame");
        }

        private String response(int stream, int... informational) throws Exception {
            return readResponse(stream, 200, informational);
        }

        private String readResponse(int stream, int expectedStatus, int... informational) throws Exception {
            ByteArrayOutputStream headers = new ByteArrayOutputStream();
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            boolean status = false;
            int information = 0;

            for (int i = 0; i < 64; i++) {
                Frame frame = read();
                if (frame.type == 4 || frame.type == 8) {
                    continue;
                }

                assertEquals(stream, frame.stream);
                if (frame.type == 1 || frame.type == 9) {
                    headers.write(frame.payload);
                    if ((frame.flags & 4) != 0) {
                        MetaData decoded = this.decoder.decode(ByteBuffer.wrap(headers.toByteArray()));
                        headers.reset();
                        if (decoded instanceof MetaData.Response) {
                            int code = ((MetaData.Response) decoded).getStatus();
                            if (code < 200) {
                                assertFalse(status);
                                assertTrue(information < informational.length);
                                assertEquals(informational[information++], code);
                                assertEquals(0, frame.flags & 1);
                            } else {
                                assertFalse(status);
                                assertEquals(expectedStatus, code);
                                status = true;
                            }
                        } else {
                            assertTrue(status);
                            assertEquals("complete", decoded.getFields().get("x-end"));
                        }
                    }
                } else {
                    assertEquals(0, frame.type);
                    body.write(frame.payload);
                }
                if ((frame.type == 0 || frame.type == 1) && (frame.flags & 1) != 0) {
                    assertTrue(status);
                    assertEquals(informational.length, information);
                    return body.toString(StandardCharsets.UTF_8);
                }
            }
            throw new AssertionError("response did not end");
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

    private static final class Servers implements AutoCloseable {
        final NetManager            neta             = new NetManager();
        final Server                jetty            = new Server();
        final AtomicInteger         netaRequests     = new AtomicInteger();
        final BlockingQueue<String> connectTargets   = new LinkedBlockingQueue<>();
        final AtomicInteger         jettyRequests    = new AtomicInteger();
        final Set<Integer>          jettyRemotePorts = ConcurrentHashMap.newKeySet();
        final Set<Long>             netaConnections  = ConcurrentHashMap.newKeySet();
        final Queue<Throwable>      errors           = new ConcurrentLinkedQueue<>();
        final InteropTls            tls;
        final ServerConnector       jettyConnector;
        final int                   netaPort;

        private Servers(boolean secure) throws Exception {
            this.tls = secure ? new InteropTls() : null;
            HTTP2ServerConnectionFactory h2 = secure ? new HTTP2ServerConnectionFactory(new HttpConfiguration()) : new HTTP2CServerConnectionFactory(new HttpConfiguration());
            if (secure) {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(this.tls.serverContext);
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                this.jettyConnector = new ServerConnector(this.jetty, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2);
            } else {
                this.jettyConnector = new ServerConnector(this.jetty, h2);
            }
            this.jettyConnector.setHost("127.0.0.1");
            this.jettyConnector.setPort(0);
            this.jetty.addConnector(this.jettyConnector);
            this.jetty.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    byte[] content = request.getInputStream().readAllBytes();
                    jettyRequests.incrementAndGet();
                    jettyRemotePorts.add(request.getRemotePort());
                    String finalStatus = request.getHeader("x-final-status");
                    int finalCode = finalStatus == null ? 200 : Integer.parseInt(finalStatus);
                    if (StringUtils.equals("yes", request.getHeader("x-information"))) {
                        HttpFields early = new HttpFields();
                        early.add("x-processing", "yes");
                        base.getHttpChannel().sendResponse(new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 102, early), null, false);
                    }
                    response.setStatus(finalCode);
                    response.setContentLength(content.length);
                    response.getOutputStream().write(content);
                    base.setHandled(true);
                }
            });

            try {
                this.jetty.start();
                NetListen listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (secure) {
                        ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "h2")));
                    }
                    ctx.addLast("frames", new Http2FrameDuplex(true));
                    ctx.addLast("messages", new Http2ObjectDuplex(true));
                    ctx.addLast("aggregate", new HttpServerDuplexAggregator());
                    ctx.addLastDecoder("application", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    if (request.isBad()) {
                                        continue;
                                    }

                                    assertEquals("jetty-dynamic-dictionary", request.getString("x-repeat"));
                                    if (request.containsHeader("x-check-no-authority")) {
                                        assertEquals("/opaque?query", request.uri());
                                        assertEquals("web+demo", request.scheme());
                                        assertFalse(request.containsHeader(":authority"));
                                        assertFalse(request.containsHeader("host"));
                                    }

                                    netaRequests.incrementAndGet();
                                    netaConnections.add(context.getChannel().getChannelId());
                                    if (request.method() == HttpMethod.CONNECT) {
                                        assertEquals(request.uri(), request.getString("host"));
                                        assertNull(request.scheme());
                                        connectTargets.add(request.uri());
                                        context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.FORBIDDEN).streamId(request.streamId()));
                                        continue;
                                    }

                                    String mode = request.getString("x-output");
                                    if (mode != null) {
                                        if (StringUtils.equals("staged", mode)) {
                                            context.sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.CONTINUE).streamId(request.streamId()));
                                            context.sendData(new DefaultLastHttpHeaders().streamId(request.streamId()));
                                            context.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(request.streamId()));
                                            DefaultHttpResponse line = new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                                            if (StringUtils.equals(request.uri(), "/model-reason")) {
                                                line.reasonText("bad\r\nX-Injected: yes\u010a");
                                            }
                                            context.sendData(line.streamId(request.streamId()));
                                            DefaultHttpHeaders first = new DefaultHttpHeaders();
                                            first.addHeader("x-before", "initial");
                                            context.sendData(first.streamId(request.streamId()));
                                            DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
                                            last.addHeader("content-length", Integer.toString(request.content().readableBytes()));
                                            context.sendData(last.streamId(request.streamId()));
                                            context.sendData(new DefaultHttpContent(request.content().copy()).streamId(request.streamId()));
                                            DefaultTrailerHttpHeaders trailing = new DefaultTrailerHttpHeaders();
                                            trailing.addHeader("x-end", "complete");
                                            context.sendData(trailing.streamId(request.streamId()));
                                            context.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(request.streamId()));
                                            continue;
                                        }

                                        if (StringUtils.equals("early", mode)) {
                                            context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.CONTINUE).streamId(request.streamId()));
                                        }
                                        context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(103)).streamId(request.streamId()));
                                    }
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, request.content().copy());
                                    if (StringUtils.equals(request.uri(), "/model-reason")) {
                                        response.reasonText("bad\r\nX-Injected: yes\u010a");
                                    }
                                    response.streamId(request.streamId());
                                    response.addHeader("content-length", Integer.toString(response.content().readableBytes()));
                                    if (mode != null) {
                                        response.addHeader("x-before", "initial");
                                        response.trailingHeaders().addHeader("x-end", "complete");
                                    }
                                    context.sendData(response);
                                } catch (Throwable e) {
                                    errors.add(e);
                                    throw e;
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP());
                this.netaPort = listener.getListenPort();
            } catch (Throwable e) {
                close();
                throw e;
            }
        }

        @Override
        public void close() throws Exception {
            this.neta.shutdown();
            this.jetty.stop();
        }
    }
}
