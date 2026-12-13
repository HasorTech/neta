/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.InflaterInputStream;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.FutureCallback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TransferForwardingInteropTest extends AbstractHttpTest {
    private static final String       AUTHORIZATION       = "Bearer example.token";
    private static final List<String> CHALLENGES          = List.of("Basic realm=\"one, two\"", "Bearer realm=\"three\"");
    private static final List<String> AUTHENTICATION_INFO = List.of("nextnonce=\"nonce,one\", qop=auth", "rspauth=\"abcdabcdabcdabcdabcdabcdabcdabcd\", cnonce=\"example\", nc=00000001");

    private static final String IF_MATCH            = "\"known,revision\"";
    private static final String IF_NONE_MATCH       = "W/\"current\"";
    private static final String IF_MODIFIED_SINCE   = "Sun, 06 Nov 1994 08:49:36 GMT";
    private static final String IF_UNMODIFIED_SINCE = "Sun, 06 Nov 1994 08:49:37 GMT";

    private static final List<String> ALLOWED_METHODS = List.of("GET, HEAD", "Report, M-SEARCH");

    private static final List<String> REQUEST_VIA  = List.of("1.0 edge.test, 1.1 inbound.test", "1.1 next.test");
    private static final List<String> RESPONSE_VIA = List.of("1.1 upstream.test", "1.0 outbound.test, 1.1 return.test");

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                cases.add(new Object[] { transport, oneSlot });
            }
        }

        return cases;
    }

    private final String     transport;
    private final boolean    oneSlot;
    private final InteropTls tls;

    public Http1TransferForwardingInteropTest(String transport, boolean oneSlot) throws Exception {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forwardingWithoutTrailersPreservesCodingsAndConnectionReuse() throws Exception {
        verifyForwarding(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forwardingWithTrailersRestoresChunkedAfterTheRetainedCodings() throws Exception {
        verifyForwarding(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void authenticationAndViaFieldsSurviveBothHttp1Connections() throws Exception {
        for (org.eclipse.jetty.http.HttpVersion version : List.of(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1)) {
            boolean persistent = version == org.eclipse.jetty.http.HttpVersion.HTTP_1_1;
            int exchanges = persistent ? 2 : 1;
            try (Relay relay = new Relay(null, null, null, Forwarding.AUTHENTICATION); Socket peer = connect(relay.port)) {
                for (int i = 0; i < exchanges; i++) {
                    String request = "GET /forward " + version.asString() + "\r\nHost: localhost\r\nAuthorization: " + AUTHORIZATION + "\r\nVia: " + String.join("\r\nVia: ", REQUEST_VIA) + "\r\nIf-Match: " + IF_MATCH + "\r\nIf-None-Match: " + IF_NONE_MATCH + "\r\nIf-Modified-Since: " + IF_MODIFIED_SINCE + "\r\nIf-Unmodified-Since: " + IF_UNMODIFIED_SINCE + "\r\n\r\n";
                    peer.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();

                    FullHttpRequest forwarded = relay.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(forwarded, relay.errors.toString());
                    forwarded.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                    forwarded.addHeader(HttpHeaderNames.VIA, (persistent ? "1.1" : "1.0") + " relay.test");
                    relay.client.sendData(forwarded).get(5, TimeUnit.SECONDS);

                    FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(response, relay.errors.toString());
                    String responseVia = (response.protocolVersion() == HttpVersion.HTTP_1_0 ? "1.0" : "1.1") + " relay.test";
                    response.protocolVersion(persistent ? HttpVersion.HTTP_1_1 : HttpVersion.HTTP_1_0);
                    response.addHeader(HttpHeaderNames.VIA, responseVia);
                    relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);

                    ParsedResponse received = readResponse(peer, version);
                    assertEquals(401, received.status, relay.errors.toString());
                    assertEquals(CHALLENGES, received.headers.getValuesList("WWW-Authenticate"));
                    assertEquals(ALLOWED_METHODS, received.headers.getValuesList("Allow"));
                    assertEquals(AUTHENTICATION_INFO, received.headers.getValuesList("Authentication-Info"));
                    assertEquals(RESPONSE_VIA.get(0) + ", " + RESPONSE_VIA.get(1) + ", " + responseVia, String.join(", ", received.headers.getValuesList("Via")));
                }
                assertEquals(exchanges, relay.received.get());
                assertEquals(1, relay.incomingConnections.get());
                assertEquals(1, relay.originConnections.size());
                assertTrue(relay.errors.isEmpty(), relay.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transparentRelayPreservesNoTransformAndUnknownFieldOrder() throws Exception {
        byte[] payload = "the selected representation".getBytes(StandardCharsets.UTF_8);
        byte[] encoded = encode(payload, "gzip");
        try (Relay relay = new Relay("gzip", encoded, payload, Forwarding.NO_TRANSFORM); Socket peer = connect(relay.port)) {
            String request = "GET /forward%2f?first=%2B&empty= HTTP/1.1\r\nHost: localhost:" + relay.originPort + "\r\nX-Extension: first\r\nX-Extension: second\r\n\r\n";
            peer.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            peer.getOutputStream().flush();

            FullHttpRequest forwarded = relay.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(forwarded, relay.errors.toString());
            relay.client.sendData(forwarded).get(5, TimeUnit.SECONDS);

            FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, relay.errors.toString());
            relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);

            ParsedResponse parsed = readResponse(peer);
            assertEquals(200, parsed.status, relay.errors.toString());
            assertEquals("no-transform", parsed.headers.get("Cache-Control"));
            assertEquals("gzip", parsed.headers.get("Content-Encoding"));
            assertEquals(List.of("one", "two"), parsed.headers.getValuesList("X-Extension"));
            assertArrayEquals(encoded, parsed.body.toByteArray());
            assertArrayEquals(payload, decode(parsed.body.toByteArray(), "gzip"));
            assertTrue(relay.errors.isEmpty(), relay.errors.toString());
            assertEquals(1, relay.received.get());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forwardingACodedResponseWithoutChunkingEndsAtTransportEof() throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (this.tls != null) {
            builder.sslSocketFactory(this.tls.clientContext.getSocketFactory(), this.tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(this.transport)).build()));
        }
        OkHttpClient peer = builder.build();
        byte[] payload = new byte[32768];
        new Random(73).nextBytes(payload);
        try {
            for (String coding : new String[] { "gzip", "deflate", "gzip, deflate" }) {
                byte[] encoded = encode(payload, coding);
                try (Relay relay = new Relay(coding, encoded, payload, Forwarding.CODED_RESPONSE)) {
                    CompletableFuture<Response> received = new CompletableFuture<>();
                    Request request = new Request.Builder().url((this.tls == null ? "http" : "https") + "://localhost:" + relay.port + "/forward").header("TE", "gzip, deflate").header("Connection", "TE").build();
                    peer.newCall(request).enqueue(new Callback() {
                        @Override
                        public void onFailure(Call call, IOException failure) {
                            received.completeExceptionally(failure);
                        }

                        @Override
                        public void onResponse(Call call, Response response) {
                            if (!received.complete(response)) {
                                response.close();
                            }
                        }
                    });
                    try {
                        FullHttpRequest forwarded = relay.requests.poll(5, TimeUnit.SECONDS);
                        assertNotNull(forwarded, "request missing: " + relay.errors);
                        forwarded.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                        relay.client.sendData(forwarded).get(5, TimeUnit.SECONDS);
                        FullHttpResponse coded = relay.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(coded, "coded response missing: " + relay.errors);
                        boolean sent = false;
                        try {
                            assertRetained(coded, coded, coding, encoded);
                            sent = true;
                            relay.incoming.sendData(coded).get(5, TimeUnit.SECONDS);
                        } finally {
                            if (!sent) {
                                coded.release();
                            }
                        }
                        try (Response response = received.get(5, TimeUnit.SECONDS)) {
                            assertEquals(200, response.code());
                            assertEquals(coding, response.header("Transfer-Encoding"));
                            assertNull(response.header("Content-Length"));
                            byte[] body = response.body().bytes();
                            assertArrayEquals(encoded, body);
                            assertArrayEquals(payload, decode(body, coding));
                            assertTrue(relay.incoming.isClose(), "EOF-framed response did not close the transport");
                            assertEquals(tls != null, response.handshake() != null);
                            if (tls != null) {
                                assertEquals(transport, response.handshake().tlsVersion().javaName());
                            }
                        }

                        assertEquals(1, relay.received.get());
                        assertTrue(relay.errors.isEmpty(), relay.errors.toString());
                    } finally {
                        received.cancel(true);
                        if (!received.isCompletedExceptionally()) {
                            received.join().close();
                        }
                    }
                }
            }
        } finally {
            peer.dispatcher().cancelAll();
            peer.connectionPool().evictAll();
            peer.dispatcher().executorService().shutdownNow();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void relayForwardsInterimResponsesUnlessItRequestedTheContinue() throws Exception {
        try (Relay relay = new Relay(null, null, null, Forwarding.INFORMATIONAL); Socket peer = connect(relay.port)) {
            for (boolean relayAddedExpect : new boolean[] { false, true }) {
                String wire = "POST /interim HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\nabc";
                peer.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                FullHttpRequest incoming = relay.requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(incoming, relay.errors.toString());
                byte[] payload;
                try {
                    assertNull(incoming.getString(HttpHeaderNames.EXPECT));
                    payload = incoming.content().asByteArray();
                } finally {
                    incoming.release();
                }

                relay.client.sendData(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/interim")).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload.length));
                if (relayAddedExpect) {
                    headers.setHeader(HttpHeaderNames.EXPECT, "100-continue");
                }
                relay.client.sendData(headers).get(5, TimeUnit.SECONDS);
                if (!relayAddedExpect) {
                    relay.client.sendData(new DefaultLastHttpContent(ByteBuf.wrap(payload))).get(5, TimeUnit.SECONDS);
                }

                int[] statuses = relayAddedExpect ? new int[] { 100, 102, 103, 200 } : new int[] { 102, 103, 200 };
                for (int status : statuses) {
                    FullHttpResponse upstream = relay.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(upstream, relay.errors.toString());
                    boolean forward = status != 100;
                    boolean transferred = false;
                    try {
                        assertFalse(upstream.isBad(), upstream.badReason());
                        assertEquals(status, upstream.status().code());
                        if (forward) {
                            transferred = true;
                            relay.incoming.sendData(upstream).get(5, TimeUnit.SECONDS);
                            ParsedResponse downstream = readResponse(peer);
                            assertEquals(status, downstream.status);
                            if (status == 102 || status == 103) {
                                assertEquals(Integer.toString(status), downstream.headers.get("X-Interim"));
                                assertNull(downstream.headers.get("Content-Length"));
                            }
                            assertEquals(status == 200 ? "abc" : "", downstream.body.toString(StandardCharsets.US_ASCII));
                        }
                    } finally {
                        if (!transferred) {
                            upstream.release();
                        }
                    }

                    if (status == 100) {
                        relay.client.sendData(new DefaultLastHttpContent(ByteBuf.wrap(payload))).get(5, TimeUnit.SECONDS);
                    }
                }
            }
            assertEquals(2, relay.received.get());
            assertEquals(1, relay.incomingConnections.get());
            assertEquals(1, relay.originConnections.size());
            assertTrue(relay.errors.isEmpty(), relay.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void relayAppendsTheDateRecordedOnReceiptAndPreservesAValidDate() throws Exception {
        try (Relay relay = new Relay(null, null, null, Forwarding.DATE); Socket peer = connect(relay.port)) {
            for (String path : List.of("/missing-date", "/existing-date")) {
                boolean missing = StringUtils.equals(path, "/missing-date");
                String wire = "GET " + path + " HTTP/1.1\r\nHost: localhost\r\n\r\n";
                peer.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                FullHttpRequest request = relay.requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(request, relay.errors.toString());
                request.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                relay.client.sendData(request).get(5, TimeUnit.SECONDS);

                FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, relay.errors.toString());
                boolean transferred = false;
                try {
                    Instant receivedAt = relay.responseTimes.remove();
                    String upstreamDate = response.getString(HttpHeaderNames.DATE);
                    assertEquals(missing ? null : "Sun, 06 Nov 1994 08:49:37 GMT", upstreamDate);
                    String expected = upstreamDate;
                    if (missing) {
                        expected = HttpDate.from(receivedAt).formatImfFixdate();
                        response.addHeader(HttpHeaderNames.DATE, expected);
                    }
                    transferred = true;
                    relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);

                    ParsedResponse downstream = readResponse(peer);
                    assertEquals(200, downstream.status);
                    assertEquals(List.of(expected), downstream.headers.getValuesList("Date"));
                    assertNotNull(HttpDate.parseImfFixdate(expected));
                } finally {
                    if (!transferred) {
                        response.release();
                    }
                }
            }
            assertEquals(2, relay.received.get());
            assertEquals(1, relay.incomingConnections.get());
            assertEquals(1, relay.originConnections.size());
        }
    }

    private void verifyForwarding(boolean trailers) throws Exception {
        byte[] payload = new byte[32768];
        new Random(73).nextBytes(payload);
        for (String coding : new String[] { "gzip", "deflate", "gzip, deflate" }) {
            byte[] encoded = encode(payload, coding);
            try (Relay relay = new Relay(coding, encoded, payload, trailers ? Forwarding.CODED_REQUEST_WITH_TRAILERS : Forwarding.CODED_REQUEST); Socket peer = connect(relay.port)) {
                int exchanges = 2;
                for (int index = 0; index < exchanges; index++) {
                    writeRequest(peer, coding, encoded, trailers);

                    FullHttpRequest request = relay.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, "request aggregation: " + relay.errors);
                    boolean forwarded = false;
                    try {
                        assertRetained(request, request, coding, encoded);
                        assertEquals(trailers, request.hasTrailingHeaders());
                        if (trailers) {
                            assertEquals("request", request.trailingHeaders().getString("X-End"));
                        } else {
                            // A forwarded request still needs final chunked framing, even with known coded size.
                            request.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        }
                        request.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                        forwarded = true;
                        relay.client.sendData(request).get(5, TimeUnit.SECONDS);
                    } finally {
                        if (!forwarded) {
                            request.release();
                        }
                    }

                    FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(response, "response aggregation: " + relay.errors);
                    forwarded = false;
                    try {
                        assertEquals(HttpStatus.OK, response.status(), relay.errors.toString());
                        assertRetained(response, response, coding, encoded);
                        assertEquals(trailers, response.hasTrailingHeaders());
                        if (trailers) {
                            assertEquals("response", response.trailingHeaders().getString("X-End"));
                        } else {
                            response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                        }
                        forwarded = true;
                        relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);
                    } finally {
                        if (!forwarded) {
                            response.release();
                        }
                    }
                    ParsedResponse parsed = readResponse(peer);
                    assertEquals(200, parsed.status);
                    assertEquals(coding + ", chunked", String.join(", ", parsed.headers.getValuesList("Transfer-Encoding")));
                    assertFalse(parsed.headers.containsKey("Content-Length"));
                    assertFalse(parsed.headers.containsKey("X-End"));
                    assertFalse(parsed.headers.containsKey("Authentication-Info"));
                    assertEquals(trailers ? AUTHENTICATION_INFO : List.of(), parsed.trailers.getValuesList("Authentication-Info"));
                    assertEquals(trailers ? "response" : null, parsed.trailers.get("X-End"));
                    assertArrayEquals(encoded, parsed.body.toByteArray());
                    assertArrayEquals(payload, decode(parsed.body.toByteArray(), coding));
                    assertTrue(relay.errors.isEmpty(), relay.errors.toString());
                }

                assertEquals(exchanges, relay.received.get());
                assertEquals(1, relay.originConnections.size(), "forwarded requests did not reuse the origin connection");
                assertEquals(1, relay.incomingConnections.get(), "incoming connection changed");
            }
        }
    }

    private static void assertRetained(HttpHeaders headers, HttpContent content, String coding, byte[] encoded) {
        assertEquals(List.of(coding), headers.getValues(HttpHeaderNames.TRANSFER_ENCODING));
        assertFalse(headers.containsHeader(HttpHeaderNames.CONTENT_LENGTH));
        assertArrayEquals(encoded, content.content().asByteArray());
    }

    private static byte[] encode(byte[] content, String codings) throws IOException {
        for (String coding : codings.split(", ")) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            try (DeflaterOutputStream encoder = StringUtils.equals(coding, "gzip") ? new GZIPOutputStream(output) : new DeflaterOutputStream(output)) {
                encoder.write(content);
            }
            content = output.toByteArray();
        }
        return content;
    }

    private static byte[] decode(byte[] content, String codings) throws IOException {
        String[] chain = codings.split(", ");
        for (int index = chain.length - 1; index >= 0; index--) {
            ByteArrayInputStream input = new ByteArrayInputStream(content);
            try (InputStream decoder = StringUtils.equals(chain[index], "gzip") ? new GZIPInputStream(input) : new InflaterInputStream(input)) {
                content = decoder.readAllBytes();
            }
        }

        return content;
    }

    private static void writeRequest(Socket peer, String coding, byte[] content, boolean trailers) throws IOException {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.writeBytes(("POST /forward HTTP/1.1\r\nHost: localhost\r\nTE: gzip, deflate" + (trailers ? ", trailers" : "") + "\r\nConnection: TE\r\nTransfer-Encoding: " + coding + "\r\nTransfer-Encoding: chunked\r\n" + (trailers ? "Trailer: X-End\r\n" : "") + "\r\n").getBytes(StandardCharsets.US_ASCII));
        int offset = 0;
        for (int size : new int[] { 1, 17, content.length - 18 }) {
            wire.writeBytes((Integer.toHexString(size) + ";part=yes\r\n").getBytes(StandardCharsets.US_ASCII));
            wire.write(content, offset, size);
            wire.writeBytes(new byte[] { '\r', '\n' });
            offset += size;
        }
        wire.writeBytes(("0\r\n" + (trailers ? "X-End: request\r\n" : "") + "\r\n").getBytes(StandardCharsets.US_ASCII));
        byte[] bytes = wire.toByteArray();
        peer.getOutputStream().write(bytes, 0, 13);
        peer.getOutputStream().flush();
        peer.getOutputStream().write(bytes, 13, bytes.length - 13);
        peer.getOutputStream().flush();
    }

    private Socket connect(int port) throws IOException {
        Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
        try {
            socket.connect(new InetSocketAddress("localhost", port), 5000);
            socket.setSoTimeout(5000);
            if (socket instanceof SSLSocket ssl) {
                ssl.setEnabledProtocols(new String[] { this.transport });
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
                assertEquals(this.transport, ssl.getSession().getProtocol());
            }
            return socket;
        } catch (Throwable failure) {
            socket.close();
            throw failure;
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

    private void addTls(ProtoBuildContext context, boolean server) {
        if (this.tls != null) {
            SslConfig config = this.tls.netaConfig(server, "http/1.1");
            config.setProtocols(new String[] { this.transport });
            if (!server) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
            }
            context.addLast("tls", limits(), new SslDuplex(config));
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void maxForwardsIsAppliedByTheRelayBeforePublishingUpstream() throws Exception {
        String[][] cases = { { "000", null }, { "1", "0" }, { "2", "1" }, { "18446744073709551616", "3" }, { null, null } };
        BigInteger localLimit = BigInteger.valueOf(3);

        try (Relay relay = new Relay(null, null, null, Forwarding.MAX_FORWARDS); Socket peer = connect(relay.port)) {
            int upstreamRequests = 0;
            for (String method : List.of("OPTIONS", "TRACE")) {
                for (String[] sample : cases) {
                    String sent = sample[0];
                    String fieldLine = sent == null ? "" : "mAx-FoRwArDs: " + sent + "\r\n";
                    String wire = method + " /max-forwards HTTP/1.1\r\nHost: localhost\r\n" + fieldLine + "\r\n";
                    peer.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();

                    FullHttpRequest request = relay.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, relay.errors.toString());
                    assertEquals(sent, request.getString(HttpHeaderNames.MAX_FORWARDS));

                    // The relay application owns the hop budget. The codecs carry the original and updated values.
                    BigInteger remaining = sent == null ? null : new BigInteger(request.getString(HttpHeaderNames.MAX_FORWARDS));
                    boolean stopHere = remaining != null && remaining.signum() == 0;
                    FullHttpResponse response;
                    if (stopHere) {
                        request.release();
                        response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                        response.setHeader("X-Reply-Hop", "relay");
                    } else {
                        request.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                        if (remaining != null) {
                            request.setHeader(HttpHeaderNames.MAX_FORWARDS, remaining.subtract(BigInteger.ONE).min(localLimit).toString());
                        }
                        relay.client.sendData(request).get(5, TimeUnit.SECONDS);
                        response = relay.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(response, relay.errors.toString());
                        upstreamRequests++;
                    }

                    relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);
                    ParsedResponse downstream = readResponse(peer);
                    assertEquals(200, downstream.status, relay.errors.toString());
                    assertEquals(stopHere ? "relay" : "origin", downstream.headers.get("X-Reply-Hop"));
                    assertEquals(sample[1], downstream.headers.get("X-Received-Max-Forwards"));
                    assertEquals(stopHere ? null : method, downstream.headers.get("X-Received-Method"));
                    assertEquals(upstreamRequests, relay.received.get());
                }
            }

            assertEquals(1, relay.incomingConnections.get());
            assertEquals(1, relay.originConnections.size());
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyProxyLegClosesWithoutClosingTheUpstreamConnection() throws Exception {
        try (Relay relay = new Relay(null, null, null, Forwarding.LEGACY_PROXY)) {
            for (int exchange = 0; exchange < 2; exchange++) {
                try (Socket peer = connect(relay.port)) {
                    String wire = "GET /legacy HTTP/1.0\r\nHost: localhost\r\nConnection: keep-alive, X-Client-Hop\r\n" + "Keep-Alive: timeout=30\r\nX-Client-Hop: discard\r\nX-End-To-End: preserve\r\n\r\n";
                    peer.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();

                    FullHttpRequest request = relay.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, relay.errors.toString());
                    assertEquals(HttpVersion.HTTP_1_0, request.protocolVersion());
                    assertEquals("discard", request.getString("X-Client-Hop"));
                    // The forwarding application selects the version and connection policy for each leg.
                    request.protocolVersion(HttpVersion.HTTP_1_1);
                    request.removeHeader(HttpHeaderNames.CONNECTION);
                    request.removeHeader(HttpHeaderNames.KEEP_ALIVE);
                    request.removeHeader("X-Client-Hop");
                    request.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                    relay.client.sendData(request).get(5, TimeUnit.SECONDS);

                    FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(response, relay.errors.toString());
                    assertEquals("upstream-only", response.getString("X-Origin-Hop"));
                    response.protocolVersion(HttpVersion.HTTP_1_0);
                    response.removeHeader("X-Origin-Hop");
                    response.setHeader(HttpHeaderNames.CONNECTION, "close");
                    relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);

                    ParsedResponse received = readResponse(peer, org.eclipse.jetty.http.HttpVersion.HTTP_1_0);
                    assertEquals(200, received.status);
                    assertEquals("preserve", received.headers.get("X-End-To-End"));
                    assertEquals("close", received.headers.get("Connection"));
                    assertNull(received.headers.get("Keep-Alive"));
                    assertNull(received.headers.get("X-Origin-Hop"));
                    assertEquals(-1, peer.getInputStream().read());
                }
            }

            assertEquals(2, relay.received.get());
            assertEquals(2, relay.incomingConnections.get());
            assertEquals(1, relay.originConnections.size());
            assertFalse(relay.client.isClose());
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void relayUnblocksAClientThatIsWaitingForContinue() throws Exception {
        for (HttpVersion upstreamVersion : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            boolean legacy = upstreamVersion == HttpVersion.HTTP_1_0;
            try (Relay relay = new Relay(null, null, null, Forwarding.EXPECT_RELAY); Socket peer = connect(relay.port)) {
                String wire = "POST /continue HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\nExpect: 100-continue\r\n\r\n";
                peer.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                HttpObject line = relay.fragments.poll(5, TimeUnit.SECONDS);
                HttpObject fields = relay.fragments.poll(5, TimeUnit.SECONDS);
                try {
                    HttpRequest request = assertInstanceOf(HttpRequest.class, line);
                    assertEquals(HttpMethod.POST, request.method());
                    assertEquals("/continue", request.uri());
                    assertEquals("100-continue", assertInstanceOf(LastHttpHeaders.class, fields).getString(HttpHeaderNames.EXPECT));
                } finally {
                    if (line != null) {
                        line.release();
                    }
                    if (fields != null) {
                        fields.release();
                    }
                }
                assertTrue(relay.fragments.isEmpty());

                if (legacy) {
                    relay.incoming.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE)).get(5, TimeUnit.SECONDS);
                }
                relay.client.sendData(new DefaultHttpRequest(upstreamVersion, HttpMethod.POST, "/continue")).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders outgoing = new DefaultLastHttpHeaders();
                outgoing.setHeader(HttpHeaderNames.HOST, "localhost:" + relay.originPort);
                outgoing.setHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                if (!legacy) {
                    outgoing.setHeader(HttpHeaderNames.EXPECT, "100-continue");
                }
                relay.client.sendData(outgoing).get(5, TimeUnit.SECONDS);
                if (!legacy) {
                    FullHttpResponse upstream = relay.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(upstream, relay.errors.toString());
                    assertEquals(100, upstream.status().code());
                    relay.incoming.sendData(upstream).get(5, TimeUnit.SECONDS);
                }
                assertEquals(100, readResponse(peer).status);
                assertEquals(0, relay.received.get());

                byte[] body = "abc".getBytes(StandardCharsets.US_ASCII);
                peer.getOutputStream().write(body);
                peer.getOutputStream().flush();
                ByteArrayOutputStream captured = new ByteArrayOutputStream();
                boolean ended;
                do {
                    HttpObject object = relay.fragments.poll(5, TimeUnit.SECONDS);
                    HttpContent content = assertInstanceOf(HttpContent.class, object);
                    try {
                        captured.writeBytes(content.content().asByteArray());
                        ended = content instanceof LastHttpContent;
                    } finally {
                        content.release();
                    }
                } while (!ended);
                assertArrayEquals(body, captured.toByteArray());
                relay.client.sendData(new DefaultLastHttpContent(ByteBuf.wrap(captured.toByteArray()))).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = relay.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, relay.errors.toString());
                if (!upstreamVersion.equals(response.protocolVersion())) {
                    HttpVersion actual = response.protocolVersion();
                    response.release();
                    fail("expected upstream version " + upstreamVersion + ", received " + actual);
                }
                response.protocolVersion(HttpVersion.HTTP_1_1);
                response.removeHeader(HttpHeaderNames.CONNECTION);
                relay.incoming.sendData(response).get(5, TimeUnit.SECONDS);

                ParsedResponse downstream = readResponse(peer);
                assertEquals(200, downstream.status);
                assertArrayEquals(body, downstream.body.toByteArray());
                assertEquals(1, relay.received.get());
            }
        }
    }

    private enum Forwarding {
        AUTHENTICATION,
        CODED_RESPONSE,
        CODED_REQUEST,
        CODED_REQUEST_WITH_TRAILERS,
        INFORMATIONAL,
        DATE,
        MAX_FORWARDS,
        LEGACY_PROXY,
        EXPECT_RELAY,
        NO_TRANSFORM
    }

    private final class Relay implements AutoCloseable {
        private final    NetManager                      manager             = new NetManager();
        private final    Server                          origin              = new Server();
        private final    BlockingQueue<FullHttpRequest>  requests            = new LinkedBlockingQueue<>();
        private final    BlockingQueue<HttpObject>       fragments           = new LinkedBlockingQueue<>();
        private final    BlockingQueue<FullHttpResponse> responses           = new LinkedBlockingQueue<>();
        private final    Queue<Instant>                  responseTimes       = new ConcurrentLinkedQueue<>();
        private final    Queue<Throwable>                errors              = new ConcurrentLinkedQueue<>();
        private final    Set<Integer>                    originConnections   = ConcurrentHashMap.newKeySet();
        private final    AtomicInteger                   incomingConnections = new AtomicInteger();
        private final    AtomicInteger                   received            = new AtomicInteger();
        private final    int                             port;
        private final    int                             originPort;
        private final    NetChannel                      client;
        private volatile NetChannel                      incoming;

        private Relay(String coding, byte[] encoded, byte[] payload, Forwarding forwarding) throws Exception {
            ServerConnector connector;
            if (tls == null) {
                connector = new ServerConnector(this.origin);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                ssl.setIncludeProtocols(transport);
                connector = new ServerConnector(this.origin, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            }
            if (forwarding == Forwarding.DATE) {
                connector.getConnectionFactory(HttpConnectionFactory.class).getHttpConfiguration().setSendDateHeader(false);
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            this.origin.addConnector(connector);
            this.origin.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    try {
                        originConnections.add(request.getRemotePort());
                        if (forwarding == Forwarding.LEGACY_PROXY) {
                            assertEquals("HTTP/1.1", request.getProtocol());
                            assertNull(request.getHeader("Connection"));
                            assertNull(request.getHeader("Keep-Alive"));
                            assertNull(request.getHeader("X-Client-Hop"));
                            assertEquals("preserve", request.getHeader("X-End-To-End"));
                            response.setStatus(200);
                            response.setContentLength(0);
                            response.setHeader("Connection", "X-Origin-Hop");
                            response.setHeader("X-Origin-Hop", "upstream-only");
                            response.setHeader("X-End-To-End", request.getHeader("X-End-To-End"));
                            received.incrementAndGet();
                            return;
                        }
                        if (forwarding == Forwarding.MAX_FORWARDS) {
                            response.setStatus(200);
                            response.setContentLength(0);
                            response.setHeader("X-Reply-Hop", "origin");
                            response.setHeader("X-Received-Method", request.getMethod());
                            String maxForwards = request.getHeader("Max-Forwards");
                            if (maxForwards != null) {
                                response.setHeader("X-Received-Max-Forwards", maxForwards);
                            }
                            received.incrementAndGet();
                            return;
                        }
                        if (forwarding == Forwarding.AUTHENTICATION) {
                            assertEquals("GET", request.getMethod());
                            assertEquals(List.of(AUTHORIZATION), Collections.list(request.getHeaders("Authorization")));
                            assertEquals(IF_MATCH, request.getHeader("If-Match"));
                            assertEquals(IF_NONE_MATCH, request.getHeader("If-None-Match"));
                            assertEquals(IF_MODIFIED_SINCE, request.getHeader("If-Modified-Since"));
                            assertEquals(IF_UNMODIFIED_SINCE, request.getHeader("If-Unmodified-Since"));
                            String requestVia = (StringUtils.equals("HTTP/1.0", request.getProtocol()) ? "1.0" : "1.1") + " relay.test";
                            assertEquals(REQUEST_VIA.get(0) + ", " + REQUEST_VIA.get(1) + ", " + requestVia, String.join(", ", Collections.list(request.getHeaders("Via"))));
                            response.setStatus(401);
                            response.setContentLength(0);
                            CHALLENGES.forEach(challenge -> response.addHeader("WWW-Authenticate", challenge));
                            ALLOWED_METHODS.forEach(methods -> response.addHeader("Allow", methods));
                            RESPONSE_VIA.forEach(value -> response.addHeader("Via", value));
                            AUTHENTICATION_INFO.forEach(value -> response.addHeader("Authentication-Info", value));
                            received.incrementAndGet();
                            return;
                        }
                        if (forwarding == Forwarding.DATE) {
                            if (StringUtils.equals("/existing-date", target)) {
                                response.setHeader("Date", "Sun, 06 Nov 1994 08:49:37 GMT");
                            }
                            response.setStatus(200);
                            response.setContentLength(0);
                            received.incrementAndGet();
                            return;
                        }
                        if (forwarding == Forwarding.EXPECT_RELAY) {
                            assertEquals("POST", request.getMethod());
                            boolean legacy = StringUtils.equals("HTTP/1.0", request.getProtocol());
                            assertEquals(legacy ? null : "100-continue", request.getHeader("Expect"));
                            byte[] body = request.getInputStream().readAllBytes();
                            received.incrementAndGet();
                            if (legacy) {
                                // Jetty's ordinary generator emits HTTP/1.1 even on this legacy request.
                                var endpoint = base.getHttpChannel().getEndPoint();
                                String head = "HTTP/1.0 200 OK\r\nContent-Length: " + body.length + "\r\nConnection: close\r\n\r\n";
                                FutureCallback written = new FutureCallback();
                                endpoint.write(written, ByteBuffer.wrap(head.getBytes(StandardCharsets.US_ASCII)), ByteBuffer.wrap(body));
                                written.get(5, TimeUnit.SECONDS);
                                endpoint.shutdownOutput();
                            } else {
                                response.setStatus(200);
                                response.setContentLength(body.length);
                                response.getOutputStream().write(body);
                            }
                            return;
                        }
                        if (forwarding == Forwarding.INFORMATIONAL) {
                            assertEquals("POST", request.getMethod());
                            // Reading the request emits Jetty's 100 when the relay inserted Expect.
                            byte[] body = request.getInputStream().readAllBytes();
                            assertArrayEquals(new byte[] { 'a', 'b', 'c' }, body);
                            for (int status : new int[] { 102, 103 }) {
                                // The canned 102 response in Jetty 9.4 omits application fields.
                                String interim = "HTTP/1.1 " + status + " Interim\r\nX-Interim: " + status + "\r\n\r\n";
                                FutureCallback written = new FutureCallback();
                                base.getHttpChannel().getEndPoint().write(written, ByteBuffer.wrap(interim.getBytes(StandardCharsets.US_ASCII)));
                                written.get(5, TimeUnit.SECONDS);
                            }
                            response.setStatus(200);
                            response.setContentLength(body.length);
                            received.incrementAndGet();
                            response.getOutputStream().write(body);
                            return;
                        }
                        if (forwarding == Forwarding.NO_TRANSFORM) {
                            assertEquals("/forward%2f", request.getRequestURI());
                            assertEquals("first=%2B&empty=", request.getQueryString());
                            assertEquals(List.of("first", "second"), Collections.list(request.getHeaders("X-Extension")));
                            response.setStatus(200);
                            response.setHeader("Cache-Control", "no-transform");
                            response.setHeader("Content-Encoding", coding);
                            response.addHeader("X-Extension", "one");
                            response.addHeader("X-Extension", "two");
                            response.setContentLength(encoded.length);
                            // A fixed-length write can reach the peer before write() returns.
                            received.incrementAndGet();
                            response.getOutputStream().write(encoded);
                            return;
                        }
                        assertEquals(forwarding == Forwarding.CODED_REQUEST_WITH_TRAILERS ? "gzip, deflate, trailers" : "gzip, deflate", request.getHeader("TE"));
                        byte[] body = request.getInputStream().readAllBytes();
                        if (forwarding != Forwarding.CODED_RESPONSE) {
                            assertEquals("POST", request.getMethod());
                            assertEquals(coding + ", chunked", String.join(", ", Collections.list(request.getHeaders("Transfer-Encoding"))));
                            assertNull(request.getHeader("Content-Length"));
                            assertArrayEquals(encoded, body);
                            assertArrayEquals(payload, decode(body, coding));
                        } else {
                            assertEquals("GET", request.getMethod());
                            assertEquals(0, body.length);
                        }
                        assertEquals(forwarding == Forwarding.CODED_REQUEST_WITH_TRAILERS ? "request" : null, base.getTrailers() == null ? null : base.getTrailers().get("X-End"));
                        received.incrementAndGet();
                        response.setStatus(200);
                        response.setHeader("Transfer-Encoding", coding + ", chunked");
                        if (forwarding == Forwarding.CODED_REQUEST_WITH_TRAILERS) {
                            response.setHeader("Trailer", "X-End, Authentication-Info");
                            base.getResponse().setTrailers(() -> {
                                HttpFields fields = new HttpFields();
                                fields.add("X-End", "response");
                                AUTHENTICATION_INFO.forEach(value -> fields.add("Authentication-Info", value));
                                return fields;
                            });
                        }
                        response.getOutputStream().write(encoded);
                    } catch (Throwable failure) {
                        errors.add(failure);
                        response.setStatus(500);
                    } finally {
                        base.setHandled(true);
                    }
                }
            });

            try {
                this.origin.start();
                this.originPort = connector.getLocalPort();

                this.client = this.manager.connectSync(new InetSocketAddress("localhost", this.originPort), ctx -> {
                    addTls(ctx, false);
                    ctx.addLast("http", limits(), new HttpClientDuplex());
                    ctx.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", limits(), (ProtoHandler<FullHttpResponse, Object>) (context, src, dst) -> {
                        while (src.hasMore()) {
                            if (forwarding == Forwarding.DATE) {
                                this.responseTimes.add(Instant.now());
                            }
                            this.responses.add(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    });
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> this.errors.add(p.getError()));
                }, TcpProvider.newConfig());
                if (tls != null) {
                    assertTrue(waitUntil(() -> this.client.findProtoContext(SslContext.class).isReady(), 5000), "origin TLS: " + this.errors);
                }

                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    this.incomingConnections.incrementAndGet();
                    addTls(ctx, true);
                    ctx.addLast("http", limits(), new HttpServerDuplex());
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> this.errors.add(p.getError()));
                    if (forwarding == Forwarding.EXPECT_RELAY) {
                        ctx.addLastDecoder("capture", limits(), (ProtoHandler<HttpObject, Object>) (context, src, dst) -> {
                            this.incoming = (NetChannel) context.getChannel();
                            while (src.hasMore()) {
                                this.fragments.add(src.takeMessage());
                            }
                            return ProtoStatus.Next;
                        });
                        return;
                    }
                    ctx.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", limits(), (ProtoHandler<FullHttpRequest, Object>) (context, src, dst) -> {
                        this.incoming = (NetChannel) context.getChannel();
                        while (src.hasMore()) {
                            this.requests.add(src.takeMessage());
                        }

                        return ProtoStatus.Next;
                    });
                }, TcpProvider.newConfig()).getListenPort();
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
                HttpObject fragment;
                while ((fragment = this.fragments.poll()) != null) {
                    fragment.release();
                }
                FullHttpRequest request;
                while ((request = this.requests.poll()) != null) {
                    request.release();
                }
                FullHttpResponse response;
                while ((response = this.responses.poll()) != null) {
                    response.release();
                }
            } finally {
                this.origin.stop();
                this.origin.join();
            }
            if (!this.errors.isEmpty()) {
                throw new AssertionError("transfer forwarding peer failure", this.errors.peek());
            }
        }
    }

    private static ParsedResponse readResponse(Socket peer) throws IOException {
        return readResponse(peer, org.eclipse.jetty.http.HttpVersion.HTTP_1_1);
    }

    private static ParsedResponse readResponse(Socket peer, org.eclipse.jetty.http.HttpVersion expectedVersion) throws IOException {
        ParsedResponse response = new ParsedResponse(expectedVersion);
        HttpParser parser = new HttpParser(response);
        byte[] buffer = new byte[257];

        while (!response.complete) {
            int count = peer.getInputStream().read(buffer);
            assertTrue(count > 0, "message ended before its terminator");
            ByteBuffer data = ByteBuffer.wrap(buffer, 0, count);
            while (data.hasRemaining()) {
                int before = data.position();
                parser.parseNext(data);

                assertTrue(before < data.position(), "Jetty response parser made no progress");
                assertFalse(response.complete && data.hasRemaining(), "unexpected bytes after the response");
            }
        }

        return response;
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final org.eclipse.jetty.http.HttpVersion expectedVersion;
        private final ByteArrayOutputStream              body     = new ByteArrayOutputStream();
        private final HttpFields                         headers  = new HttpFields();
        private final HttpFields                         trailers = new HttpFields();
        private       int                                status;
        private       boolean                            complete;

        private ParsedResponse(org.eclipse.jetty.http.HttpVersion expectedVersion) {
            this.expectedVersion = expectedVersion;
        }

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            assertEquals(this.expectedVersion, version);
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            this.headers.add(field);
        }

        @Override
        public void parsedTrailer(HttpField field) {
            this.trailers.add(field);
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
            this.complete = true;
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
