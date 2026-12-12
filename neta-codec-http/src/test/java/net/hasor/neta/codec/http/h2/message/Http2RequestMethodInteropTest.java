/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HostPortHttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.GoAwayFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.Connection;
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

@ParameterizedClass(name = "transport={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2RequestMethodInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> modes() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                result.add(new Object[] { transport, oneSlot });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;

    public Http2RequestMethodInteropTest(String transport, boolean oneSlot) {
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void encodedBatchConversionFailureClosesStatefulConnection() throws Exception {
        try (Peer peer = new Peer(false, true)) {
            peer.exchange(1, "GET", "", false, false);
            peer.healthy();
            IllegalStateException failure = new IllegalStateException("injected after protocol encoding");
            DefaultFullHttpRequest request = full("GET", ByteBuf.EMPTY, 3);
            request.addHeader("x-new-dictionary-entry", "lost-encoded-value");
            synchronized (peer.channel) {
                peer.conversionFailure.set(failure);
                Future<?> sent = peer.channel.sendData(request);
                assertTrue(sent.isDone());
                assertSame(failure, sent.getCause());
                assertNull(peer.conversionFailure.get(), "fault must be consumed by encoded output");
                assertNotNull(peer.conversionBuffer);
                assertEquals(1, peer.conversionBuffer.refCnt(), "only test observer retains failed output");
                assertTrue(peer.channel.isClose(), "lost encoded output must terminate the connection");
                DefaultFullHttpRequest next = full("GET", ByteBuf.EMPTY, 5);
                try {
                    Future<?> rejected = peer.channel.sendData(next);
                    assertTrue(rejected.isDone());
                    assertInstanceOf(SoCloseException.class, rejected.getCause(), String.valueOf(rejected.getCause()));
                } finally {
                    next.release();
                }
            }
            peer.channel.close().get(5, TimeUnit.SECONDS);

            assertTrue(peer.transportClosed.await(5, TimeUnit.SECONDS), "Jetty must observe transport closure");
            assertFalse(peer.seen.containsKey(5));
        }
        try (Peer successor = new Peer()) {
            successor.exchange(1, "GET", "", false, false);
            successor.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localResetCallbackCanCloseWithoutAnEncoderFailure() throws Exception {
        for (boolean staged : new boolean[] { false, true }) {
            try (Peer peer = new Peer(true)) {
                peer.exchange(1, "GET", "", false, false);
                ByteBuf body = staged ? null : ascii("abc");
                if (body != null) {
                    body.retain();
                }
                try {
                    HttpObject[] objects;
                    if (staged) {
                        DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
                        start.scheme("https");
                        start.streamId(3);
                        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                        fields.addHeader("x-invalid", "\u0000");
                        fields.streamId(3);
                        objects = new HttpObject[] { start, fields };
                    } else {
                        FullHttpRequest request = full("POST", body, 3);
                        request.addHeader("x-invalid", "\u0000");
                        objects = new HttpObject[] { request };
                    }
                    try {
                        for (HttpObject object : objects)
                            peer.channel.sendData(object).get(5, TimeUnit.SECONDS);
                    } catch (java.util.concurrent.ExecutionException expectedClose) { /* Close may fail the send before its callback returns. */ }
                    peer.closeEncodingCompleted.get(5, TimeUnit.SECONDS);
                    peer.rejected(3);

                    assertTrue(peer.channel.isClose());
                    assertTrue(peer.encodeFailures.isEmpty(), "encoder failed after reset callback: " + peer.encodeFailures);
                    assertFalse(peer.seen.containsKey(3));
                    if (body != null) {
                        assertEquals(1, body.refCnt());
                    }
                } finally {
                    if (body != null) {
                        body.release();
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsContentWithoutTypeNeverReachesJetty() throws Exception {
        try (Peer peer = new Peer()) {
            peer.send(full("OPTIONS", ascii("x"), 1));
            peer.rejected(1);
            peer.exchange(3, "GET", "", false, false);
            assertFalse(peer.seen.containsKey(1));

            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsContentTypesPreserveNativeStreamsAndDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (String type : new String[] { "", "text", "text/plain; a=", "text/plain, text/html" }) {
                FullHttpRequest invalid = full("OPTIONS", ascii("x"), id);
                invalid.addHeader("content-type", type);
                peer.send(invalid);
                peer.rejected(id);
                peer.exchange(id + 2, "OPTIONS", "typed", false, true, "/trace", "text/plain; charset=utf-8");
                assertFalse(peer.seen.containsKey(id));
                id += 4;
            }
            peer.exchange(id, "OPTIONS", "staged", true, false, "/trace", "application/octet-stream");
            peer.start(id + 2, "OPTIONS", null);
            peer.send(new DefaultLastHttpContent(ascii("invalid")).streamId(id + 2));
            peer.rejected(id + 2);
            peer.exchange(id + 4, "options", "extension", false, true);
            Observed rejected = peer.seen.get(id + 2);
            assertNotNull(rejected);
            assertEquals(0, rejected.body.size());
            assertFalse(rejected.ended);

            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedNativePathsAreRejectedLocallyBeforeJettyPublication() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String path : new String[] { "/%GG", "/%", "/a\\b", "/[x]", "/\u00e9", "/?x=[y]" }) {
                    if (staged) {
                        peer.start(id, "GET", null, path);
                    } else {
                        DefaultFullHttpRequest request = full("GET", ByteBuf.EMPTY, id);
                        request.uri(path);
                        peer.send(request);
                    }
                    peer.rejected(id);
                    peer.exchange(id + 2, "GET", "", false, false, "/a%2Fb?x=%20");
                    assertFalse(peer.seen.containsKey(id), path);
                    id += 4;
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativePeersPreserveValidEncodedPathsInBothDirections() throws Exception {
        String[] paths = { "/a%2Fb?x=%20", "/?", "//ordinary/path", "/%5Bx%5D", "/%C3%A9" };
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String path : paths) {
                    peer.exchange(id, "GET", "", staged, false, path);
                    id += 2;
                }
            }
            peer.healthy();
        }
        try (ServerPeer peer = new ServerPeer()) {
            for (boolean staged : new boolean[] { false, true }) {
                for (String path : paths)
                    peer.exchange("GET", path, staged);
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidAuthoritiesAreRejectedLocallyBeforeNativeJettyPublication() throws Exception {
        rejectedAuthority("GET", new String[] { "bad host", "[::1", "example.test:abc", "%GG", "", ":80" });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidConnectPortsAreRejectedLocallyBeforeNativeJettyPublication() throws Exception {
        rejectedAuthority("CONNECT", new String[] { "example.test", "example.test:", "[::1]", "example.test:0", "example.test:65536" });
    }

    private void rejectedAuthority(String method, String[] authorities) throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String authority : authorities) {
                    DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.valueOf(method), StringUtils.equals(method, "CONNECT") ? authority : "/");
                    if (!StringUtils.equals(method, "CONNECT")) {
                        line.scheme("http");
                    }
                    line.streamId(id);
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader(":authority", authority).addHeader("x-shared", "dictionary-value").streamId(id);
                    if (staged) {
                        peer.send(line);
                        peer.send(fields);
                    } else {
                        FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
                        fields.release();
                        peer.send(request);
                    }
                    peer.rejected(id);
                    peer.exchange(id + 2, "GET", "", false, false);
                    assertFalse(peer.seen.containsKey(id), authority);
                    id += 4;
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyLegacyConnectWithSchemeAndPathIsRejected() throws Exception {
        try (ServerPeer peer = new ServerPeer()) {
            for (String authority : new String[] { "example.test:1", "example.test:65535", "[::1]:443" }) {
                HttpFields fields = new HttpFields();
                fields.put("x-shared", "dictionary-value");
                MetaData.Request metadata = new MetaData.Request("CONNECT", (String) null, new HostPortHttpField(authority), null, org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
                Reply reply = new Reply();
                FuturePromise<Stream> opened = new FuturePromise<>();
                peer.session.newStream(new HeadersFrame(metadata, null, true), opened, reply);
                reply.stream = opened.get(5, TimeUnit.SECONDS);

                // Jetty 9.4's request encoder unconditionally adds :scheme and :path, including CONNECT.
                assertEquals((int) Http2ErrorCode.PROTOCOL_ERROR, reply.reset.get(5, TimeUnit.SECONDS).intValue());
                assertTrue(peer.requests.isEmpty());
                peer.exchange("GET", "/following", false);
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeHttp1AbsoluteTargetTranslationPreservesControlDataAfterSourceRelease() throws Throwable {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (String[] sample : new String[][] { { "GET", "http://actual.test/path?query", "http", "actual.test", "/path?query" }, { "GET", "https://[2001:db8::1]:8443", "https", "[2001:db8::1]:8443", "/" }, { "GET", "http://actual.test/path?query", "http", "actual.test", "/path?query", "ACTUAL.test:080" }, { "GET", "https://actual.test/path", "https", "actual.test", "/path", "%61ctual.test:00443" }, { "GET", "https://[2001:db8::1]:8443", "https", "[2001:db8::1]:8443", "/", "[2001:0DB8:0:0:0:0:0:1]:08443" }, { "GET", "http://actual.test?", "http", "actual.test", "/?" },
                            { "OPTIONS", "http://actual.test", "http", "actual.test", "*" } }) {
                        VirtualPipe input = openVirtualPipe(peer.manager, ctx -> {
                            ctx.addLast("http", new HttpServerDuplex());
                            ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                        }, VrtSoConfig.asServer());
                        List<HttpObject> decoded = receiveAndIntBound(input, ascii(sample[0] + " " + sample[1] + " " + version.text() + "\r\nHost: ignored.test\r\nX-Shared: dictionary-value\r\nX-Forwarded-Proto: ignored\r\n\r\n"));

                        try {
                            FullHttpRequest original = (FullHttpRequest) decoded.get(0);
                            assertFalse(original.isBad(), original.badReason());
                            DefaultHttpRequest line = new DefaultHttpRequest(original);
                            line.streamId(id);
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            fields.appendHeaders(original).streamId(id);
                            if (sample.length > 5) {
                                fields.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, sample[5]);
                            }
                            free(decoded);
                            decoded.clear();
                            if (staged) {
                                peer.send(line);
                                peer.send(fields);
                                peer.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
                            } else {
                                FullHttpRequest copy = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
                                fields.release();
                                peer.send(copy);
                            }
                            FullHttpResponse response = peer.responses.poll(5, TimeUnit.SECONDS);
                            assertNotNull(response, "target=" + sample[1] + ", resets=" + peer.resets + ", errors=" + peer.errors);
                            try {
                                assertEquals(200, response.status().code());
                                assertEquals(id, response.streamId());
                                Observed observed = peer.seen.get(id);
                                assertNotNull(observed);
                                assertEquals(sample[0], observed.method);
                                assertEquals(sample[2], observed.scheme);
                                assertEquals(sample[3], observed.authority);
                                assertEquals(sample[4], observed.target);
                                assertEquals("ignored", observed.proxy);
                                assertEquals(sample[0] + "|", utf8(response.content()));
                            } finally {
                                response.release();
                            }
                        } finally {
                            free(decoded);
                            free(receiveAndOutBound(input));
                            input.channel().closeNow();
                        }
                        id += 2;
                    }
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void missingTargetSchemeNeverReachesJettyAndExplicitFollowingRequestSucceeds() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/missing");
                line.streamId(id);
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value").streamId(id);
                if (staged) {
                    peer.send(line);
                    peer.send(fields);
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
                    fields.release();
                    peer.send(request);
                }
                peer.rejected(id);
                assertFalse(peer.seen.containsKey(id));
                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next");
                next.scheme("http").streamId(id + 2);
                next.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value");
                peer.send(next);
                FullHttpResponse response = peer.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, peer.errors.toString());
                try {
                    assertEquals(id + 2, response.streamId());
                    assertEquals(200, response.status().code());
                    assertEquals("http", peer.seen.get(id + 2).scheme);
                } finally {
                    response.release();
                }
                id += 4;
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidSchemeIsNotNormalizedOrHiddenBeforeJettyReceivesIt() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String[] sample : new String[][] { { "/invalid", "\u212A", null }, { "/invalid", null, "\u212A" }, { "/invalid", "k", "\u212A" }, { "k://localhost/invalid", "\u212A", null }, { "k://localhost/invalid", null, "\u212A" } }) {
                    HttpVersion version = sample[0].startsWith("/") ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
                    DefaultHttpRequest line = new DefaultHttpRequest(version, HttpMethod.GET, sample[0]);
                    line.scheme(sample[1], true).streamId(id);
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value").streamId(id);
                    if (sample[2] != null) {
                        fields.addHeader(":scheme", sample[2], true);
                    }
                    ByteBuf body = staged ? null : ascii("x");
                    if (body != null) {
                        body.retain();
                    }
                    try {
                        if (staged) {
                            peer.send(line);
                            peer.send(fields);
                        } else {
                            FullHttpRequest request = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, body);
                            fields.release();
                            peer.send(request);
                        }
                        peer.rejected(id);
                        assertFalse(peer.seen.containsKey(id));
                        if (body != null) {
                            assertEquals(1, body.refCnt());
                        }
                    } finally {
                        if (body != null) {
                            body.release();
                        }
                    }
                    FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next");
                    next.scheme("HtTp", true).streamId(id + 2);
                    next.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value");
                    peer.send(next);
                    FullHttpResponse response = peer.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(response, "errors=" + peer.errors + ", resets=" + peer.resets);
                    try {
                        assertEquals(id + 2, response.streamId());
                        assertEquals(200, response.status().code());
                        assertEquals("http", peer.seen.get(id + 2).scheme);
                    } finally {
                        response.release();
                    }
                    id += 4;
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullInvalidTraceNeverReachesJettyAndFollowingStreamsStillWork() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean declared : new boolean[] { false, true }) {
                ByteBuf content = ascii("x");
                DefaultFullHttpRequest request = full("TRACE", content, id);
                if (declared) {
                    request.addHeader("content-length", "1");
                }
                peer.send(request);
                peer.rejected(id);
                assertTrue(content.isFree());
                peer.exchange(id + 2, "TRACE", "", false, false);
                peer.exchange(id + 4, "POST", "healthy", true, true);
                assertFalse(peer.seen.containsKey(id), "invalid full headers must not reach the peer");
                id += 6;
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void traceCredentialsDoNotEnterSharedCompressionOrFollowingStreams() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (String name : new String[] { "Authorization", "pRoXy-AuThOrIzAtIoN", "cOoKiE" }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (boolean trailer : new boolean[] { false, true }) {
                        if (!staged) {
                            DefaultFullHttpRequest request = full("TRACE", ByteBuf.EMPTY, id);
                            (trailer ? request.trailingHeaders() : request).addHeader(name, "private-test-value");
                            peer.send(request);
                        } else if (trailer) {
                            peer.start(id, "TRACE", null);
                            final int stream = id;
                            assertTrue(waitUntil(() -> peer.seen.containsKey(stream), 5000), peer.errors.toString());
                            peer.send(new DefaultTrailerHttpHeaders().addHeader(name, "private-test-value").streamId(id));
                        } else {
                            peer.send(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.TRACE, "/trace").scheme("https").streamId(id));
                            peer.send(new DefaultLastHttpHeaders().addHeader("host", "localhost").addHeader("x-shared", "dictionary-value").addHeader(name, "private-test-value").streamId(id));
                        }
                        peer.rejected(id);
                        peer.exchange(id + 2, "TRACE", "", false, false);
                        peer.exchange(id + 4, "POST", "healthy", true, true);
                        if (staged && trailer) {
                            Observed observed = peer.seen.get(id);
                            assertTrue(observed.reset.await(5, TimeUnit.SECONDS), peer.errors.toString());
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, observed.resetCode);
                            assertFalse(observed.ended);
                        } else {
                            assertFalse(peer.seen.containsKey(id));
                        }
                        id += 6;
                    }
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stagedDeclaredContentIsRejectedBeforeInitialHeadersReachJetty() throws Exception {
        try (Peer peer = new Peer()) {
            peer.start(1, "TRACE", "1");
            peer.rejected(1);
            peer.exchange(3, "TRACE", "", true, true);
            peer.exchange(5, "POST", "healthy", false, true);
            assertFalse(peer.seen.containsKey(1));

            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stagedActualContentResetsOnlyItsStreamWithoutSendingInvalidData() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean last : new boolean[] { false, true }) {
                peer.start(id, "TRACE", null);
                final int stream = id;
                assertTrue(waitUntil(() -> peer.seen.containsKey(stream), 5000), peer.errors.toString());
                peer.send(new DefaultHttpContent(ByteBuf.EMPTY).streamId(id));
                ByteBuf content = ascii("x");
                peer.send((last ? new DefaultLastHttpContent(content) : new DefaultHttpContent(content)).streamId(id));
                peer.rejected(id);
                assertTrue(content.isFree());
                Observed rejected = peer.seen.get(id);
                assertTrue(rejected.reset.await(5, TimeUnit.SECONDS), peer.errors.toString());
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, rejected.resetCode);
                assertFalse(rejected.ended);
                assertEquals(0, rejected.body.size());
                peer.exchange(id + 2, "TRACE", "", false, false);
                peer.exchange(id + 4, "POST", "healthy", true, true);
                id += 6;
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyTraceFullAndStagedAcceptsJettyResponseContent() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (boolean declared : new boolean[] { false, true }) {
                    peer.exchange(id, "TRACE", "", staged, declared);
                    id += 2;
                }
            }
            peer.exchange(id, "POST", "healthy", false, true);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lowercaseExtensionIsNotSubjectToTraceContentRestriction() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange(1, "trace", "extension", false, true);
            peer.exchange(3, "trace", "extension", true, true);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsAsteriskAndResourcePathsStayDistinctAtTheNativePeer() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String target : new String[] { "*", "/", "/?", "/path?x=%2F" }) {
                    peer.exchange(id, "OPTIONS", "", staged, false, target);
                    id += 2;
                }
            }
            peer.exchange(id, "POST", "healthy", true, true);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asteriskOnOtherMethodsIsRejectedBeforeJettyAndSiblingsContinue() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (String method : new String[] { "GET", "options" }) {
                for (boolean staged : new boolean[] { false, true }) {
                    if (staged) {
                        peer.start(id, method, null, "*");
                    } else {
                        DefaultFullHttpRequest request = full(method, ByteBuf.EMPTY, id);
                        request.uri("*");
                        peer.send(request);
                    }
                    peer.rejected(id);
                    peer.exchange(id + 2, "OPTIONS", "", false, false, "*");
                    peer.exchange(id + 4, "POST", "healthy", true, true);
                    assertFalse(peer.seen.containsKey(id), "invalid asterisk headers reached Jetty");
                    id += 6;
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyOptionsTargetsReachNetaWithoutNormalization() throws Exception {
        try (ServerPeer peer = new ServerPeer()) {
            for (boolean staged : new boolean[] { false, true }) {
                for (String target : new String[] { "*", "/", "/?", "/path?x=%2F" }) {
                    peer.exchange("OPTIONS", target, staged);
                }
            }
            peer.exchange("GET", "/healthy", false);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyInvalidAsteriskGetsAStreamErrorAndSiblingsSurvive() throws Exception {
        try (ServerPeer peer = new ServerPeer()) {
            for (String method : new String[] { "GET", "options" }) {
                Reply reply = peer.start(method, "*", false);
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, (long) reply.reset.get(5, TimeUnit.SECONDS));
                assertEquals(-1, reply.status);
                assertEquals(0, reply.body.size());
                peer.exchange("OPTIONS", "*", false);
                peer.exchange("GET", "/healthy", true);
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionNominatedTrailersAreNotForwardedToJetty() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                    for (boolean nominated : new boolean[] { true, false }) {
                        ByteBuf body = ascii("abc");
                        DefaultFullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/translate", body);
                        request.scheme("https").streamId(id);
                        request.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value").addHeader("content-length", "3");
                        request.addHeader("Connection", nominated ? " , X-Hop, \tX-Second ,, " : " , \t , ");
                        if (nominated) {
                            request.addHeader("cOnNeCtIoN", "X-HOP");
                        }
                        request.addHeader("x-hop", "initial");
                        request.trailingHeaders().addHeader("X-Hop", "private", true).addHeader("x-second", "private").addHeader("x-end", "visible", true);
                        if (staged) {
                            DefaultHttpRequest line = new DefaultHttpRequest(request);
                            HttpHeaders fields = new DefaultLastHttpHeaders().appendHeaders(request);
                            HttpHeaders trailers = new DefaultTrailerHttpHeaders().appendHeaders(request.trailingHeaders());
                            fields.streamId(id);
                            trailers.streamId(id);
                            body.retain();
                            request.release();
                            peer.send(line);
                            peer.send(fields);
                            peer.send(new DefaultHttpContent(body).streamId(id));
                            peer.send(trailers);
                            peer.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
                        } else {
                            peer.send(request);
                        }
                        FullHttpResponse response = peer.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(response, peer.errors.toString());
                        try {
                            assertFalse(response.isBad(), response.badReason());
                            assertEquals(id, response.streamId());
                            assertEquals("POST|abc", utf8(response.content()));
                            Observed seen = peer.seen.get(id);
                            assertEquals(nominated ? null : "initial", seen.hop);
                            assertNotNull(seen.trailers);
                            assertEquals(nominated ? null : "private", seen.trailers.get("x-hop"));
                            assertEquals(nominated ? null : "private", seen.trailers.get("x-second"));
                            assertEquals("visible", seen.trailers.get("x-end"));
                            assertEquals(0, body.refCnt());
                        } finally {
                            response.release();
                        }
                        id += 2;
                    }
                }
            }
            peer.exchange(id, "POST", "healthy", true, true);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidConnectionOptionsNeverReachJettyAndSuccessorsRemainUsable() throws Exception {
        try (Peer peer = new Peer()) {
            int id = 1;
            for (boolean staged : new boolean[] { false, true }) {
                for (String option : new String[] { "\u212A-Hop", "\u000bX-Hop", "\"X-Hop\"", "X-Hop;foo", "X Hop", "X-Hop\u007f", "X-Hop\u00a0", "X-Hop\r\n", ":authority", "X-Hop/next" }) {
                    ByteBuf body = ascii("abc");
                    body.retain();
                    DefaultFullHttpRequest request = full("POST", body, id);
                    request.protocolVersion(HttpVersion.HTTP_1_1);
                    request.addHeader("Connection", "X-First").addHeader("connection", option);
                    request.addHeader("k-hop", "must-not-be-aliased").addHeader("x-hop", "must-not-be-trimmed");
                    try {
                        if (staged) {
                            DefaultHttpRequest line = new DefaultHttpRequest(request);
                            HttpHeaders fields = new DefaultLastHttpHeaders().appendHeaders(request);
                            fields.streamId(id);
                            request.release();
                            peer.send(line);
                            peer.send(fields);
                        } else {
                            peer.send(request);
                        }
                        peer.rejected(id);

                        assertFalse(peer.seen.containsKey(id), "invalid source reached the native peer");
                        assertEquals(1, body.refCnt());
                    } finally {
                        body.release();
                    }
                    peer.exchange(id + 2, "POST", "healthy", staged, true);
                    id += 4;
                }
            }
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionNominatedResponseTrailersAreNotForwardedToJetty() throws Exception {
        try (ServerPeer peer = new ServerPeer()) {
            for (boolean staged : new boolean[] { false, true }) {
                for (boolean nominated : new boolean[] { true, false }) {
                    Reply reply = peer.start("GET", "/translated-response", false);
                    FullHttpRequest request = peer.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, peer.errors.toString());
                    try {
                        long id = request.streamId();
                        ByteBuf body = ascii("abc");
                        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
                        response.streamId(id);
                        response.addHeader("content-length", "3").addHeader("x-hop", "initial");
                        response.addHeader("Connection", nominated ? " , X-Hop, \tX-Second ,, " : " , \t , ");
                        if (nominated) {
                            response.addHeader("cOnNeCtIoN", "X-HOP");
                        }
                        response.trailingHeaders().addHeader("X-Hop", "private", true).addHeader("x-second", "private").addHeader("x-end", "visible", true);
                        if (staged) {
                            DefaultHttpResponse line = new DefaultHttpResponse(response);
                            HttpHeaders fields = new DefaultLastHttpHeaders().appendHeaders(response);
                            HttpHeaders trailers = new DefaultTrailerHttpHeaders().appendHeaders(response.trailingHeaders());
                            fields.streamId(id);
                            trailers.streamId(id);
                            body.retain();
                            response.release();
                            for (HttpObject part : new HttpObject[] { line, fields, new DefaultHttpContent(body).streamId(id), trailers, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id) }) {
                                peer.channel.sendData(part).get(5, TimeUnit.SECONDS);
                            }
                        } else {
                            peer.channel.sendData(response).get(5, TimeUnit.SECONDS);
                        }

                        assertEquals("abc", reply.complete.get(5, TimeUnit.SECONDS));
                        assertEquals(200, reply.status);
                        assertFalse(reply.reset.isDone());
                        assertEquals(nominated ? null : "initial", reply.fields.get("x-hop"));
                        assertNotNull(reply.trailers);
                        assertEquals(nominated ? null : "private", reply.trailers.get("x-hop"));
                        assertEquals(nominated ? null : "private", reply.trailers.get("x-second"));
                        assertEquals("visible", reply.trailers.get("x-end"));
                        assertEquals(0, body.refCnt());
                    } finally {
                        request.release();
                    }
                }
            }
            peer.exchange("GET", "/healthy", true);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidResponseConnectionOptionsResetOnlyTheirNativeStream() throws Exception {
        try (ServerPeer peer = new ServerPeer()) {
            for (boolean staged : new boolean[] { false, true }) {
                for (String option : new String[] { "\u212A-Hop", "\u000bX-Hop", "\"X-Hop\"", "X-Hop;foo", "X Hop", "X-Hop\u007f", "X-Hop\u00a0", "X-Hop\r\n", ":authority", "X-Hop/next" }) {
                    Reply reply = peer.start("GET", "/invalid-response", false);
                    FullHttpRequest request = peer.requests.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, peer.errors.toString());
                    ByteBuf body = ascii("abc");
                    body.retain();
                    try {
                        long id = request.streamId();
                        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
                        response.streamId(id);
                        response.addHeader("Connection", "X-First").addHeader("connection", option);
                        response.addHeader("k-hop", "must-not-be-aliased").addHeader("x-hop", "must-not-be-trimmed");
                        if (staged) {
                            DefaultHttpResponse line = new DefaultHttpResponse(response);
                            HttpHeaders fields = new DefaultLastHttpHeaders().appendHeaders(response);
                            fields.streamId(id);
                            response.release();
                            peer.channel.sendData(line).get(5, TimeUnit.SECONDS);
                            peer.channel.sendData(fields).get(5, TimeUnit.SECONDS);
                        } else {
                            peer.channel.sendData(response).get(5, TimeUnit.SECONDS);
                        }

                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, (long) reply.reset.get(5, TimeUnit.SECONDS));
                        assertEquals(-1, reply.status);
                        assertEquals(0, reply.body.size());
                        assertFalse(reply.complete.isDone());
                        assertEquals(1, body.refCnt());
                    } finally {
                        body.release();
                        request.release();
                    }
                    peer.exchange("GET", "/healthy", staged);
                }
            }
            peer.healthy();
        }
    }

    private static DefaultFullHttpRequest full(String method, ByteBuf content, int id) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.valueOf(method), "/trace", content);
        request.scheme("https");
        request.streamId(id);
        request.addHeader("host", "localhost");
        request.addHeader("x-shared", "dictionary-value");
        return request;
    }

    private static final class Observed {
        final    String                method;
        final    String                target;
        final    String                scheme;
        final    String                authority;
        final    String                proxy;
        final    String                hop;
        volatile HttpFields            trailers;
        final    ByteArrayOutputStream body      = new ByteArrayOutputStream();
        final    CountDownLatch        reset     = new CountDownLatch(1);
        volatile int                   resetCode = -1;
        volatile boolean               ended;

        private Observed(MetaData.Request request) {
            this.method = request.getMethod();
            this.target = request.getURI().getPathQuery();
            this.scheme = request.getURI().getScheme();
            this.authority = request.getURI().getAuthority();
            this.proxy = request.getFields().get("x-forwarded-proto");
            this.hop = request.getFields().get("x-hop");
        }
    }

    private static final class Reply extends Stream.Listener.Adapter {
        final    ByteArrayOutputStream      body     = new ByteArrayOutputStream();
        final    CompletableFuture<String>  complete = new CompletableFuture<>();
        final    CompletableFuture<Integer> reset    = new CompletableFuture<>();
        volatile int                        status   = -1;
        volatile HttpFields                 fields;
        volatile HttpFields                 trailers;
        Stream stream;

        @Override
        public void onHeaders(Stream stream, HeadersFrame frame) {
            if (frame.getMetaData() instanceof MetaData.Response) {
                this.status = ((MetaData.Response) frame.getMetaData()).getStatus();
                this.fields = frame.getMetaData().getFields();
            } else {
                this.trailers = frame.getMetaData().getFields();
            }
            if (frame.isEndStream()) {
                this.complete.complete(this.body.toString(StandardCharsets.US_ASCII));
            }
        }

        @Override
        public void onData(Stream stream, DataFrame frame, Callback callback) {
            byte[] bytes = new byte[frame.getData().remaining()];
            frame.getData().get(bytes);
            this.body.writeBytes(bytes);
            callback.succeeded();
            if (frame.isEndStream()) {
                this.complete.complete(this.body.toString(StandardCharsets.US_ASCII));
            }
        }

        @Override
        public void onReset(Stream stream, ResetFrame frame) {
            this.reset.complete(frame.getError());
        }
    }

    private final class ServerPeer implements AutoCloseable {
        final NetManager                           manager  = new NetManager();
        final HTTP2Client                          client   = new HTTP2Client();
        final LinkedBlockingQueue<FullHttpRequest> requests = new LinkedBlockingQueue<>();
        final Queue<Throwable>                     errors   = new ConcurrentLinkedQueue<>();
        final CompletableFuture<NetChannel>        accepted = new CompletableFuture<>();
        final InteropTls                           tls;
        NetChannel channel;
        Session    session;
        int        port;
        volatile boolean closing;

        private ServerPeer() throws Exception {
            this.tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                NetListen listen = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (this.tls != null) {
                        SslConfig ssl = this.tls.netaConfig(true, "h2");
                        ssl.setProtocols(new String[] { transport });
                        ctx.addLast("tls", limits, new SslDuplex(ssl));
                    }

                    ctx.addLast("frames", limits, new Http2FrameDuplex(true));
                    ctx.addLast("messages", limits, new Http2ObjectDuplex(true));
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", limits, new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onInit(String name, int poolSize, ProtoContext context) {
                            accepted.complete((NetChannel) context.getChannel());
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            if (tls != null && src.hasMore()) {
                                assertTrue(context.context(SslContext.class).isReady(), "request delivered before TLS handshake completed");
                                assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                            }
                            while (src.hasMore()) {
                                requests.add(src.takeMessage());
                            }

                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                            errors.add(failure);
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig());
                this.port = ((InetSocketAddress) listen.getLocalAddr()).getPort();
                this.client.setProtocols(List.of("h2"));
                SslContextFactory.Client ssl = null;
                if (this.tls != null) {
                    ssl = new SslContextFactory.Client();
                    ssl.setSslContext(this.tls.clientContext);
                    ssl.setIncludeProtocols(transport);
                    ssl.setEndpointIdentificationAlgorithm("HTTPS");
                    this.client.addBean(ssl);
                }
                this.client.start();
                FuturePromise<Session> connected = new FuturePromise<>();
                this.client.connect(ssl, new InetSocketAddress("localhost", this.port), new Session.Listener.Adapter() {
                    @Override
                    public void onFailure(Session session, Throwable failure) {
                        if (!closing) {
                            errors.add(failure);
                        }
                    }

                    @Override
                    public void onGoAway(Session session, GoAwayFrame frame) {
                        if (!closing) {
                            errors.add(new AssertionError("unexpected GOAWAY: " + frame));
                        }
                    }
                }, connected);
                this.session = connected.get(5, TimeUnit.SECONDS);
                this.channel = this.accepted.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private Reply start(String method, String target, boolean staged) throws Exception {
            HttpFields fields = new HttpFields();
            fields.put("x-shared", "dictionary-value");
            MetaData.Request request = new MetaData.Request(method, this.tls == null ? "http" : "https", new HostPortHttpField("localhost:" + this.port), target, org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
            assertEquals(target, request.getURI().getPathQuery(), "native request construction changed the target");
            Reply reply = new Reply();
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(request, null, !staged), opened, reply);
            reply.stream = opened.get(5, TimeUnit.SECONDS);
            if (staged) {
                CompletableFuture<Void> sent = new CompletableFuture<>();
                reply.stream.data(new DataFrame(reply.stream.getId(), ByteBuffer.allocate(0), true), Callback.from(() -> sent.complete(null), sent::completeExceptionally));
                sent.get(5, TimeUnit.SECONDS);
            }
            return reply;
        }

        private void exchange(String method, String target, boolean staged) throws Exception {
            Reply reply = start(method, target, staged);
            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, "missing request: " + this.errors);
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(reply.stream.getId(), request.streamId());
                assertEquals(method, request.method().name());
                assertEquals(target, request.uri());
                assertEquals(HttpVersion.HTTP_2_0, request.protocolVersion());
                assertEquals("dictionary-value", request.getString("x-shared"));
                assertEquals(0, request.content().readableBytes());
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ascii(method + "|" + target));
                response.streamId(request.streamId());
                response.addHeader("content-length", Integer.toString(response.content().readableBytes()));
                this.channel.sendData(response).get(5, TimeUnit.SECONDS);

                assertEquals(method + "|" + target, reply.complete.get(5, TimeUnit.SECONDS));
                assertEquals(200, reply.status);
                assertFalse(reply.reset.isDone());
            } finally {
                request.release();
            }
        }

        private void healthy() {
            if (!this.errors.isEmpty()) {
                AssertionError failure = new AssertionError("Neta server or native Jetty client failed");
                this.errors.forEach(failure::addSuppressed);
                throw failure;
            }

            assertTrue(this.requests.isEmpty());
            assertFalse(this.channel.isClose());
            assertFalse(this.session.isClosed());
        }

        @Override
        public void close() throws Exception {
            this.closing = true;
            try {
                this.client.stop();
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    free(this.requests);
                }
            }
        }
    }

    private final class Peer implements AutoCloseable {
        final NetManager                             manager                = new NetManager();
        final Server                                 server                 = new Server();
        final Map<Integer, Observed>                 seen                   = new ConcurrentHashMap<>();
        final Queue<Throwable>                       errors                 = new ConcurrentLinkedQueue<>();
        final Queue<Throwable>                       encodeFailures         = new ConcurrentLinkedQueue<>();
        final CompletableFuture<Void>                closeEncodingCompleted = new CompletableFuture<>();
        final LinkedBlockingQueue<Http2ResetEvent>   resets                 = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<FullHttpResponse>  responses              = new LinkedBlockingQueue<>();
        final CompletableFuture<Session>             connected              = new CompletableFuture<>();
        final CountDownLatch                         transportClosed        = new CountDownLatch(1);
        final AtomicReference<IllegalStateException> conversionFailure      = new AtomicReference<>();
        ByteBuf    conversionBuffer;
        NetChannel channel;
        volatile boolean closing;

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean closeOnReset) throws Exception {
            this(closeOnReset, false);
        }

        private Peer(boolean closeOnReset, boolean conversionFaults) throws Exception {
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener());
            ServerConnector connector;
            if (tls == null) {
                connector = new ServerConnector(this.server, h2);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                ssl.setIncludeProtocols(transport);
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2);
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            connector.addBean(new Connection.Listener() {
                @Override
                public void onOpened(Connection connection) {
                }

                @Override
                public void onClosed(Connection connection) {
                    if (connection instanceof org.eclipse.jetty.http2.HTTP2Connection) {
                        transportClosed.countDown();
                    }
                }
            });
            this.server.addConnector(connector);
            try {
                this.server.start();

                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", connector.getLocalPort()), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (conversionFaults) {
                        // Outbound order puts this after both HPACK and TLS encoding.
                        ctx.addLastEncoder("conversion-fault", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                                while (src.hasMore() && dst.hasSlot()) {
                                    ByteBuf data = src.takeMessage();
                                    IllegalStateException failure = conversionFailure.getAndSet(null);
                                    if (failure != null) {
                                        conversionBuffer = data.retain();
                                        data = new ByteBufProxy(data) {
                                            @Override
                                            public ByteBuf markWriter() {
                                                throw failure;
                                            }
                                        };
                                    }
                                    assertTrue(dst.offerMessage(data));
                                }
                                return ProtoStatus.Next;
                            }
                        });
                    }
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(false, "h2");
                        ssl.setProtocols(new String[] { transport });
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                        ctx.addLast("tls", limits, new SslDuplex(ssl));
                    }

                    ctx.addLast("frames", limits, new Http2FrameDuplex(false));
                    if (closeOnReset) {
                        ctx.addLast("messages", limits, new Http2ObjectDuplex(false) {
                            @Override
                            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Http2Frame> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<Http2Frame> sndDown) throws Throwable {
                                try {
                                    return super.onMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                                } catch (Throwable failure) {
                                    encodeFailures.add(failure);
                                    throw failure;
                                } finally {
                                    if (context.getChannel().isClose()) {
                                        closeEncodingCompleted.complete(null);
                                    }
                                }
                            }
                        });
                    } else {
                        ctx.addLast("messages", limits, new Http2ObjectDuplex(false));
                    }
                    ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", limits, new ProtoHandler<FullHttpResponse, Object>() {
                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof Http2ResetEvent reset) {
                                resets.add(reset);
                                if (closeOnReset) {
                                    context.getChannel().closeNow();
                                }
                            }
                            return true;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                            if (tls != null && src.hasMore()) {
                                assertTrue(context.context(SslContext.class).isReady(), "response delivered before TLS handshake completed");
                                assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                            }
                            while (src.hasMore()) {
                                responses.add(src.takeMessage());
                            }

                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                            errors.add(failure);
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig());
                this.channel.flush().get(5, TimeUnit.SECONDS);
                this.connected.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                this.errors.forEach(failure::addSuppressed);
                close();
                throw failure;
            }
        }

        private ServerSessionListener listener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    connected.complete(session);
                    return null;
                }

                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    Observed received = new Observed((MetaData.Request) frame.getMetaData());
                    seen.put(stream.getId(), received);
                    if (!StringUtils.equals("dictionary-value", frame.getMetaData().getFields().get("x-shared"))) {
                        errors.add(new AssertionError("shared HPACK field was lost"));
                    }
                    if (frame.isEndStream()) {
                        respond(stream, received);
                    }
                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onHeaders(Stream current, HeadersFrame trailers) {
                            received.trailers = trailers.getMetaData().getFields();
                            if (trailers.isEndStream()) {
                                respond(current, received);
                            }
                        }

                        @Override
                        public void onData(Stream current, DataFrame data, Callback callback) {
                            byte[] bytes = new byte[data.getData().remaining()];
                            data.getData().get(bytes);
                            received.body.writeBytes(bytes);
                            callback.succeeded();
                            if (data.isEndStream()) {
                                respond(current, received);
                            }
                        }

                        @Override
                        public void onReset(Stream current, ResetFrame reset) {
                            received.resetCode = reset.getError();
                            received.reset.countDown();
                        }
                    };
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (!closing) {
                        errors.add(failure);
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    if (!closing) {
                        errors.add(new AssertionError("unexpected GOAWAY: " + frame));
                    }
                }
            };
        }

        private void respond(Stream stream, Observed received) {
            received.ended = true;
            byte[] body = (received.method + "|" + received.body.toString(StandardCharsets.US_ASCII)).getBytes(StandardCharsets.US_ASCII);
            HttpFields fields = new HttpFields();
            fields.put("content-length", Integer.toString(body.length));
            fields.put("x-shared", "dictionary-value");
            MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
            stream.headers(new HeadersFrame(stream.getId(), response, null, false), Callback.from(() -> stream.data(new DataFrame(stream.getId(), ByteBuffer.wrap(body), true), Callback.from(() -> {
            }, errors::add)), errors::add));
        }

        private void send(HttpObject message) throws Exception {
            this.channel.sendData(message).get(5, TimeUnit.SECONDS);
        }

        private void start(int id, String method, String length) throws Exception {
            start(id, method, length, "/trace");
        }

        private void start(int id, String method, String length, String target) throws Exception {
            send(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.valueOf(method), target).scheme("https").streamId(id));
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.addHeader("host", "localhost");
            fields.addHeader("x-shared", "dictionary-value");
            if (length != null) {
                fields.addHeader("content-length", length);
            }
            send(fields.streamId(id));
        }

        private void rejected(int id) throws Exception {
            Http2ResetEvent reset = this.resets.poll(3, TimeUnit.SECONDS);
            assertNotNull(reset, "missing local rejection; peer=" + this.seen.keySet() + ", errors=" + this.errors);
            assertEquals(id, reset.streamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
            assertFalse(reset.isRemote());
        }

        private void exchange(int id, String method, String body, boolean staged, boolean declared) throws Exception {
            exchange(id, method, body, staged, declared, "/trace");
        }

        private void exchange(int id, String method, String body, boolean staged, boolean declared, String target) throws Exception {
            exchange(id, method, body, staged, declared, target, null);
        }

        private void exchange(int id, String method, String body, boolean staged, boolean declared, String target, String contentType) throws Exception {
            if (staged) {
                if (contentType == null) {
                    start(id, method, declared ? Integer.toString(body.length()) : null, target);
                } else {
                    send(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.valueOf(method), target).scheme("https").streamId(id));
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader("host", "localhost").addHeader("x-shared", "dictionary-value").addHeader("content-type", contentType);
                    if (declared) {
                        fields.addHeader("content-length", Integer.toString(body.length()));
                    }
                    send(fields.streamId(id));
                }
                send(new DefaultLastHttpContent(ascii(body)).streamId(id));
            } else {
                DefaultFullHttpRequest request = full(method, ascii(body), id);
                request.uri(target);
                if (contentType != null) {
                    request.addHeader("content-type", contentType);
                }
                if (declared) {
                    request.addHeader("content-length", Integer.toString(body.length()));
                }
                send(request);
            }
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "missing response: " + this.errors);
            try {
                assertFalse(response.isBad(), response.badReason());
                assertEquals(id, response.streamId());
                assertEquals(200, response.status().code());
                assertEquals(method + "|" + body, utf8(response.content()));
                assertEquals("dictionary-value", response.getString("x-shared"));
                Observed request = this.seen.get(id);
                assertNotNull(request);
                assertEquals(method, request.method);
                assertEquals(target, request.target);
                assertTrue(request.ended);
                assertEquals(body, request.body.toString(StandardCharsets.US_ASCII));
            } finally {
                response.release();
            }
        }

        private void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.resets.isEmpty());
            assertTrue(this.responses.isEmpty());
            assertFalse(this.channel.isClose());
        }

        @Override
        public void close() throws Exception {
            this.closing = true;
            try {
                if (this.channel != null) {
                    this.channel.closeNow();
                    this.channel.close().get(5, TimeUnit.SECONDS);
                }
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    this.server.stop();
                    this.server.join();
                    free(this.responses);
                    if (this.conversionBuffer != null) {
                        this.conversionBuffer.release();
                    }
                }
            }
        }
    }
}
