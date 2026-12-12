/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EofInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final boolean    secure;
    private final InteropTls tls;
    private final String     transport;

    public Http1EofInteropTest(String transport) throws Exception {
        this.transport = transport;
        this.secure = !StringUtils.equals(transport, "TCP");
        this.tls = this.secure ? new InteropTls() : null;
    }

    private Http1WirePeer openPeer(String wire) throws IOException {
        return this.openPeer(wire, Http1WirePeer.CloseMode.NORMAL, false);
    }

    private Http1WirePeer openPeer(String wire, Http1WirePeer.CloseMode closeMode) throws IOException {
        return this.openPeer(wire, closeMode, false);
    }

    private Http1WirePeer openPeer(String wire, Http1WirePeer.CloseMode closeMode, boolean byteWrites) throws IOException {
        return new Http1WirePeer(this.tls, wire, closeMode, byteWrites, this.secure ? this.transport : null);
    }

    @Test
    public void closeDelimitedBodyCompletesAtCleanEof() throws Exception {
        assertAllClients("\r\n", "", true);
        for (String connection : new String[] { "", "Connection: close\r\n" }) {
            assertAllClients(connection + "\r\nfirst-second", "first-second", true);
        }
    }

    @Test
    public void shortFixedLengthBodyIsIncomplete() throws Exception {
        assertAllClients("Content-Length: 10\r\n\r\nabc", null, false);
    }

    @Test
    public void shortChunkPayloadIsIncomplete() throws Exception {
        assertClients(HttpVersion.HTTP_1_1, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nA\r\nabc", null, false);
    }

    @Test
    public void missingLastChunkIsIncomplete() throws Exception {
        assertClients(HttpVersion.HTTP_1_1, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n", null, false);
    }

    @Test
    public void truncatedChunkTrailersAreIncomplete() throws Exception {
        for (String tail : new String[] { "0\r", "0\r\nX-End: yes\r\n", "0\r\n\r" }) {
            String wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n" + tail;
            for (String framework : new String[] { "Jetty", "OkHttp", "Neta" }) {
                try (Http1WirePeer peer = this.openPeer(wire)) {
                    Outcome outcome = StringUtils.equals(framework, "Jetty") ? receiveJetty(peer, HttpVersion.HTTP_1_1) : StringUtils.equals(framework, "OkHttp") ? receiveOkHttp(peer) : receiveNeta(peer, HttpVersion.HTTP_1_1);
                    peer.await();
                    String label = framework + " tail=" + tail.replace("\r", "\\r").replace("\n", "\\n");
                    // Jetty tolerates EOF after a complete zero-chunk line, before trailers end.
                    if (StringUtils.equals(framework, "Jetty") && tail.startsWith("0\r\n") && outcome.complete) {
                        assertEquals("abc", outcome.body, label);
                    } else {
                        assertFalse(outcome.complete, label);
                        assertFalse(outcome.errors.isEmpty(), label + " did not report truncation");
                    }
                }
            }
        }
    }

    @Test
    public void incompleteStatusAndHeadersNeverComplete() throws Exception {
        for (String wire : new String[] { "", "HTTP/1.1 20", "HTTP/1.1 200 OK\r\nX-Partial: yes\r\n" }) {
            assertClients(HttpVersion.HTTP_1_1, wire, null, false);
        }
    }

    @Test
    public void completeFixedAndChunkedBodiesSurvivePeerClose() throws Exception {
        assertAllClients("Content-Length: 3\r\n\r\nabc", "abc", true);
        assertClients(HttpVersion.HTTP_1_1, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n", "abc", true);
    }

    @Test
    public void chunkLinesAndTrailersSurviveByteSizedWrites() throws Exception {
        String wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + "3;tag=\"a;b\"\r\nabc\r\n2\r\nde\r\n0\r\nX-End: yes\r\n\r\n";
        for (String framework : new String[] { "Jetty", "OkHttp", "Neta" }) {
            try (Http1WirePeer peer = this.openPeer(wire, Http1WirePeer.CloseMode.NORMAL, true)) {
                Outcome outcome = StringUtils.equals(framework, "Jetty") ? receiveJetty(peer, HttpVersion.HTTP_1_1) : StringUtils.equals(framework, "OkHttp") ? receiveOkHttp(peer) : receiveNeta(peer, HttpVersion.HTTP_1_1);
                peer.await();

                assertTrue(outcome.complete, framework + ": " + outcome.errors);
                assertEquals("abcde", outcome.body);
            }
        }
    }

    @Test
    public void largeCloseDelimitedBodySurvivesBoundedOutput() throws Exception {
        String body = "0123456789abcdef".repeat(10000);
        assertAllClients("\r\n" + body, body, true);
    }

    @Test
    public void peerHalfCloseCompletesWithoutWaitingForFullSocketClose() throws Exception {
        for (String framework : new String[] { "Jetty", "OkHttp", "Neta" }) {
            try (Http1WirePeer peer = this.openPeer("HTTP/1.1 200 OK\r\n\r\nfinal", Http1WirePeer.CloseMode.OUTPUT_ONLY)) {
                Outcome outcome = StringUtils.equals(framework, "Jetty") ? receiveJetty(peer, HttpVersion.HTTP_1_1) : StringUtils.equals(framework, "OkHttp") ? receiveOkHttp(peer) : receiveNeta(peer, HttpVersion.HTTP_1_1);
                peer.await();

                assertTrue(outcome.complete, framework + ": " + outcome.errors);
                assertEquals("final", outcome.body);
            }
        }
    }

    @Test
    public void closeDelimitedCompletionRequiresAuthenticatedTlsEnd() throws Exception {
        try (Http1WirePeer peer = this.openPeer("HTTP/1.1 200 OK\r\n\r\ntruncated", Http1WirePeer.CloseMode.ABRUPT)) {
            Outcome outcome = receiveNeta(peer, HttpVersion.HTTP_1_1);
            peer.await();
            assertEquals(!this.secure, outcome.complete);
            if (this.secure) {
                assertTrue(outcome.errors.stream().anyMatch(Http1EofInteropTest::isTlsTruncation), outcome.errors.toString());
            } else {
                assertEquals("truncated", outcome.body);
            }
        }
    }

    @Test
    public void consumedTlsFailureCannotCompleteCloseDelimitedResponse() throws Exception {
        try (Http1WirePeer peer = this.openPeer("HTTP/1.1 200 OK\r\n\r\ntruncated", Http1WirePeer.CloseMode.ABRUPT)) {
            Outcome outcome = receiveNeta(peer, HttpVersion.HTTP_1_1, true);
            peer.await();
            assertEquals(!this.secure, outcome.complete);
            if (this.secure) {
                assertEquals(1, outcome.errors.size());
                assertTrue(isTlsTruncation(outcome.errors.peek()), outcome.errors.toString());
            } else {
                assertEquals("truncated", outcome.body);
            }
        }
    }

    private static boolean isTlsTruncation(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof javax.net.ssl.SSLException && cause.getMessage() != null && cause.getMessage().contains("close_notify")) {
                return true;
            }
        }
        return false;
    }

    @Test
    public void completeFramedMessagesSurviveMissingTlsCloseNotify() throws Exception {
        for (String wire : new String[] { "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata\r\n0\r\n\r\n" }) {
            for (String framework : new String[] { "Jetty", "OkHttp", "Neta" }) {
                try (Http1WirePeer peer = this.openPeer(wire, Http1WirePeer.CloseMode.ABRUPT)) {
                    Outcome outcome = StringUtils.equals(framework, "Jetty") ? receiveJetty(peer, HttpVersion.HTTP_1_1) : StringUtils.equals(framework, "OkHttp") ? receiveOkHttp(peer) : receiveNeta(peer, HttpVersion.HTTP_1_1);
                    peer.await();

                    assertTrue(outcome.complete, framework + ": " + outcome.errors);
                    assertEquals("data", outcome.body);
                }
            }
        }
    }

    private void assertAllClients(String fieldsAndBody, String body, boolean complete) throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            assertClients(version, version.text() + " 200 OK\r\n" + fieldsAndBody, body, complete);
        }
    }

    private void assertClients(HttpVersion version, String wire, String expectedBody, boolean complete) throws Exception {
        for (String framework : new String[] { "Jetty", "OkHttp", "Neta" }) {
            try (Http1WirePeer peer = this.openPeer(wire)) {
                Outcome outcome = StringUtils.equals(framework, "Jetty") ? receiveJetty(peer, version) : StringUtils.equals(framework, "OkHttp") ? receiveOkHttp(peer) : receiveNeta(peer, version);
                peer.await();
                String label = framework + " " + version + " wire=" + wire.replace("\r", "\\r").replace("\n", "\\n");
                assertEquals(complete, outcome.complete, label + " errors=" + outcome.errors);
                if (complete) {
                    assertEquals(expectedBody, outcome.body, label);
                } else {
                    assertFalse(outcome.errors.isEmpty(), label + " did not report an incomplete response");
                }
            }
        }
    }

    @Test
    public void relayRejectsUnreliableUpstreamFramingWith502() throws Throwable {
        String[] fields = { "Content-Length: invalid\r\n", "Content-Length: 1\r\nContent-Length: 2\r\n", "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n" };
        autoCloseNeta(manager -> {
            for (String framing : fields) {
                CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
                int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (this.secure) {
                        ctx.addLast("tls", new SslDuplex(this.tls.netaConfig(true, "http/1.1")));
                    }
                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("application", (ProtoHandler<FullHttpRequest, Object>) (context, src, dst) -> {
                        while (src.hasMore()) {
                            FullHttpRequest request = src.takeMessage();
                            try {
                                assertEquals("/relay", request.uri());
                                assertFalse(request.isBad(), request.badReason());
                                accepted.complete((NetChannel) context.getChannel());
                            } finally {
                                request.release();
                            }
                        }
                        return ProtoStatus.Next;
                    });
                }, TcpProvider.newConfig()).getListenPort();
                try (Http1WirePeer upstream = this.openPeer("HTTP/1.1 200 OK\r\nX-Untrusted: forwarded\r\n" + framing + "\r\nmalformed"); Socket downstream = this.secure ? this.tls.clientContext.getSocketFactory().createSocket() : new Socket()) {
                    downstream.connect(new InetSocketAddress("127.0.0.1", port), 5000);
                    downstream.setSoTimeout(5000);
                    if (downstream instanceof SSLSocket ssl) {
                        ssl.setEnabledProtocols(new String[] { this.transport });
                        ssl.startHandshake();
                    }
                    downstream.getOutputStream().write("GET /relay HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    downstream.getOutputStream().flush();
                    NetChannel relay = accepted.get(5, TimeUnit.SECONDS);

                    Outcome response = this.receiveNeta(upstream, HttpVersion.HTTP_1_1);
                    upstream.await();
                    assertFalse(response.complete);
                    assertTrue(response.errors.stream().anyMatch(error -> String.valueOf(error.getMessage()).contains("Content-Length")), response.errors.toString());

                    DefaultFullHttpResponse rejected = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.BAD_GATEWAY, ByteBuf.EMPTY);
                    relay.sendData(rejected).get(5, TimeUnit.SECONDS);
                    String wire = new String(downstream.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
                    assertTrue(wire.startsWith("HTTP/1.1 502 "), wire);
                    assertFalse(wire.contains("malformed"), wire);
                    assertFalse(wire.toLowerCase(java.util.Locale.ROOT).contains("x-untrusted"), wire);
                }
            }
        });
    }

    private Outcome receiveNeta(Http1WirePeer peer, HttpVersion version) throws Exception {
        return receiveNeta(peer, version, false);
    }

    private Outcome receiveNeta(Http1WirePeer peer, HttpVersion version, boolean consumeTlsError) throws Exception {
        NetManager neta = new NetManager();
        Outcome outcome = new Outcome();
        CompletableFuture<Void> closed = new CompletableFuture<>();

        try {
            NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", peer.port()), ctx -> {
                ProtoConfig bounded = new ProtoConfig();
                bounded.setRcvSlotSize(1);
                if (this.secure) {
                    ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(false, "http/1.1")));
                }
                if (consumeTlsError) {
                    ctx.addLastDecoder("error-recovery", new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
                            while (src.hasMore() && dst.hasSlot())
                                dst.offerMessage(src.takeMessage());
                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext context, Throwable failure, net.hasor.neta.channel.ProtoExceptionHolder holder) {
                            if (!isTlsTruncation(failure)) {
                                return ProtoStatus.Next;
                            }

                            outcome.errors.add(failure);
                            holder.clear();
                            TestReceiveEvent.publish(context);
                            return ProtoStatus.Stop;
                        }
                    });
                }
                ctx.addLast("http", bounded, new HttpClientDuplex());
                ctx.addLastDecoder("aggregate", bounded, new HttpResponseAggregator());
                ctx.addLastDecoder("capture", bounded, new ProtoHandler<FullHttpResponse, Object>() {
                    private boolean inputClosing;

                    @Override
                    public boolean onEvent(ProtoContext context, net.hasor.neta.channel.SoEvent event) {
                        if (event.getData() instanceof net.hasor.neta.channel.SoInputCloseEvent) {
                            this.inputClosing = true;
                            return false;
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) throws Throwable {
                        while (src.hasMore()) {
                            FullHttpResponse response = src.takeMessage();
                            try {
                                assertFalse(response.isBad());
                                assertEquals(200, response.status().code());
                                assertFalse(outcome.complete, "more than one response");
                                outcome.body = response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII);
                                outcome.complete = true;
                            } finally {
                                response.release();
                            }
                        }
                        if (this.inputClosing) {
                            closed.complete(null);
                            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                            return ProtoStatus.Next;
                        }

                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> outcome.errors.add(payload.getError()));
            channel.onClose(c -> closed.complete(null));
            if (this.secure) {
                assertTrue(waitUntil(() -> channel.findProtoContext(SslContext.class).isReady(), 5000), "TLS handshake failed: " + outcome.errors);
            }
            FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.GET, "/eof", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "localhost:" + peer.port());
            channel.sendData(request).get(5, TimeUnit.SECONDS);
            closed.get(5, TimeUnit.SECONDS);
            return outcome;
        } finally {
            neta.shutdown();
        }
    }

    private Outcome receiveJetty(Http1WirePeer peer, HttpVersion version) throws Exception {
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.secure) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        Outcome outcome = new Outcome();
        try {
            client.start();
            try {
                ContentResponse response = client.newRequest(peer.url()).version(version == HttpVersion.HTTP_1_0 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1).timeout(5, TimeUnit.SECONDS).send();
                assertEquals(200, response.getStatus());
                outcome.body = response.getContentAsString();
                outcome.complete = true;
            } catch (Exception e) {
                outcome.errors.add(e);
            }
            return outcome;
        } finally {
            client.stop();
        }
    }

    private Outcome receiveOkHttp(Http1WirePeer peer) throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (this.secure) {
            builder.sslSocketFactory(this.tls.clientContext.getSocketFactory(), this.tls.trustManager);
        }
        OkHttpClient client = builder.build();
        Outcome outcome = new Outcome();

        try {
            try (Response response = client.newCall(new Request.Builder().url(peer.url()).build()).execute()) {
                assertEquals(200, response.code());
                outcome.body = response.body().string();
                outcome.complete = true;
            } catch (IOException e) {
                outcome.errors.add(e);
            }
            return outcome;
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
        }
    }

    private static final class Outcome {
        private volatile boolean          complete;
        private volatile String           body;
        private final    Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
    }

}
