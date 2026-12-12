/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.PreparedBody;
import net.hasor.nhttp.request.Request;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
public class NhttpEarlyFinalUploadInteropTest {
    private static final int        BODY_LENGTH    = 12 * 1024 * 1024;
    private static final int        TIMEOUT_MILLIS = 10_000;
    private static final String     ERROR_BODY     = "request refused without discarding response";
    private static       SSLContext serverTls;
    private static       SSLContext clientTls;

    @BeforeAll
    static void loadCertificates() throws Exception {
        SslConfig certificate = new SslConfig();
        certificate.setAuthType(SslAuthKeyType.PEM);
        certificate.setPemCertChain("ssl/interop-localhost.crt");
        certificate.setPemPrivate("ssl/interop-localhost.key");
        var serverKeys = SslCertHelper.createKeyManagerFactory(certificate, SslCertHelper.createKeyStore(certificate));

        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        try (InputStream cert = NhttpEarlyFinalUploadInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt")) {
            trust.setCertificateEntry("localhost", CertificateFactory.getInstance("X.509").generateCertificate(cert));
        }
        serverTls = SSLContext.getInstance("TLS");
        serverTls.init(serverKeys.getKeyManagers(), null, null);
        clientTls = SSLContext.getInstance("TLS");
        clientTls.init(null, JsseUtils.buildTrustManagerFactory(trust, null).getTrustManagers(), null);
    }

    @ParameterizedTest
    @CsvSource({ "modern,TCP", "legacySync,TCP", "legacyAsync,TCP", "modern,TLSv1.2", "legacySync,TLSv1.2", "legacyAsync,TLSv1.2", "modern,TLSv1.3", "legacySync,TLSv1.3", "legacyAsync,TLSv1.3" })
    void closingErrorPreservesSplitResponseAndStopsOneLargeUpload(String entry, String transport) throws Exception {
        exchange(entry, transport, true, false);
    }

    @ParameterizedTest
    @CsvSource({ "modern", "legacySync", "legacyAsync" })
    void closingErrorWithEmptyResponseStopsStreamBackedUpload(String entry) throws Exception {
        exchange(entry, "TCP", true, true);
    }

    @ParameterizedTest
    @CsvSource({ "modern", "legacySync", "legacyAsync" })
    void nonclosingErrorAllowsUploadToKeepProgressing(String entry) throws Exception {
        exchange(entry, "TCP", false, false);
    }

    @Test
    void closingErrorSupersedesTheWriteDeadlineBeforeAbandonedBuffersAreReleased() throws Exception {
        int writeTimeout = 2_000;
        CountDownLatch releaseStarted = new CountDownLatch(1);
        CountDownLatch mayRelease = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        CountDownLatch mayFinishResponse = new CountDownLatch(1);
        CountDownLatch responseDelivered = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (ServerSocket listener = new ServerSocket(); HttpClient client = HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.HTTP_1_1).callTimeout(TIMEOUT_MILLIS).readTimeout(TIMEOUT_MILLIS).writeTimeout(writeTimeout).build()) {
            listener.setReceiveBufferSize(32 * 1024);
            listener.setSoTimeout(TIMEOUT_MILLIS);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            Future<?> peer = executor.submit(() -> {
                try (Socket socket = listener.accept()) {
                    socket.setSoTimeout(TIMEOUT_MILLIS);
                    InputStream input = socket.getInputStream();
                    assertTrue(StringUtils.startsWith(readHead(input), "POST /deadline HTTP/1.1"));
                    assertEquals(0, input.read());
                    OutputStream output = socket.getOutputStream();
                    String head = "HTTP/1.1 413 Content Too Large\r\nContent-Length: " + ERROR_BODY.length() + "\r\nConnection: close\r\n\r\n";
                    output.write((head + ERROR_BODY.substring(0, 2)).getBytes(StandardCharsets.US_ASCII));
                    output.flush();
                    assertTrue(mayFinishResponse.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                    output.write(ERROR_BODY.substring(2).getBytes(StandardCharsets.US_ASCII));
                    output.flush();
                    assertTrue(responseDelivered.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                }
                return null;
            });

            ContentBody content = new ContentBody() {
                @Override
                protected PreparedBody doPrepare() {
                    ByteBuf tail = new ByteBufProxy(ByteBuf.wrap(new byte[1])) {
                        @Override
                        public boolean release() {
                            releaseStarted.countDown();
                            try {
                                try {
                                    assertTrue(mayRelease.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                                return super.release();
                            } finally {
                                released.countDown();
                            }
                        }
                    };
                    return PreparedBody.ofParts(List.of(ByteBuf.wrap(new byte[BODY_LENGTH]), tail), "application/octet-stream", BODY_LENGTH + 1L);
                }
            };
            Request request = new Request.Builder().url("http://127.0.0.1:" + listener.getLocalPort() + "/deadline").post(content).build();
            var result = client.newCall(request).executeAsync();
            try {
                assertTrue(releaseStarted.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS), "closing error did not stop the upload");
                assertThrows(TimeoutException.class, () -> result.get(writeTimeout + 250, TimeUnit.MILLISECONDS));

                mayFinishResponse.countDown();
                var response = result.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                assertEquals(413, response.statusCode());
                assertEquals(ERROR_BODY, response.bodyText());
            } finally {
                mayRelease.countDown();
                mayFinishResponse.countDown();
                responseDelivered.countDown();
            }
            assertTrue(released.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
            peer.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
        }
    }

    @ParameterizedTest
    @CsvSource({ "modernCancel", "legacyCancel", "modernTimeout", "legacyClose" })
    void terminatedUploadWhilePeerBlocksReleasesAllPreparedOwnersOnce(String termination) throws Exception {
        boolean clientClosed = StringUtils.equals("legacyClose", termination);
        boolean legacyEntry = StringUtils.equals("legacyCancel", termination) || clientClosed;
        boolean writeTimeout = StringUtils.equals("modernTimeout", termination);
        boolean earlyResponse = writeTimeout || clientClosed;
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch allReleased = new CountDownLatch(3);
        CountDownLatch mayExit = new CountDownLatch(1);
        TrackedBuffer[] originals = new TrackedBuffer[3];
        ByteBuf[] observers = new ByteBuf[originals.length];
        byte[] fragment = new byte[BODY_LENGTH / originals.length];
        for (int index = 0; index < originals.length; index++) {
            ByteBuf data = ByteBufAllocator.DEFAULT.directBuffer(fragment.length);
            data.writeBytes(fragment);
            data.markWriter();
            observers[index] = data.retain();
            originals[index] = new TrackedBuffer(data, allReleased);
        }

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ServerSocket listener = new ServerSocket(); HttpClient modern = HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.HTTP_1_1).callTimeout(TIMEOUT_MILLIS).writeTimeout(writeTimeout ? 1000 : TIMEOUT_MILLIS).build(); NetaHttpClient legacy = new NetaHttpClient(new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1))) {
            listener.setReceiveBufferSize(32 * 1024);
            listener.setSoTimeout(TIMEOUT_MILLIS);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            Future<?> peer = executor.submit(() -> {
                try (Socket socket = listener.accept()) {
                    socket.setSoTimeout(TIMEOUT_MILLIS);
                    InputStream input = socket.getInputStream();
                    assertTrue(socket.getReceiveBufferSize() < BODY_LENGTH / 4);
                    assertTrue(readHead(input).startsWith("POST /cancel HTTP/1.1"));
                    assertEquals(0, input.read());
                    if (earlyResponse) {
                        OutputStream output = socket.getOutputStream();
                        output.write(("HTTP/1.1 413 Content Too Large\r\nContent-Length: " + ERROR_BODY.length() + "\r\nConnection: keep-alive\r\n\r\n" + ERROR_BODY).getBytes(StandardCharsets.US_ASCII));
                        output.flush();
                    }
                    bodyStarted.countDown();
                    assertTrue(mayExit.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                }
                return null;
            });

            ContentBody content = new ContentBody() {
                @Override
                protected PreparedBody doPrepare() {
                    return PreparedBody.ofParts(List.of(originals), "application/octet-stream", (long) BODY_LENGTH);
                }
            };
            String url = "http://127.0.0.1:" + listener.getLocalPort() + "/cancel";
            Request request = new Request.Builder().url(url).post(content).build();
            net.hasor.cobble.concurrent.future.Future<?> result = legacyEntry ? legacy.executeAsync(request) : modern.newCall(request).executeAsync();
            assertTrue(bodyStarted.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
            if (clientClosed) {
                var response = assertInstanceOf(net.hasor.neta.http.client.HttpClientResponse.class, result.get(2, TimeUnit.SECONDS));
                assertEquals(413, response.statusCode());
                assertEquals(ERROR_BODY, response.bodyText());
                legacy.close();
            } else if (writeTimeout) {
                var response = assertInstanceOf(net.hasor.nhttp.client.Response.class, result.get(2, TimeUnit.SECONDS));
                assertEquals(413, response.statusCode());
                assertEquals(ERROR_BODY, response.bodyText());
            } else {
                assertFalse(result.isDone());
                assertEquals(0, originals[originals.length - 1].releases.get(), "the peer holds the receive window with body still pending");
                assertTrue(result.cancel());
                assertTrue(result.isCancelled());
            }
            assertTrue(allReleased.await(3, TimeUnit.SECONDS), "termination must relinquish all prepared owners even while the peer is held");
            if (earlyResponse) {
                assertNull(result.getCause(), "cleanup cannot replace a delivered response");
            }
            mayExit.countDown();
            peer.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } finally {
            mayExit.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
            try {
                for (int index = 0; index < originals.length; index++) {
                    assertEquals(1, originals[index].releases.get(), "prepared buffer released once");
                    assertEquals(1, observers[index].refCnt(), "only the observer owns the original buffer");
                }
            } finally {
                for (ByteBuf observer : observers) {
                    observer.release();
                }
            }
        }
    }

    private static final class TrackedBuffer extends ByteBufProxy {
        private final AtomicInteger  releases = new AtomicInteger();
        private final CountDownLatch allReleased;

        private TrackedBuffer(ByteBuf target, CountDownLatch allReleased) {
            super(target);
            this.allReleased = allReleased;
        }

        @Override
        public boolean release() {
            this.releases.incrementAndGet();
            try {
                return super.release();
            } finally {
                this.allReleased.countDown();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "modern,TLSv1.2,HTTP_1_1", "modern,TLSv1.3,HTTP_1_1", "legacySync,TLSv1.2,HTTP_1_1", "legacySync,TLSv1.3,HTTP_1_1", "modern,TLSv1.2,AUTO", "modern,TLSv1.3,AUTO", "legacySync,TLSv1.2,AUTO", "legacySync,TLSv1.3,AUTO" })
    public void readTimeoutAfterCompleteUploadSendsTlsCloseNotify(String entry, String transport, HttpVersionPolicy policy) throws Exception {
        SslConfig server = new SslConfig();
        server.setSslContext(serverTls);
        server.setProtocols(new String[] { transport });
        server.setAppProtocol(new String[] { "http/1.1" });
        SslConfig client = new SslConfig();
        client.setSslContext(clientTls);
        client.setProtocols(new String[] { transport });

        String payload = "complete upload";
        CompletableFuture<String> received = new CompletableFuture<>();
        CompletableFuture<Boolean> alertBeforeClose = new CompletableFuture<>();
        NetManager manager = new NetManager();
        try {
            NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                stack.addLast("tls", new SslDuplex(server));
                stack.addLastDecoder("request", new ProtoHandler<ByteBuf, Object>() {
                    private final StringBuilder request = new StringBuilder();

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SslCloseNotifyEvent) {
                            alertBeforeClose.complete(true);
                        }
                        return true;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        alertBeforeClose.complete(false);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            ByteBuf input = src.takeMessage();
                            try {
                                this.request.append(new String(input.asByteArray(), StandardCharsets.US_ASCII));
                            } finally {
                                input.release();
                            }
                        }
                        String wire = this.request.toString();
                        if (StringUtils.endsWith(wire, "\r\n\r\n" + payload)) {
                            received.complete(wire);
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            String url = "https://127.0.0.1:" + listen.getListenPort() + "/read-timeout";
            Request request = new Request.Builder().url(url).post(ContentBody.text(payload)).build();
            if (StringUtils.equals("modern", entry)) {
                try (HttpClient http = HttpClient.newBuilder().versionPolicy(policy).ssl(client).readTimeout(2_000).callTimeout(TIMEOUT_MILLIS).build()) {
                    IOException failure = assertThrows(IOException.class, () -> http.newCall(request).execute());
                    assertEquals("response read timed out", failure.getMessage());
                    assertTrue(alertBeforeClose.get(5, TimeUnit.SECONDS), "read timeout discarded the TLS closure alert");
                }
            } else {
                HttpClientConfig options = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name())).timeoutMillis(2_000).ssl(client);
                try (NetaHttpClient http = new NetaHttpClient(options)) {
                    IOException failure = assertThrows(IOException.class, () -> http.execute(request));
                    assertInstanceOf(TimeoutException.class, failure.getCause());
                    assertTrue(alertBeforeClose.get(5, TimeUnit.SECONDS), "read timeout discarded the TLS closure alert");
                }
            }

            String wire = received.get(2, TimeUnit.SECONDS);
            assertTrue(StringUtils.startsWith(wire, "POST /read-timeout HTTP/1.1\r\n"));
            assertTrue(StringUtils.endsWith(wire, "\r\n\r\n" + payload));
        } finally {
            manager.shutdown();
        }
    }

    private static void exchange(String entry, String transport, boolean closing, boolean streamBody) throws Exception {
        boolean secure = !StringUtils.equals("TCP", transport);
        String responseBody = streamBody ? "" : ERROR_BODY;
        byte[] body = new byte[BODY_LENGTH];
        for (int index = 0; index < body.length; index++) {
            body[index] = (byte) (index % 127);
        }
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { transport });
        var modernConfig = HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.HTTP_1_1).callTimeout(TIMEOUT_MILLIS).readTimeout(TIMEOUT_MILLIS).writeTimeout(TIMEOUT_MILLIS);
        var legacyConfig = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1).timeoutMillis(TIMEOUT_MILLIS);
        if (secure) {
            modernConfig.ssl(ssl);
            legacyConfig.ssl(ssl);
        }
        try (ServerSocket server = secure ? serverTls.getServerSocketFactory().createServerSocket() : new ServerSocket(); HttpClient modern = modernConfig.build(); NetaHttpClient legacy = new NetaHttpClient(legacyConfig)) {
            if (server instanceof SSLServerSocket tls) {
                tls.setEnabledProtocols(new String[] { transport });
            }
            server.setReceiveBufferSize(32 * 1024);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(TIMEOUT_MILLIS);
            String url = (secure ? "https" : "http") + "://127.0.0.1:" + server.getLocalPort() + "/upload";
            ContentBody content = streamBody ? ContentBody.stream(() -> new ByteArrayInputStream(body), (long) body.length, 64 * 1024) : ContentBody.bytes(body);
            Request request = new Request.Builder().url(url).post(content).build();
            CountDownLatch firstResponse = new CountDownLatch(1);
            CountDownLatch maySendRemainingBody = new CountDownLatch(1);
            CountDownLatch responseFullySent = new CountDownLatch(1);
            CountDownLatch mayDrainUpload = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<Integer> received = executor.submit(() -> peer(server, body, responseBody, closing, secure, firstResponse, maySendRemainingBody, responseFullySent, mayDrainUpload));
                Future<List<Object>> response = executor.submit(() -> {
                    if (StringUtils.equals("modern", entry)) {
                        var result = modern.newCall(request).execute();
                        return List.of(result.statusCode(), result.bodyText());
                    }
                    var result = StringUtils.equals("legacySync", entry) ? legacy.execute(request, TIMEOUT_MILLIS) : legacy.executeAsync(request).get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                    return List.of(result.statusCode(), result.bodyText());
                });
                assertTrue(firstResponse.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                if (!streamBody) {
                    assertFalse(response.isDone(), "response body has not ended");
                }
                maySendRemainingBody.countDown();
                if (!closing) {
                    assertTrue(responseFullySent.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                    if (StringUtils.equals("legacySync", entry)) {
                        assertThrows(TimeoutException.class, () -> response.get(150, TimeUnit.MILLISECONDS));
                    } else {
                        assertEquals(List.of(413, responseBody), response.get(2, TimeUnit.SECONDS), "asynchronous completion must not wait for peer to drain upload");
                    }
                    mayDrainUpload.countDown();
                }
                assertEquals(List.of(413, responseBody), response.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
                int length = received.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                if (closing) {
                    assertTrue(length < body.length, "rejecting peer received the full upload");
                } else {
                    assertEquals(body.length, length, "peer did not announce closure and may keep reading");
                }
            } finally {
                maySendRemainingBody.countDown();
                mayDrainUpload.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
            }
        }
    }

    private static int peer(ServerSocket listener, byte[] body, String responseBody, boolean closing, boolean secure, CountDownLatch firstResponse, CountDownLatch maySendRemainingBody, CountDownLatch responseFullySent, CountDownLatch mayDrainUpload) throws Exception {
        try (Socket socket = listener.accept()) {
            socket.setSoTimeout(TIMEOUT_MILLIS);
            InputStream input = socket.getInputStream();
            OutputStream output = socket.getOutputStream();
            String head = readHead(input);
            assertTrue(head.toLowerCase(Locale.ROOT).contains("\r\ncontent-length: " + body.length + "\r\n"), head);
            assertTrue(head.toLowerCase(Locale.ROOT).contains("\r\nconnection: close\r\n"), head);
            assertEquals(body[0], input.read());
            String response = "HTTP/1.1 413 Content Too Large\r\nContent-Length: " + responseBody.length() + "\r\n" + (closing ? "Connection: close\r\n" : "Connection: keep-alive\r\n") + "\r\n";
            int split = Math.min(2, responseBody.length());
            output.write((response + responseBody.substring(0, split)).getBytes(StandardCharsets.US_ASCII));
            output.flush();
            firstResponse.countDown();
            assertTrue(maySendRemainingBody.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));

            byte[] bytes = new byte[32 * 1024];
            int count = 1;
            if (closing) {
                if (secure) {
                    socket.setSoTimeout(250);
                }
                try {
                    while (count < body.length) {
                        int length = input.read(bytes);
                        if (length < 0) {
                            assertFalse(secure, "TLS peer received closure before it could finish the response");
                            break;
                        }
                        count = verifyPrefix(body, bytes, count, length);
                    }
                } catch (SocketTimeoutException timeout) {
                    if (!secure) {
                        throw timeout;
                    }
                }
            }

            output.write(responseBody.substring(split).getBytes(StandardCharsets.US_ASCII));
            output.flush();
            responseFullySent.countDown();
            if (!closing) {
                assertTrue(mayDrainUpload.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
            }
            socket.setSoTimeout(TIMEOUT_MILLIS);
            for (int length; count < body.length && (length = input.read(bytes)) >= 0; ) {
                count = verifyPrefix(body, bytes, count, length);
            }
            if (count == body.length) {
                assertEquals(-1, input.read(), "extra upload bytes");
            }
            return count;
        }
    }

    private static int verifyPrefix(byte[] expected, byte[] bytes, int count, int length) {
        for (int index = 0; index < length; index++) {
            if (count + index >= expected.length || bytes[index] != expected[count + index]) {
                fail("request content differs at " + (count + index));
            }
        }
        return count + length;
    }

    private static String readHead(InputStream input) throws Exception {
        ByteArrayOutputStream head = new ByteArrayOutputStream();
        int lastFour = 0;
        while (head.size() < 8192) {
            int value = input.read();
            assertNotEquals(-1, value, "unexpected end of request headers");
            head.write(value);
            lastFour = lastFour << 8 | value;
            if (lastFour == 0x0d0a0d0a) {
                return head.toString(StandardCharsets.US_ASCII);
            }
        }
        throw new AssertionError("request headers too long");
    }
}
