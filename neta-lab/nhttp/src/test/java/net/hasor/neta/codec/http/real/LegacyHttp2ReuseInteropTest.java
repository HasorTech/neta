/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.concurrent.*;
import javax.net.ssl.SSLContext;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.http.client.*;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class LegacyHttp2ReuseInteropTest {
    private static final int WAIT_SECONDS = 5;

    @Test
    public void syncAndAsyncReuseWhileTimeoutAndCancellationStayOnTheirStreams() throws Exception {
        HttpClientConfig config = new HttpClientConfig().versionPolicy(HttpVersionPolicy.HTTP_2).timeoutMillis(30_000);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            java.util.concurrent.Future<HttpClientResponse> initial = caller.submit(() -> client.execute(peer.request("/initial")));
            Stream first = peer.nextStream();
            assertEquals(1, first.getId());
            peer.reply(first, "first");
            assertResponse(initial.get(WAIT_SECONDS, TimeUnit.SECONDS), "first");

            config.timeoutMillis(45_000);
            CompletableFuture<HttpClientResponse> cancellationCallback = new CompletableFuture<>();
            Future<HttpClientResponse> cancelled = client.executeAsync(peer.request("/cancel"), callback(cancellationCallback));
            Stream pending = peer.nextStream();
            assertSame(first.getSession(), pending.getSession());
            assertEquals(3, pending.getId());

            CompletableFuture<HttpClientResponse> successCallback = new CompletableFuture<>();
            Future<HttpClientResponse> success = client.executeAsync(peer.request("/sibling"), callback(successCallback));
            Stream sibling = peer.nextStream();
            assertSame(first.getSession(), sibling.getSession());
            assertEquals(5, sibling.getId());
            assertTrue(cancelled.cancel());
            peer.assertCancelled(pending);
            assertFalse(cancellationCallback.isDone());
            peer.reply(sibling, "sibling");
            HttpClientResponse result = success.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertResponse(result, "sibling");
            assertSame(result, successCallback.get(WAIT_SECONDS, TimeUnit.SECONDS));

            java.util.concurrent.Future<HttpClientResponse> timed = caller.submit(() -> client.execute(peer.request("/timeout"), 1_000));
            Stream stalled = peer.nextStream();
            assertSame(first.getSession(), stalled.getSession());
            ExecutionException failure = assertThrows(ExecutionException.class, () -> timed.get(WAIT_SECONDS, TimeUnit.SECONDS));
            IOException timeout = assertInstanceOf(IOException.class, failure.getCause());
            assertInstanceOf(TimeoutException.class, timeout.getCause());
            peer.assertCancelled(stalled);

            Future<HttpClientResponse> finalCall = client.executeAsync(peer.request("/final"));
            Stream next = peer.nextStream();
            assertSame(first.getSession(), next.getSession());
            assertEquals(9, next.getId());
            peer.reply(next, "next");
            assertResponse(finalCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "next");
        } finally {
            caller.shutdownNow();
        }
    }

    @Test
    public void callerBodyPreparationKeepsTheFullSocketWriteTimeout() throws Exception {
        HttpClientConfig config = new HttpClientConfig().versionPolicy(HttpVersionPolicy.HTTP_2);
        CountDownLatch preparationStarted = new CountDownLatch(1);
        CountDownLatch releasePreparation = new CountDownLatch(1);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            Future<HttpClientResponse> initial = client.executeAsync(peer.request("/warm"));
            Stream warm = peer.nextStream();
            peer.reply(warm, "warm");
            assertResponse(initial.get(WAIT_SECONDS, TimeUnit.SECONDS), "warm");

            Request post = new Request.Builder().url(peer.url("/slow-prepare")).post(ContentBody.stream(() -> {
                preparationStarted.countDown();
                try {
                    if (!releasePreparation.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
                        throw new IOException("test did not release body preparation");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
                return new ByteArrayInputStream(new byte[] { 1, 2, 3 });
            })).build();
            java.util.concurrent.Future<HttpClientResponse> response = caller.submit(() -> client.execute(post, 1_000));
            assertTrue(preparationStarted.await(WAIT_SECONDS, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> response.get(1_500, TimeUnit.MILLISECONDS));
            releasePreparation.countDown();
            peer.reply(peer.nextStream(), "prepared");
            assertResponse(response.get(WAIT_SECONDS, TimeUnit.SECONDS), "prepared");
        } finally {
            releasePreparation.countDown();
            caller.shutdownNow();
        }
    }

    @Test
    public void changedBodyLimitUsesTheNewConnectionProfile() throws Exception {
        HttpClientConfig config = new HttpClientConfig().versionPolicy(HttpVersionPolicy.HTTP_2).maxContentLength(128);
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            Future<HttpClientResponse> firstCall = client.executeAsync(peer.request("/larger-profile"));
            Stream first = peer.nextStream();
            peer.reply(first, "large profile");
            assertResponse(firstCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "large profile");

            config.maxContentLength(16);
            Future<HttpClientResponse> secondCall = client.executeAsync(peer.request("/smaller-profile"));
            Stream second = peer.nextStream();
            assertNotSame(first.getSession(), second.getSession());
            assertEquals(1, second.getId());
            peer.reply(second, "small profile");
            assertResponse(secondCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "small profile");
        }
    }

    @Test
    public void changingCallerTlsProtocolsSelectsANewNegotiatedConnection() throws Exception {
        TlsContexts tls = loadTlsContexts();
        String[] protocols = { "TLSv1.2" };
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(tls.client);
        ssl.setProtocols(protocols);
        HttpClientConfig config = new HttpClientConfig().versionPolicy(HttpVersionPolicy.AUTO).ssl(ssl);
        try (Peer peer = new Peer(tls.server); NetaHttpClient client = new NetaHttpClient(config)) {
            Future<HttpClientResponse> firstCall = client.executeAsync(peer.request("/tls12"));
            Stream first = peer.nextStream();
            assertEquals("TLSv1.2", tlsVersion(first));
            peer.reply(first, "first");
            assertResponse(firstCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "first");

            protocols[0] = "TLSv1.3";
            Future<HttpClientResponse> secondCall = client.executeAsync(peer.request("/tls13"));
            Stream second = peer.nextStream();
            assertNotSame(first.getSession(), second.getSession());
            assertEquals("TLSv1.3", tlsVersion(second));
            peer.reply(second, "second");
            assertResponse(secondCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "second");

            Future<HttpClientResponse> thirdCall = client.executeAsync(peer.request("/tls13-again"));
            Stream third = peer.nextStream();
            assertSame(second.getSession(), third.getSession());
            assertEquals("TLSv1.3", tlsVersion(third));
            peer.reply(third, "third");
            assertResponse(thirdCall.get(WAIT_SECONDS, TimeUnit.SECONDS), "third");
        }
    }

    private static String tlsVersion(Stream stream) {
        SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) stream.getSession()).getEndPoint();
        return endpoint.getSslConnection().getSSLEngine().getSession().getProtocol();
    }

    private static TlsContexts loadTlsContexts() throws Exception {
        X509Certificate[] chain;
        PrivateKey privateKey;
        try (InputStream cert = LegacyHttp2ReuseInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream key = LegacyHttp2ReuseInteropTest.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            chain = SslUtils.toX509Certificates(cert);
            privateKey = SslUtils.toPrivateKey(key, null);
        }
        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        JsseUtils.loadKeyStore(keys, chain, privateKey, password);
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", chain[0]);
        var clientTrust = JsseUtils.buildTrustManagerFactory(trust, null).getTrustManagers();
        SSLContext server = SSLContext.getInstance("TLS");
        server.init(JsseUtils.buildKeyManagerFactory(keys, password, null).getKeyManagers(), clientTrust, null);
        SSLContext client = SSLContext.getInstance("TLS");
        client.init(null, clientTrust, null);
        return new TlsContexts(server, client);
    }

    private static final class TlsContexts {
        private final SSLContext server;
        private final SSLContext client;

        private TlsContexts(SSLContext server, SSLContext client) {
            this.server = server;
            this.client = client;
        }

        public SSLContext getServer() {
            return this.server;
        }

        public SSLContext getClient() {
            return this.client;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof TlsContexts other
                && java.util.Objects.equals(this.server, other.server)
                && java.util.Objects.equals(this.client, other.client);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.server);
            hash = 31 * hash + java.util.Objects.hashCode(this.client);
            return hash;
        }

        @Override
        public String toString() {
            return "TlsContexts[server=" + this.server + ", client=" + this.client + "]";
        }
    }

    private static HttpClientCallback callback(CompletableFuture<HttpClientResponse> callback) {
        return new HttpClientCallback() {
            @Override
            public void onSuccess(HttpClientResponse response) {
                callback.complete(response);
            }

            @Override
            public void onFailure(Throwable error) {
                callback.completeExceptionally(error);
            }
        };
    }

    private static void assertResponse(HttpClientResponse response, String body) {
        assertEquals(200, response.statusCode());
        assertEquals(HttpVersion.HTTP_2_0, response.version());
        assertEquals(body, response.bodyText());
    }

    private static final class Peer implements AutoCloseable {
        private final Server                          server    = new Server();
        private final LinkedBlockingQueue<Stream>     opened    = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<ResetFrame> cancelled = new LinkedBlockingQueue<>();
        private final int                             port;
        private final boolean                         secure;

        private Peer() throws Exception {
            this(null);
        }

        private Peer(SSLContext tls) throws Exception {
            this.secure = tls != null;
            RawHTTP2ServerConnectionFactory factory = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame headers) {
                    Peer.this.opened.add(stream);
                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onReset(Stream current, ResetFrame frame, Callback callback) {
                            Peer.this.cancelled.add(frame);
                            callback.succeeded();
                        }
                    };
                }
            });
            ServerConnector connector;
            if (this.secure) {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls);
                ssl.setIncludeProtocols("TLSv1.2", "TLSv1.3");
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, factory);
            } else {
                connector = new ServerConnector(this.server, factory);
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            this.server.addConnector(connector);
            this.server.start();
            this.port = connector.getLocalPort();
        }

        private Request request(String path) {
            return new Request.Builder().url(this.url(path)).get().build();
        }

        private String url(String path) {
            String origin = this.secure ? "https://localhost:" : "http://127.0.0.1:";
            return origin + this.port + path;
        }

        private Stream nextStream() throws InterruptedException {
            Stream stream = this.opened.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(stream, "the request never reached the peer");
            return stream;
        }

        private void reply(Stream stream, String text) throws Exception {
            byte[] body = text.getBytes(StandardCharsets.US_ASCII);
            HttpFields fields = new HttpFields();
            fields.put("content-length", Integer.toString(body.length));
            MetaData response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
            CompletableFuture<Void> sent = new CompletableFuture<>();
            stream.headers(new HeadersFrame(stream.getId(), response, null, false), Callback.from(() -> stream.data(new DataFrame(stream.getId(), ByteBuffer.wrap(body), true), Callback.from(() -> sent.complete(null), sent::completeExceptionally)), sent::completeExceptionally));
            sent.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }

        private void assertCancelled(Stream stream) throws InterruptedException {
            ResetFrame reset = this.cancelled.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(reset, "the peer did not observe cancellation of " + stream.getId());
            assertEquals(stream.getId(), reset.getStreamId());
            assertEquals(Http2ErrorCode.CANCEL, reset.getError());
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
        }
    }
}
