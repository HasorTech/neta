/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.Request;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "h2={0},tls={1}", quoteTextArguments = false)
@MethodSource("protocols")
public class NhttpTlsIdentityInteropTest {

    public static Collection<Object[]> protocols() {
        return Arrays.asList(new Object[][] { { false, "TLSv1.2" }, { false, "TLSv1.3" }, { true, "TLSv1.2" }, { true, "TLSv1.3" } });
    }

    private final boolean h2;
    private final String  tls;

    public NhttpTlsIdentityInteropTest(boolean h2, String tls) {
        this.h2 = h2;
        this.tls = tls;
    }

    @Test
    public void bothClientsAcceptDnsIdentityAndNetaSendsDnsSni() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            accepted(peer, "localhost", peer.clientConfig());
            List<String> names = List.copyOf(peer.names);
            assertTrue(StringUtils.isEmpty(names.get(0)) || StringUtils.equals(names.get(0), "localhost"), "JDK may omit SNI for a single-label control host");
            assertEquals("localhost", names.get(1));
        }
    }

    @Test
    public void bothClientsAcceptIpIdentityWithoutIpSni() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            accepted(peer, "127.0.0.1", peer.clientConfig());
            assertEquals(Arrays.asList("", ""), List.copyOf(peer.names));
        }
    }

    @Test
    public void bothClientsAcceptEquivalentIpv6FormsWithoutSni() throws Exception {
        try (Peer peer = new Peer("identity/ipv6", h2, tls, "::1")) {
            accepted(peer, "[::1]", peer.clientConfig());
            accepted(peer, "[0:0:0:0:0:0:0:1]", peer.clientConfig());
            assertEquals(Arrays.asList("", "", "", ""), List.copyOf(peer.names));
        }
    }

    @Test
    public void bothClientsRejectTrustedWrongDnsIdentity() throws Exception {
        rejected("wrong", "localhost", null);
    }

    @Test
    public void legacyClientAcceptsTheVerifiedUriIdentity() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(peer.clientConfig())) {
            for (String host : new String[] { "localhost", "127.0.0.1" }) {
                net.hasor.neta.http.client.HttpClientResponse response = client.execute(new Request.Builder().url(peer.url(host)).get().build());
                assertEquals(200, response.statusCode());
                assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                assertEquals("verified", response.bodyText());
            }
            assertEquals(2, peer.requests.get());
            assertEquals(Arrays.asList("localhost", ""), List.copyOf(peer.names));
        }
    }

    @Test
    public void legacyClientRejectsTheTrustedWrongUriIdentity() throws Exception {
        try (Peer peer = new Peer("identity/wrong", h2, tls)) {
            OkHttpClient control = peer.control(true);
            try {
                assertRejected(control, peer.url("localhost"));
                try (net.hasor.neta.http.client.NetaHttpClient client = legacyClient(peer.clientConfig())) {
                    try {
                        client.execute(new Request.Builder().url(peer.url("localhost")).get().build());
                        fail("legacy Neta client accepted an invalid HTTPS identity");
                    } catch (IOException expected) {
                        assertTlsRejection(expected);
                    }
                }
                assertEquals(0, peer.requests.get());
            } finally {
                close(control);
            }
        }
    }

    @Test
    public void legacyClientAuthorityAndSniCannotReplaceUriIdentity() throws Exception {
        try (Peer peer = new Peer("identity/wrong", h2, tls)) {
            SslConfig config = peer.clientConfig();
            config.setSniHostName("identity.invalid");
            String authority = "identity.invalid:" + peer.connector.getLocalPort();
            for (String field : h2 ? new String[] { "Host", ":authority" } : new String[] { "Host" }) {
                assertLegacyRejected(config, new Request.Builder().url(peer.url("localhost")).header(field, authority).get().build(), false);
            }
            assertEquals(0, peer.requests.get());
        }
    }

    @Test
    public void legacyClientChainOnlyTrustCannotAcceptCnOnlyIdentity() throws Exception {
        try (Peer peer = new Peer("identity/cn-only", h2, tls)) {
            X509TrustManager delegate = (X509TrustManager) peer.trust.getTrustManagers()[0];
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, new TrustManager[] { new ChainTrustManager(delegate) }, null);
            SslConfig config = new SslConfig();
            config.setSslContext(context);

            assertLegacyRejected(config, new Request.Builder().url(peer.url("localhost")).get().build(), false);
            assertEquals(0, peer.requests.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyClientAsyncPreservesTheIdentityFailure() throws Exception {
        try (Peer peer = new Peer("identity/wrong", h2, tls)) {
            assertLegacyRejected(peer.clientConfig(), new Request.Builder().url(peer.url("localhost")).get().build(), true);
            assertEquals(0, peer.requests.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyClientAsyncSucceedsWithOneIoThread() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(peer.clientConfig())) {
            net.hasor.neta.http.client.HttpClientResponse response = client.executeAsync(new Request.Builder().url(peer.url("localhost")).get().build()).get(5, TimeUnit.SECONDS);
            assertEquals(200, response.statusCode());
            assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
            assertEquals("verified", response.bodyText());
            assertEquals(1, peer.requests.get());
        }
    }

    private void assertLegacyRejected(SslConfig config, Request request, boolean asynchronous) throws Exception {
        try (net.hasor.neta.http.client.NetaHttpClient client = legacyClient(config)) {
            try {
                if (asynchronous) {
                    client.executeAsync(request).get(5, TimeUnit.SECONDS);
                } else {
                    client.execute(request);
                }
                fail("legacy Neta client accepted an invalid HTTPS identity");
            } catch (IOException | java.util.concurrent.ExecutionException expected) {
                assertTlsRejection(expected);
            }
        }
    }

    private net.hasor.neta.http.client.NetaHttpClient legacyClient(SslConfig ssl) {
        return new net.hasor.neta.http.client.NetaHttpClient(new net.hasor.neta.http.client.HttpClientConfig().ssl(ssl).timeoutMillis(3000).versionPolicy(h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1));
    }

    @Test
    public void bothClientsRejectTrustedWrongIpIdentity() throws Exception {
        rejected("wrong", "127.0.0.1", null);
    }

    @Test
    public void bothClientsRejectCnOnlyIdentity() throws Exception {
        rejected("cn-only", "localhost", null);
    }

    @Test
    public void bothClientsRejectIpSanAndMatchingCnForDnsHost() throws Exception {
        rejected("ip-only", "localhost", null);
    }

    @Test
    public void bothClientsRejectDnsEncodedIpIdentity() throws Exception {
        rejected("dns-ip", "127.0.0.1", null);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void partialWildcardCannotAuthorizeEitherPublicClient() throws Exception {
        verifySanSelection("partial-wildcard", false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void uriSanCannotReplaceDnsIdentityInEitherPublicClient() throws Exception {
        verifySanSelection("uri-only", false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void matchingLastDnsSanAuthorizesEitherPublicClient() throws Exception {
        verifySanSelection("mixed-last", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void matchingFirstDnsSanAuthorizesEitherPublicClient() throws Exception {
        verifySanSelection("mixed-first", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidWildcardDoesNotHideAnotherMatchingDnsSan() throws Exception {
        verifySanSelection("invalid-wildcard-and-exact", true);
    }

    private void verifySanSelection(String certificate, boolean accepted) throws Exception {
        try (Peer peer = new Peer("identity/" + certificate, h2, tls)) {
            String url = peer.url("localhost");
            OkHttpClient control = peer.control(true);

            try {
                if (accepted) {
                    try (okhttp3.Response response = control.newCall(new okhttp3.Request.Builder().url(url).build()).execute()) {
                        assertEquals(200, response.code());
                        assertEquals(h2 ? Protocol.HTTP_2 : Protocol.HTTP_1_1, response.protocol());
                        assertEquals("verified", response.body().string());
                    }
                } else {
                    assertRejected(control, url);
                }

                for (boolean chainOnly : new boolean[] { false, true }) {
                    SslConfig config = peer.clientConfig();
                    if (chainOnly) {
                        X509TrustManager delegate = (X509TrustManager) peer.trust.getTrustManagers()[0];
                        SSLContext context = SSLContext.getInstance("TLS");
                        context.init(null, new TrustManager[] { new ChainTrustManager(delegate) }, null);
                        config.setSslContext(context);
                    }
                    Request request = new Request.Builder().url(url).get().build();
                    if (accepted) {
                        try (HttpClient client = client(config)) {
                            net.hasor.nhttp.client.Response response = client.newCall(request).execute();
                            assertEquals(200, response.statusCode());
                            assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                            assertEquals("verified", response.bodyText());
                        }
                        try (net.hasor.neta.http.client.NetaHttpClient client = legacyClient(config)) {
                            net.hasor.neta.http.client.HttpClientResponse response = client.execute(request);
                            assertEquals(200, response.statusCode());
                            assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                            assertEquals("verified", response.bodyText());
                        }
                    } else {
                        assertRejected(config, request);
                        assertLegacyRejected(config, request, false);
                    }
                }
                assertEquals(accepted ? 5 : 0, peer.requests.get(), "Rejected identities must never dispatch HTTP");
            } finally {
                close(control);
            }
        }
    }

    @Test
    public void configuredSniCannotReplaceRequestIdentity() throws Exception {
        rejected("wrong", "localhost", "identity.invalid");
    }

    @Test
    public void explicitAuthorityPreservesUriIdentityAndDnsSni() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            String url = peer.url("localhost");
            String authority = "LOCALHOST:" + peer.connector.getLocalPort();
            OkHttpClient control = peer.control(true);

            try {
                try (okhttp3.Response response = control.newCall(new okhttp3.Request.Builder().url(url).header("Host", authority).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(h2 ? Protocol.HTTP_2 : Protocol.HTTP_1_1, response.protocol());
                    assertEquals("verified", response.body().string());
                }
                for (String field : h2 ? new String[] { "Host", ":authority" } : new String[] { "Host" }) {
                    try (HttpClient client = client(peer.clientConfig())) {
                        net.hasor.nhttp.client.Response response = client.newCall(new Request.Builder().url(url).header(field, authority).get().build()).execute();
                        assertEquals(200, response.statusCode());
                        assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                        assertEquals("verified", response.bodyText());
                    }
                }
                int count = h2 ? 3 : 2;
                assertEquals(count, peer.requests.get());
                assertEquals(count, peer.authorities.size());
                for (String received : peer.authorities) {
                    assertTrue(StringUtils.equalsIgnoreCase(authority, received), received);
                }
                List<String> names = List.copyOf(peer.names);
                assertEquals(count, names.size());
                for (int i = 1; i < names.size(); i++) {
                    assertEquals("localhost", names.get(i));
                }
            } finally {
                close(control);
            }
        }
    }

    @Test
    public void authorityOverridesCannotAuthorizeACertificateForAnotherUriHost() throws Exception {
        try (Peer peer = new Peer("identity/wrong", h2, tls)) {
            String url = peer.url("localhost");
            String authority = "identity.invalid:" + peer.connector.getLocalPort();
            OkHttpClient control = peer.control(true);

            try {
                assertRejected(control, new okhttp3.Request.Builder().url(url).header("Host", authority).build());
                for (String field : h2 ? new String[] { "Host", ":authority" } : new String[] { "Host" }) {
                    assertRejected(peer.clientConfig(), new Request.Builder().url(url).header(field, authority).get().build());
                }
                assertEquals(0, peer.requests.get(), "an authority override must not bypass URI identity verification");
            } finally {
                close(control);
            }
        }
    }

    @Test
    public void customChainTrustStillRequiresRequestIdentity() throws Exception {
        try (Peer peer = new Peer("identity/wrong", h2, tls)) {
            X509TrustManager delegate = (X509TrustManager) peer.trust.getTrustManagers()[0];
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, new TrustManager[] { new ChainTrustManager(delegate) }, null);
            SslConfig config = new SslConfig();
            config.setSslContext(context);
            OkHttpClient control = peer.control(true);
            try {
                assertRejected(control, peer.url("localhost"));
                assertRejected(config, peer.url("localhost"));
                assertEquals(0, peer.requests.get());
            } finally {
                close(control);
            }
        }
    }

    @Test
    public void pinnedFactoryWorksWithoutExplicitContextOrProtocols() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            SslConfig config = new SslConfig();
            config.setTrustManagerFactory(peer.trust);
            accepted(peer, "localhost", config);
        }
    }

    @Test
    public void pinnedManagersWorkWithoutExplicitContextOrProtocols() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            SslConfig config = new SslConfig();
            config.setTrustManagers(peer.trust.getTrustManagers());
            accepted(peer, "localhost", config);
        }
    }

    @Test
    public void pinnedStoreWorksWithoutExplicitContextOrProtocols() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            SslConfig config = new SslConfig();
            config.setKeyStore(peer.trusted);
            accepted(peer, "localhost", config);
        }
    }

    @Test
    public void bothClientsRejectAnUntrustedCertificate() throws Exception {
        try (Peer peer = new Peer("interop-localhost", h2, tls)) {
            SSLContext system = SSLContext.getInstance("TLS");
            system.init(null, null, null);
            SslConfig config = new SslConfig();
            config.setSslContext(system);
            OkHttpClient control = peer.control(false);
            try {
                assertRejected(control, peer.url("localhost"));
                assertRejected(config, peer.url("localhost"));
                assertRejected((SslConfig) null, peer.url("localhost"));
                assertEquals(0, peer.requests.get());
            } finally {
                close(control);
            }
        }
    }

    private void accepted(Peer peer, String host, SslConfig config) throws Exception {
        int before = peer.requests.get();
        OkHttpClient control = peer.control(true);

        try {
            try (okhttp3.Response response = control.newCall(new okhttp3.Request.Builder().url(peer.url(host)).build()).execute()) {
                assertEquals(200, response.code());
                assertEquals(h2 ? Protocol.HTTP_2 : Protocol.HTTP_1_1, response.protocol());
                assertEquals("verified", response.body().string());
            }
            try (HttpClient client = client(config)) {
                net.hasor.nhttp.client.Response response = client.newCall(new Request.Builder().url(peer.url(host)).get().build()).execute();
                assertEquals(200, response.statusCode());
                assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                assertEquals("verified", response.bodyText());
            }
            assertEquals(before + 2, peer.requests.get());
        } finally {
            close(control);
        }
    }

    private void rejected(String certificate, String host, String sni) throws Exception {
        try (Peer peer = new Peer("identity/" + certificate, h2, tls)) {
            OkHttpClient control = peer.control(true);
            SslConfig config = peer.clientConfig();
            config.setSniHostName(sni);
            if (sni != null) {
                config.setPeerHost(sni);
                config.setEndpointAlgorithm("");
            }
            try {
                assertRejected(control, peer.url(host));
                assertRejected(config, peer.url(host));
                assertEquals(0, peer.requests.get(), "rejected identity must not reach HTTP");
                assertEquals(sni, config.getSniHostName(), "a call must not mutate shared SSL config");
                if (sni != null) {
                    assertEquals(sni, config.getPeerHost());
                    assertEquals("", config.getEndpointAlgorithm());
                }
            } finally {
                close(control);
            }
        }
    }

    private HttpClient client(SslConfig config) {
        return HttpClient.newBuilder().ssl(config).versionPolicy(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1).connectTimeout(3000).readTimeout(3000).writeTimeout(3000).callTimeout(5000).build();
    }

    private void assertRejected(SslConfig config, String url) throws Exception {
        assertRejected(config, new Request.Builder().url(url).get().build());
    }

    private void assertRejected(SslConfig config, Request request) throws Exception {
        try (HttpClient client = client(config)) {
            try {
                client.newCall(request).execute();
                fail("Neta accepted an invalid HTTPS identity");
            } catch (IOException expected) {
                assertFalse(expected.toString().contains("timed out"), "identity rejection must not depend on a timer: " + expected);
                assertTlsRejection(expected);
            }
        }
    }

    private static void assertRejected(OkHttpClient client, String url) throws IOException {
        assertRejected(client, new okhttp3.Request.Builder().url(url).build());
    }

    private static void assertRejected(OkHttpClient client, okhttp3.Request request) throws IOException {
        try (okhttp3.Response ignored = client.newCall(request).execute()) {
            fail("OkHttp accepted an invalid HTTPS identity");
        } catch (IOException expected) {
            assertFalse(expected.toString().contains("timed out"), expected.toString());
            assertTlsRejection(expected);
        }
    }

    private static void assertTlsRejection(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof javax.net.ssl.SSLException || cause instanceof CertificateException) {
                return;
            }
        }
        fail("expected a TLS/certificate failure, not " + failure);
    }

    private static void close(OkHttpClient client) {
        client.connectionPool().evictAll();
        client.dispatcher().executorService().shutdownNow();
    }

    private static final class ChainTrustManager extends X509ExtendedTrustManager {
        private final X509TrustManager delegate;

        private ChainTrustManager(X509TrustManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            delegate.checkClientTrusted(chain, authType);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            delegate.checkServerTrusted(chain, authType);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
            checkClientTrusted(chain, authType);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
            checkServerTrusted(chain, authType);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine) throws CertificateException {
            checkClientTrusted(chain, authType);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine) throws CertificateException {
            checkServerTrusted(chain, authType);
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
        }
    }

    private static final class Peer implements AutoCloseable {
        private final Server              server      = new Server();
        private final ServerConnector     connector;
        private final TrustManagerFactory trust;
        private final KeyStore            trusted;
        private final SSLContext          clientTls;
        private final AtomicInteger       requests    = new AtomicInteger();
        private final Queue<String>       names       = new ConcurrentLinkedQueue<>();
        private final Queue<String>       authorities = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable>    errors      = new ConcurrentLinkedQueue<>();

        private Peer(String certificate, boolean h2, String tls) throws Exception {
            this(certificate, h2, tls, "127.0.0.1");
        }

        private Peer(String certificate, boolean h2, String tls, String bindHost) throws Exception {
            X509Certificate cert;
            PrivateKey key;
            try (InputStream certIn = getClass().getResourceAsStream("/ssl/" + certificate + ".crt"); InputStream keyIn = getClass().getResourceAsStream("/ssl/interop-localhost.key")) {
                cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(certIn);
                String pem = new String(keyIn.readAllBytes(), StandardCharsets.US_ASCII).replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "");
                key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(pem)));
            }
            trusted = KeyStore.getInstance("PKCS12");
            trusted.load(null, null);
            trusted.setCertificateEntry("peer", cert);
            trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(trusted);
            clientTls = SSLContext.getInstance("TLS");
            clientTls.init(null, trust.getTrustManagers(), null);
            char[] password = "test-only".toCharArray();
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(null, password);
            keys.setKeyEntry("peer", key, password, new X509Certificate[] { cert });
            KeyManagerFactory km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            km.init(keys, password);
            SSLContext serverTls = SSLContext.getInstance("TLS");
            serverTls.init(km.getKeyManagers(), null, null);
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(serverTls);
            ssl.setIncludeProtocols(tls);
            ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(h2 ? "h2" : "http/1.1");
            HttpConfiguration http = new HttpConfiguration();
            connector = new ServerConnector(server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2 ? new HTTP2ServerConnectionFactory(http) : new HttpConnectionFactory(http));
            connector.setHost(bindHost);
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    try {
                        assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                        SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) base.getHttpChannel().getEndPoint();
                        SSLSession session = endpoint.getSslConnection().getSSLEngine().getSession();
                        assertEquals(tls, session.getProtocol());
                        String name = "";
                        for (SNIServerName serverName : ((ExtendedSSLSession) session).getRequestedServerNames()) {
                            if (serverName instanceof SNIHostName) {
                                name = ((SNIHostName) serverName).getAsciiName();
                            }
                        }
                        names.add(name);
                        authorities.add(request.getServerName() + ":" + request.getServerPort());
                        requests.incrementAndGet();
                        byte[] body = "verified".getBytes(StandardCharsets.US_ASCII);
                        response.setStatus(200);
                        response.setContentLength(body.length);
                        response.getOutputStream().write(body);
                    } catch (Throwable e) {
                        errors.add(e);
                        throw e;
                    } finally {
                        base.setHandled(true);
                    }
                }
            });
            try {
                server.start();
            } catch (Throwable e) {
                server.stop();
                throw e;
            }
        }

        private SslConfig clientConfig() {
            SslConfig config = new SslConfig();
            config.setSslContext(clientTls);
            return config;
        }

        private OkHttpClient control(boolean pinned) {
            OkHttpClient.Builder builder = new OkHttpClient.Builder().connectTimeout(3, TimeUnit.SECONDS).readTimeout(3, TimeUnit.SECONDS).callTimeout(5, TimeUnit.SECONDS).retryOnConnectionFailure(false);
            if (pinned) {
                builder.sslSocketFactory(clientTls.getSocketFactory(), (X509TrustManager) trust.getTrustManagers()[0]);
            }
            return builder.build();
        }

        private String url(String host) {
            return "https://" + host + ":" + connector.getLocalPort() + "/identity";
        }

        @Override
        public void close() throws Exception {
            server.stop();
            assertTrue(errors.isEmpty(), errors.toString());
        }
    }
}
