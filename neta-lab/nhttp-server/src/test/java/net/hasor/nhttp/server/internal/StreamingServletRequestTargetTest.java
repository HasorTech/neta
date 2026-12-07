/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Locale;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.DefaultFullHttpRequest;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import net.hasor.nhttp.server.container.ServletDispatcher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0},secure={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class StreamingServletRequestTargetTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0, false }, new Object[] { HttpVersion.HTTP_1_0, true }, new Object[] { HttpVersion.HTTP_1_1, false }, new Object[] { HttpVersion.HTTP_1_1, true });
    }

    private final HttpVersion             version;
    private final boolean                 secure;
    private       NetManager              manager;
    private       NetChannel              channel;
    private       DefaultFullHttpRequest  message;
    private       StreamingServletRequest request;

    public StreamingServletRequestTargetTest(HttpVersion version, boolean secure) {
        this.version = version;
        this.secure = secure;
    }

    @BeforeEach
    public void open() throws Exception {
        this.manager = new NetManager();
        this.channel = this.manager.connectSync(new VrtSocketAddress(1), init -> {
        }, VrtSoConfig.asServer());
    }

    @AfterEach
    public void close() throws Exception {
        releaseRequest();
        this.manager.shutdown();
    }

    @Test
    public void requestSchemeIsIndependentOfProxyFieldsAndTransport() {
        for (String scheme : new String[] { "http", "https", "web+demo", "HTTP", "HtTpS", "WEB+Demo" }) {
            create(HttpMethod.GET, "/target", "example.test");
            this.message.protocolVersion(HttpVersion.HTTP_2_0);
            this.message.scheme(scheme);
            this.message.addHeader("X-Forwarded-Proto", "ignored");

            assertEquals(StringUtils.lowerCase(scheme, Locale.ROOT), this.request.getScheme());
            assertEquals(StringUtils.equalsIgnoreCase("http", scheme) ? 80 : StringUtils.equalsIgnoreCase("https", scheme) ? 443 : -1, this.request.getPort());
            assertEquals(this.secure, this.request.isSecure());
            assertEquals("ignored", this.request.getHeader("X-Forwarded-Proto"));
        }
    }

    @Test
    public void http2CustomEmptyPathKeepsSchemeAuthorityAndOriginalTarget() {
        for (String path : new String[] { "", "/opaque:part?x=%2F", "//other.test/path?", "/?next=https://other.test/path" }) {
            create(HttpMethod.GET, path, "actual.test:8080");
            this.message.protocolVersion(HttpVersion.HTTP_2_0);
            this.message.scheme("web+demo");
            int query = path.indexOf('?');
            assertEquals(query < 0 ? path : path.substring(0, query), this.request.getRequestPath());
            assertEquals(query < 0 ? null : path.substring(query + 1), this.request.getQueryString());
            assertEquals("web+demo", this.request.getScheme());
            assertEquals("actual.test", this.request.getHost());
            assertEquals(8080, this.request.getPort());
            assertEquals(path, this.request.getRequestURI());
            assertEquals(this.secure, this.request.isSecure());
        }
    }

    @Test
    public void http2ExtendedConnectKeepsPathAndAuthoritySeparate() {
        for (String path : new String[] { "/chat?x=%2F", "/?", "//other.test/path" }) {
            create(HttpMethod.CONNECT, path, "actual.test:8443");
            this.message.protocolVersion(HttpVersion.HTTP_2_0);
            this.message.scheme("https");
            this.message.addHeader(":protocol", "connect-udp");
            int query = path.indexOf('?');
            assertEquals(query < 0 ? path : path.substring(0, query), this.request.getRequestPath());
            assertEquals(query < 0 ? null : path.substring(query + 1), this.request.getQueryString());
            assertEquals("actual.test", this.request.getHost());
            assertEquals(8443, this.request.getPort());
            assertEquals("https", this.request.getScheme());
            assertEquals("CONNECT", this.request.getMethod());
            assertEquals(path, this.request.getRequestURI());
        }
    }

    @Test
    public void customAuthorityUserinfoDoesNotBecomeTheHostOrPort() {
        for (String[] sample : new String[][] { { "user:pass@actual.test:8080", "actual.test", "8080" }, { "user@actual.test", "actual.test", "-1" }, { "user%40name@actual.test", "actual.test", "-1" }, { "@actual.test", "actual.test", "-1" }, { "user@[::1]:8080", "[::1]", "8080" }, { "user@[v1.a:b]:9", "[v1.a:b]", "9" }, { "user@", null, "-1" }, { "actual.test:8080", "actual.test", "8080" } }) {
            for (boolean http2 : new boolean[] { false, true }) {
                String target = http2 ? "/inspect?x=%2F" : "web+demo://" + sample[0] + "/inspect?x=%2F";
                String host = http2 ? sample[0] : "ignored.test";
                create(HttpMethod.GET, target, host);
                if (http2) {
                    this.message.protocolVersion(HttpVersion.HTTP_2_0);
                }
                this.message.scheme("web+demo");

                assertEquals(sample[1], this.request.getHost(), sample[0]);
                assertEquals(Integer.parseInt(sample[2]), this.request.getPort());
                assertEquals("web+demo", this.request.getScheme());
                assertEquals("/inspect", this.request.getRequestPath());
                assertEquals("x=%2F", this.request.getQueryString());
                assertEquals(host, this.request.getHeader("Host"));
                assertEquals(target, this.request.getRequestURI());
            }
        }
    }

    @Test
    public void http2ClassicConnectStillUsesTheTunnelAuthority() {
        create(HttpMethod.CONNECT, "[::1]:8443", "[::1]:8443");
        this.message.protocolVersion(HttpVersion.HTTP_2_0);

        assertEquals("", this.request.getRequestPath());
        assertNull(this.request.getQueryString());
        assertEquals("[::1]", this.request.getHost());
        assertEquals(8443, this.request.getPort());
    }

    @Test
    public void absoluteAuthorityOverridesHostWithoutChangingOriginalData() {
        String target = "http://actual.test:8081/a%2Fb?q=%2F";
        create(HttpMethod.GET, target, "ignored.test:99");

        assertEquals("/a%2Fb", this.request.getRequestPath());
        assertEquals("q=%2F", this.request.getQueryString());
        assertEquals("actual.test", this.request.getHost());
        assertEquals(8081, this.request.getPort());
        assertEquals("http", this.request.getScheme());
        assertEquals(this.secure, this.request.isSecure());
        assertEquals(target, this.request.getRequestURI());
        assertEquals("ignored.test:99", this.request.getHeader("Host"));
    }

    @Test
    public void bracketedLiteralsKeepTheirColonsAndExplicitPort() {
        for (String host : new String[] { "[2001:db8::1]", "[v1.a:b]" }) {
            for (boolean absolute : new boolean[] { false, true }) {
                create(HttpMethod.GET, absolute ? "https://" + host + ":8443/path" : "/path", absolute ? "ignored:9" : host + ":8443");
                assertEquals(host, this.request.getHost());
                assertEquals(8443, this.request.getPort());
                assertEquals("/path", this.request.getRequestPath());
                assertEquals(absolute || this.secure ? "https" : "http", this.request.getScheme());
            }
        }
    }

    @Test
    public void originFormDoesNotInterpretDoubleSlashesOrQueryAsAuthority() {
        for (String target : new String[] { "/path?next=http://other.test/a", "//other.test/path?next=//elsewhere" }) {
            create(HttpMethod.GET, target, "actual.test:8080");
            int query = target.indexOf('?');
            assertEquals(target.substring(0, query), this.request.getRequestPath());
            assertEquals(target.substring(query + 1), this.request.getQueryString());
            assertEquals("actual.test", this.request.getHost());
            assertEquals(8080, this.request.getPort());
            assertEquals(this.secure ? "https" : "http", this.request.getScheme());
        }
    }

    @Test
    public void emptyAbsolutePathAndEmptyQueryStayDistinct() {
        for (String suffix : new String[] { "", "?", "?a=b" }) {
            create(HttpMethod.GET, "https://actual.test" + suffix, "ignored.test");
            assertEquals("/", this.request.getRequestPath());
            assertEquals(StringUtils.isEmpty(suffix) ? null : suffix.substring(1), this.request.getQueryString());
            assertEquals(443, this.request.getPort());
        }
    }

    @Test
    public void absentAuthorityCannotBeReplacedByAnUnrelatedHost() {
        create(HttpMethod.GET, "foo:/path?query", "ignored.test:9000");
        assertEquals("/path", this.request.getRequestPath());
        assertEquals("query", this.request.getQueryString());
        assertNull(this.request.getHost());
        assertEquals(-1, this.request.getPort());
        assertEquals("foo", this.request.getScheme());
    }

    @Test
    public void authorityFormUsesTunnelTargetAndAsteriskKeepsItsShape() {
        create(HttpMethod.CONNECT, "[::1]:8443", "[::1]");
        assertEquals("[::1]", this.request.getHost());
        assertEquals(8443, this.request.getPort());
        assertEquals("", this.request.getRequestPath());
        assertNull(this.request.getQueryString());
        create(HttpMethod.OPTIONS, "*", "example.test");

        assertEquals("*", this.request.getRequestPath());
        assertNull(this.request.getQueryString());
        assertEquals("example.test", this.request.getHost());
    }

    @Test
    public void emptyPortUsesEffectiveSchemeAndHostOctetsRemainUnchanged() {
        create(HttpMethod.GET, "HtTpS://%41.example:/", "ignored.test");
        assertEquals("%41.example", this.request.getHost());
        assertEquals(443, this.request.getPort());
        assertEquals("https", this.request.getScheme());
        create(HttpMethod.GET, "/", " \tEXAMPLE.test:65536\t ");

        assertEquals("EXAMPLE.test", this.request.getHost());
        assertEquals(65536, this.request.getPort());
        assertEquals(" \tEXAMPLE.test:65536\t ", this.request.getHeader("Host"));
    }

    @Test
    public void anUnrepresentablePortCannotSilentlyBecomeTheDefaultPort() {
        for (String port : new String[] { "2147483648", "999999999999999999999" }) {
            for (boolean absolute : new boolean[] { false, true }) {
                create(HttpMethod.GET, absolute ? "http://actual.test:" + port + "/" : "/", absolute ? "ignored.test" : "actual.test:" + port);
                assertThrows(HttpBadRequestException.class, this.request::getPort);
            }
        }
    }

    @Test
    public void asyncDispatchOnlyOverridesTheDispatchPath() {
        String target = "http://actual.test:8080/original?x=%2f";
        create(HttpMethod.GET, target, "ignored.test");
        assertEquals("/original", this.request.getRequestPath());
        this.request.setAsyncDispatchPath("/redispatched");

        assertEquals("/redispatched", this.request.getRequestPath());
        assertEquals(target, this.request.getRequestURI());
        assertEquals("x=%2f", this.request.getQueryString());
        assertEquals("actual.test", this.request.getHost());
        assertEquals(8080, this.request.getPort());
        this.request.setAsyncDispatchPath(null);
        assertEquals("/original", this.request.getRequestPath());
    }

    @Test
    public void optionsEmptyPathIsNotNormalizedToSlash() {
        for (String scheme : new String[] { "http", "https" }) {
            for (String suffix : new String[] { "", "?", "?x=%2F" }) {
                String target = scheme + "://actual.test" + suffix;
                create(HttpMethod.OPTIONS, target, "ignored.test");

                assertEquals("", this.request.getRequestPath());
                assertEquals(StringUtils.isEmpty(suffix) ? null : suffix.substring(1), this.request.getQueryString());
                assertEquals(target, this.request.getRequestURI());
                assertEquals("actual.test", this.request.getHost());
                assertEquals(scheme, this.request.getScheme());
            }
        }
    }

    @Test
    public void optionsRuleDoesNotChangeOtherMethodsOrExplicitPaths() {
        for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.POST, HttpMethod.valueOf("options") }) {
            create(method, "http://actual.test?", "actual.test");
            assertEquals("/", this.request.getRequestPath());
            assertEquals("", this.request.getQueryString());
        }
        for (String target : new String[] { "/", "/?", "https://actual.test/", "https://actual.test/?" }) {
            create(HttpMethod.OPTIONS, target, "actual.test");
            assertEquals("/", this.request.getRequestPath());
            assertEquals(target.endsWith("?") ? "" : null, this.request.getQueryString());
        }
    }

    @Test
    public void configuredServerOptionsAndRootResourceKeepDistinctRoutes() throws IOException {
        ServletDispatcher dispatcher = new ServletDispatcher();
        HttpServlet serverOptions = options("server");
        dispatcher.addServlet("*", serverOptions);
        dispatcher.addServlet("", serverOptions);
        dispatcher.addServlet("/", options("root"));
        for (String target : new String[] { "*", "http://actual.test", "http://actual.test?", "http://actual.test?x=%2F", "/", "/?", "http://actual.test/", "http://actual.test/?" }) {
            create(HttpMethod.OPTIONS, target, "actual.test");
            MockServletResponse response = new MockServletResponse();
            dispatcher.dispatch(this.request, response);
            String query = target.contains("?") ? target.substring(target.indexOf('?') + 1) : null;
            boolean root = target.startsWith("/") || target.contains("actual.test/");
            assertEquals((root ? "root" : "server") + "|" + target + "|" + query, response.getBodyAsString());
            assertEquals(target, this.request.getRequestURI());
        }
    }

    private static HttpServlet options(String label) {
        return new HttpServlet() {
            @Override
            protected void doOptions(ServletRequest request, ServletResponse response) throws IOException {
                response.write(label + "|" + request.getRequestURI() + "|" + request.getQueryString());
            }
        };
    }

    private void create(HttpMethod method, String target, String host) {
        releaseRequest();
        this.message = new DefaultFullHttpRequest(this.version, method, target);
        if (host != null) {
            this.message.addHeader("Host", host);
        }
        this.request = StreamingServletRequest.fromFullHttpRequest(this.message, this.channel, this.secure, null);
    }

    private void releaseRequest() {
        if (this.request != null) {
            this.request.release();
            this.request = null;
        }
        if (this.message != null) {
            this.message.release();
            this.message = null;
        }
    }
}
