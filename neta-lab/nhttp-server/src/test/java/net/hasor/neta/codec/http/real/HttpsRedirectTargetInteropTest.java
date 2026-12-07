/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.util.Promise;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

/** Plaintext requests on the real TLS-detect port, with independent Jetty peers/parsing. */

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpsRedirectTargetInteropTest {
    private static ServletInteropTls tls;
    private final  HttpVersion       version;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0 }, new Object[] { HttpVersion.HTTP_1_1 });
    }

    public HttpsRedirectTargetInteropTest(HttpVersion version) {
        this.version = version;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyAbsoluteTargetOverridesTheHostFieldWithoutChangingEscapes() throws Exception {
        try (Peer peer = new Peer()) {
            Promise.Completable<Connection> connected = new Promise.Completable<>();
            peer.client.getDestination("http", "localhost", peer.listener.getListenPort()).newConnection(connected);
            Connection connection = connected.get(5, TimeUnit.SECONDS);
            try {
                String target = "http://actual.test:8081/a%2Fb?q=%2f&empty=";
                Request request = peer.client.newRequest(target).path(target).version(this.version).header("Host", "ignored.test:99").timeout(5, TimeUnit.SECONDS);
                FutureResponseListener result = new FutureResponseListener(request);
                connection.send(request, result);
                ContentResponse response = result.get(5, TimeUnit.SECONDS);
                assertEquals(301, response.getStatus());
                assertEquals(this.version, response.getVersion());
                assertEquals("https://actual.test:8081/a%2Fb?q=%2f&empty=", response.getHeaders().get("Location"));
            } finally {
                connection.close();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawTargetFormsProduceOneCompleteRedirectParsedByJetty() throws Exception {
        try (Peer peer = new Peer()) {
            for (String[] form : new String[][] { { "GET", "HTTP://[2001:db8::1]:8443/a?", "https://[2001:db8::1]:8443/a?" }, { "GET", "http://[v1.a:b]:8087/a", "https://[v1.a:b]:8087/a" }, { "GET", "http://actual.test?", "https://actual.test?" }, { "GET", "//path-not-authority/a?x=http://other.test", "https://ignored.test//path-not-authority/a?x=http://other.test" }, { "OPTIONS", "*", "https://ignored.test" }, { "CONNECT", "actual.test:443", "https://actual.test:443" } }) {
                Parsed response = peer.raw(form[0], form[1]);
                assertEquals(301, response.status, form[1]);
                assertEquals(form[2], response.location, form[1]);
                assertEquals(version, response.version);
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void plaintextDoesNotClaimToServeHttpsOrOtherSchemeOrigins() throws Exception {
        try (Peer peer = new Peer()) {
            for (String target : new String[] { "https://actual.test/a", "HTTPS://actual.test/a", "urn:example:resource", "custom://actual.test/a" }) {
                Parsed response = peer.raw("GET", target);
                assertEquals(421, response.status, target);
                assertNull(response.location, target);
            }
        }
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer server;
        private final HttpClient     client = new HttpClient();
        private final NetListen      listener;

        private Peer() throws Exception {
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            this.server = new NetaHttpServer().http2(true).ssl(config);
            this.client.setFollowRedirects(false);
            try {
                this.listener = ServletTestTransport.start(this.server, true);
                this.client.start();
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        private Parsed raw(String method, String target) throws Exception {
            try (Socket socket = new Socket("localhost", this.listener.getListenPort())) {
                socket.setSoTimeout(5000);
                byte[] request = (method + " " + target + " " + version + "\r\nHost: ignored.test\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
                for (int offset = 0; offset < request.length; offset += 7) {
                    socket.getOutputStream().write(request, offset, Math.min(7, request.length - offset));
                }
                socket.getOutputStream().flush();

                Parsed response = new Parsed();
                HttpParser parser = new HttpParser(response);
                byte[] input = new byte[37];
                int count;
                while ((count = socket.getInputStream().read(input)) >= 0) {
                    ByteBuffer data = ByteBuffer.wrap(input, 0, count);
                    while (data.hasRemaining()) {
                        int before = data.position();
                        parser.parseNext(data);
                        assertTrue(data.position() > before, "response parser made no progress");
                    }
                }

                parser.atEOF();
                parser.parseNext(ByteBuffer.allocate(0));
                assertEquals(1, response.completed, "one complete response before transport close");
                return response;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.client.stop();
            } finally {
                this.server.stop();
            }
        }
    }

    private static final class Parsed implements HttpParser.ResponseHandler {
        private int         status;
        private HttpVersion version;
        private String      location;
        private int         completed;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version;
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "Location")) {
                assertNull(this.location, "duplicate Location");
                this.location = field.getValue();
            }
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            content.position(content.limit());
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.completed++;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("truncated redirect");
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
