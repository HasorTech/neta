/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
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
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.routing.HttpAggregatorOverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.http.HttpCompliance;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1FieldSyntaxInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final InteropTls tls;

    public Http1FieldSyntaxInteropTest(boolean secure) throws Exception {
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void routedServersRejectOversizedRequestLines() throws Exception {
        assertRoutedRejection("GET /" + "a".repeat(9000) + " HTTP/1.1\r\nHost: localhost\r\n\r\n" + requestWire("HTTP/1.1", "X-Probe: sentinel\r\n", true), 414);
    }

    @Test
    public void routedServersRejectOversizedHeaders() throws Exception {
        assertRoutedRejection("GET /fields HTTP/1.1\r\nHost: localhost\r\nX-Limit: " + "a".repeat(9000) + "\r\n\r\n" + requestWire("HTTP/1.1", "X-Probe: sentinel\r\n", true), 431);
    }

    @Test
    public void routedServersRejectShortMalformedHeads() throws Exception {
        assertRoutedRejection("A\n\n", 400);
    }

    private void assertRoutedRejection(String wire, int status) throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230, true)) {
            for (int port : servers.ports()) {
                String response = request(port, wire);
                assertStatus("port=" + port, response, status);
                assertEquals(1, response.split("HTTP/1\\.[01] ", -1).length - 1, response);
                assertFalse(response.contains("200 OK"), response);
                assertFalse(response.contains("sentinel"), response);
                if (port == servers.listener.getListenPort() && tls == null && status != 400) {
                    assertTrue(response.contains("\r\nContent-Length: 0\r\n"), response);
                    assertTrue(response.contains("\r\nConnection: close\r\n"), response);
                    assertTrue(response.endsWith("\r\n\r\n"), response);
                    String date = Arrays.stream(response.split("\r\n")).filter(line -> line.startsWith("Date: ")).findFirst().orElseThrow();
                    java.time.ZonedDateTime.parse(date.substring(6), java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void bothServersPreserveTokensWhitespaceAndOpaqueValues() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (String value : new String[] { "", "value \t\u0080\u00ff" }) {
                    for (int port : servers.ports()) {
                        String fields = "X!#$%&'*+-.^_`|~: token\r\nX-Probe: \t" + value + " \t\r\n";
                        String response = request(port, requestWire(version, fields, true));
                        assertTrue(response.startsWith("HTTP/1.1 200") || response.startsWith("HTTP/1.0 200"), response);
                        assertEquals(value, response.substring(response.indexOf("\r\n\r\n") + 4));
                    }
                }
            }
            assertEquals(4, servers.netaRequests.get());
            assertEquals(4, servers.jettyRequests.get());
            assertTrue(servers.errors.isEmpty(), servers.errors.toString());
        }
    }

    @Test
    public void missingHostIsAcceptedOnlyForHttp10() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (int port : servers.ports()) {
                    String response = request(port, "GET /fields " + version + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    int status = StringUtils.equals(version, "HTTP/1.0") ? 200 : 400;
                    assertTrue(response.startsWith("HTTP/1.1 " + status) || response.startsWith("HTTP/1.0 " + status), response);
                }
            }
            assertEquals(1, servers.netaRequests.get());
            assertEquals(1, servers.jettyRequests.get());
        }
    }

    @Test
    public void duplicateHostsAreRejectedEvenWhereJettyAcceptsThem() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (String value : new String[] { "localhost", "second.test", "" }) {
                    for (String target : new String[] { "/fields", "http://localhost/fields" }) {
                        for (int port : servers.ports()) {
                            String wire = "GET " + target + " " + version + "\r\nHost: localhost\r\nX-Between: v\r\nhOsT: " + value + "\r\nContent-Length: 0\r\n\r\n" + requestWire("HTTP/1.1", "X-Probe: sentinel\r\n", true);
                            String response = request(port, wire);
                            // Jetty 9.4.54 tracks Host presence but does not reject duplicate lines.
                            int status = port == servers.connector.getLocalPort() ? 200 : 400;
                            assertTrue(response.startsWith("HTTP/1.1 " + status) || response.startsWith("HTTP/1.0 " + status), version + " " + target + ": " + response);
                            if (status == 400) {
                                assertFalse(response.contains("200 OK"), response);
                            }
                        }
                    }
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(12, servers.jettyRequests.get());
        }
    }

    @Test
    public void hostRejectionRecordsJettyParserDifferences() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String value : new String[] { "name:abc", "name:80:90", "[::1", "[:::]", "exa mple.test", "user@example.test", "a/path", "a%xy" }) {
                for (int port : servers.ports()) {
                    String wire = "GET /fields HTTP/1.1\r\nHost: " + value + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    String response = request(port, wire);
                    boolean jettyAccepts = port == servers.connector.getLocalPort() && !StringUtils.equals(value, "name:abc") && !StringUtils.equals(value, "[::1");
                    assertTrue(response.startsWith("HTTP/1.1 " + (jettyAccepts ? 200 : 400)), value + ": " + response);
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(6, servers.jettyRequests.get());
        }
    }

    @Test
    public void normalHostNamesAndIpv6LiteralsReachBothServers() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String value : new String[] { "localhost", "example.test:8080", "127.0.0.1", "[::1]", "[2001:db8::1]:443" }) {
                for (int port : servers.ports()) {
                    String wire = "GET /fields HTTP/1.1\r\nHost: " + value + "\r\nX-Probe: accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    String response = request(port, wire);
                    assertTrue(response.startsWith("HTTP/1.1 200"), value + ": " + response);
                    assertEquals("accepted", response.substring(response.indexOf("\r\n\r\n") + 4));
                }
            }
            assertEquals(5, servers.netaRequests.get());
            assertEquals(5, servers.jettyRequests.get());
        }
    }

    @Test
    public void invalidRequestsCloseBeforeDispatchOrPipelinedSuccess() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (String field : new String[] { "X Bad: value", "X-Bad : value", "X-Bad\t: value", "X-Bad: a\0b", "X-Bad: a\rb" }) {
                    for (int port : servers.ports()) {
                        String wire = requestWire(version, field + "\r\n", false) + requestWire("HTTP/1.1", "X-Probe: sentinel\r\n", true);
                        String response = request(port, wire);
                        assertTrue(response.startsWith("HTTP/1.1 400") || response.startsWith("HTTP/1.0 400"), field + ": " + response);
                        assertFalse(response.contains("200 OK"), response);
                        assertFalse(response.contains("sentinel"), response);
                    }
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void legacyRequestFoldingIsNormalizedInHttp10() throws Exception {
        // Jetty's strict modern mode rejects folding; its RFC2616 mode retains legacy parsing.
        try (Servers servers = new Servers(HttpCompliance.RFC2616)) {
            for (int port : servers.ports()) {
                String response = request(port, requestWire("HTTP/1.0", "X-Probe: first\r\n \tsecond: part\r\n", true));
                assertEquals("first second: part", response.substring(response.indexOf("\r\n\r\n") + 4));
            }
            assertEquals(1, servers.netaRequests.get());
            assertEquals(1, servers.jettyRequests.get());
        }
    }

    @Test
    public void modernRequestFoldingUsesTheRejectionPolicy() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (int port : servers.ports()) {
                String response = request(port, requestWire("HTTP/1.1", "X-Probe: first\r\n Content-Length: 99\r\n", false));
                assertTrue(response.startsWith("HTTP/1.1 400"), response);
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void bothClientsPreserveResponseOpaqueValues() throws Exception {
        assertClients("X-Probe: \tvalue \t\u0080\u00ff \t\r\nContent-Length: 0\r\n", "value \t\u0080\u00ff", false, false);
    }

    @Test
    public void bothClientsUnfoldBeforeInterpretingFields() throws Exception {
        assertClients("X-Probe: first\r\n \tsecond: part\r\n\tthird\r\nContent-Length: 0\r\n", "first second: part third", true, false);
        assertClients("X-Probe: first\r\n Content-Length: 99\r\nContent-Length: 0\r\n", "first Content-Length: 99", true, false);
        assertClients("X-Probe:\r\n \tvalue\r\nContent-Length:\r\n\t0\r\n", "value", true, false);
        assertClients("X-Probe: first \t\r\n \tsecond\r\nContent-Length: 0\r\n", "first second", true, false);
    }

    @Test
    public void foldedResponsesSurviveByteSizedSocketWrites() throws Exception {
        assertClients("X-Probe: first\r\n \tsecond\r\nContent-Length: 0\r\n", "first second", true, true);
    }

    @Test
    public void bothClientsRejectMalformedResponseFields() throws Exception {
        for (String field : new String[] { "X Bad: value", "X-Bad : value", "X-Bad: a\0b", "X-Bad: a\rb", "X-Bad: value\r" }) {
            for (boolean jetty : new boolean[] { true, false }) {
                try (Http1WirePeer peer = new Http1WirePeer(this.tls, "HTTP/1.1 200 OK\r\n" + field + "\r\nContent-Length: 0\r\n\r\n")) {
                    Outcome outcome = jetty ? receiveJetty(peer, false) : receiveNeta(peer);
                    peer.await();

                    assertFalse(outcome.complete, "jetty=" + jetty + " field=" + field);
                    assertTrue(outcome.errors.stream().anyMatch(Http1FieldSyntaxInteropTest::isProtocolError), outcome.errors.toString());
                }
            }
        }
    }

    @Test
    public void bothServersAcceptExtensionMethodsAndAllFourTargetForms() throws Exception {
        String[][] lines = { { "GET", "/start?raw=%2F&query=one+two" }, { "get", "/lowercase" }, { "X-Custom", "/extension" }, { "GET", "http://localhost/absolute?q=v" }, { "CONNECT", "localhost:443" }, { "OPTIONS", "*" } };
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (String[] line : lines) {
                    for (int port : servers.ports()) {
                        String host = StringUtils.equals(line[0], "CONNECT") ? line[1] : "localhost";
                        String wire = line[0] + " " + line[1] + " " + version + "\r\nHost: " + host + "\r\nX-Probe: accepted\r\nConnection: close\r\n\r\n";
                        String response = request(port, wire);
                        int status = StringUtils.equals(line[0], "CONNECT") ? 403 : 200;
                        assertStatus(wire, response, status);
                        assertTrue(response.contains("\r\nX-Request-Method: " + line[0] + "\r\n"), response);
                        assertEquals("accepted", response.substring(response.indexOf("\r\n\r\n") + 4));
                    }
                }
            }
            assertEquals(lines.length * 2, servers.netaRequests.get());
            assertEquals(lines.length * 2, servers.jettyRequests.get());
        }
    }

    @Test
    public void invalidStartLinesCannotDispatchTheFollowingPipelinedRequest() throws Exception {
        String[] lines = { "G(ET / HTTP/1.1", "GE:T / HTTP/1.1", "G\0ET / HTTP/1.1", "GET /bad%xy HTTP/1.1", "GET /bad\0path HTTP/1.1", "CONNECT localhost:abc HTTP/1.1" };
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String line : lines) {
                for (int port : servers.ports()) {
                    String wire = line + "\r\nHost: localhost\r\n\r\n" + requestWire("HTTP/1.1", "X-Probe: sentinel\r\n", true);
                    String response = request(port, wire);
                    assertStatus(line, response, 400);
                    assertFalse(response.contains("200 OK"), response);
                    assertFalse(response.contains("sentinel"), response);
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void versionParsingRecordsJettyCompatibilityDifferences() throws Exception {
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (String version : new String[] { "http/1.1", "HTTP/+1.1", "HTTP/1.01", "HTTP/3.0", "HTTP/1.2", "HTTP/1.9" }) {
                for (int port : servers.ports()) {
                    String wire = requestWire(version, "", true);
                    boolean jetty = port == servers.connector.getLocalPort();
                    boolean higherMinor = StringUtils.equals(version, "HTTP/1.2") || StringUtils.equals(version, "HTTP/1.9") || StringUtils.equals(version, "HTTP/1.01");
                    int status = jetty ? (StringUtils.equals(version, "http/1.1") ? 200 : 505) : higherMinor ? 200 : StringUtils.equals(version, "HTTP/3.0") ? 505 : 400;
                    String response = request(port, wire);
                    assertStatus(version, response, status);
                    if (status == 200) {
                        assertTrue(response.startsWith("HTTP/1.1 "), response);
                    }
                }
            }
            assertEquals(3, servers.netaRequests.get());
            assertEquals(1, servers.jettyRequests.get());
        }
    }

    @Test
    public void bothServersAcceptAnEightThousandOctetRequestLine() throws Exception {
        String line = "GET /" + "x".repeat(8000 - "GET / HTTP/1.1".length()) + " HTTP/1.1";
        assertEquals(8000, line.length());
        try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
            for (int port : servers.ports()) {
                String response = request(port, line + "\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                assertStatus("8000 octets", response, 200);
            }
            assertEquals(1, servers.netaRequests.get());
            assertEquals(1, servers.jettyRequests.get());
        }
    }

    @Test
    public void bothClientsRejectStatusOverflowAndNonDigits() throws Exception {
        for (String status : new String[] { "2000", "4294967496", "18446744073709551816", "+200", "-200", "20a" }) {
            assertClientStartLine("HTTP/1.1 " + status + " bad", -1, -1, null);
        }
    }

    @Test
    public void responseStatusWidthAndSeparatorsRecordJettyLeniency() throws Exception {
        assertClientStartLine("HTTP/1.1 0200 padded", 200, -1, "padded");
        // RFC 9112 Section 4 allows the reason phrase to be omitted: neta accepts what Jetty rejects.
        assertClientStartLine("HTTP/1.1 200", 200, 200, null);
        assertClientStartLine("HTTP/1.1  200 spaced", 200, -1, "spaced");
        assertClientStartLine("HTTP/1.1 200 ", 200, 200, null);
    }

    @Test
    public void bothClientsPreserveUnknownCodesAndOpaqueReasons() throws Exception {
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (int status : new int[] { 200, 299, 499, 599, 700, 999 }) {
                String reason = "custom\t phrase \u0080\u00ff";
                assertClientStartLine(version + " " + status + " " + reason, status, status, reason);
            }
        }
    }

    @Test
    public void bothClientsRejectControlOctetsInReasons() throws Exception {
        for (String reason : new String[] { "bad\0text", "bad\rtext", "bad\u000btext", "bad\u001ftext", "bad\u007ftext" }) {
            assertClientStartLine("HTTP/1.1 200 " + reason, -1, -1, null);
        }
    }

    @Test
    public void higherMinorResponseVersionsRetainHttp11Semantics() throws Exception {
        for (String version : new String[] { "HTTP/1.2", "HTTP/1.9" }) {
            assertClientStartLine(version + " 200 OK", -1, 200, "OK");
        }
        assertClientStartLine("http/1.1 200 OK", 200, -1, "OK");
        assertClientStartLine("HTTP/3.0 200 OK", -1, -1, null);
    }

    @Test
    public void historicalVersionsRecordTheModernJettyPolicyDifference() throws Exception {
        for (String version : new String[] { "HTTP/01.0", "HTTP/1.00", "HTTP/0001.000", "HTTP/01.1", "HTTP/1.01", "HTTP/1.10" }) {
            try (Servers servers = new Servers(HttpCompliance.RFC7230)) {
                for (int port : servers.ports()) {
                    boolean jetty = port == servers.connector.getLocalPort();
                    String response = request(port, requestWire(version, "X-Probe: historical\r\n", true));
                    assertStatus(version, response, jetty ? 505 : 200);
                    if (!jetty) {
                        String expectedVersion = normalizedVersion(version);
                        assertTrue(response.startsWith(expectedVersion + " 200 "), response);
                        assertTrue(response.endsWith("historical"), response);
                    }
                }
                assertEquals(1, servers.netaRequests.get());
                assertEquals(0, servers.jettyRequests.get());
                assertTrue(servers.errors.isEmpty(), servers.errors.toString());
            }
            assertClientStartLine(version + " 200 OK", -1, 200, "OK");
        }
    }

    private static String normalizedVersion(String line) {
        int end = line.indexOf(' ');
        String version = end < 0 ? line : line.substring(0, end);
        return version.substring(version.indexOf('.') + 1).chars().allMatch(value -> value == '0') ? "HTTP/1.0" : "HTTP/1.1";
    }

    private void assertClientStartLine(String line, int jettyStatus, int netaStatus, String reason) throws Exception {
        for (boolean jetty : new boolean[] { true, false }) {
            try (Http1WirePeer peer = new Http1WirePeer(this.tls, line + "\r\nContent-Length: 0\r\n\r\n")) {
                Outcome outcome = jetty ? receiveJetty(peer, false) : receiveNeta(peer);
                peer.await();
                int status = jetty ? jettyStatus : netaStatus;
                String label = "jetty=" + jetty + " line=" + line + " errors=" + outcome.errors;
                assertEquals(status >= 0, outcome.complete, label);
                if (status >= 0) {
                    assertEquals(status, outcome.status, label);
                    assertFalse(outcome.errors.stream().anyMatch(Http1FieldSyntaxInteropTest::isProtocolError), label);
                    if (reason != null) {
                        assertEquals(reason, outcome.reason, label);
                    }

                    assertEquals(normalizedVersion(line), outcome.version, label);
                    assertEquals("0", outcome.length, label);
                } else {
                    assertTrue(outcome.errors.stream().anyMatch(Http1FieldSyntaxInteropTest::isProtocolError), label);
                }
            }
        }
    }

    private static void assertStatus(String label, String response, int status) {
        assertTrue(response.startsWith("HTTP/1.1 " + status + " ") || response.startsWith("HTTP/1.0 " + status + " "), label + ": " + response);
    }

    private void assertClients(String fields, String value, boolean folding, boolean byteWrites) throws Exception {
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (boolean jetty : new boolean[] { true, false }) {
                try (Http1WirePeer peer = new Http1WirePeer(this.tls, version + " 200 OK\r\n" + fields + "\r\n", Http1WirePeer.CloseMode.NORMAL, byteWrites)) {
                    Outcome outcome = jetty ? receiveJetty(peer, folding) : receiveNeta(peer);
                    peer.await();
                    String label = "jetty=" + jetty + ", " + version + ": " + outcome.errors;
                    assertTrue(outcome.complete, label);
                    assertEquals(200, outcome.status, label);
                    assertEquals(value, outcome.value, label);
                    assertEquals("0", outcome.length, label);
                }
            }
        }
    }

    private Outcome receiveJetty(Http1WirePeer peer, boolean folding) throws Exception {
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.tls != null) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        client.setHttpCompliance(folding ? HttpCompliance.RFC2616 : HttpCompliance.RFC7230);
        Outcome outcome = new Outcome();
        try {
            client.start();
            try {
                ContentResponse response = client.newRequest(peer.url()).timeout(5, TimeUnit.SECONDS).send();
                assertEquals(0, response.getContent().length);
                outcome.status = response.getStatus();
                outcome.reason = response.getReason();
                outcome.version = response.getVersion().asString();
                outcome.value = response.getHeaders().get("X-Probe");
                outcome.length = response.getHeaders().get("Content-Length");
                outcome.complete = true;
            } catch (Exception e) {
                outcome.errors.add(e);
            }
        } finally {
            client.stop();
        }
        return outcome;
    }

    private Outcome receiveNeta(Http1WirePeer peer) throws Exception {
        NetManager neta = new NetManager();
        Outcome outcome = new Outcome();
        CompletableFuture<Void> closed = new CompletableFuture<>();

        try {
            NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", peer.port()), ctx -> {
                ProtoConfig bounded = new ProtoConfig();
                bounded.setRcvSlotSize(1);
                if (this.tls != null) {
                    ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(false, "http/1.1")));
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
                                assertEquals(0, response.content().readableBytes());
                                assertFalse(outcome.complete);
                                outcome.status = response.status().code();
                                outcome.reason = response.reasonText();
                                outcome.version = response.protocolVersion().toString();
                                outcome.value = response.getString("X-Probe");
                                outcome.length = response.getString("Content-Length");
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
            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> outcome.errors.add(p.getError()));
            channel.onClose(c -> closed.complete(null));
            if (this.tls != null) {
                assertTrue(waitUntil(() -> channel.findProtoContext(SslContext.class).isReady(), 5000), outcome.errors.toString());
            }
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/wire", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "localhost:" + peer.port());
            channel.sendData(request).get(5, TimeUnit.SECONDS);
            closed.get(5, TimeUnit.SECONDS);
        } finally {
            neta.shutdown();
        }
        return outcome;
    }

    private static boolean isProtocolError(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof HttpProtocolException || cause instanceof org.eclipse.jetty.client.HttpResponseException) {
                return true;
            }
        }
        return false;
    }

    private static String requestWire(String version, String fields, boolean close) {
        return "GET /fields " + version + "\r\nHost: localhost\r\n" + fields + "Content-Length: 0\r\n" + (close ? "Connection: close\r\n" : "") + "\r\n";
    }

    private String request(int port, String wire) throws Exception {
        Socket socket = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
        try (Socket connection = socket) {
            connection.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            connection.setSoTimeout(5000);
            if (connection instanceof SSLSocket ssl) {
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
            }
            connection.getOutputStream().write(wire.getBytes(StandardCharsets.ISO_8859_1));
            connection.getOutputStream().flush();
            ByteArrayOutputStream response = new ByteArrayOutputStream();
            InputStream input = connection.getInputStream();
            byte[] buffer = new byte[1024];

            for (int read; (read = input.read(buffer)) >= 0; ) {
                response.write(buffer, 0, read);
                assertTrue(response.size() < 65536, "unbounded response");
            }

            return response.toString(StandardCharsets.ISO_8859_1);
        }
    }

    private static final class Outcome {
        private volatile boolean          complete;
        private volatile int              status;
        private volatile String           reason;
        private volatile String           version;
        private volatile String           value;
        private volatile String           length;
        private final    Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
    }

    private final class Servers implements AutoCloseable {
        private final NetManager       neta          = new NetManager();
        private final Server           jetty         = new Server();
        private final NetListen        listener;
        private final ServerConnector  connector;
        private final AtomicInteger    netaRequests  = new AtomicInteger();
        private final AtomicInteger    jettyRequests = new AtomicInteger();
        private final Queue<Throwable> errors        = new ConcurrentLinkedQueue<>();

        private Servers(HttpCompliance compliance) throws Exception {
            this(compliance, false);
        }

        private Servers(HttpCompliance compliance, boolean routed) throws Exception {
            HttpConnectionFactory http = new HttpConnectionFactory();
            http.setHttpCompliance(compliance);
            if (tls == null) {
                this.connector = new ServerConnector(this.jetty, http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.jetty, new SslConnectionFactory(ssl, "http/1.1"), http);
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.jetty.addConnector(this.connector);
            this.jetty.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    jettyRequests.incrementAndGet();
                    String value = request.getHeader("X-Probe");
                    byte[] body = (StringUtils.defaultString(value)).getBytes(StandardCharsets.ISO_8859_1);
                    // Deny a syntactically valid CONNECT without switching this echo fixture into a tunnel.
                    response.setStatus(StringUtils.equals(request.getMethod(), "CONNECT") ? 403 : 200);
                    response.setHeader("X-Request-Method", request.getMethod());
                    response.setContentLength(body.length);
                    response.setHeader("Connection", "close");
                    response.getOutputStream().write(body);
                    base.setHandled(true);
                }
            });

            try {
                this.jetty.start();
                ProtoInitializer pipeline = ctx -> {
                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    netaRequests.incrementAndGet();
                                    String value = request.getString("X-Probe");
                                    ByteBuf body = ByteBuf.wrap((StringUtils.defaultString(value)).getBytes(StandardCharsets.ISO_8859_1));
                                    HttpStatus status = request.method() == HttpMethod.CONNECT ? HttpStatus.FORBIDDEN : HttpStatus.OK;
                                    FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), status, body);
                                    response.addHeader("X-Request-Method", request.method().name());
                                    response.addHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                    context.sendData(response).onCompleted(v -> context.getChannel().close()).onFailed(future -> errors.add(future.getCause()));
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                };
                this.listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }
                    if (routed) {
                        ProtoConfig slots = new ProtoConfig();
                        slots.setRcvSlotSize(1);
                        slots.setSndSlotSize(1);
                        if (tls == null) {
                            ctx.addLastDecoder("probe", slots, new HttpRouteDecoder());
                        }
                        ProtoHelper.standard(slots).nextRouteAsStatic("route", tls == null ? new HttpAggregatorRoute() : new HttpAggregatorOverTlsRoute(), routing -> routing.branchByInitializer(HttpRouteKey.BRANCH_H1, pipeline)).config(ctx);
                    } else {
                        pipeline.config(ctx);
                    }
                }, TcpProvider.newConfig());
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private int[] ports() {
            return new int[] { this.connector.getLocalPort(), this.listener.getListenPort() };
        }

        @Override
        public void close() throws Exception {
            try {
                this.neta.shutdown();
            } finally {
                this.jetty.stop();
                this.jetty.join();
            }
        }
    }
}
