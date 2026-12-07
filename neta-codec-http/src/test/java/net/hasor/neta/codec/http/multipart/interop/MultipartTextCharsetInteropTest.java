/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart.interop;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.IllegalCharsetNameException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.servlet.MultipartConfigElement;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.Part;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.real.InteropTls;
import okhttp3.*;
import okhttp3.Request;
import okhttp3.Response;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class MultipartTextCharsetInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "TCP" }, { "TLSv1.2" }, { "TLSv1.3" } });
    }

    private final String transport;

    public MultipartTextCharsetInteropTest(String transport) {
        this.transport = transport;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUsesAnExplicitQuotedPartCharset() throws Exception {
        verify("text/plain; charset=\"ISO-8859-1\"", null, false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUsesTheDefaultCharsetForFollowingFields() throws Exception {
        verify("text/plain", "ISO-8859-1", false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUsesALateDefaultCharsetForEarlierFields() throws Exception {
        verify("text/plain", "ISO-8859-1", true, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyPrefersThePartCharsetOverTheFormDefault() throws Exception {
        verify("text/plain; charset=ISO-8859-1", "UTF-8", false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUsesUtf8WithoutACharsetDeclaration() throws Exception {
        verify("text/plain", null, false, StandardCharsets.UTF_8);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyIgnoresMimeCommentsAfterTheMediaType() throws Exception {
        verify("text/plain (comment); charset=ISO-8859-1", null, false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyIgnoresMimeCommentsAfterTheCharset() throws Exception {
        verify("text/plain; charset=ISO-8859-1 (comment)", null, false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jetty94TreatsAPreValueCommentAsPartOfTheCharsetName() throws Exception {
        verify("text/plain; charset=(comment)ISO-8859-1", null, false, StandardCharsets.ISO_8859_1, 500);
    }

    private void verify(String type, String defaultCharset, boolean lateDefault, Charset encoding) throws Exception {
        verify(type, defaultCharset, lateDefault, encoding, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUnfoldsThePartCharset() throws Exception {
        verify("text/plain;\r\n\tcharset=ISO-8859-1", null, false, StandardCharsets.ISO_8859_1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyUnfoldsCommentsBeforeParsingTheCharset() throws Exception {
        verify("text/plain (first\r\n second);\r\n charset=ISO-8859-1", null, false, StandardCharsets.ISO_8859_1);
    }

    private void verify(String type, String defaultCharset, boolean lateDefault, Charset encoding, int expectedStatus) throws Exception {
        Path directory = Files.createTempDirectory("neta-multipart-text-peer-");
        Server server = new Server();
        AtomicReference<Throwable> charsetFailure = new AtomicReference<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).callTimeout(5, TimeUnit.SECONDS).protocols(List.of(Protocol.HTTP_1_1));

        HttpConfiguration http = new HttpConfiguration();
        http.setMultiPartFormDataCompliance(MultiPartFormDataCompliance.RFC7578);
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        ServerConnector connector;
        if (secure) {
            InteropTls tls = new InteropTls();
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(this.transport);
            connector = new ServerConnector(server, 1, 1, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory(http));
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        } else {
            connector = new ServerConnector(server, 1, 1, new HttpConnectionFactory(http));
        }
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);

        server.setHandler(new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException, ServletException {
                base.setHandled(true);
                request.setAttribute(org.eclipse.jetty.server.Request.MULTIPART_CONFIG_ELEMENT, new MultipartConfigElement(directory.toString()));
                Collection<Part> parts = List.of();
                try {
                    parts = request.getParts();
                    response.setStatus(200);
                    response.setContentType("text/plain; charset=UTF-8");
                    response.getWriter().write(Arrays.toString(request.getParameterValues("field")) + ":" + request.getParameter("_charset_"));
                } catch (IOException | ServletException | RuntimeException failure) {
                    charsetFailure.set(failure);
                    throw failure;
                } finally {
                    for (Part part : parts)
                        part.delete();
                }
            }
        });

        OkHttpClient client = builder.build();
        try {
            server.start();
            // Send literal MIME headers so OkHttp's HTTP media-type parser cannot normalize them first.
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            if (defaultCharset != null && !lateDefault) {
                appendPart(body, "_charset_", null, defaultCharset.getBytes(StandardCharsets.US_ASCII));
            }
            appendPart(body, "field", type, "caf\u00e9".getBytes(encoding));
            appendPart(body, "field", "text/plain; charset=UTF-8", "\u5185\u5bb9".getBytes(StandardCharsets.UTF_8));
            if (defaultCharset != null && lateDefault) {
                appendPart(body, "_charset_", null, defaultCharset.getBytes(StandardCharsets.US_ASCII));
            }
            body.writeBytes("--charset-boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
            Request request = new Request.Builder().url((secure ? "https" : "http") + "://localhost:" + connector.getLocalPort() + "/upload").post(RequestBody.create(body.toByteArray(), MediaType.get("multipart/form-data; boundary=charset-boundary"))).build();
            try (Response response = client.newCall(request).execute()) {
                String result = response.body().string();
                assertEquals(expectedStatus, response.code(), result);
                assertEquals(Protocol.HTTP_1_1, response.protocol());
                if (secure) {
                    assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                }
                if (expectedStatus == 200) {
                    assertEquals("[caf\u00e9, \u5185\u5bb9]:" + defaultCharset, result);
                    assertNull(charsetFailure.get());
                } else {
                    Throwable failure = charsetFailure.get();
                    assertNotNull(failure);
                    while (failure.getCause() != null)
                        failure = failure.getCause();

                    assertInstanceOf(IllegalCharsetNameException.class, failure, failure.toString());
                    assertEquals("(comment)iso-8859-1", StringUtils.lowerCase(failure.getMessage(), java.util.Locale.ROOT));
                }
            }
        } finally {
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            try {
                server.stop();
                server.join();
            } finally {
                try (java.util.stream.Stream<Path> paths = Files.walk(directory)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList())
                        Files.deleteIfExists(path);
                }
            }
        }
    }

    private static void appendPart(ByteArrayOutputStream out, String name, String type, byte[] value) {
        String head = "--charset-boundary\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\n" + (type == null ? "" : "Content-Type: " + type + "\r\n") + "\r\n";
        out.writeBytes(head.getBytes(StandardCharsets.US_ASCII));
        out.writeBytes(value);
        out.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
    }
}
