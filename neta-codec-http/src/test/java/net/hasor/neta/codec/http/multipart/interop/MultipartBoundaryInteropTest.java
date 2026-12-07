/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart.interop;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.servlet.MultipartConfigElement;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.Part;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;
import net.hasor.neta.codec.http.multipart.MultipartEncoder;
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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class MultipartBoundaryInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "TCP" }, { "TLSv1.2" }, { "TLSv1.3" } });
    }

    private final String transport;

    public MultipartBoundaryInteropTest(String transport) {
        this.transport = transport;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaEncodedBoundariesAreDecodedByJetty() throws Exception {
        verifyJettyMultipart(false, "field", null, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportPaddedBoundariesAgreeWithJetty() throws Exception {
        verifyJettyMultipart(true, "field", null, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void longPreambleIsDiscardedByJettyAndNeta() throws Exception {
        verifyJettyMultipart(true, "field", null, true, null, null, "p".repeat(128 * 1024));
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void payloadCannotSupplyMissingDispositionHeaders() throws Exception {
        verifyJettyMultipart(false, "field", null, true, null, "Missing content-disposition", "preamble", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void quotedPartMetadataIsDecodedByJetty() throws Exception {
        verifyJettyMultipart(false, "field\"\\id", "file\"name.txt", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void filenameBeforeNameIsDecodedByJetty() throws Exception {
        verifyJettyMultipart(false, "field", "upload.txt", true, "form-data; filename=\"upload.txt\"; name=\"field\"");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void foldedDispositionParametersAgreeWithJetty() throws Exception {
        verifyJettyMultipart(false, "field", "upload.txt", true, "form-data;\r\n\tname=\"field\";\r\n filename=\"upload.txt\"");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void extensionParameterCannotSupplyTheNameToJetty() throws Exception {
        verifyJettyMultipart(false, "field", null, true, "form-data; x-name=\"decoy\"; name=\"field\"");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void quotedExtensionCannotSupplyTheNameToJetty() throws Exception {
        verifyJettyMultipart(false, "field", null, true, "form-data; note=\"name=decoy\"; name=\"field\"");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void quotedSeparatorsAndFilenameEscapesAgreeWithJetty() throws Exception {
        verifyJettyMultipart(false, "field;id", "file\"\\name;id.txt", true, "form-data; name=\"field;id\"; filename=\"file\\\"\\\\name;id.txt\"");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaAcceptsMimeWhitespaceRejectedByJetty94() throws Exception {
        verifyJettyMultipart(false, "{field}", "upload.txt", true, "form-data ; NAME \t= \t{field} ; FILENAME = upload.txt", "No name in part");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void parameterCaseAndTokenValuesAgreeWithJetty() throws Exception {
        verifyJettyMultipart(false, "{field}", "upload.txt", true, "form-data ; NAME={field} ; FILENAME=upload.txt");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyFieldNamesAgreeWithJetty() throws Exception {
        verifyJettyMultipart(false, "", null, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void utf8FieldNamesAndFilenamesAgreeWithJetty() throws Exception {
        verifyJettyMultipart(false, "caf\u00e9-\u5b57\u6bb5-e\u0301-\uD83D\uDE80", "r\u00e9sum\u00e9-\u6587\u4ef6-\uD83D\uDE80.bin", true);
    }

    private void verifyJettyMultipart(boolean padded, String fieldName, String fileName, boolean compareNeta) throws Exception {
        verifyJettyMultipart(padded, fieldName, fileName, compareNeta, null);
    }

    private void verifyJettyMultipart(boolean padded, String fieldName, String fileName, boolean compareNeta, String disposition) throws Exception {
        verifyJettyMultipart(padded, fieldName, fileName, compareNeta, disposition, null);
    }

    private void verifyJettyMultipart(boolean padded, String fieldName, String fileName, boolean compareNeta, String disposition, String peerFailure) throws Exception {
        verifyJettyMultipart(padded, fieldName, fileName, compareNeta, disposition, peerFailure, "preamble");
    }

    private void verifyJettyMultipart(boolean padded, String fieldName, String fileName, boolean compareNeta, String disposition, String peerFailure, String preamble) throws Exception {
        verifyJettyMultipart(padded, fieldName, fileName, compareNeta, disposition, peerFailure, preamble, false);
    }

    private void verifyJettyMultipart(boolean padded, String fieldName, String fileName, boolean compareNeta, String disposition, String peerFailure, String preamble, boolean emptyHeaderPart) throws Exception {
        Path directory = Files.createTempDirectory("neta-multipart-peer-");
        Server server = new Server();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).callTimeout(5, TimeUnit.SECONDS).protocols(List.of(Protocol.HTTP_1_1));

        ServerConnector connector;
        HttpConfiguration http = new HttpConfiguration();
        http.setMultiPartFormDataCompliance(MultiPartFormDataCompliance.RFC7578);
        boolean secure = !StringUtils.equals(this.transport, "TCP");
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
                Collection<Part> parts = request.getParts();
                try {
                    StringBuilder result = new StringBuilder().append(parts.size());
                    for (Part part : parts) {
                        try (InputStream input = part.getInputStream()) {
                            result.append(':').append(part.getName()).append(':').append(new String(input.readAllBytes(), StandardCharsets.UTF_8));
                            if (part.getSubmittedFileName() != null) {
                                result.append(':').append(part.getSubmittedFileName());
                            }
                        }
                    }
                    response.setStatus(200);
                    response.setCharacterEncoding("UTF-8");
                    response.getWriter().write(result.toString());
                } finally {
                    for (Part part : parts)
                        part.delete();
                }
            }
        });

        OkHttpClient client = builder.build();
        try {
            server.start();
            for (String boundary : new String[] { "a b", "AZaz09'()+_,-./:=?", "a".repeat(70) }) {
                MultipartEncoder encoder = new MultipartEncoder(boundary, StandardCharsets.UTF_8);
                if (fileName != null) {
                    encoder.addFile(fieldName, fileName, "text/plain", "value".getBytes(StandardCharsets.UTF_8));
                } else {
                    encoder.addField(fieldName, "value");
                }
                byte[] data = encoder.encode();
                if (disposition != null) {
                    data = ("--" + boundary + "\r\nContent-Disposition: " + disposition + "\r\n\r\nvalue\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8);
                }
                if (padded) {
                    String wire = new String(data, StandardCharsets.UTF_8).replace("--" + boundary + "\r\n", "--" + boundary + " \t\r\n").replace("--" + boundary + "--\r\n", "--" + boundary + "-- \t\r\n");
                    data = (preamble + "\r\n" + wire + "epilogue").getBytes(StandardCharsets.UTF_8);
                }
                if (emptyHeaderPart) {
                    data = ("--" + boundary + "\r\n\r\nContent-Disposition: form-data; name=\"forged\"\r\n\r\nvalue\r\n" + new String(data, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
                }
                Request request = new Request.Builder().url((secure ? "https" : "http") + "://localhost:" + connector.getLocalPort() + "/upload").header("Content-Type", encoder.contentType()).post(RequestBody.create(data, null)).build();
                try (Response response = client.newCall(request).execute()) {
                    String responseBody = response.body().string();
                    assertEquals(Protocol.HTTP_1_1, response.protocol());
                    if (secure) {
                        assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                    }
                    if (peerFailure == null) {
                        assertEquals(200, response.code(), responseBody);
                        assertEquals("1:" + fieldName + ":value" + (fileName == null ? "" : ":" + fileName), responseBody);
                    } else {
                        // This pins a peer limitation, not Neta's acceptance rule.
                        assertEquals(500, response.code(), responseBody);
                        assertTrue(responseBody.contains(peerFailure), responseBody);
                    }
                }
                if (compareNeta) {
                    ByteBuf input = ByteBuf.wrap(data);
                    List<FileUpload> parts = List.of();

                    try {
                        parts = MultipartDecoder.decode(input, boundary);
                        assertEquals(1, parts.size());
                        assertEquals(fieldName, parts.get(0).name());
                        assertEquals(fileName, parts.get(0).filename());
                        assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.UTF_8));
                        assertEquals(0, input.readerIndex());
                        assertEquals(1, input.refCnt());
                    } finally {
                        parts.forEach(FileUpload::release);
                        input.release();
                    }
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
}
