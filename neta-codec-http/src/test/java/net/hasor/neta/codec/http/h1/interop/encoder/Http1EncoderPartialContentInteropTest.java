/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderPartialContentInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderPartialContentInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void jettyReceivesSingleAndMultipartPartialContent() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                for (String form : List.of("full", "staged")) {
                    ContentResponse single = client.newRequest(server.url("/partial-content/" + form + "/single")).version(org.eclipse.jetty.http.HttpVersion.HTTP_1_1).header("Range", "bytes=2-4").timeout(5, TimeUnit.SECONDS).send();
                    assertPartialContent(single, "text/plain", "bytes 2-4/10", "234");

                    ContentResponse multipart = client.newRequest(server.url("/partial-content/" + form + "/multipart")).version(org.eclipse.jetty.http.HttpVersion.HTTP_1_1).header("Range", "bytes=2-4,7-8").timeout(5, TimeUnit.SECONDS).send();
                    assertPartialContent(multipart, PARTIAL_MULTIPART_TYPE, null, PARTIAL_MULTIPART_BODY);
                }

                ContentResponse next = client.newRequest(server.url("/plain")).version(org.eclipse.jetty.http.HttpVersion.HTTP_1_1).timeout(5, TimeUnit.SECONDS).send();
                assertEquals(200, next.getStatus());
                assertEquals(payload(), next.getContentAsString());
                assertEquals(5, server.requests.get());
                assertEquals(1, server.connections.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void jettyCannotCompletePartialContentWithMissingOrConflictingContentRange() throws Exception {
        HttpClient client = jettyClient();
        try {
            client.start();
            for (String form : List.of("full", "staged")) {
                for (String kind : List.of("missing", "conflict")) {
                    try (NetaServer server = new NetaServer()) {
                        String path = "/partial-content/" + form + "/" + kind;
                        String range = StringUtils.equals(kind, "missing") ? "bytes=2-4" : "bytes=2-4,7-8";
                        Exception failure = assertThrows(Exception.class, () -> client.newRequest(server.url(path)).version(org.eclipse.jetty.http.HttpVersion.HTTP_1_1).header("Range", range).timeout(5, TimeUnit.SECONDS).send(), path);

                        assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                        assertTrue(waitUntil(() -> server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), 5000), server.errors.toString());
                        assertEquals(1, server.requests.get());
                    }
                }
            }
        } finally {
            client.stop();
        }
    }

    @Test
    public void jettyReceivesCodedMultipartPartialContent() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                for (String form : List.of("full", "staged")) {
                    ContentResponse response = client.newRequest(server.url("/partial-content/" + form + "/multipart-gzip")).version(org.eclipse.jetty.http.HttpVersion.HTTP_1_1).header("Range", "bytes=2-4,7-8").timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(206, response.getStatus());
                    assertEquals(PARTIAL_MULTIPART_TYPE, response.getHeaders().get("Content-Type"));
                    assertArrayEquals(PARTIAL_MULTIPART_BODY.getBytes(StandardCharsets.US_ASCII), response.getContent());
                }
                assertEquals(2, server.requests.get());
                assertEquals(1, server.connections.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    private static void assertPartialContent(ContentResponse response, String contentType, String contentRange, String body) {
        assertEquals(206, response.getStatus());
        assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, response.getVersion());
        assertEquals(contentType, response.getHeaders().get("Content-Type"));
        assertEquals(contentRange, response.getHeaders().get("Content-Range"));
        assertEquals(Integer.toString(body.length()), response.getHeaders().get("Content-Length"));
        assertEquals("\"range-v1\"", response.getHeaders().get("ETag"));
        assertArrayEquals(body.getBytes(StandardCharsets.US_ASCII), response.getContent());
    }
}
