/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.aggregation;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "transport={0}, oneSlot={1}, first={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1MalformedPipelineResponseOrderInteropTest extends Http1AggregationOrderInteropTestSupport {
    public Http1MalformedPipelineResponseOrderInteropTest(String transport, boolean oneSlot, String firstVersion) throws Exception {
        super(transport, oneSlot, firstVersion);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidStartLinePreservesResponseOrder() throws Exception {
        verifyRejection("GET /second HTTP/1.x\r\nHost: localhost\r\n\r\n", 400, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void overlongStartLinePreservesResponseOrder() throws Exception {
        verifyRejection("GET /" + "x".repeat(9000) + " HTTP/1.1\r\nHost: localhost\r\n\r\n", 414, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedHeaderPreservesResponseOrder() throws Exception {
        verifyRejection("GET /second HTTP/1.1\r\nHost: localhost\r\nX-Large: " + "x".repeat(9000) + "\r\n\r\n", 431, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void splitInvalidStartLinePreservesResponseOrder() throws Exception {
        verifyRejection("GET /second HTTP/1.x\r\nHost: localhost\r\n\r\n", 400, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidHeaderPreservesResponseOrder() throws Exception {
        verifyRejection("POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: invalid\r\n\r\n", 400, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidChunkDelimiterPreservesResponseOrder() throws Exception {
        verifyRejection("POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX\r\n", 400, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void overgrownChunkedContentPreservesResponseOrder() throws Exception {
        verifyRejection("POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n0123456789abcdefg\r\n0\r\n\r\n", 413, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedRejectedContentDoesNotAddAnotherFinal() throws Exception {
        try (Server server = new Server(); Peer peer = new Peer(server.port)) {
            peer.send("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n0123456789abcdefg\r\n");
            assertTrue(server.secondHead.await(5, TimeUnit.SECONDS));
            peer.assertQuiet();
            server.respond("/first", "");
            peer.readMessages(2);
            assertEquals(List.of(200, 413), peer.messages.statuses);
            peer.send("invalid-chunk-size\r\nGET /forbidden HTTP/1.1\r\nHost: localhost\r\n\r\n");

            peer.assertClosed();
            assertTrue(server.requests.isEmpty());
        }
    }

    private void verifyRejection(String second, int status, boolean closes, boolean split) throws Exception {
        try (Server server = new Server(); Peer peer = new Peer(server.port)) {
            String first = "GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
            String third = "GET /third HTTP/1.1\r\nHost: localhost\r\n\r\n";
            if (split) {
                peer.send(first);
                assertTrue(server.firstFull.await(5, TimeUnit.SECONDS));
                peer.send(second + third);
            } else {
                peer.send(first + second + third);
            }

            assertTrue(server.firstFull.await(5, TimeUnit.SECONDS), "earlier valid request did not reach the application");
            peer.assertQuiet();
            server.respond("/first", "");
            peer.readMessages(2);

            assertEquals(List.of(200, status), peer.messages.statuses);
            assertEquals(List.of("first", ""), peer.messages.bodies);
            if (closes) {
                peer.assertClosed();
            } else {
                server.respond("/third", "");
                peer.readMessages(3);

                assertEquals(List.of(200, status, 200), peer.messages.statuses);
                assertEquals("third", peer.messages.bodies.get(2));
            }
            assertTrue(server.requests.isEmpty());
        }
    }
}
