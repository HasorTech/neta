/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestAggregateOwnershipTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { HttpVersion.HTTP_1_0 }, { HttpVersion.HTTP_1_1 }, { HttpVersion.HTTP_2_0 } });
    }

    private final HttpVersion version;

    public HttpRequestAggregateOwnershipTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void consumingTerminalContentPreservesIndependentMetadata() throws Throwable {
        verifyOwnership(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingUnreadBodyPreservesIndependentMetadata() throws Throwable {
        verifyOwnership(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void releasingMetadataDoesNotReleaseQueuedBody() throws Throwable {
        verifyOwnership(false, true);
    }

    private void verifyOwnership(boolean closeBody, boolean releaseMetadataFirst) throws Throwable {
        Requests requests = new Requests();
        ByteBuf bytes = ByteBuf.wrap("payload".getBytes(StandardCharsets.US_ASCII));
        FullHttpRequest full = request(bytes);
        NetManager manager = new NetManager();

        try {
            VrtChannel channel = open(manager, requests);

            channel.receiveData(full);

            assertNotNull(requests.line);
            assertNotSame(full, requests.line);
            assertNotSame(full, requests.headers);
            if (releaseMetadataFirst) {
                requests.releaseMetadata();
                assertEquals(1, bytes.refCnt(), "metadata cleanup released body content");
            }
            if (closeBody) {
                requests.body.close();
            } else {
                HttpContent chunk = requests.body.read(1, TimeUnit.SECONDS);
                assertNotNull(chunk);
                try {
                    assertInstanceOf(LastHttpContent.class, chunk);
                    assertEquals("payload", chunk.content().getString(0, chunk.content().readableBytes(), StandardCharsets.US_ASCII));
                    assertEquals("terminal", ((FullHttpRequest) chunk).trailingHeaders().getString("x-trailer"));
                } finally {
                    chunk.release();
                }
            }
            assertEquals(0, bytes.refCnt());
            if (!releaseMetadataFirst) {
                assertEquals(this.version, requests.line.protocolVersion());
                assertEquals(HttpMethod.POST, requests.line.method());
                assertEquals("/upload?key=value", requests.line.uri());
                assertEquals("http", requests.line.scheme());
                assertTrue(requests.line.isMethodSensitive());
                assertTrue(requests.line.isUriSensitive());
                assertTrue(requests.line.isSchemeSensitive());
                assertEquals(this.version.majorVersion() >= 2 ? 3 : 0, requests.line.streamId());
                List<String> fields = new ArrayList<>();
                requests.headers.forEachHeader((name, value, sensitive) -> fields.add(name + ":" + value + ":" + sensitive));

                assertEquals(List.of("x-field:first:true", "x-field:second:false"), fields);
                assertFalse(requests.headers.containsHeader("x-trailer"));
                assertEquals(requests.line.streamId(), requests.headers.streamId());
            }
        } finally {
            if (requests.body != null) {
                requests.body.close();
            }
            requests.releaseMetadata();
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedDispatchReleasesMetadataAndUnqueuedBody() throws Throwable {
        Requests requests = new Requests();
        requests.reject = true;
        ByteBuf bytes = ByteBuf.wrap("payload".getBytes(StandardCharsets.US_ASCII));
        NetManager manager = new NetManager();

        try {
            VrtChannel channel = open(manager, requests);

            channel.receiveData(request(bytes));

            assertNotNull(requests.line);
            assertEquals(0, bytes.refCnt());
            assertNull(requests.line.protocolVersion());
            assertEquals(0, requests.headers.headerSize());
            assertNull(requests.body.read(1, TimeUnit.SECONDS));
        } finally {
            if (requests.body != null) {
                requests.body.close();
            }
            requests.releaseMetadata();
            manager.shutdown();
        }
    }

    private FullHttpRequest request(ByteBuf content) {
        FullHttpRequest full = new DefaultFullHttpRequest(this.version, HttpMethod.POST, "/upload?key=value", content);
        full.method(HttpMethod.POST, true).uri("/upload?key=value", true).scheme("http", true);
        full.streamId(this.version.majorVersion() >= 2 ? 3 : 0);
        full.addHeader("x-field", "first", true);
        full.addHeader("x-field", "second", false);
        full.trailingHeaders().addHeader("x-trailer", "terminal");
        return full;
    }

    private VrtChannel open(NetManager manager, Requests requests) throws Throwable {
        return (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder("request", new HttpRequestHandler(false, ServerConfig.builder().build(), requests)), VrtSoConfig.asServer());
    }

    private static final class Requests implements RequestDispatchCallback {
        private HttpRequest line;
        private HttpHeaders headers;
        private BodyChannel body;
        private boolean     reject;

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.line = line;
            this.headers = headers;
            this.body = body;
            if (this.reject) {
                throw new IllegalStateException("dispatch rejected");
            }
        }

        private void releaseMetadata() {
            if (this.headers != null) {
                this.headers.release();
            }
            if (this.line != null) {
                this.line.release();
            }
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            fail("unexpected WebSocket upgrade");
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }
    }
}
