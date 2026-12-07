/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.cors;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoInputCloseException;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CorsBackpressureTest extends AbstractHttpTest {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    @Test
    public void stagedPreflightDrainsThroughOneSlot() throws Throwable {
        verifyDrain(true, false);
    }

    @Test
    public void stagedRegularRequestDrainsThroughOneSlot() throws Throwable {
        verifyDrain(false, false);
    }

    @Test
    public void fullPreflightDrainsThroughOneSlot() throws Throwable {
        verifyDrain(true, true);
    }

    @Test
    public void fullRegularRequestSurvivesOccupiedOutput() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultFullHttpRequest request = full(false);
                try {
                    h.dst.offerMessage("occupied");
                    h.src.offerMessage(request);
                    h.handler.onMessage(h.context, h.src, h.dst);
                    assertEquals("occupied", h.dst.takeMessage());
                    h.handler.onMessage(h.context, h.src, h.dst);

                    assertSame(request, h.dst.takeMessage());
                    assertEquals("value", request.getString("X-Test"));
                } finally {
                    request.release();
                }
            }
        });
    }

    @Test
    public void closeReleasesUnfinishedRequestHeaders() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultHttpHeaders headers = partial(h);
                try {
                    h.pipe.channel().closeNow();
                    assertEquals(0, headers.headerSize(), "handler must release buffered headers on close");
                } finally {
                    headers.release();
                }
            }
        });
    }

    @Test
    public void drainingFinalPendingOutputContinuesDownstream() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultFullHttpRequest request = full(false);
                try {
                    h.dst.offerMessage("occupied");
                    h.src.offerMessage(request);
                    assertEquals(ProtoStatus.Next, h.handler.onMessage(h.context, h.src, h.dst));
                    h.dst.takeMessage();

                    assertEquals(ProtoStatus.Next, h.handler.onMessage(h.context, h.src, h.dst));
                    assertSame(request, h.dst.takeMessage());
                } finally {
                    request.release();
                }
            }
        });
    }

    @Test
    public void closeReleasesPendingBodyButNotAlreadyDeliveredBody() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean occupied : new boolean[] { true, false }) {
                ByteBuf payload = ByteBuf.wrap(new byte[] { 1, 2, 3 });
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/body", payload.retain());

                try (Harness h = new Harness(manager)) {
                    if (occupied) {
                        h.dst.offerMessage("occupied");
                    }
                    assertTrue(h.src.offerMessage(request));
                    h.handler.onMessage(h.context, h.src, h.dst);
                    Object delivered = h.dst.takeMessage();
                    h.pipe.channel().closeNow();
                    assertEquals(occupied ? 1 : 2, payload.refCnt(), "close only releases handler-owned content");
                    if (!occupied) {
                        assertSame(request, delivered);
                        request.release();
                        assertEquals(1, payload.refCnt());
                    }
                } finally {
                    while (payload.refCnt() > 1)
                        payload.release();
                    payload.release();
                }
            }
        });
    }

    @Test
    public void blockedOutputLeavesLaterRequestsInTheInputQueue() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                List<HttpObject> requests = new ArrayList<>();
                List<Object> output = new ArrayList<>();

                try {
                    for (int i = 0; i < 8; i++) {
                        HttpObject request = full(true);
                        requests.add(request);
                        assertTrue(h.src.offerMessage(request));
                    }
                    h.handler.onMessage(h.context, h.src, h.dst);
                    assertSame(requests.get(1), h.src.peekMessage(), "do not accumulate subsequent decisions while output is blocked");
                    for (int i = 0; i < 24; i++) {
                        output.add(h.dst.takeMessage());
                        h.handler.onMessage(h.context, h.src, h.dst);
                    }

                    assertFalse(h.src.hasMore());
                    assertFalse(h.dst.hasMore());
                    for (int i = 0; i < 24; i += 3)
                        assertPreflight(output.subList(i, i + 3));
                } finally {
                    free(output);
                    h.close();
                    free(requests);
                }
            }
        });
    }

    @Test
    public void eofRejectsAndReleasesUnfinishedHeaders() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultHttpHeaders headers = partial(h);
                try {
                    assertThrows(SoInputCloseException.class, () -> eofDriver.process(h.handler, h.context, h.src, h.dst));
                    assertEquals(0, headers.headerSize());
                } finally {
                    headers.release();
                }
            }
        });
    }

    @Test
    public void eofWaitsUntilAllPreflightOutputIsPublished() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultFullHttpRequest request = full(true);
                List<Object> output = new ArrayList<>();

                try {
                    h.src.offerMessage(request);
                    assertEquals(ProtoStatus.Next, eofDriver.process(h.handler, h.context, h.src, h.dst));
                    assertFalse(eofDriver.isComplete(h.handler));
                    output.add(h.dst.takeMessage());

                    assertEquals(ProtoStatus.Next, eofDriver.process(h.handler, h.context, h.src, h.dst));
                    assertFalse(eofDriver.isComplete(h.handler));
                    output.add(h.dst.takeMessage());

                    assertEquals(ProtoStatus.Next, eofDriver.process(h.handler, h.context, h.src, h.dst));
                    assertTrue(eofDriver.isComplete(h.handler));
                    output.add(h.dst.takeMessage());
                    assertPreflight(output);
                } finally {
                    free(output);
                    request.release();
                }
            }
        });
    }

    private void verifyDrain(boolean preflight, boolean aggregated) throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                DefaultFullHttpRequest request = full(preflight);
                List<HttpObject> input = new ArrayList<>();
                List<Object> output = new ArrayList<>();

                try {
                    if (aggregated) {
                        input.add(request);
                    } else {
                        input.add(new DefaultHttpRequest(request));
                        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                        headers.appendHeaders(request);
                        input.add(headers);
                        input.add(new DefaultLastHttpContent(ByteBuf.EMPTY));
                    }
                    for (HttpObject object : input)
                        assertTrue(h.src.offerMessage(object));

                    int expected = preflight ? 3 : input.size();
                    for (int i = 0; i < 10 && output.size() < expected; i++) {
                        h.handler.onMessage(h.context, h.src, h.dst);
                        if (h.dst.hasMore()) {
                            output.add(h.dst.takeMessage());
                        }
                    }

                    assertEquals(expected, output.size(), "complete ordered output through one slot");
                    assertFalse(h.src.hasMore());
                    if (preflight) {
                        assertPreflight(output);
                    } else {
                        for (int i = 0; i < input.size(); i++)
                            assertSame(input.get(i), output.get(i));
                    }
                } finally {
                    free(output);
                    h.close();
                    free(input);
                    request.release();
                }
            }
        });
    }

    private static DefaultFullHttpRequest full(boolean preflight) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, preflight ? HttpMethod.OPTIONS : HttpMethod.GET, "/cors");
        request.setHeader("X-Test", "value");
        request.setHeader(HttpHeaderNames.ORIGIN, "https://example.test");
        request.setHeader(HttpHeaderNames.ACCESS_CONTROL_REQUEST_METHOD, "POST");
        return request;
    }

    private static void assertPreflight(List<Object> output) {
        assertInstanceOf(HttpResponse.class, output.get(0));
        assertEquals(204, ((HttpResponse) output.get(0)).status().code());
        assertInstanceOf(LastHttpHeaders.class, output.get(1));
        assertEquals("*", ((HttpHeaders) output.get(1)).getString(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertInstanceOf(LastHttpContent.class, output.get(2));
    }

    private static DefaultHttpHeaders partial(Harness h) throws Throwable {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader("X-Test", "value");
        h.src.offerMessage(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/unfinished"));
        h.src.offerMessage(headers);
        h.handler.onMessage(h.context, h.src, h.dst);
        assertFalse(h.src.hasMore());
        return headers;
    }

    private class Harness implements AutoCloseable {
        private final ProtoQueue<HttpObject> src = new ProtoQueue<>(8);
        private final ProtoQueue<Object>     dst = new ProtoQueue<>(1);
        private final CorsHandler            handler;
        private final VirtualPipe            pipe;
        private       ProtoContext           context;

        private Harness(NetManager manager) throws Throwable {
            this.handler = new CorsHandler(CorsConfig.builder().allowAnyOrigin().build()) {
                @Override
                public void onInit(String name, int size, ProtoContext ctx) {
                    context = ctx;
                }
            };
            this.pipe = openVirtualPipe(manager, stack -> stack.addLastDecoder("cors", handler), VrtSoConfig.asServer());
            assertNotNull(context);
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
        }
    }
}
