/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2HeaderListLimitTest extends AbstractHttp2Test {
    @Test
    public void zeroLimitIsNotUnlimited() {
        Http2DecoderContent state = new Http2DecoderContent(true, new Http2Settings().maxHeaderListSize(0));
        try {
            state.decodeHeaders(new byte[0], 0, 0).release();
            assertThrows(HttpHeaderTooLargeException.class, () -> state.decodeHeaders(new byte[] { (byte) 0x82 }, 0, 1).release());
        } finally {
            state.releaseAll();
        }
    }

    @Test
    public void decodedLimitIncludesFieldOverheadAndAcceptsExactSize() {
        byte[] block = { (byte) 0x82, (byte) 0x82 };
        for (int limit : new int[] { 83, 84 }) {
            Http2DecoderContent state = new Http2DecoderContent(true, new Http2Settings().maxHeaderListSize(limit));
            try {
                if (limit == 84) {
                    HttpHeaders fields = state.decodeHeaders(block, 0, block.length);
                    try {
                        assertEquals(2, fields.getValues(":method").size());
                    } finally {
                        fields.release();
                    }
                } else {
                    assertThrows(HttpHeaderTooLargeException.class, () -> state.decodeHeaders(block, 0, block.length).release());
                }
            } finally {
                state.releaseAll();
            }
        }
    }

    @Test
    public void zeroLimitRejectsRequestsResponsesAndPromises() throws Throwable {
        for (int type = 0; type < 3; type++) {
            verifyRejected(type, 0, false, false);
        }
    }

    @Test
    public void decodedOverflowClosesCompleteAndFragmentedBlocks() throws Throwable {
        for (int type = 0; type < 3; type++) {
            for (boolean fragmented : new boolean[] { false, true }) {
                verifyRejected(type, 256, fragmented, false);
            }
        }
    }

    @Test
    public void repeatedIndexedFieldsAreCountedIndividually() throws Throwable {
        verifyRejected(0, 8192, true, true);
    }

    @Test
    public void trailersHaveTheirOwnDecodedLimit() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            for (boolean overLimit : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    Http2Settings settings = Http2Settings.defaultLocalSettings(server).maxHeaderListSize(256);
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(server, settings)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                    if (!server) {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }
                    HpackEncoder encoder = new HpackEncoder(4096);
                    HttpHeaders initial = server ? headers(":method", "GET", ":scheme", "http", ":path", "/", ":authority", "a") : headers(":status", "200");
                    HttpHeaders trailers = headers("x-limit", "a".repeat(overLimit ? 218 : 217));

                    try {
                        free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encoder.encode(initial))));
                        byte[] block = encoder.encode(trailers);
                        assertTrue(block.length <= 256 * 4 + 32);
                        List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, block));
                        try {
                            if (overLimit) {
                                assertTrue(messages.isEmpty());
                                assertGoAway(pipe, server ? 1 : 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "header list");
                                assertTrue(pipe.channel().isClose());
                            } else {
                                assertTrue(messages.stream().anyMatch(message -> message instanceof HttpHeaders && StringUtils.equals(trailers.getString("x-limit"), ((HttpHeaders) message).getString("x-limit"))));
                                assertTrue(messages.stream().anyMatch(message -> message instanceof LastHttpContent));
                                assertFalse(pipe.channel().isClose());
                            }
                        } finally {
                            free(messages);
                        }
                    } finally {
                        initial.release();
                        trailers.release();
                        pipe.channel().close().get(5, TimeUnit.SECONDS);
                    }
                });
            }
        }
    }

    @Test
    public void localResetCannotBypassDecodedLimit() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                Http2Settings settings = Http2Settings.defaultLocalSettings(server).maxHeaderListSize(256);
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(server, settings)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                if (!server) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                HttpHeaders fields = server ? headers(":method", "GET", ":scheme", "http", ":path", "/", ":authority", "a") : headers(":status", "200");
                try {
                    fields.addHeader("x-limit", "a".repeat(256));
                    byte[] block = encodeHeaders(fields);
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(block, 1))));

                    // Reset the stream after the first fragment. The remaining block still contributes to the decoded limit.
                    pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                    free(drainQueue(pipe.channelOutbound()));
                    pipe.channelEvents().clear();

                    List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, 1, block.length)));
                    try {
                        assertTrue(messages.isEmpty());
                        assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "header list");
                        assertTrue(pipe.channel().isClose());
                    } finally {
                        free(messages);
                    }
                } finally {
                    fields.release();
                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                }
            });
        }
    }

    private void verifyRejected(int type, int limit, boolean fragmented, boolean repeated) throws Throwable {
        autoCloseNeta(neta -> {
            boolean server = type == 0;
            Http2Settings settings = Http2Settings.defaultLocalSettings(server).maxHeaderListSize(limit);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(server, settings)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            if (!server) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            HttpHeaders fields = type == 1 ? headers(":status", "200") : headers(":method", "GET", ":scheme", "http", ":path", "/", ":authority", "a");
            byte[] block;
            try {
                if (limit > 0) {
                    for (int i = 0; i < (repeated ? 300 : 1); i++) {
                        fields.addHeader("x-limit", repeated ? "v" : "a".repeat(256));
                    }
                    fields.addHeader("x-after-limit", "must-not-be-published");
                }
                block = encodeHeaders(fields);
            } finally {
                fields.release();
            }
            assertTrue(block.length <= limit * 4L + 32, "must exercise decoded rather than compressed size");
            if (repeated) {
                assertTrue(block.length < 512, "indexed repetition stays compact on the wire");
            }
            byte[] first = fragmented ? Arrays.copyOf(block, 1) : block;
            int flags = fragmented ? 0 : Http2Flags.END_HEADERS;
            Http2Frame frame;
            if (type == 2) {
                byte[] promise = new byte[first.length + 4];
                promise[3] = 2;
                System.arraycopy(first, 0, promise, 4, first.length);
                frame = Http2Frame.pushPromise(1, flags, promise);
            } else {
                frame = Http2Frame.headers(1, flags | Http2Flags.END_STREAM, first);
            }
            List<HttpObject> messages = receiveAndIntBound(pipe, frame);
            if (fragmented) {
                assertTrue(messages.isEmpty());
                messages = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, 1, block.length)));
            }
            try {
                assertTrue(messages.isEmpty(), "oversized messages must not reach the application");
                assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "header list");
                assertTrue(pipe.channel().isClose());
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            } finally {
                messages.forEach(HttpObject::release);
            }
        });
    }
}
