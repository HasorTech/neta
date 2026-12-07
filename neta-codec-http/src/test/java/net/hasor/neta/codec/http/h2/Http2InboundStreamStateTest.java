/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "fragmented={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2InboundStreamStateTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean fragmented;

    public Http2InboundStreamStateTest(boolean fragmented) {
        this.fragmented = fragmented;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverRejectsEvenRequestStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings());
            try {
                free(receiveHeaders(pipe, 2, true, block(new HpackEncoder(4096), true)));
                assertConnectionError(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsUnsolicitedAndUnpromisedResponses() throws Throwable {
        for (int stream : new int[] { 1, 2 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false, new Http2Settings());
                try {
                    free(receiveHeaders(pipe, stream, true, block(new HpackEncoder(4096), false)));
                    assertConnectionError(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void locallyQueuedRequestIsStillIdleOnTheWire() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 3).putInt(0).array())));
                sendRequest(pipe, 1, true);
                free(receiveHeaders(pipe, 1, true, block(new HpackEncoder(4096), false)));
                assertConnectionError(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void dynamicNameRemainsAvailableWhenInsertionEvictsItsEntry() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings());
            try {
                ByteArrayOutputStream first = new ByteArrayOutputStream();
                writePrefixedInteger(first, 5, 0x20, 40);
                writeRequestPseudoHeaders(first);
                writeLiteral(first, 6, 0x40, 0, "x-a", "one");
                assertEquals(List.of("x-a=one"), requestFields(pipe, 1, first));

                ByteArrayOutputStream replacement = new ByteArrayOutputStream();
                writeRequestPseudoHeaders(replacement);
                // Each entry occupies 38 bytes, so adding "two" evicts the entry whose name it uses.
                writeLiteral(replacement, 6, 0x40, 62, null, "two");
                assertEquals(List.of("x-a=two"), requestFields(pipe, 3, replacement));

                ByteArrayOutputStream later = new ByteArrayOutputStream();
                writeRequestPseudoHeaders(later);
                writePrefixedInteger(later, 7, 0x80, 62);
                assertEquals(List.of("x-a=two"), requestFields(pipe, 5, later));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerFieldPrefixesPreserveOrderedValuesAtTheirBoundaries() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings());
            try {
                ByteArrayOutputStream first = new ByteArrayOutputStream();
                writeRequestPseudoHeaders(first);
                List<String> expectedFirst = new ArrayList<>();
                for (int i = 0; i < 68; i++) {
                    String value = "entry-" + i;
                    writeLiteral(first, 6, 0x40, 0, "x-entry", value);
                    expectedFirst.add("x-entry=" + value);
                }
                assertEquals(expectedFirst, requestFields(pipe, 1, first));

                ByteArrayOutputStream second = new ByteArrayOutputStream();
                writeRequestPseudoHeaders(second);
                writePrefixedInteger(second, 7, 0x80, 126);
                writePrefixedInteger(second, 7, 0x80, 127);
                writePrefixedInteger(second, 7, 0x80, 128);
                writeLiteral(second, 6, 0x40, 62, null, "six-low");
                writeLiteral(second, 6, 0x40, 63, null, "six-exact");
                writeLiteral(second, 6, 0x40, 64, null, "six-high");
                writeLiteral(second, 4, 0x10, 15, null, "utf-8");
                writeLiteral(second, 4, 0x10, 16, null, "gzip");
                writeLiteral(second, 4, 0x00, 0, "x-size", "A".repeat(126));
                writeLiteral(second, 4, 0x00, 0, "x-size", "B".repeat(127));
                writeLiteral(second, 4, 0x00, 0, "x-size", "C".repeat(128));
                assertEquals(List.of("x-entry=entry-3", "x-entry=entry-2", "x-entry=entry-1", "x-entry=six-low", "x-entry=six-exact", "x-entry=six-high", "accept-charset=utf-8 [never-indexed]", "accept-encoding=gzip [never-indexed]", "x-size=" + "A".repeat(126), "x-size=" + "B".repeat(127), "x-size=" + "C".repeat(128)), requestFields(pipe, 3, second));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tableSizePrefixAcceptsTheLastSimpleValueAndTheFirstTwoExtendedValues() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings());
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));
                for (int capacity = 30; capacity <= 32; capacity++) {
                    ByteArrayOutputStream block = new ByteArrayOutputStream();
                    writePrefixedInteger(block, 5, 0x20, capacity);
                    writeRequestPseudoHeaders(block);
                    assertEquals(List.of(), requestFields(pipe, 2 * (capacity - 30) + 1, block));
                }
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void halfClosedRequestsCountAndRefusedHeadersKeepCompressionState() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings().maxConcurrentStreams(1));
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                free(receiveHeaders(pipe, 1, true, block(encoder, true)));
                List<HttpObject> refused = receiveHeaders(pipe, 3, true, block(encoder, true, "x-refused", "dictionary-entry"));
                try {
                    assertTrue(refused.isEmpty(), "over-limit request reached application");
                } finally {
                    free(refused);
                }
                assertReset(pipe, 3, Http2ErrorCode.REFUSED_STREAM);
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(1);
                free(sendAndOutBound(pipe, response));

                assertHeader(receiveHeaders(pipe, 5, true, block(encoder, true, "x-refused", "dictionary-entry")), "x-refused", "dictionary-entry");
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedStreamHeadersAreDiscardedAfterUpdatingCompressionState() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, server, new Http2Settings());
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    if (!server) {
                        sendRequest(pipe, 1, true);
                    }
                    free(receiveHeaders(pipe, 1, false, block(encoder, server)));
                    pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                    // Wait for the local reset before checking that late headers emit no new reset.
                    assertReset(pipe, 1, Http2ErrorCode.CANCEL);
                    pipe.channelEvents().clear();
                    List<HttpObject> late = receiveHeaders(pipe, 1, true, block(encoder, server, "x-late", "retained-entry"));
                    try {
                        assertTrue(late.isEmpty(), "closed stream was resurrected");
                    } finally {
                        free(late);
                    }
                    assertNoReset(pipe);
                    if (!server) {
                        sendRequest(pipe, 3, true);
                    }
                    assertHeader(receiveHeaders(pipe, 3, true, block(encoder, server, "x-late", "retained-entry")), "x-late", "retained-entry");
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localResetDuringAHeaderBlockDoesNotLoseTheRemainingDictionaryUpdates() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, server, new Http2Settings());
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    if (!server) {
                        sendRequest(pipe, 1, true);
                    }
                    byte[] block = block(encoder, server, "x-canceled", "retained-entry");
                    int split = this.fragmented ? 1 : block.length / 2;
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(block, split))));
                    pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                    free(drainQueue(pipe.channelOutbound()));
                    pipe.channelEvents().clear();
                    List<HttpObject> late = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, split, block.length)));
                    try {
                        assertTrue(late.isEmpty());
                        assertFalse(pipe.channel().isClose(), "local reset destroyed an open compression block");
                    } finally {
                        free(late);
                    }
                    assertNoReset(pipe);
                    if (!server) {
                        sendRequest(pipe, 3, true);
                    }
                    assertHeader(receiveHeaders(pipe, 3, true, block(encoder, server, "x-canceled", "retained-entry")), "x-canceled", "retained-entry");
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headersAfterRemoteEndAreStreamErrorsWithoutLosingCompressionState() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, server, new Http2Settings());
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    if (!server) {
                        sendRequest(pipe, 1, false);
                    }
                    free(receiveHeaders(pipe, 1, true, block(encoder, server)));
                    HttpHeaders trailers = headers("x-after-end", "retained-entry");
                    byte[] late;
                    try {
                        late = encoder.encode(trailers);
                    } finally {
                        trailers.release();
                    }
                    free(receiveHeaders(pipe, 1, true, late));
                    assertReset(pipe, 1, Http2ErrorCode.STREAM_CLOSED);
                    if (!server) {
                        sendRequest(pipe, 3, true);
                    }
                    assertHeader(receiveHeaders(pipe, 3, true, block(encoder, server, "x-after-end", "retained-entry")), "x-after-end", "retained-entry");
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetAndWindowUpdateOnIdleStreamsAreConnectionErrors() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            for (int type : new int[] { Http2FrameType.RST_STREAM, Http2FrameType.WINDOW_UPDATE }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, server, new Http2Settings());
                    try {
                        if (!server && this.fragmented) {
                            DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/idle");
                            start.scheme("https");
                            start.streamId(1);
                            free(sendAndOutBound(pipe, start));
                        }
                        free(receiveAndIntBound(pipe, new Http2Frame(type, 0, 1, new byte[] { 0, 0, 0, 1 })));
                        assertConnectionError(pipe);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushReservationsOnlyConsumeQuotaWhenResponseHeadersOpenThem() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings().maxConcurrentStreams(1));
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                promise(pipe, encoder, 1, 2);
                promise(pipe, encoder, 1, 4);
                free(receiveHeaders(pipe, 2, false, block(encoder, false)));
                assertEquals(Http2StreamState.HALF_CLOSED_LOCAL, pipe.channel().findProtoContext(Http2DecoderContent.class).getStream(2).state());
                free(receiveHeaders(pipe, 4, true, block(encoder, false, "x-over-limit", "retained-entry")));
                assertReset(pipe, 4, Http2ErrorCode.REFUSED_STREAM);
                free(receiveAndIntBound(pipe, Http2Frame.rstStream(2, new byte[] { 0, 0, 0, 8 })));
                free(drainQueue(pipe.channelOutbound()));
                promise(pipe, encoder, 1, 6);
                assertHeader(receiveHeaders(pipe, 6, true, block(encoder, false, "x-over-limit", "retained-entry")), "x-over-limit", "retained-entry");
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void dataAndWindowUpdateCannotArriveOnAReservedRemoteStream() throws Throwable {
        for (int type : new int[] { Http2FrameType.DATA, Http2FrameType.WINDOW_UPDATE }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false, new Http2Settings());
                try {
                    sendRequest(pipe, 1, true);
                    promise(pipe, new HpackEncoder(4096), 1, 2);
                    free(receiveAndIntBound(pipe, new Http2Frame(type, 0, 2, new byte[] { 0, 0, 0, 1 })));
                    assertConnectionError(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    private VirtualPipe open(NetManager neta, boolean server, Http2Settings settings) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(server, settings)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));
        return pipe;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetPromisedStreamsStillAdvancePeerIdHistory() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                promise(pipe, encoder, 1, 4);
                free(receiveAndIntBound(pipe, Http2Frame.rstStream(4, new byte[] { 0, 0, 0, 8 })));
                promise(pipe, encoder, 1, 2);
                assertConnectionError(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushAfterNormalParentClosureIsAConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                free(receiveHeaders(pipe, 1, true, block(encoder, false)));
                assertNoReset(pipe);

                promise(pipe, encoder, 1, 2);
                assertConnectionError(pipe);
                assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushOnLocallyClosedParentIsDecodedReservedAndCanceled() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                free(drainQueue(pipe.channelOutbound()));
                promise(pipe, encoder, 1, 2);

                assertReset(pipe, 2, Http2ErrorCode.CANCEL);
                assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                sendRequest(pipe, 3, true);
                promise(pipe, encoder, 3, 4);
                Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                assertNotNull(event);
                assertEquals(4, event.promisedStreamId());
                assertHeader(receiveHeaders(pipe, 4, true, block(encoder, false, "x-push", "ok")), "x-push", "ok");
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void canceledPromiseCannotBeResurrectedByItsContinuation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                byte[] block = block(encoder, true, "x-promise", "retained-entry");
                int split = this.fragmented ? 1 : block.length / 2;
                free(receiveAndIntBound(pipe, Http2Frame.pushPromise(1, 0, ByteBuffer.allocate(4 + split).putInt(2).put(block, 0, split).array())));
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(2, Http2ErrorCode.CANCEL));
                free(drainQueue(pipe.channelOutbound()));
                free(receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, split, block.length))));

                assertNull(pipe.channel().findProtoContext(Http2DecoderContent.class).getStream(2));
                assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                assertNoReset(pipe);
                promise(pipe, encoder, 1, 4);
                assertHeader(receiveHeaders(pipe, 4, true, block(encoder, false, "x-promise", "retained-entry")), "x-promise", "retained-entry");
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroReceiveQuotaRefusesRequestsWithoutClosingTheConnection() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true, new Http2Settings().maxConcurrentStreams(0));
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                for (int stream : new int[] { 1, 3 }) {
                    List<HttpObject> messages = receiveHeaders(pipe, stream, true, block(encoder, true, "x-zero", "indexed"));
                    try {
                        assertTrue(messages.isEmpty());
                    } finally {
                        free(messages);
                    }
                    assertReset(pipe, stream, Http2ErrorCode.REFUSED_STREAM);
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                    response.streamId(stream);
                    List<Http2Frame> output = sendAndOutBound(pipe, response);
                    try {
                        assertNull(findFrame(output, Http2FrameType.HEADERS), "refused stream was reopened by a response");
                    } finally {
                        free(output);
                    }
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientGoawayDoesNotReportLocallyInitiatedRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                sendRequest(pipe, 1, true);
                sendRequest(pipe, 3, true);
                free(receiveHeaders(pipe, 3, true, block(encoder, false)));
                free(receiveHeaders(pipe, 1, true, block(encoder, false)));
                free(receiveAndIntBound(pipe, Http2Frame.rstStream(5, new byte[] { 0, 0, 0, 8 })));
                awaitOutboundFrame(pipe, Http2FrameType.GOAWAY);
                List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
                try {
                    Http2Frame goaway = findFrame(frames, Http2FrameType.GOAWAY);
                    assertNotNull(goaway);
                    assertEquals(0, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset()));
                } finally {
                    free(frames);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void h2cImportedRequestAdvancesAutomaticIdsWithoutChangingCompressionState() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false, new Http2Settings());
            try {
                acceptH2cUpgrade(pipe);
                assertEquals(Http2StreamState.HALF_CLOSED_LOCAL, pipe.channel().findProtoContext(Http2DecoderContent.class).getStream(1).state());
                assertHeader(receiveHeaders(pipe, 1, true, block(new HpackEncoder(4096), false, "x-upgrade", "ok")), "x-upgrade", "ok");
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/after-upgrade");
                request.scheme("https");
                request.addHeader("host", "localhost");
                List<Http2Frame> frames = sendAndOutBound(pipe, request);
                try {
                    Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                    assertNotNull(frame);
                    assertEquals(3, frame.streamId());
                    HttpHeaders headers = new HpackDecoder(4096, 8192).decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                    try {
                        assertEquals("/after-upgrade", headers.getString(":path"));
                    } finally {
                        headers.release();
                    }
                } finally {
                    free(frames);
                }
            } finally {
                close(pipe);
            }
        });
    }

    private void sendRequest(VirtualPipe pipe, int stream, boolean end) throws Throwable {
        if (end) {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/request", ByteBuf.EMPTY);
            request.scheme("https");
            request.streamId(stream);
            request.addHeader("host", "localhost");
            free(sendAndOutBound(pipe, request));
        } else {
            DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/request");
            request.scheme("https");
            request.streamId(stream);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.streamId(stream);
            headers.addHeader("host", "localhost");
            free(sendAndOutBound(pipe, request, headers));
        }
    }

    private List<HttpObject> receiveHeaders(VirtualPipe pipe, int stream, boolean end, byte[] block) throws Throwable {
        int flags = end ? Http2Flags.END_STREAM : 0;
        if (!this.fragmented) {
            return receiveAndIntBound(pipe, Http2Frame.headers(stream, flags | Http2Flags.END_HEADERS, block));
        }

        int split = block.length / 2;
        return receiveAndIntBound(pipe, Http2Frame.headers(stream, flags, Arrays.copyOf(block, split)), Http2Frame.continuation(stream, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, split, block.length)));
    }

    private List<String> requestFields(VirtualPipe pipe, int id, ByteArrayOutputStream block) throws Throwable {
        List<HttpObject> objects = receiveHeaders(pipe, id, true, block.toByteArray());
        try {
            assertEquals(3, objects.size());
            HttpHeaders headers = assertInstanceOf(HttpHeaders.class, objects.get(1));
            assertInstanceOf(LastHttpContent.class, objects.get(2));
            assertEquals("example.test", headers.getString("host"));

            List<String> result = new ArrayList<>();
            headers.forEachHeader((name, value, sensitive) -> {
                if (!StringUtils.equalsIgnoreCase("host", name)) {
                    result.add(name + "=" + value + (sensitive ? " [never-indexed]" : ""));
                }
            });
            return result;
        } finally {
            free(objects);
        }
    }

    private static void writeRequestPseudoHeaders(ByteArrayOutputStream block) {
        block.write(0x82); // :method GET
        block.write(0x86); // :scheme http
        block.write(0x84); // :path /
        writeLiteral(block, 4, 0x00, 1, null, "example.test");
    }

    private static void writeLiteral(ByteArrayOutputStream block, int bits, int representation, int nameIndex, String name, String value) {
        writePrefixedInteger(block, bits, representation, nameIndex);
        if (nameIndex == 0) {
            writeOctets(block, name);
        }
        writeOctets(block, value);
    }

    private static void writeOctets(ByteArrayOutputStream block, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
        writePrefixedInteger(block, 7, 0, bytes.length);
        block.writeBytes(bytes);
    }

    private static void writePrefixedInteger(ByteArrayOutputStream block, int bits, int representation, int value) {
        int maxPrefix = (1 << bits) - 1;
        if (value < maxPrefix) {
            block.write(representation | value);
            return;
        }

        block.write(representation | maxPrefix);
        int remainder = value - maxPrefix;
        while (remainder >= 128) {
            block.write(0x80 | (remainder & 0x7f));
            remainder >>>= 7;
        }
        block.write(remainder);
    }

    private void promise(VirtualPipe pipe, HpackEncoder encoder, int parent, int promised) throws Throwable {
        byte[] block = block(encoder, true);
        int split = this.fragmented ? block.length / 2 : block.length;
        byte[] payload = ByteBuffer.allocate(4 + split).putInt(promised).put(block, 0, split).array();
        free(receiveAndIntBound(pipe, Http2Frame.pushPromise(parent, this.fragmented ? 0 : Http2Flags.END_HEADERS, payload)));
        if (this.fragmented) {
            free(receiveAndIntBound(pipe, Http2Frame.continuation(parent, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, split, block.length))));
        }
    }

    private static byte[] block(HpackEncoder encoder, boolean request, String... pairs) {
        HttpHeaders fields = request ? headers(":method", "GET", ":scheme", "https", ":authority", "localhost", ":path", "/state") : headers(":status", "200");
        try {
            for (int i = 0; i < pairs.length; i += 2) {
                fields.addHeader(pairs[i], pairs[i + 1]);
            }
            return encoder.encode(fields);
        } finally {
            fields.release();
        }
    }

    private static void assertHeader(List<HttpObject> objects, String name, String value) {
        try {
            assertEquals(3, objects.size());
            assertEquals(value, ((HttpHeaders) objects.get(1)).getString(name));
            assertInstanceOf(LastHttpContent.class, objects.get(2));
        } finally {
            free(objects);
        }
    }

    private void assertConnectionError(VirtualPipe pipe) throws InterruptedException {
        awaitOutboundFrame(pipe, Http2FrameType.GOAWAY);
        List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
        try {
            Http2Frame goaway = findFrame(frames, Http2FrameType.GOAWAY);
            assertNotNull(goaway, "missing connection error");
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000L), "connection did not close after GOAWAY");
        } finally {
            free(frames);
        }
    }

    private void assertReset(VirtualPipe pipe, int stream, long code) throws InterruptedException {
        awaitOutboundFrame(pipe, Http2FrameType.RST_STREAM);
        List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
        try {
            assertNull(findFrame(frames, Http2FrameType.GOAWAY));
            Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
            assertNotNull(reset, "missing stream error");
            assertEquals(stream, reset.streamId());
            assertEquals(code, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }

    private void awaitOutboundFrame(VirtualPipe pipe, int type) throws InterruptedException {
        assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(frame -> frame instanceof Http2Frame && ((Http2Frame) frame).type() == type), 1000L), "missing outbound frame type " + type);
    }

    private void assertNoReset(VirtualPipe pipe) {
        List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
        try {
            assertNull(findFrame(frames, Http2FrameType.RST_STREAM));
            assertNull(findFrame(frames, Http2FrameType.GOAWAY));
        } finally {
            free(frames);
        }
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
        pipe.channelEvents().forEach(event -> releaseEvent(event.getData()));
    }

    private static void releaseEvent(Object event) {
        if (event instanceof AbstractHttp2Event) {
            ((AbstractHttp2Event) event).release();
        }
    }
}
