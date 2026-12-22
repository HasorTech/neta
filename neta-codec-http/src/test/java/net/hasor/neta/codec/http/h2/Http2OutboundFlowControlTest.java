/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2OutboundFlowControlTest extends AbstractHttp2Test {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean server;

    public Http2OutboundFlowControlTest(boolean server) {
        this.server = server;
    }

    @Test
    public void zeroWindowDefersBodyAndTrailersUntilCreditArrives() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            ByteBuf body = ascii("abcde");
            HttpObject message = message(1, body, true);
            List<Http2Frame> first = sendAndOutBound(pipe, message);

            try {
                assertEquals(1, count(first, Http2FrameType.HEADERS));
                assertEquals("", data(first));
                assertFalse(ended(first, 1));
                assertFalse(body.isFree(), "blocked input must remain owned");
            } finally {
                free(first);
            }

            List<Http2Frame> partial = receiveAndOutBound(pipe, credit(1, 2));
            try {
                assertEquals("ab", data(partial));
                assertEquals(0, count(partial, Http2FrameType.HEADERS));
                assertFalse(ended(partial, 1));
            } finally {
                free(partial);
            }

            List<Http2Frame> last = receiveAndOutBound(pipe, credit(1, 3));
            try {
                assertEquals("cde", data(last));
                assertEquals(1, count(last, Http2FrameType.HEADERS));
                assertEquals(Http2FrameType.HEADERS, last.get(last.size() - 1).type());
                assertTrue(ended(last, 1));
                assertTrue(body.isFree());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(last);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void connectionAndStreamCreditAreIndependent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(100000)));

            List<Http2Frame> first = sendAndOutBound(pipe, message(1, ascii("a".repeat(70000)), false));
            try {
                assertEquals(65535, data(first).length());
                assertFalse(ended(first, 1));
            } finally {
                free(first);
            }

            List<Http2Frame> noConnectionCredit = receiveAndOutBound(pipe, credit(1, 1));
            try {
                assertEquals("", data(noConnectionCredit));
            } finally {
                free(noConnectionCredit);
            }

            List<Http2Frame> last = receiveAndOutBound(pipe, credit(0, 4465));
            try {
                assertEquals("a".repeat(4465), data(last));
                assertTrue(ended(last, 1));
            } finally {
                free(last);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void negativeWindowAfterSettingsReductionIsRetained() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(5)));

            List<Http2Frame> first = sendAndOutBound(pipe, message(1, ascii("abcdefgh"), false));
            try {
                assertEquals("abcde", data(first));
            } finally {
                free(first);
            }
            free(receiveAndOutBound(pipe, windowSetting(2)));

            List<Http2Frame> stillBlocked = receiveAndOutBound(pipe, credit(1, 3));
            try {
                assertEquals("", data(stillBlocked));
            } finally {
                free(stillBlocked);
            }

            List<Http2Frame> last = receiveAndOutBound(pipe, credit(1, 3));
            try {
                assertEquals("fgh", data(last));
                assertTrue(ended(last, 1));
            } finally {
                free(last);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void blockedStreamDoesNotBlockAnotherStreamOrPing() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            free(sendAndOutBound(pipe, message(1, ascii("one"), false), message(3, ascii("two"), false)));

            List<Http2Frame> ready = receiveAndOutBound(pipe, credit(3, 3), Http2Frame.ping(0, new byte[8]));
            try {
                assertEquals("two", data(ready));
                assertTrue(ended(ready, 3));
                assertFalse(ended(ready, 1));
                assertEquals(1, count(ready, Http2FrameType.PING));
            } finally {
                free(ready);
            }

            List<Http2Frame> first = receiveAndOutBound(pipe, credit(1, 3));
            try {
                assertEquals("one", data(first));
                assertTrue(ended(first, 1));
            } finally {
                free(first);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void resetAndCloseReleaseBlockedBodiesWithoutSendingThem() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            ByteBuf firstBody = ascii("blocked-one");
            ByteBuf secondBody = ascii("blocked-two");
            free(sendAndOutBound(pipe, message(1, firstBody, false), message(3, secondBody, false)));

            assertFalse(firstBody.isFree());
            assertFalse(secondBody.isFree());
            free(receiveAndOutBound(pipe, Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt(8).array())));

            assertTrue(firstBody.isFree());
            assertFalse(secondBody.isFree());

            List<Http2Frame> afterReset = receiveAndOutBound(pipe, credit(1, 100));
            try {
                assertEquals("", data(afterReset));
            } finally {
                free(afterReset);
                pipe.channel().closeNow();
            }
            assertTrue(secondBody.isFree());
        });
    }

    @Test
    public void emptyEndStreamDoesNotNeedWindowCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            HttpObject start = this.server ? new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/").scheme("https");
            start.streamId(1);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.streamId(1);
            DefaultLastHttpContent end = new DefaultLastHttpContent(ByteBuf.EMPTY);
            end.streamId(1);
            List<Http2Frame> frames = sendAndOutBound(pipe, start, headers, end);
            try {
                assertTrue(ended(frames, 1));
                assertEquals(1, count(frames, Http2FrameType.DATA));
                assertEquals("", data(frames));
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void localResetReleasesBlockedBodyAndIgnoresLateCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            ByteBuf body = ascii("blocked");
            free(sendAndOutBound(pipe, message(1, body, false)));
            pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
            assertTrue(body.isFree(), "local reset must release pending input");

            List<Http2Frame> frames = receiveAndOutBound(pipe, credit(1, 100));
            try {
                assertEquals(1, count(frames, Http2FrameType.RST_STREAM));
                assertEquals("", data(frames));
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void settingsIncreaseResumesPendingBodyWithoutWindowUpdate() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            ByteBuf body = ascii("abcde");
            free(sendAndOutBound(pipe, message(1, body, true)));

            List<Http2Frame> frames = receiveAndOutBound(pipe, windowSetting(5));
            try {
                assertEquals("abcde", data(frames));
                assertTrue(ended(frames, 1));
                assertTrue(body.isFree());
                assertEquals(1, count(frames, Http2FrameType.SETTINGS));
                assertEquals(Http2Flags.ACK, frames.get(0).flags());
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void emptyEndStreamIsAllowedWhenBothWindowsAreExhausted() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            openSendingStream(pipe, 1);
            DefaultHttpContent content = new DefaultHttpContent(ascii("b".repeat(65535)));
            content.streamId(1);
            free(sendAndOutBound(pipe, content));
            assertEmptyEnd(pipe);
            pipe.channel().closeNow();
        });
    }

    @Test
    public void emptyEndStreamIsAllowedWithNegativeWindow() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(5)));
            openSendingStream(pipe, 1);
            DefaultHttpContent content = new DefaultHttpContent(ascii("abcde"));
            content.streamId(1);
            free(sendAndOutBound(pipe, content));
            free(receiveAndOutBound(pipe, windowSetting(0)));
            assertEmptyEnd(pipe);
            pipe.channel().closeNow();
        });
    }

    private void assertEmptyEnd(VirtualPipe pipe) throws Throwable {
        DefaultLastHttpContent end = new DefaultLastHttpContent(ByteBuf.EMPTY);
        end.streamId(1);
        List<Http2Frame> frames = sendAndOutBound(pipe, end);
        try {
            assertEquals(1, count(frames, Http2FrameType.DATA));
            assertEquals("", data(frames));
            assertTrue(ended(frames, 1));
        } finally {
            free(frames);
        }
    }

    @Test
    public void connectionErrorWaitsForBlockedGoawayBeforeCompletingClose() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean();
            AtomicBoolean pending = new AtomicBoolean();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoHandler<Http2Frame, Http2Frame> gate = (context, src, dst) -> {
                    if (paused.get()) {
                        pending.set(src.hasMore());
                    } else {
                        while (src.hasMore() && dst.hasSlot()) {
                            dst.offerMessage(src.takeMessage());
                        }
                    }
                    return ProtoStatus.Next;
                };
                ctx.addLastEncoder("gate", gate);
                ctx.addLast("h2", new Http2ObjectDuplex(this.server));
            }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());

            try {
                free(receiveAndOutBound(pipe, credit(0, Integer.MAX_VALUE - 65535)));
                paused.set(true);
                pipe.channel().receiveData(credit(0, 1));

                assertTrue(pipe.channel().isClose(), "the decoder must initiate closure");
                assertTrue(waitUntil(pending::get, 1000));
                assertTrue(pipe.channelOutbound().isEmpty(), "receive completion is not output completion");
                assertFalse(pipe.channel().close().isDone(), "queued GOAWAY must delay close completion");
                paused.set(false);
                pipe.channel().close().get(5, TimeUnit.SECONDS);
                List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
                try {
                    assertEquals(1, count(frames, Http2FrameType.GOAWAY));
                    assertError(frames, Http2FrameType.GOAWAY, 0, Http2ErrorCode.FLOW_CONTROL_ERROR);
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    free(frames);
                }
            } finally {
                paused.set(false);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void connectionWindowOverflowIsConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, credit(0, Integer.MAX_VALUE - 65535)));
            pipe.channel().receiveData(credit(0, 1));
            assertTrue(pipe.channel().isClose(), "the decoder must initiate closure");
            pipe.channel().close().get(5, TimeUnit.SECONDS);
            List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
            try {
                assertError(frames, Http2FrameType.GOAWAY, 0, Http2ErrorCode.FLOW_CONTROL_ERROR);
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void streamWindowOverflowDoesNotTerminateOtherStreams() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            openSendingStream(pipe, 1);
            free(receiveAndOutBound(pipe, credit(1, Integer.MAX_VALUE - 65535)));

            List<Http2Frame> error = receiveAndOutBound(pipe, credit(1, 1));
            try {
                assertError(error, Http2FrameType.RST_STREAM, 1, Http2ErrorCode.FLOW_CONTROL_ERROR);
                assertEquals(0, count(error, Http2FrameType.GOAWAY));
            } finally {
                free(error);
            }

            List<Http2Frame> response = sendAndOutBound(pipe, message(3, ascii("healthy"), false));
            try {
                assertEquals("healthy", data(response));
                assertTrue(ended(response, 3));
            } finally {
                free(response);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void settingsDeltaOverflowIsConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            byte[] settingsWithRestoredWindow = ByteBuffer.allocate(12).putShort((short) Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE).putInt(1).putShort((short) Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE).putInt(0).array();
            for (Http2Frame settings : List.of(windowSetting(1), Http2Frame.settings(0, settingsWithRestoredWindow))) {
                VirtualPipe pipe = open(neta);
                try {
                    openSendingStream(pipe, 1);
                    free(receiveAndOutBound(pipe, windowSetting(0), credit(1, Integer.MAX_VALUE)));
                    pipe.channel().receiveData(settings);
                    assertTrue(pipe.channel().isClose(), "the decoder must initiate closure");
                    pipe.channel().close().get(5, TimeUnit.SECONDS);

                    List<Http2Frame> output = drainQueue(pipe.channelOutbound());
                    try {
                        assertError(output, Http2FrameType.GOAWAY, 0, Http2ErrorCode.FLOW_CONTROL_ERROR);
                        assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.SETTINGS && Http2Flags.ack(frame.flags())));
                    } finally {
                        free(output);
                    }
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void stagedBodiesKeepStreamOrderAcrossIndependentWindowUpdates() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            free(receiveAndOutBound(pipe, windowSetting(0)));
            openSendingStream(pipe, 1);
            openSendingStream(pipe, 3);
            ByteBuf firstBody = ascii("abc");
            DefaultHttpContent first = new DefaultHttpContent(firstBody);
            first.streamId(1);
            DefaultLastHttpContent second = new DefaultLastHttpContent(ascii("two"));
            second.streamId(3);
            DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
            trailers.addHeader("x-end", "yes");
            trailers.streamId(1);
            DefaultLastHttpContent end = new DefaultLastHttpContent(ByteBuf.EMPTY);
            end.streamId(1);
            free(sendAndOutBound(pipe, first, second, trailers, end));

            List<Http2Frame> partial = receiveAndOutBound(pipe, credit(1, 1), credit(3, 3));
            try {
                awaitStreamEnd(pipe, partial, 3);
                assertEquals("atwo", data(partial));
                assertFalse(ended(partial, 1));
                assertFalse(firstBody.isFree());
            } finally {
                free(partial);
            }

            List<Http2Frame> complete = receiveAndOutBound(pipe, credit(1, 2));
            try {
                awaitStreamEnd(pipe, complete, 1);
                assertEquals("bc", data(complete));
                assertEquals(1, count(complete, Http2FrameType.DATA));
                assertEquals(1, count(complete, Http2FrameType.HEADERS));
                assertTrue(firstBody.isFree());
            } finally {
                free(complete);
                pipe.channel().closeNow();
            }
        });
    }

    private void awaitStreamEnd(VirtualPipe pipe, List<Http2Frame> frames, long stream) throws InterruptedException {
        // WINDOW_UPDATE can resume a pending write after the current delivery snapshot.
        assertTrue(waitUntil(() -> {
            frames.addAll(receiveAndOutBound(pipe));
            return ended(frames, stream);
        }, 5000), "missing END_STREAM for stream " + stream);
    }

    private void openSendingStream(VirtualPipe pipe, long id) throws Throwable {
        HttpObject start = this.server ? new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/").scheme("https");
        start.streamId(id);
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.streamId(id);
        free(sendAndOutBound(pipe, start, headers));
    }

    private static void assertError(List<Http2Frame> frames, int type, long stream, long code) {
        Http2Frame frame = frames.stream().filter(item -> item.type() == type).findFirst().orElseThrow(() -> new AssertionError("missing error frame: " + frames));
        assertEquals(stream, frame.streamId());
        int offset = frame.payloadOffset() + (type == Http2FrameType.GOAWAY ? 4 : 0);
        assertEquals(code, ByteBuffer.wrap(frame.payload()).getInt(offset));
    }

    @Test
    public void semanticCancellationAfterLocalEndUsesResponseCompletionState() throws Throwable {
        verifyLocalCancellation(false, Http2ResetEvent.CANCEL, this.server ? Http2ErrorCode.NO_ERROR : Http2ErrorCode.CANCEL);
    }

    @Test
    public void explicitCancellationKeepsItsWireCodeAfterLocalEnd() throws Throwable {
        verifyLocalCancellation(false, Http2ErrorCode.CANCEL, Http2ErrorCode.CANCEL);
    }

    @Test
    public void queuedTerminalBodyIsNotACompletedResponse() throws Throwable {
        verifyLocalCancellation(true, Http2ResetEvent.CANCEL, Http2ErrorCode.CANCEL);
    }

    private void verifyLocalCancellation(boolean blocked, long reason, long expected) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            free(receiveAndOutBound(pipe, windowSetting(blocked ? 0 : 65535)));
            ByteBuf body = ascii("complete");
            List<Http2Frame> sent = sendAndOutBound(pipe, message(1, body, false));

            try {
                assertEquals(!blocked, ended(sent, 1));
            } finally {
                free(sent);
            }
            pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, reason));
            List<Http2Frame> frames = receiveAndOutBound(pipe);
            try {
                assertEquals(1, count(frames, Http2FrameType.RST_STREAM));
                Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
                assertEquals(expected, ByteBuffer.wrap(reset.payload(), reset.payloadOffset(), 4).getInt());
                assertEquals("", data(frames));
                assertTrue(body.isFree());
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        return open(neta, true);
    }

    private VirtualPipe open(NetManager neta, boolean requestEnded) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        if (this.server) {
            HpackEncoder peer = new HpackEncoder(4096);
            HttpHeaders headers = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");

            try {
                int flags = Http2Flags.END_HEADERS | (requestEnded ? Http2Flags.END_STREAM : 0);
                free(receiveAndIntBound(pipe, Http2Frame.headers(1, flags, peer.encode(headers)), Http2Frame.headers(3, flags, peer.encode(headers))));
                free(receiveAndOutBound(pipe));
            } finally {
                headers.release();
            }
        }
        return pipe;
    }

    private HttpObject message(long stream, ByteBuf body, boolean trailers) {
        HttpObject message;
        if (this.server) {
            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body);
            if (trailers) {
                response.trailingHeaders().addHeader("x-end", "yes");
            }
            message = response;
        } else {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", body);
            request.scheme("https");
            if (trailers) {
                request.trailingHeaders().addHeader("x-end", "yes");
            }
            message = request;
        }
        message.streamId(stream);
        return message;
    }

    private static Http2Frame windowSetting(int window) {
        return Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 4).putInt(window).array());
    }

    private static Http2Frame credit(long stream, int increment) {
        return Http2Frame.windowUpdate(stream, ByteBuffer.allocate(4).putInt(increment).array());
    }

    private static int count(List<Http2Frame> frames, int type) {
        return (int) frames.stream().filter(frame -> frame.type() == type).count();
    }

    private static boolean ended(List<Http2Frame> frames, long stream) {
        return frames.stream().anyMatch(frame -> frame.streamId() == stream && (frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.DATA) && Http2Flags.endStream(frame.flags()));
    }

    private static String data(List<Http2Frame> frames) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        for (Http2Frame frame : frames) {
            if (frame.type() == Http2FrameType.DATA) {
                body.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            }
        }

        return body.toString(StandardCharsets.US_ASCII);
    }
}
