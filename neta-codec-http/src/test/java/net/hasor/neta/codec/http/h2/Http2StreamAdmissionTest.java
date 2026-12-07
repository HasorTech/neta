/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2StreamAdmissionTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public Http2StreamAdmissionTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void halfClosedRequestsStillConsumeThePeerLimit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndOutBound(pipe, setting(3, 1)));
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY), request(3, ByteBuf.EMPTY)), 1);
                assertHeaders(receiveAndOutBound(pipe, response(1)), 3);
                free(drainQueue(pipe.channelInbound()));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroLimitResumesWhenSettingsIncrease() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndOutBound(pipe, setting(3, 0)));
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY), request(3, ByteBuf.EMPTY)));
                assertHeaders(receiveAndOutBound(pipe, Http2Frame.ping(0, new byte[8])));
                assertHeaders(receiveAndOutBound(pipe, setting(3, 2)), 1, 3);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lowerLimitDoesNotCancelExistingStreams() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndOutBound(pipe, setting(3, 2)));
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY), request(3, ByteBuf.EMPTY)), 1, 3);
                assertHeaders(receiveAndOutBound(pipe, setting(3, 1)));
                assertHeaders(sendAndOutBound(pipe, request(5, ByteBuf.EMPTY)));
                assertHeaders(receiveAndOutBound(pipe, response(1)));
                assertHeaders(receiveAndOutBound(pipe, response(3)), 5);
                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                free(drainQueue(pipe.channelInbound()));
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetReturnsStreamCreditToQueuedRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndOutBound(pipe, setting(3, 1)));
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY), request(3, ByteBuf.EMPTY)), 1);
                assertHeaders(receiveAndOutBound(pipe, Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt(8).array())), 3);
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayRefusesNewRequestsAndPreservesAcceptedResponses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY)), 1);
                free(receiveAndOutBound(pipe, goaway(1)));

                List<Http2Frame> refused = sendAndOutBound(pipe, request(3, ByteBuf.EMPTY));
                try {
                    assertTrue(refused.stream().noneMatch(f -> f.streamId() == 3), "new stream or illegal idle-stream reset reached wire");
                    assertRefused(pipe, 3);
                } finally {
                    free(refused);
                }
                List<HttpObject> received = receiveAndIntBound(pipe, response(1));
                try {
                    assertEquals(3, received.size());
                    assertEquals(200, ((HttpResponse) received.get(0)).status().code());
                    assertInstanceOf(LastHttpContent.class, received.get(2));
                } finally {
                    free(received);
                }
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayReleasesUnprocessedAndQuotaBlockedContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            ByteBuf activeBody = ascii("active").retain();
            ByteBuf queuedBody = ascii("queued").retain();

            try {
                free(receiveAndOutBound(pipe, setting(3, 2), setting(4, 0)));
                assertHeaders(sendAndOutBound(pipe, request(1, ByteBuf.EMPTY), request(3, activeBody), request(5, queuedBody)), 1, 3);
                assertEquals(2, activeBody.refCnt());
                assertEquals(2, queuedBody.refCnt());

                List<Http2Frame> output = receiveAndOutBound(pipe, goaway(1));
                try {
                    assertTrue(output.stream().noneMatch(f -> f.type() == Http2FrameType.RST_STREAM), "GOAWAY rejection must not generate a wire reset");
                    assertEquals(1, activeBody.refCnt());
                    assertEquals(1, queuedBody.refCnt());
                    assertRefused(pipe, 3);
                    assertRefused(pipe, 5);
                } finally {
                    free(output);
                }
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
                activeBody.release();
                queuedBody.release();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsEvenLocalRequestIds() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                List<Http2Frame> output = sendAndOutBound(pipe, request(2, ByteBuf.EMPTY));
                try {
                    assertTrue(output.stream().noneMatch(f -> f.streamId() == 2));
                    Http2ResetEvent error = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(error);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                } finally {
                    free(output);
                }
                assertHeaders(sendAndOutBound(pipe, request(3, ByteBuf.EMPTY)), 3);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayWithMaximumIdStillReleasesUnsentRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            ByteBuf body = ascii("queued").retain();

            try {
                free(receiveAndOutBound(pipe, setting(3, 0)));
                assertHeaders(sendAndOutBound(pipe, request(1, body)));
                assertEquals(2, body.refCnt());
                assertHeaders(receiveAndOutBound(pipe, goaway(Integer.MAX_VALUE)));
                assertEquals(1, body.refCnt());
                assertRefused(pipe, 1);
                assertHeaders(receiveAndOutBound(pipe, setting(3, 100)));
                assertHeaders(sendAndOutBound(pipe, request(3, ByteBuf.EMPTY)));
                assertRefused(pipe, 3);
            } finally {
                close(pipe);
                body.release();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void higherOpenedStreamPreventsAnEarlierStagedRequestFromOpening() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/staged");
                start.scheme("https");
                start.streamId(1);

                assertHeaders(sendAndOutBound(pipe, start));
                assertHeaders(sendAndOutBound(pipe, request(3, ByteBuf.EMPTY)), 3);
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.streamId(1);
                headers.addHeader("host", "localhost");
                List<Http2Frame> output = sendAndOutBound(pipe, headers);
                try {
                    assertTrue(output.stream().noneMatch(f -> f.streamId() == 1), "skipped idle stream must not reach the wire");
                    Http2ResetEvent error = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(error);
                    assertEquals(1, error.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                } finally {
                    free(output);
                }
                free(receiveAndIntBound(pipe, response(3)));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void increasingGoawayLimitIsAConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndOutBound(pipe, goaway(3)));
                pipe.channelEvents().clear();
                pipe.channel().receiveData(goaway(5));
                assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "GOAWAY");
            } finally {
                close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
            if (this.oneSlot) {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(1);
                ctx.addLastEncoder("bounded", config, (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
            }
            ctx.addLast("h2", new Http2ObjectDuplex(false));
        }, VrtSoConfig.asClient());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        return pipe;
    }

    private static FullHttpRequest request(int stream, ByteBuf body) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/admission", body);
        request.scheme("https");
        request.streamId(stream);
        request.addHeader("host", "localhost");
        return request;
    }

    private static Http2Frame setting(int id, int value) {
        return Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) id).putInt(value).array());
    }

    private static Http2Frame response(int stream) {
        return Http2Frame.headers(stream, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, new byte[] { (byte) 0x88 });
    }

    private static Http2Frame goaway(int last) {
        return Http2Frame.goaway(ByteBuffer.allocate(8).putInt(last).putInt(0).array());
    }

    private static void assertHeaders(List<Http2Frame> frames, Integer... streams) {
        try {
            assertEquals(Arrays.asList(streams), frames.stream().filter(f -> f.type() == Http2FrameType.HEADERS).map(f -> (int) f.streamId()).collect(Collectors.toList()));
        } finally {
            free(frames);
        }
    }

    private static void assertRefused(VirtualPipe pipe, long stream) {
        assertTrue(pipe.channelEvents().stream().anyMatch(event -> event.getData() instanceof Http2ResetEvent && ((Http2ResetEvent) event.getData()).streamId() == stream && ((Http2ResetEvent) event.getData()).errorCode() == Http2ErrorCode.REFUSED_STREAM), "missing refusal for " + stream);
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
