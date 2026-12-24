/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoBuildContext;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "duplex={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2InputEndTest extends AbstractHttp2Test {
    private final boolean duplex;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    public Http2InputEndTest(boolean duplex) {
        this.duplex = duplex;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void inputEndCancelsStreamWindowBlockedOutputAndReleasesBody() throws Throwable {
        verifyBlockedOutput(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void inputEndCancelsConnectionWindowBlockedOutputAndReleasesBody() throws Throwable {
        verifyBlockedOutput(true);
    }

    private void verifyBlockedOutput(boolean connectionWindow) throws Throwable {
        autoCloseNeta(neta -> {
            Fixture fixture = new Fixture();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> fixture.install(ctx), VrtSoConfig.asClient());
            CountDownLatch closed = new CountDownLatch(1);
            pipe.channel().onClose(channel -> closed.countDown());
            ByteBuf body = ByteBufAllocator.DEFAULT.buffer(connectionWindow ? 65536 : 1);
            body.writeBytes(new byte[connectionWindow ? 65536 : 1]);
            body.markWriter();
            body.retain();
            try {
                byte[] setting = connectionWindow ? new byte[] { 0, 4, 0, 2, 0, 0 } : new byte[] { 0, 4, 0, 0, 0, 0 };
                free(receiveAndIntBound(pipe, Http2Frame.settings(0, setting)));
                free(receiveAndOutBound(pipe));
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/blocked", body);
                request.scheme("https");
                request.addHeader(HttpHeaderNames.HOST, "example.test");
                List<Http2Frame> initial = sendAndOutBound(pipe, request);
                try {
                    assertNotNull(findFrame(initial, Http2FrameType.HEADERS));
                    int bytes = initial.stream().filter(frame -> frame.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum();
                    assertEquals(connectionWindow ? 65535 : 0, bytes);
                    assertNull(findFrame(initial, Http2FrameType.RST_STREAM));
                    assertEquals(2, body.refCnt(), "encoder must still own the blocked body");
                } finally {
                    free(initial);
                }
                var resetSent = observeReset(pipe);
                pipe.channel().notifyInputClosed();

                assertTrue(pipe.channel().isHalfClosed(), "EOF must finish without waiting for credit");
                assertEquals(1, closed.getCount(), "output remains open");
                assertEquals(1, body.refCnt(), "only the test's retained reference remains");
                resetSent.get(5, TimeUnit.SECONDS);
                List<Http2Frame> terminal = drainQueue(pipe.channelOutbound());
                try {
                    Http2Frame reset = findFrame(terminal, Http2FrameType.RST_STREAM);
                    assertNotNull(reset);
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.CANCEL, readHttp2UnsignedInt(reset.payload(), 0));
                } finally {
                    free(terminal);
                }
            } finally {
                pipe.channel().closeNow();
                body.release();
            }
        });
    }

    @Test
    public void inputEndDrainsDecodedBacklogBeforeEnding() throws Throwable {
        autoCloseNeta(neta -> {
            Fixture fixture = new Fixture();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> fixture.install(ctx), VrtSoConfig.asClient());
            ProtoQueue<Http2Frame> input = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> send = new ProtoQueue<>(1);
            ProtoQueue<Http2Frame> frames = new ProtoQueue<>(16);

            try {
                HttpObject first = new DefaultLastHttpContent(null);
                HttpObject second = new DefaultLastHttpContent(null);
                Http2DecoderContent state = fixture.context.context(Http2DecoderContent.class);
                state.offerReceived(null, first);
                state.offerReceived(null, second);
                output.offerMessage(new DefaultLastHttpContent(null));
                assertEquals(ProtoStatus.Next, fixture.end(input, output, send, frames));
                output.takeMessage().release();

                assertEquals(ProtoStatus.Next, fixture.end(input, output, send, frames));
                assertSame(first, output.takeMessage());
                first.release();

                assertEquals(ProtoStatus.Next, fixture.end(input, output, send, frames));
                assertSame(second, output.takeMessage());
                second.release();
                assertFalse(state.hasPendingReceived());
            } finally {
                input.clearAndRelease();
                output.clearAndRelease();
                send.clearAndRelease();
                frames.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void inputEndRejectsAnUnfinishedHeaderBlock() throws Throwable {
        autoCloseNeta(neta -> {
            Fixture fixture = new Fixture();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> fixture.install(ctx), VrtSoConfig.asClient());
            ProtoQueue<Http2Frame> input = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> send = new ProtoQueue<>(1);
            ProtoQueue<Http2Frame> frames = new ProtoQueue<>(16);

            try {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                assertTrue(input.offerMessage(Http2Frame.headers(1, Http2Flags.NONE, new byte[0])));
                HttpProtocolConnectionException failure = assertThrows(HttpProtocolConnectionException.class, () -> fixture.end(input, output, send, frames));
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, failure.errorCode());
            } finally {
                input.clearAndRelease();
                output.clearAndRelease();
                send.clearAndRelease();
                frames.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }

    private final class Fixture {
        private final InputEndTestSupport eofDriver = new InputEndTestSupport();

        private       ProtoContext       context;
        private final Http2ObjectDecoder decoder = new Http2ObjectDecoder(false) {
            @Override
            public void onInit(String name, int size, ProtoContext ctx) {
                super.onInit(name, size, ctx);
                context = ctx;
            }
        };
        private final Http2ObjectDuplex  handler = new Http2ObjectDuplex(false) {
            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                super.onInit(name, rcvSize, sndSize, ctx);
                context = ctx;
            }
        };

        private void install(ProtoBuildContext ctx) {
            if (duplex) {
                ctx.addLast("message", handler);
            } else {
                ctx.addLastDecoder("decoder", decoder);
                ctx.addLastEncoder("encoder", new Http2ObjectEncoder(false));
            }
        }

        private ProtoStatus end(ProtoQueue<Http2Frame> input, ProtoQueue<HttpObject> output, ProtoQueue<HttpObject> send, ProtoQueue<Http2Frame> frames) throws Throwable {
            return duplex ? eofDriver.process(handler, context, input, output, send, frames) : eofDriver.process(decoder, context, input, output);
        }
    }
}
