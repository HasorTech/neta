/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "server={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderReentrantCloseTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean server;
    private final boolean oneSlot;

    public Http2EncoderReentrantCloseTest(boolean server, boolean oneSlot) {
        this.server = server;
        this.oneSlot = oneSlot;
    }

    @Test
    public void resetCallbackCanCloseDuringFullMessageEncoding() throws Throwable {
        exercise(false, true, false);
    }

    @Test
    public void resetCallbackCanCloseDuringStagedMessageEncoding() throws Throwable {
        exercise(true, true, false);
    }

    @Test
    public void endStreamCallbackCanCloseDuringFullMessageEncoding() throws Throwable {
        exercise(false, false, false);
    }

    @Test
    public void endStreamCallbackCanCloseDuringStagedMessageEncoding() throws Throwable {
        exercise(true, false, false);
    }

    @Test
    public void endStreamCallbackCanCloseDuringEmptyFullMessageEncoding() throws Throwable {
        exercise(false, false, true);
    }

    @Test
    public void endStreamCallbackCanCloseDuringEmptyStagedMessageEncoding() throws Throwable {
        exercise(true, false, true);
    }

    private void exercise(boolean staged, boolean invalid, boolean empty) throws Throwable {
        autoCloseNeta(manager -> {
            Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
            AtomicInteger resets = new AtomicInteger();
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("h2", limits, new Http2ObjectDecoder(server), new Http2ObjectEncoder(server) {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
                        try {
                            return super.onMessage(context, src, dst);
                        } catch (Throwable failure) {
                            failures.add(failure);
                            throw failure;
                        }
                    }
                });
                ctx.addLastDecoder("close-on-reset", new ProtoHandler<Object, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore())
                            dst.offerMessage(src.takeMessage());
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (invalid ? event.getData() instanceof Http2ResetEvent : event.getData() instanceof Http2StreamCloseEvent close && !close.inbound()) {
                            resets.incrementAndGet();
                            context.getChannel().closeNow();
                        }
                        return true;
                    }
                });
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            ByteBuf body = ascii("abc");
            if (empty) {
                body.clear();
            }
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                if (server) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                }
                body.retain();
                HttpObject[] objects;
                if (staged) {
                    HttpObject start = server ? new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/").scheme("https");
                    start.streamId(1);
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    if (invalid) {
                        fields.addHeader("x-invalid", "\u0000");
                    }
                    fields.streamId(1);
                    objects = new HttpObject[] { start, fields, new DefaultLastHttpContent(body).streamId(1) };
                } else {
                    HttpObject message = server ? new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body) : new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", body).scheme("https");
                    message.streamId(1);
                    if (invalid) {
                        ((HttpHeaders) message).addHeader("x-invalid", "\u0000");
                    }
                    objects = new HttpObject[] { message };
                }
                try {
                    pipe.channel().sendData(objects).get(5, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException expectedClose) {
                    assertTrue(pipe.channel().isClose());
                }

                assertEquals(1, resets.get());
                assertTrue(pipe.channel().isClose());
                assertTrue(failures.isEmpty(), "unexpected encoder exception: " + failures);
                assertEquals(1, body.refCnt());
                assertEquals(empty ? "" : "abc", body.getString(0, body.readableBytes(), java.nio.charset.StandardCharsets.US_ASCII));
            } finally {
                pipe.channel().closeNow();
                free(pipe.channelInbound());
                free(pipe.channelOutbound());
                body.release();
            }
        });
    }
}
