/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "mode={0}, pong={1}", quoteTextArguments = false)
@MethodSource("modes")
public class WebSocketSendQueueOwnershipTest {

    public static Collection<Object[]> modes() {
        List<Object[]> cases = new ArrayList<>();
        for (String mode : new String[] { "full", "queued-failure", "consumed-failure", "transferred-failure", "held-success" }) {
            for (boolean pong : new boolean[] { false, true })
                cases.add(new Object[] { mode, pong });
        }

        return cases;
    }

    private final String  mode;
    private final boolean pong;

    public WebSocketSendQueueOwnershipTest(String mode, boolean pong) {
        this.mode = mode;
        this.pong = pong;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queueAndEncoderOwnershipSurviveCompletionAndFailure() throws Throwable {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        AtomicReference<ByteBuf> transferred = new AtomicReference<>();
        AtomicReference<Throwable> observationFailure = new AtomicReference<>();
        AtomicInteger consumed = new AtomicInteger(), queuedAtClose = new AtomicInteger();
        AtomicBoolean drain = new AtomicBoolean();
        NetManager manager = new NetManager();

        try {
            ProtoConfig limits = new ProtoConfig();
            limits.setSndSlotSize(1);
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 37, "/ownership", null));
                ctx.addLastEncoder("message-owner", limits, new ProtoHandler<WebSocketMessage, Object>() {
                    private ProtoRcvQueue<WebSocketMessage> input;

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        this.input = src;
                        if (!src.hasMore()) {
                            return ProtoStatus.Next;
                        }

                        WebSocketMessage frame = src.peekMessage();
                        verifyFrame(frame);
                        if (StringUtils.equals(mode, "full") || StringUtils.equals(mode, "held-success") && !drain.get()) {
                            return ProtoStatus.Stop;
                        }
                        if (StringUtils.equals(mode, "queued-failure")) {
                            throw new IllegalStateException("failure before dequeue");
                        }

                        frame = src.takeMessage();
                        consumed.incrementAndGet();
                        if (StringUtils.equals(mode, "transferred-failure")) {
                            transferred.set(frame.content().retain());
                        }
                        // Handlers remain responsible for the reference they remove from the queue.
                        frame.release();
                        if (!StringUtils.equals(mode, "held-success")) {
                            throw new IllegalStateException("failure after dequeue");
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        if (this.input != null && this.input.hasMore()) {
                            try {
                                verifyFrame(this.input.peekMessage());
                                queuedAtClose.incrementAndGet();
                            } catch (Throwable error) {
                                observationFailure.set(error);
                            }
                        }
                    }
                });
            }, VrtSoConfig.asServer());

            send(session.get(), "payload");
            if (StringUtils.equals(this.mode, "full")) {
                assertTrue(session.get().isOpen());
                send(session.get(), "rejected payload");
            } else if (StringUtils.equals(this.mode, "held-success")) {
                assertTrue(session.get().isOpen());
                assertEquals(0, consumed.get());
                drain.set(true);
                channel.flush().get(3, TimeUnit.SECONDS);

                assertEquals(1, consumed.get());
                assertTrue(session.get().isOpen());
            }

            if (!StringUtils.equals(this.mode, "held-success")) {
                assertTrue(channel.isClose(), "failed session left its pipeline usable");
            }

            assertNull(observationFailure.get(), "failure callback released a queue-owned frame before pipeline close");
            assertEquals(StringUtils.equals(this.mode, "full") || StringUtils.equals(this.mode, "queued-failure") ? 1 : 0, queuedAtClose.get());

            ByteBuf content = transferred.get();
            if (content != null) {
                assertEquals(1, content.refCnt());
                assertEquals("payload", content.getString(content.readerIndex(), content.readableBytes(), StandardCharsets.UTF_8));
            }
        } finally {
            try {
                manager.shutdown();
            } finally {
                if (transferred.get() != null) {
                    transferred.get().release();
                }
            }
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private void send(DefaultWebSocketSession session, String value) throws IOException {
        if (!this.pong) {
            session.sendText(value);
            return;
        }

        ByteBuf payload = ByteBuf.wrap(value.getBytes(StandardCharsets.UTF_8));
        try {
            session.replyPing(payload);
        } finally {
            payload.release();
        }
    }

    private void verifyFrame(WebSocketMessage frame) {
        assertEquals(37, frame.streamId());
        assertEquals(this.pong ? WebSocketOpcode.PONG : WebSocketOpcode.TEXT, frame.type());
        assertEquals(WebSocketMessage.FINAL_SEQUENCE, frame.sequence());
        assertEquals(7, frame.payloadLength());
        ByteBuf content = frame.content();
        assertEquals("payload", content.getString(content.readerIndex(), content.readableBytes(), StandardCharsets.UTF_8));
    }
}
