/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "client={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketOutboundBackpressureTest extends AbstractWebSocketTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean client;

    public WebSocketOutboundBackpressureTest(boolean client) {
        this.client = client;
    }

    @Test
    public void fullOutputDoesNotConsumeTheNextMessage() throws Throwable {
        verify(false, true, false);
    }

    @Test
    public void oneSlotPreservesMultipleMessages() throws Throwable {
        verify(false, false, false);
    }

    @Test
    public void oneSlotResumesAutomaticFragmentation() throws Throwable {
        verify(true, false, false);
    }

    @Test
    public void closingPartialFragmentationReleasesQueuedOwnership() throws Throwable {
        verify(true, false, true);
    }

    @Test
    public void rejectedOutputPreservesExplicitFragmentSequence() throws Throwable {
        verifyRejectedOffer(false);
    }

    @Test
    public void rejectedOutputPreservesAutomaticFragmentOffset() throws Throwable {
        verifyRejectedOffer(true);
    }

    private void verifyRejectedOffer(boolean automatic) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                context[0] = ctx;
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), new WebSocketContextImpl(!client, null, 13, "/queue", "localhost", null, List.of()));
            }, VrtSoConfig.asServer());

            WebSocketOutboundHandler handler = new WebSocketOutboundHandler(automatic ? 2 : 0);
            ProtoQueue<WebSocketMessage> src = new ProtoQueue<>(3);
            ReservingOutput dst = new ReservingOutput();

            List<ByteBuf> payloads = new ArrayList<>();

            for (int i = 0; i < (automatic ? 1 : 3); i++) {
                ByteBuf payload = ByteBuf.wrap((automatic ? "ABCDE" : i == 0 ? "AB" : i == 1 ? "CD" : "E").getBytes(StandardCharsets.US_ASCII));
                payloads.add(payload.retain());
                src.offerMessage(WebSocketUtils.textMessage(automatic || i == 2 ? -1 : i, payload));
            }
            try {
                for (int i = 0; i < 3; i++) {
                    dst.reserve = true;
                    handler.onMessage(context[0], src, dst);

                    assertEquals(automatic ? 1 : 3 - i, src.queueSize());
                    assertFalse(dst.hasMore());

                    dst.discard("reservation");
                    handler.onMessage(context[0], src, dst);

                    WebSocketFrame frame = dst.takeMessage();
                    assertNotNull(frame);
                    try {
                        assertEquals(i == 0 ? WebSocketOpcode.TEXT : WebSocketOpcode.CONTINUATION, frame.opcode());
                        assertEquals(i == 2, frame.isFinalFragment());
                        assertEquals(i == 0 ? "AB" : i == 1 ? "CD" : "E", frame.content().getString(0, frame.content().readableBytes(), StandardCharsets.US_ASCII));
                    } finally {
                        frame.release();
                    }
                }
                assertFalse(src.hasMore());
                for (ByteBuf payload : payloads)
                    assertEquals(1, payload.refCnt());
            } finally {
                handler.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                for (ByteBuf payload : payloads)
                    payload.release();
            }
        });
    }

    private static final class ReservingOutput extends ProtoQueue<WebSocketFrame> {
        private boolean reserve;

        private ReservingOutput() {
            super(1);
        }

        @Override
        public boolean offerMessage(WebSocketFrame frame) {
            if (this.reserve) {
                this.reserve = false;
                assertTrue(subQueue("reservation").offerMessage(WebSocketUtils.pongFrame()));
            }
            return super.offerMessage(frame);
        }
    }

    private void verify(boolean fragmented, boolean prefilled, boolean closeEarly) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                context[0] = ctx;
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), new WebSocketContextImpl(!client, null, 13, "/queue", "localhost", null, List.of()));
            }, VrtSoConfig.asServer());

            WebSocketOutboundHandler handler = new WebSocketOutboundHandler(fragmented ? 2 : 0);
            ProtoQueue<WebSocketMessage> src = new ProtoQueue<>(2);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);
            ByteBuf first = ByteBuf.wrap("xxABCDE".getBytes(StandardCharsets.US_ASCII));
            first.skipReadableBytes(2);
            ByteBuf second = ByteBuf.wrap("NEXT".getBytes(StandardCharsets.US_ASCII));
            first.retain();
            second.retain();
            src.offerMessage(WebSocketUtils.textMessage(first));
            src.offerMessage(WebSocketUtils.textMessage(second));
            List<String> frames = new ArrayList<>();
            try {
                if (prefilled) {
                    dst.offerMessage(WebSocketUtils.pongFrame());
                }
                handler.onMessage(context[0], src, dst);
                assertEquals(prefilled || fragmented ? 2 : 1, src.queueSize(), "input must stay owned by its queue until output is accepted");
                if (prefilled) {
                    WebSocketFrame held = dst.takeMessage();
                    try {
                        assertEquals(WebSocketOpcode.PONG, held.opcode());
                    } finally {
                        held.release();
                    }
                }
                if (!closeEarly) {
                    for (int i = 0; i < 10 && (src.hasMore() || dst.hasMore()); i++) {
                        if (dst.hasMore()) {
                            WebSocketFrame frame = dst.takeMessage();
                            try {
                                assertEquals(client, frame.isMasked());
                                frames.add(frame.opcode() + ":" + frame.isFinalFragment() + ":" + frame.content().getString(0, frame.content().readableBytes(), StandardCharsets.US_ASCII));
                            } finally {
                                frame.release();
                            }
                        }
                        handler.onMessage(context[0], src, dst);
                    }
                    assertFalse(src.hasMore());
                    assertFalse(dst.hasMore());
                    assertEquals(fragmented ? List.of("TEXT:false:AB", "CONTINUATION:false:CD", "CONTINUATION:true:E", "TEXT:false:NE", "CONTINUATION:true:XT") : List.of("TEXT:true:ABCDE", "TEXT:true:NEXT"), frames);
                }
                handler.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                if (closeEarly) {
                    src.offerMessage(WebSocketUtils.textMessage(first.retain()));
                    handler.onMessage(context[0], src, dst);
                    WebSocketFrame restarted = dst.takeMessage();
                    assertNotNull(restarted);
                    try {
                        assertEquals(WebSocketOpcode.TEXT, restarted.opcode());
                        assertEquals("AB", restarted.content().getString(0, 2, StandardCharsets.US_ASCII));
                    } finally {
                        restarted.release();
                    }
                    handler.onClose(context[0]);
                    src.clearAndRelease();
                }

                assertEquals(1, first.refCnt());
                assertEquals(1, second.refCnt());
            } finally {
                handler.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                // Only this test's retained buffers remain reachable after a negative dropped-output run.
                while (first.refCnt() > 1)
                    first.release();
                while (second.refCnt() > 1)
                    second.release();
                first.release();
                second.release();
            }
        });
    }
}
