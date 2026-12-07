/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.message;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

@ParameterizedClass(name = "aggregate={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketMessageLimitTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean aggregate;

    public WebSocketMessageLimitTest(boolean aggregate) {
        this.aggregate = aggregate;
    }

    @Test
    public void finalContinuationExceedsMessageLimit() throws Exception {
        verifyOverflow(false, true);
    }

    @Test
    public void intermediateContinuationExceedsMessageLimit() throws Exception {
        verifyOverflow(false, false);
    }

    @Test
    public void finalContinuationCannotOverflowInteger() throws Exception {
        verifyOverflow(true, true);
    }

    @Test
    public void intermediateContinuationCannotOverflowInteger() throws Exception {
        verifyOverflow(true, false);
    }

    private void verifyOverflow(boolean large, boolean finalFragment) throws Exception {
        int size = large ? 1 << 20 : 3;
        int fragments = large ? 2048 : 2;
        ByteBuf shared = ByteBuf.wrap(new byte[size]);

        try (Fixture fixture = new Fixture(large ? Integer.MAX_VALUE : 5)) {
            for (int i = 0; i < fragments; i++) {
                fixture.receive(i == 0 ? WebSocketUtils.binaryFrame(false, false, null, shared.retain()) : WebSocketUtils.continuationFrame(i == fragments - 1 && finalFragment, false, null, shared.retain()));
            }

            assertEquals(WebSocketCode.MESSAGE_TOO_BIG, fixture.closeCode.get(), "oversized logical message must produce a size rejection");
            assertEquals(this.aggregate ? 0 : (long) size * (fragments - 1), fixture.delivered.get());
            assertEquals(1, shared.refCnt(), "only the test-owned buffer reference may remain");
        } finally {
            while (shared.refCnt() > 1)
                shared.release();
            shared.release();
        }
    }

    @Test
    public void exactLimitAndFollowingMessageResetTheCounter() throws Exception {
        try (Fixture fixture = new Fixture(5)) {
            fixture.receive(WebSocketUtils.binaryFrame(false, false, null, ByteBuf.wrap(new byte[2])));
            fixture.receive(WebSocketUtils.continuationFrame(true, false, null, ByteBuf.wrap(new byte[3])));
            fixture.receive(WebSocketUtils.binaryFrame(true, false, null, ByteBuf.wrap(new byte[5])));

            assertEquals(10, fixture.delivered.get());
            assertEquals(0, fixture.closeCode.get());
        }
    }

    @Test
    public void emptyFragmentsAtLimitDoNotConsumeByteBudget() throws Exception {
        try (Fixture fixture = new Fixture(5)) {
            fixture.receive(WebSocketUtils.binaryFrame(false, false, null, ByteBuf.wrap(new byte[5])));
            for (int i = 0; i < 64; i++)
                fixture.receive(WebSocketUtils.continuationFrame(false, false, null, ByteBuf.EMPTY));
            fixture.receive(WebSocketUtils.continuationFrame(true, false, null, ByteBuf.EMPTY));
            fixture.receive(WebSocketUtils.binaryFrame(true, false, null, ByteBuf.wrap(new byte[5])));

            assertEquals(10, fixture.delivered.get());
            assertEquals(0, fixture.closeCode.get());
        }
    }

    private final class Fixture implements AutoCloseable {
        private final NetManager    manager   = new NetManager();
        private final AtomicInteger closeCode = new AtomicInteger();
        private final AtomicLong    delivered = new AtomicLong();
        private final VrtChannel    channel;

        private Fixture(int limit) throws Exception {
            this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("control", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null) {
                            try {
                                assertEquals(WebSocketOpcode.CLOSE, message.type());
                                ByteBuf payload = message.content();
                                closeCode.set((payload.getByte(0) & 255) << 8 | payload.getByte(1) & 255);
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastDecoder("messages", new WebSocketInboundHandler(aggregate, limit));
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null) {
                            try {
                                delivered.addAndGet(message.content().readableBytes());
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
            }, VrtSoConfig.asServer());
        }

        private void receive(WebSocketFrame frame) {
            this.channel.receiveData(frame);
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
        }
    }
}
