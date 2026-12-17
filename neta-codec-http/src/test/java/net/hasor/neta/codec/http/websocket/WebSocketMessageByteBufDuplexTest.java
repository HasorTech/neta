/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WebSocketMessageByteBufDuplexTest {
    @Test
    void standaloneCodecsTransferBinaryContentWithoutCopying() {
        var bytes = ByteBuf.wrap(new byte[] { 1, 2 });
        var outbound = new ProtoQueue<ByteBuf>(1);
        var messages = new ProtoQueue<WebSocketMessage>(1);
        var decoded = new ProtoQueue<ByteBuf>(1);
        try {
            outbound.offerMessage(bytes);
            new WebSocketMessageByteBufEncoder().onMessage(null, outbound, messages);
            assertEquals(0, outbound.queueSize());
            assertEquals(WebSocketOpcode.BINARY, messages.peekMessage().type());
            assertSame(bytes, messages.peekMessage().content());

            new WebSocketMessageByteBufDecoder().onMessage(null, messages, decoded);
            assertEquals(0, messages.queueSize());
            assertSame(bytes, decoded.peekMessage());
            assertEquals(1, bytes.refCnt());
        } finally {
            outbound.clearAndRelease();
            messages.clearAndRelease();
            decoded.clearAndRelease();
        }
        assertEquals(0, bytes.refCnt());
    }

    @Test
    void decoderConsumesEmptyBinaryAndRejectsText() {
        var messages = new ProtoQueue<WebSocketMessage>(2);
        var decoded = new ProtoQueue<ByteBuf>(1);
        var decoder = new WebSocketMessageByteBufDecoder();
        var text = ByteBuf.wrap(new byte[] { 'A' });
        try {
            messages.offerMessage(WebSocketUtils.binaryMessage(ByteBuf.wrap(new byte[0])));
            messages.offerMessage(WebSocketUtils.textMessage(text));
            assertThrows(WebSocketProtocolViolationException.class, () -> decoder.onMessage(null, messages, decoded));
            assertEquals(0, decoded.queueSize());
            assertEquals(0, messages.queueSize());
            assertEquals(0, text.refCnt());
        } finally {
            messages.clearAndRelease();
            decoded.clearAndRelease();
        }
    }

    @Test
    void rejectedOffersRetainExactlyOneOwnerUntilRetry() throws Exception {
        var bytes = ByteBuf.wrap(new byte[] { 1, 2 });
        var inbound = new ProtoQueue<WebSocketMessage>(1);
        var decoded = new RejectOnce<ByteBuf>();
        var encoded = new RejectOnce<WebSocketMessage>();
        var adapter = new WebSocketMessageByteBufDuplex();

        try (NetManager manager = new NetManager()) {
            var context = new AtomicReference<ProtoContext>();
            manager.connectSync(new VrtSocketAddress(1), context::set, VrtSoConfig.asServer());
            inbound.offerMessage(WebSocketUtils.binaryMessage(bytes));
            adapter.onMessage(context.get(), true, inbound, decoded, null, null);
            assertEquals(1, bytes.refCnt());
            assertEquals(1, inbound.queueSize());
            assertEquals(0, decoded.queueSize());

            adapter.onMessage(context.get(), true, inbound, decoded, null, null);
            assertEquals(0, inbound.queueSize());
            assertSame(bytes, decoded.peekMessage());

            adapter.onMessage(context.get(), false, null, null, decoded, encoded);
            assertEquals(1, bytes.refCnt());
            assertSame(bytes, decoded.peekMessage());
            assertEquals(0, encoded.queueSize());

            adapter.onMessage(context.get(), false, null, null, decoded, encoded);
            assertEquals(0, decoded.queueSize());
            assertSame(bytes, encoded.peekMessage().content());
            assertEquals(WebSocketOpcode.BINARY, encoded.peekMessage().type());
        } finally {
            inbound.clearAndRelease();
            decoded.clearAndRelease();
            encoded.clearAndRelease();
        }
        assertEquals(0, bytes.refCnt());
    }

    private static final class RejectOnce<T> extends ProtoQueue<T> {
        private boolean reject = true;

        private RejectOnce() {
            super(1);
        }

        @Override
        public boolean offerMessage(T value) {
            if (this.reject) {
                this.reject = false;
                return false;
            }
            return super.offerMessage(value);
        }
    }
}
