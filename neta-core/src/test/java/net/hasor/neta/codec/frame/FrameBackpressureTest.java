/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.frame;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContextCapture;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.LimitFrameHandler;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.TooLongFrameException;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class FrameBackpressureTest {
    @Test
    void splitCrLfStaysInInputUntilAccepted() throws Throwable {
        verifyRetry(new LineBasedFrameHandler(1), "A\r", "\nB\n", "A", "B\n", "B");
    }

    @Test
    void rejectedShortFrameStaysInInputUntilAccepted() throws Throwable {
        verifyRetry(new LimitFrameHandler(2, 3), "A", "BCDE", "ABC", "DE", "DE");
    }

    @Test
    void bareCrBeyondLimitIsContentOnceAnotherByteArrives() {
        var input = new ProtoQueue<ByteBuf>(2);
        var output = new ProtoQueue<ByteBuf>(1);
        var decoder = new LineBasedFrameHandler(1);
        try {
            input.offerMessage(ByteBuf.wrap("A\r".getBytes(UTF_8)));
            decoder.onMessage(null, input, output);
            input.offerMessage(ByteBuf.wrap("B".getBytes(UTF_8)));
            assertThrows(TooLongFrameException.class, () -> decoder.onMessage(null, input, output));
            assertEquals(0, input.peekMessage().readerIndex());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    @Test
    void emptyMessageFreesTheOnlyInputSlot() throws Throwable {
        var input = new ProtoQueue<ByteBuf>(1);
        var output = new ProtoQueue<ByteBuf>(1);
        try {
            for (var decoder : java.util.List.of(new LineBasedFrameHandler(), new LimitFrameHandler(2))) {
                ByteBuf empty = ByteBuf.wrap(new byte[0]);
                assertTrue(input.offerMessage(empty));
                decoder.onMessage(null, input, output);
                assertEquals(0, empty.refCnt());
                assertEquals(1, input.slotSize());
                assertFalse(output.hasMore());
            }
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    private void verifyRetry(ProtoHandler<ByteBuf, ByteBuf> decoder, String first, String rest, String one, String tail, String two) throws Throwable {
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(3);
        ProtoQueue<ByteBuf> output = new ProtoQueue<>(1);
        // A positive slot count does not transfer ownership. Only a successful offer does.
        var rejecting = new ProtoQueue<ByteBuf>(1) {
            private ByteBuf rejected;

            @Override
            public boolean offerMessage(ByteBuf frame) {
                this.rejected = frame;
                return false;
            }
        };

        try (NetManager neta = new NetManager()) {
            var capture = new ProtoContextCapture();
            neta.connectSync(new VrtSocketAddress(1), capture::capture, VrtSoConfig.asServer());
            var context = capture.context();

            ByteBuf head = ByteBuf.wrap(first.getBytes(UTF_8));
            input.offerMessage(head);
            decoder.onMessage(context, input, output);
            assertFalse(output.hasMore());

            input.offerMessage(ByteBuf.EMPTY);
            input.offerMessage(ByteBuf.wrap(rest.getBytes(UTF_8)));
            decoder.onMessage(context, input, rejecting);
            assertNotNull(rejecting.rejected);
            assertEquals(0, rejecting.rejected.refCnt());
            assertSame(head, input.peekMessage());
            assertEquals(0, head.readerIndex());

            assertEquals(ProtoStatus.Next, decoder.onMessage(context, input, output));
            assertEquals(one, new String(output.peekMessage().asByteArray(), UTF_8));
            assertEquals(0, head.refCnt());
            assertEquals(0, input.peekMessage().readBytes());
            assertEquals(tail, new String(input.peekMessage().resetReader().asByteArray(), UTF_8));
            assertEquals(ProtoStatus.Stop, decoder.onMessage(context, input, output));
            output.skipMessage(1);

            decoder.onMessage(context, input, rejecting);
            assertEquals(0, rejecting.rejected.refCnt());
            assertTrue(input.hasMore());
            assertEquals(ProtoStatus.Next, decoder.onMessage(context, input, output));
            assertEquals(two, new String(output.peekMessage().asByteArray(), UTF_8));
            assertFalse(input.hasMore());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }
}
