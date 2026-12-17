/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MessageByteBufCodecTest {
    @Test
    void quicRoundTripPreservesOwnershipWithBoundedQueues() throws Throwable {
        verifyRoundTrip(new QuicMessageByteBufDuplex(), (QuicMessage message) -> {
            assertEquals(-1, message.streamId());
            assertFalse(message.isFin());
        });
    }

    @Test
    void sctpRoundTripPreservesOwnershipWithBoundedQueues() throws Throwable {
        verifyRoundTrip(new SctpMessageByteBufDuplex(), (SctpMessage message) -> {
            assertEquals(0, message.getInfo().streamNumber());
            assertEquals(0, message.getInfo().payloadProtocolID());
            assertFalse(message.getInfo().isUnordered());
        });
    }

    @Test
    void udtRoundTripPreservesOwnershipWithBoundedQueues() throws Throwable {
        verifyRoundTrip(new UdtMessageByteBufDuplex(), (UdtMessage message) -> {
            assertTrue(message.isOrdered());
            assertEquals(-1, message.getTimeToLiveMs());
        });
    }

    private <M> void verifyRoundTrip(ProtoDuplex<M, ByteBuf, ByteBuf, M> codec, Consumer<M> verifyMetadata) throws Throwable {
        ProtoQueue<ByteBuf> outbound = new ProtoQueue<>(2);
        ProtoQueue<ByteBuf> decoded = new ProtoQueue<>(1);
        ProtoQueue<M> wire = new ProtoQueue<>(1);
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
        outbound.offerMessage(first);
        outbound.offerMessage(second);

        try {
            assertEquals(ProtoStatus.Next, codec.onMessage(null, false, wire, decoded, outbound, wire));
            verifyMetadata.accept(wire.peekMessage());
            assertEquals(ProtoStatus.Stop, codec.onMessage(null, false, wire, decoded, outbound, wire));
            assertSame(second, outbound.peekMessage());
            assertEquals(1, second.refCnt());

            assertEquals(ProtoStatus.Next, codec.onMessage(null, true, wire, decoded, outbound, wire));
            assertSame(first, decoded.peekMessage());
            assertEquals(1, first.refCnt());

            assertEquals(ProtoStatus.Next, codec.onMessage(null, false, wire, decoded, outbound, wire));
            // No new input: the next encoder must be allowed to drain the occupied slot.
            assertEquals(ProtoStatus.Next, codec.onMessage(null, false, wire, decoded, outbound, wire));
            assertEquals(ProtoStatus.Stop, codec.onMessage(null, true, wire, decoded, outbound, wire));
            assertEquals(1, wire.queueSize());
            assertEquals(1, second.refCnt());

            decoded.skipMessage(1);
            assertEquals(0, first.refCnt());
            assertEquals(ProtoStatus.Next, codec.onMessage(null, true, wire, decoded, outbound, wire));
            assertSame(second, decoded.peekMessage());
            assertFalse(wire.hasMore());
            assertFalse(outbound.hasMore());
        } finally {
            wire.clearAndRelease();
            outbound.clearAndRelease();
            decoded.clearAndRelease();
        }
        assertEquals(0, second.refCnt());
    }
}
