package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicMessage;

/** Wraps outbound bytes as QUIC stream messages, transferring buffer ownership to each message. */
public final class QuicMessageByteBufEncoder implements ProtoHandler<ByteBuf, QuicMessage> {
    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<QuicMessage> encoded) {
        boolean progressed = false;
        while (outbound.hasMore() && ByteBufUtils.hasWritableSlots(encoded, 1)) {
            encoded.offerMessage(QuicMessage.of(outbound.takeMessage(), false));
            progressed = true;
        }

        // An empty flush must reach the next node even when its queue is full.
        return progressed || !outbound.hasMore() ? ProtoStatus.Next : ProtoStatus.Stop;
    }
}
