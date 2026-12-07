package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;

/** Decodes QUIC stream messages by transferring a retained payload to the byte pipeline. */
public final class QuicMessageByteBufDecoder implements ProtoHandler<QuicMessage, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<QuicMessage> inbound, ProtoSndQueue<ByteBuf> decoded) {
        boolean progressed = false;
        while (inbound.hasMore() && ByteBufUtils.hasWritableSlots(decoded, 1)) {
            QuicMessage message = inbound.takeMessage();
            try {
                if (message.content() != null && message.content().readableBytes() > 0) {
                    decoded.offerMessage(message.content().retain());
                } else if (message.isFin() && ctx.getChannel() instanceof QuicStreamChannel stream && stream.getSslContext() == null) {
                    // The private plaintext transport signals end of stream with an empty buffer.
                    decoded.offerMessage(ByteBuf.EMPTY);
                }
            } finally {
                message.release();
            }
            progressed = true;
        }
        return progressed ? ProtoStatus.Next : ProtoStatus.Stop;
    }
}