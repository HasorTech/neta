package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicMessage;

/** Adapts a QUIC stream subchannel to a byte pipeline. Transport EOF follows the final payload. */
public final class QuicMessageByteBufDuplex implements ProtoDuplex<QuicMessage, ByteBuf, ByteBuf, QuicMessage> {
    private final QuicMessageByteBufDecoder decoder = new QuicMessageByteBufDecoder();
    private final QuicMessageByteBufEncoder encoder = new QuicMessageByteBufEncoder();

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, boolean receive, ProtoRcvQueue<QuicMessage> inbound, ProtoSndQueue<ByteBuf> decoded, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<QuicMessage> encoded) {
        if (receive) {
            return this.decoder.onMessage(ctx, inbound, decoded);
        } else {
            return this.encoder.onMessage(ctx, outbound, encoded);
        }
    }
}