package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Byte-oriented test applications still consume one complete buffer per datagram. */
public final class QuicTestDatagramDecoder implements ProtoHandler<QuicDatagramMessage, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<QuicDatagramMessage> source, ProtoSndQueue<ByteBuf> target) {
        boolean progressed = false;
        while (source.hasMore() && ByteBufUtils.hasWritableSlots(target, 1)) {
            var message = source.takeMessage();
            try {
                target.offerMessage(message.content().retain());
            } finally {
                message.release();
            }
            progressed = true;
        }
        return progressed ? ProtoStatus.Next : ProtoStatus.Stop;
    }
}
