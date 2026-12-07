/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.raft.transport.model.RaftMessage;
import static net.hasor.raft.transport.RaftProtocolCodec.require;

final class RaftTransportReceiver implements ProtoHandler<ByteBuf, Object> {
    private final RaftTransport     transport;
    private final RaftTransportLink link;
    private       boolean           admitted;
    private       String            sender;

    public RaftTransportReceiver(RaftTransport transport, RaftTransportLink link) {
        this.transport = transport;
        this.link = link;
    }

    @Override
    public void onActive(ProtoContext context) throws IOException {
        if (link == null) {
            admitted = transport.admitInbound();
            if (!admitted) {
                throw new IOException("Too many Raft connections");
            }
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) throws IOException {
        ByteBuf buffer = src.peekMessage();
        if (buffer == null) {
            return ProtoStatus.Next;
        }
        NetChannel channel = (NetChannel) context.getChannel();
        try {
            RaftMessage message;
            try {
                message = RaftProtocolCodec.decode(buffer);
            } finally {
                src.skipMessage(1);
            }
            boolean firstMessage = sender == null;
            boolean matchesChannelSender = firstMessage || sender.equals(message.sender());
            require(matchesChannelSender && transport.accepts(link, message), "Unexpected Raft peer or message direction");
            sender = message.sender();
            boolean firstInboundRequest = firstMessage && link == null;
            transport.enqueue(link, channel, message, firstInboundRequest);
            return ProtoStatus.Retry;
        } catch (IOException malformed) {
            channel.closeNow();
            return ProtoStatus.Stop;
        }
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent) {
            context.getChannel().closeNow();
        }
        return true;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
        context.getChannel().closeNow();
        return ProtoStatus.Stop;
    }

    @Override
    public void onClose(ProtoContext context) {
        if (admitted) {
            transport.releaseInbound();
            admitted = false;
        }
        SoChannel<?> channel = context.getChannel();
        String peer = sender;
        if (link != null || peer != null) {
            transport.notifyChannelClosed(link, peer, (NetChannel) channel);
        }
    }
}