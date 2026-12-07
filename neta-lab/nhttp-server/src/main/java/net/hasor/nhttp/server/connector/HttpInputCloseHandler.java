/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.HttpContext;
import net.hasor.neta.codec.http.h2.Http2PongEvent;
import net.hasor.nhttp.server.internal.HttpCodecActivity;

/** Drains HTTP/1 responses on EOF and terminates HTTP/2 exchanges that lost their control stream. */
final class HttpInputCloseHandler implements ProtoHandler<Object, Object> {
    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof Http2PongEvent pong && pong.isRemote()) {
            // The terminal handler owns the ACK, including one that has no matching drain.
            try {
                Http2ServerDrain drain = Http2ServerDrain.pending((NetChannel) context.getChannel());
                if (drain != null) {
                    drain.onPong(context, pong);
                }
            } finally {
                pong.release();
            }
            return false;
        }

        if (event.getData() instanceof SoInputCloseEvent) {
            NetChannel channel = (NetChannel) context.getChannel();
            // This node follows the entire codec/routing tree: EOF reaches it only after
            // every buffered request has been dispatched. Workers may still owe responses.
            ((SoContextService) channel.getContext()).submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retryCnt) {
                    synchronized (channel) {
                        if (channel.isClose() || channel.isOutputClosed()) {
                            this.finishTask();
                            return;
                        }

                        HttpContext http1 = channel.findProtoContext(HttpContext.class);
                        // HTTP/1 can answer a complete request after peer FIN. HTTP/2 needs
                        // further control input; closure cancels idle or flow-blocked streams.
                        boolean waitingForResponse = http1 != null && HttpCodecActivity.hasHttp1Exchange(http1);
                        if (waitingForResponse) {
                            this.delayTask(10, TimeUnit.MILLISECONDS);
                            return;
                        }

                        channel.shutdownOutput().onFailed(f -> channel.closeNow());
                        this.finishTask();
                    }
                }
            }, channel).onFailed(f -> channel.closeNow());
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
        while (src.hasMore() && dst.hasSlot())
            dst.offerMessage(src.takeMessage());
        return ProtoStatus.Next;
    }
}
