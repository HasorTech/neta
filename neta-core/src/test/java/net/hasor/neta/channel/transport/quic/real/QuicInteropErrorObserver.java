/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.util.function.BiConsumer;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoExceptionHolder;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

public final class QuicInteropErrorObserver {
    private QuicInteropErrorObserver() {
    }

    public static <E extends Throwable> ProtoHandler<Object, Object> observeQuicError(Class<E> type, BiConsumer<ProtoContext, E> observer) {
        return new ProtoHandler<Object, Object>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> source, ProtoSndQueue<Object> target) {
                while (source.hasMore()) {
                    target.offerMessage(source.takeMessage());
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                if (type.isInstance(error)) {
                    observer.accept(context, type.cast(error));
                    holder.clear();
                    return ProtoStatus.Stop;
                }
                return ProtoStatus.Next;
            }
        };
    }
}
