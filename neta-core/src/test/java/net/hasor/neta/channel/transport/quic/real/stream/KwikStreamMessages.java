/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.ByteArrayOutputStream;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;

public final class KwikStreamMessages {
    private KwikStreamMessages() {
    }

    public static ProtoInitializer receive(CompletableFuture<byte[]> result, byte[] reply) {
        return ctx -> {
            var channel = (QuicChannel) ctx.getChannel();
            var bytes = new ByteArrayOutputStream();
            channel.subscribe(event -> {
                if (event.getError() != null) {
                    result.completeExceptionally(event.getError());
                }
                if (!(event.getData() instanceof QuicMessage message)) {
                    return;
                }
                try {
                    if (message.content() != null) {
                        bytes.writeBytes(message.content().asByteArray());
                    }
                    if (message.isFin()) {
                        if (reply != null) {
                            channel.sendData(QuicMessage.of(message.streamId(), ByteBuf.wrap(reply), true)).onFailed(f -> result.completeExceptionally(f.getCause()));
                        }
                        result.complete(bytes.toByteArray());
                    }
                } finally {
                    message.release();
                }
            });
        };
    }
}
