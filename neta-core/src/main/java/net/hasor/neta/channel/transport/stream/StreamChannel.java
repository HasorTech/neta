/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetMonitor;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoContextService;

/** A channel over an input stream, an output stream, or both. */
public final class StreamChannel extends NetChannel {
    StreamChannel(StreamTransport transport, ProtoInitializer initializer, SoContextService context) {
        super(transport.getChannelId(), new NetMonitor(), null, initializer, transport, context);
    }

    @Override
    protected void checkPendingRead() {
        ((StreamTransport) this.asyncChannel).resume();
    }
}
