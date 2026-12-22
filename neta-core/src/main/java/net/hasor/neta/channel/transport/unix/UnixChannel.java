/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import net.hasor.neta.channel.*;

/** One Unix-domain peer. A datagram listener owns the socket shared by its peer channels. */
public final class UnixChannel extends NetChannel {
    UnixChannel(UnixTransport transport, NetListen listener, ProtoInitializer initializer, SoContextService context) {
        super(transport.getChannelId(), new NetMonitor(), listener, initializer, transport, context);
    }

    @Override
    protected void checkPendingRead() {
        ((UnixTransport) this.asyncChannel).resume();
    }

    @Override
    protected int gracefulPeerDrainMillis() {
        return this.asyncChannel.supportsOutputShutdown() ? 1000 : 0;
    }
}
