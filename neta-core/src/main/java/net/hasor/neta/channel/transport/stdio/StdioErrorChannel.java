/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;

/** Read-only stderr. Closing this child stops delivery without closing the process pipe. */
public final class StdioErrorChannel extends NetChannel implements SoSubChannel {
    StdioErrorChannel(StdioChannel parent, StdioTransport transport, SoContextService context, ProtoInitializer initializer) {
        this(new StdioErrorTransport(parent, transport, context.nextID()), context, initializer);
    }

    private StdioErrorChannel(StdioErrorTransport transport, SoContextService context, ProtoInitializer initializer) {
        super(transport.getChannelId(), new NetMonitor(), null, initializer, transport, context);
    }

    @Override
    public StdioChannel getParent() {
        return ((StdioErrorTransport) this.asyncChannel).parent;
    }

    @Override
    protected void checkPendingRead() {
        ((StdioErrorTransport) this.asyncChannel).transport.resume();
    }

    @Override
    public Future<NetChannel> close() {
        if (this.isInputClosed() && !this.isClose()) {
            this.whenEventsDelivered().thenRun(super::close);
            return this.closeFuture;
        }
        return super.close();
    }
}
