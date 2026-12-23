/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.SoSndContext;
import net.hasor.neta.channel.transport.AbstractAsyncChannel;

/** The parent owns the pipe and its readiness registration, even after the child closes. */
final class StdioErrorTransport extends AbstractAsyncChannel<StdioSoConfig> {
    final            StdioChannel   parent;
    final            StdioTransport transport;
    private volatile boolean        closed;

    StdioErrorTransport(StdioChannel parent, StdioTransport transport, long id) {
        super(id, parent.getContext(), transport.getSoConfig());
        this.parent = parent;
        this.transport = transport;
    }

    @Override
    public StdioSocketAddress getLocalAddress() {
        return this.transport.getLocalAddress();
    }

    @Override
    public StdioSocketAddress getRemoteAddress() {
        return this.transport.getRemoteAddress();
    }

    @Override
    public boolean supportsInputShutdown() {
        return false;
    }

    @Override
    public Future<Void> shutdownInput() {
        return Futures.buildFailed(new UnsupportedOperationException("Close stderr to stop delivery"));
    }

    @Override
    public boolean isInputShutdown() {
        return this.closed;
    }

    @Override
    public boolean supportsOutputShutdown() {
        return false;
    }

    @Override
    public void shutdownOutput() {
    }

    @Override
    public boolean isOutputShutdown() {
        return true;
    }

    @Override
    public boolean isOpen() {
        return !this.closed;
    }

    @Override
    public void close() {
        this.closed = true;
        this.transport.resume();
    }

    @Override
    public void write(NetChannel channel, SoSndContext queue) {
        queue.purge(new SoCloseException("stderr is read-only"));
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        throw new UnsupportedOperationException("stderr belongs to its parent");
    }
}
