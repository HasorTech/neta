/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport;
import java.nio.channels.ClosedChannelException;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;

/** Transport identity and connection handoff. Each transport drives its own I/O. */
public abstract class AbstractAsyncChannel<C extends SoConfig> implements AsyncChannel {
    protected final long             channelId;
    protected final SoContextService context;
    protected final C                soConfig;

    protected AbstractAsyncChannel(long channelId, SoContext context, C config) {
        this.channelId = channelId;
        this.context = (SoContextService) context;
        this.soConfig = config;
    }

    @Override
    public long getChannelId() {
        return this.channelId;
    }

    @Override
    public C getSoConfig() {
        return this.soConfig;
    }

    /** Roll back transport resources if registration or pipeline initialization fails. */
    protected final void initializeChannel(NetChannel channel) throws Throwable {
        try {
            this.context.initChannel(channel, true);
            if (channel.isClose()) {
                throw new SoConnectException("channel closed during connection initialization");
            }
        } catch (Throwable failure) {
            channel.closeNow();
            throw failure;
        }
    }

    /** A cancellation can race pipeline initialization, including the first read registration. */
    protected final boolean completeConnection(NetChannel channel, Future<NetChannel> result) {
        if (this.isOpen() && !channel.isClose() && (result == null || result.completed(channel))) {
            return true;
        }
        channel.closeNow();
        if (result != null) {
            result.failed(new ClosedChannelException());
        }
        return false;
    }
}
