/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.channel.AsyncServerChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.channel.SoContext;

/** Exercises admission boundaries with two ordinary clients and the normal bind path. */
public final class QuicLimitedListenerTestManager extends NetManager {
    public QuicLimitedListenerTestManager(int slots) {
        this.providerMap.put(QuicProvider.NAME, new QuicProvider(this) {
            @Override
            public AsyncServerChannel createServerChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
                return new QuicAsyncServerChannel(id, DatagramChannel.open(), context, address, (QuicSoConfig) config, slots);
            }
        });
    }
}
