/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stdio;
import java.io.IOException;
import java.net.SocketAddress;
import net.hasor.neta.channel.*;

/** Owns only children started through connect. */
public final class StdioProvider implements AsyncChannelProvider {
    public static final String NAME = "STDIO";

    @Override
    public AsyncServerChannel createServerChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        throw new UnsupportedOperationException(config.getProtocol() + " does not support bind");
    }

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress remote, SoConfig config) {
        return new StdioTransport(id, context, (StdioSocketAddress) remote, (StdioSoConfig) config);
    }

    @Override
    public void shutdown() {
    }
}