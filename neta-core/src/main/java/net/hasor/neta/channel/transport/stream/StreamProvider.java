/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.IOException;
import java.net.SocketAddress;
import net.hasor.neta.channel.*;

/** Adapts caller-supplied Java blocking streams. */
public final class StreamProvider implements AsyncChannelProvider {
    public static final String NAME = "STREAM";

    @Override
    public AsyncServerChannel createServerChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        throw new UnsupportedOperationException(config.getProtocol() + " does not support bind");
    }

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress remote, SoConfig config) {
        return new StreamTransport(id, context, (StreamSocketAddress) remote, (StreamSoConfig) config);
    }

    @Override
    public void shutdown() {
    }
}
