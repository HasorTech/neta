/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.net.SocketAddress;
import net.hasor.neta.channel.AsyncChannel;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.channel.SoContext;
import net.hasor.neta.channel.transport.LocalProvider;

/** Owns only children started through connect. */
public final class ProcessProvider extends LocalProvider {
    public static final String NAME = "PROCESS";

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress remote, SoConfig config) {
        return new ProcessTransport(id, context, (ProcessSocketAddress) remote, (ProcessSoConfig) config);
    }
}
