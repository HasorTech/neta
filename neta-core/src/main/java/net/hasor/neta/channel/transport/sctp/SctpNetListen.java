/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.AsyncServerChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoContextService;

/**
 * Wrapper object for the listen handle bound by an SCTP server. The actual accept loop and the
 * lifecycle of the underlying socket are managed by {@link SctpAsyncServerChannel}.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 */
class SctpNetListen extends NetListen {
    private volatile InetSocketAddress boundAddress;

    SctpNetListen(InetSocketAddress listenAddr, AsyncServerChannel channel, ProtoInitializer initializer, SoContextService context) {
        super(channel.getChannelId(), listenAddr, listenAddr.getPort(), channel, initializer, context, channel.getSoConfig());
        this.boundAddress = listenAddr;
    }

    void boundTo(int port) {
        this.boundAddress = new InetSocketAddress(this.boundAddress.getAddress(), port);
    }

    @Override
    public InetSocketAddress getLocalAddr() {
        return this.boundAddress;
    }

    @Override
    public int getListenPort() {
        return this.boundAddress.getPort();
    }
}
