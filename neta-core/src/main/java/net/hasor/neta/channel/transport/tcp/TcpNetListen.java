/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import net.hasor.neta.channel.AsyncServerChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoContextService;

/**
 * Wrapper object for the listen handle of a bound TCP server socket.
 * <p>This class is the framework-visible {@link NetListen} descriptor returned by bind operations.
 * The actual listening socket lifecycle and accept loop are implemented by
 * {@link TcpAsyncServerChannel}, not by this wrapper.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 */
class TcpNetListen extends NetListen {
    private volatile InetSocketAddress boundAddress;

    TcpNetListen(InetSocketAddress listenAddr, AsyncServerChannel channel, ProtoInitializer initializer, SoContextService context) {
        super(channel.getChannelId(), listenAddr, listenAddr.getPort(), channel, initializer, context, channel.getSoConfig());
        this.boundAddress = listenAddr;
    }

    void boundTo(InetSocketAddress address) {
        this.boundAddress = address;
    }

    @Override
    public SocketAddress getLocalAddr() {
        return this.boundAddress;
    }

    @Override
    public int getListenPort() {
        return this.boundAddress.getPort();
    }
}
