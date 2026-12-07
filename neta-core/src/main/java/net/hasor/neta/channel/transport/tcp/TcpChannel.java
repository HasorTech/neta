/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import net.hasor.neta.channel.*;

/**
 * Application-facing TCP {@link NetChannel} implementation.
 * <p>Connects the protocol pipeline's read admission to the TCP transport.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class TcpChannel extends NetChannel {
    TcpChannel(NetMonitor monitor, NetListen forListen, ProtoInitializer initializer, TcpAsyncChannel asyncChannel, SoContextService context) {
        super(asyncChannel.getChannelId(), monitor, forListen, initializer, asyncChannel, context);
    }

    @Override
    protected void checkPendingRead() {
        ((TcpAsyncChannel) this.getAsyncChannel()).resumeReading();
    }

    @Override
    protected int gracefulPeerDrainMillis() {
        // Keep input open long enough for the peer to observe FIN and return its EOF.
        return 1000;
    }

    /**
     * Return whether the channel has stopped admitting new TCP reads.
     * An already admitted read may still be in progress.
     */
    public boolean isShutdownInput() {
        return this.isInputAdmissionClosed();
    }

}
